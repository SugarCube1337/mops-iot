"""One HTTP writer and one background MongoDB outbox publisher."""
from contextlib import asynccontextmanager
from threading import Event, Lock, Thread

import pika
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pymongo.errors import DuplicateKeyError, PyMongoError

from .model import Event as Telemetry
from .model import Packet
from .shared import QUEUE, broker, logger, mongo, now

log = logger("controller")
accepted = Counter("iot_accepted", "Unique packets stored")
rejected = Counter("iot_rejected", "Invalid packets and ID conflicts")
duplicates = Counter("iot_duplicates", "Identical HTTP retries")
published = Counter("iot_published", "Packets confirmed by the broker")
connected = Gauge("iot_publisher_connected", "Publisher channel open")
pending = Gauge("iot_outbox_pending", "Documents awaiting publisher confirmation")
write_lock = Lock()


def publish(db, stop):
    while not stop.is_set():
        try:
            with broker() as channel:
                channel.confirm_delivery()
                connected.set(1)
                log("publisher_ready")
                while not stop.is_set():
                    batch = list(db.messages.find({"published": False}).sort("seq", 1).limit(200))
                    if not batch:
                        channel.connection.process_data_events(time_limit=0.05)
                    for doc in batch:
                        if stop.is_set():
                            return
                        event = Telemetry(message_id=doc["_id"], device_id=doc["device_id"],
                                          A=doc["A"], seq=doc["seq"])
                        channel.basic_publish(
                            exchange="", routing_key=QUEUE, mandatory=True,
                            body=event.model_dump_json().encode(),
                            properties=pika.BasicProperties(delivery_mode=2,
                                content_type="application/json", message_id=doc["_id"]),
                        )
                        db.messages.update_one({"_id": doc["_id"]},
                                               {"$set": {"published": True, "published_at": now()}})
                        published.inc()
        except (pika.exceptions.AMQPError, PyMongoError, OSError) as exc:
            connected.set(0)
            log("publication_retry", error=type(exc).__name__)
            stop.wait(2)


@asynccontextmanager
async def lifespan(app):
    db = app.state.db = mongo()
    db.messages.create_index("seq", unique=True)
    db.messages.create_index([("published", 1), ("seq", 1)])
    db.messages.create_index([("device_id", 1), ("seq", -1)])
    last = db.messages.find_one(sort=[("seq", -1)])
    app.state.seq = last["seq"] if last else 0
    stop = Event()
    thread = Thread(target=publish, args=(db, stop), daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=5)
        db.client.close()


app = FastAPI(title="IoT Controller", lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def invalid(request: Request, exc):
    rejected.inc()
    fields = [{"field": ".".join(map(str, e["loc"])), "error": e["type"]} for e in exc.errors()]
    log("invalid_packet", fields=fields)
    return JSONResponse(status_code=422, content={"detail": fields})


@app.exception_handler(PyMongoError)
async def unavailable(request: Request, exc):
    log("storage_failure", error=type(exc).__name__)
    return JSONResponse(status_code=503, content={"detail": "Storage unavailable, retry the same ID"})


@app.post("/packets", status_code=202, responses={200: {}, 409: {}, 503: {}})
def accept(packet: Packet, response: Response):
    key = str(packet.message_id)
    collection = app.state.db.messages
    with write_lock:
        # Only one controller process. Gaps after failed attempts are harmless.
        app.state.seq += 1
        doc = {"_id": key, "device_id": packet.device_id, "A": packet.A,
               "seq": app.state.seq, "received_at": now(), "published": False}
        try:
            collection.insert_one(doc)
        except DuplicateKeyError:
            old = collection.find_one({"_id": key})
            if old is None:
                raise
            if (old["device_id"], old["A"]) != (packet.device_id, packet.A):
                rejected.inc()
                log("id_conflict", message_id=key)
                raise HTTPException(409, "ID already in use for a different packet")
            duplicates.inc()
            response.status_code = 200
            return {"message_id": key, "seq": old["seq"], "duplicate": True}
    accepted.inc()
    log("accepted", message_id=key, device_id=packet.device_id, seq=doc["seq"])
    return {"message_id": key, "seq": doc["seq"], "duplicate": False}


@app.get("/health")
def health():
    app.state.db.command("ping")
    return {"status": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics():
    pending.set(app.state.db.messages.count_documents({"published": False}))
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False)
