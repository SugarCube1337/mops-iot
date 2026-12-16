"""Consume packets and persist retry-safe rule outcomes."""
import time

import pika
from prometheus_client import Counter, Gauge, Histogram, start_http_server
from pydantic import ValidationError
from pymongo.errors import PyMongoError

from .model import Event
from .rules import INSTANT, LENGTH, SUSTAINED, TARGET, THRESHOLD, evaluate
from .shared import QUEUE, broker, logger, mongo, now

log = logger("engine")
processed = Counter("iot_processed", "Packets processed for the first time")
alerts = Counter("iot_alerts", "New alerts", ["rule"])
invalid = Counter("iot_invalid_events", "Invalid queue deliveries")
connected = Gauge("iot_consumer_connected", "Worker connected to RabbitMQ")
latency = Histogram("iot_processing_seconds", "Time from storage to rule completion")
for rule in (INSTANT, SUSTAINED):
    alerts.labels(rule)


def process(db, event):
    key = str(event.message_id)
    doc = db.messages.find_one({"_id": key, "device_id": event.device_id,
                                "A": event.A, "seq": event.seq})
    if not doc:
        raise ValueError("No matching stored packet")
    if "processed_at" in doc:
        return
    history = []
    if event.device_id == TARGET and event.A > THRESHOLD:
        cursor = db.messages.find({"device_id": TARGET, "seq": {"$lt": event.seq}},
                                  {"A": 1, "_id": 0}).sort("seq", -1).limit(LENGTH)
        history = [row["A"] for row in cursor]
    matches = evaluate(event.device_id, event.A, history)
    for rule in matches:
        result = db.alerts.update_one(
            {"_id": f"{key}:{rule}"},
            {"$setOnInsert": {"message_id": key, "device_id": event.device_id,
                              "seq": event.seq, "A": event.A, "rule": rule,
                              "created_at": now()}}, upsert=True)
        if result.upserted_id:
            alerts.labels(rule).inc()
            log("alert", rule=rule, device_id=event.device_id, message_id=key, seq=event.seq)
    end = now()
    updated = db.messages.update_one({"_id": key, "processed_at": {"$exists": False}},
                                     {"$set": {"processed_at": end, "rules": matches}})
    if updated.modified_count:
        processed.inc()
        latency.observe(max(0, (end - doc["received_at"]).total_seconds()))
        log("processed", message_id=key, device_id=event.device_id, seq=event.seq, rules=matches)


def run():
    start_http_server(8001)
    db = mongo()

    def on_delivery(channel, method, properties, body):
        try:
            process(db, Event.model_validate_json(body))
        except (ValidationError, ValueError) as exc:
            invalid.inc()
            log("invalid_event", error=type(exc).__name__)
            channel.basic_reject(method.delivery_tag, requeue=False)
        else:
            channel.basic_ack(method.delivery_tag)

    while True:
        try:
            db.alerts.create_index([("rule", 1), ("seq", -1)])
            db.alerts.create_index("message_id")
            with broker() as channel:
                channel.basic_qos(prefetch_count=1)
                channel.basic_consume(queue=QUEUE, on_message_callback=on_delivery)
                connected.set(1)
                log("consumer_ready")
                channel.start_consuming()
        except (pika.exceptions.AMQPError, PyMongoError, OSError) as exc:
            # Closing the connection returns the unacknowledged message to the queue.
            connected.set(0)
            log("consumer_retry", error=type(exc).__name__)
            time.sleep(2)


if __name__ == "__main__":
    run()
