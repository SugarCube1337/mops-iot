"""Infrastructure shared by the standalone services."""
import json
import logging
import os
from contextlib import contextmanager, suppress
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

import pika
from pymongo import MongoClient

QUEUE = "iot.telemetry"
DEAD = "iot.invalid"
API = os.getenv("CONTROLLER_URL", "http://controller:8000")


def now():
    return datetime.now(timezone.utc)


def logger(service):
    sink = logging.getLogger(service)
    sink.setLevel(logging.INFO)
    sink.addHandler(logging.StreamHandler())
    if directory := os.getenv("LOG_DIR"):
        sink.addHandler(RotatingFileHandler(
            Path(directory) / f"{service}.json", maxBytes=5_000_000,
            backupCount=2, encoding="utf-8"
        ))

    def emit(event, **details):
        sink.info(json.dumps({"@timestamp": now().isoformat(), "service": service,
                             "event": event, **details}, ensure_ascii=False))
    return emit


def mongo():
    return MongoClient(os.getenv("MONGO_URI", "mongodb://mongo:27017/iot"),
                       serverSelectionTimeoutMS=4000, socketTimeoutMS=5000,
                       tz_aware=True).get_default_database()


@contextmanager
def broker():
    params = pika.URLParameters(os.getenv("AMQP_URL", "amqp://iot:iot-lab@rabbitmq:5672/%2F"))
    params.heartbeat = 30
    params.blocked_connection_timeout = 15
    conn = pika.BlockingConnection(params)
    try:
        channel = conn.channel()
        channel.queue_declare(queue=DEAD, durable=True)
        channel.queue_declare(queue=QUEUE, durable=True, arguments={
            "x-dead-letter-exchange": "", "x-dead-letter-routing-key": DEAD,
        })
        yield channel
    finally:
        if conn.is_open:
            with suppress(pika.exceptions.AMQPError):
                conn.close()
