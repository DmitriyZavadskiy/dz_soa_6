import base64
import json
import logging
import signal
import time
from datetime import datetime, timezone
from threading import Thread

import requests
from cassandra import DriverException, InvalidRequest
from cassandra.cluster import NoHostAvailable
from confluent_kafka import Consumer, KafkaException
from flask import Flask, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram

from bus import (CONSUMER_GROUP, ERROR_TOPIC, EVENT_TOPIC, KAFKA_SETTINGS, open_lag_reader,
                 open_producer, read_metrics, send_to_kafka, unpack_event)
from storage import Database

app = Flask(__name__)
lag_reader = open_lag_reader()
service_metrics = CollectorRegistry()
event_count = Counter("events_processed_total", "Applied events", ["event_type"], registry=service_metrics)
event_time = Histogram("event_processing_duration_seconds", "Processing time", registry=service_metrics)
error_count = Counter("cassandra_write_errors_total", "Failed Cassandra writes", registry=service_metrics)
database = None
active_consumer = None


@app.get("/health")
def check_health():
    try:
        consumer = active_consumer
        if consumer is not None and consumer.assignment():
            topic_info = lag_reader.list_topics(EVENT_TOPIC, timeout=2).topics.get(EVENT_TOPIC)
            if topic_info and not topic_info.error:
                database.read_row("processed_events", event_id="health-probe")
                return {"status": "ok"}
    except (DriverException, NoHostAvailable, KafkaException, RuntimeError):
        pass
    return {"status": "unavailable"}, 503


@app.get("/metrics")
def show_metrics():
    return Response(read_metrics(lag_reader, service_metrics), content_type=CONTENT_TYPE_LATEST)


def send_error(producer, message, event, error):
    if event is None:
        packet = base64.b64encode(message.value() or b"").decode()
        event = {"avro_base64": packet}
    report = {
        "original_event": event,
        "error_reason": str(error),
        "error_code": "INVALID_EVENT",
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {"partition": message.partition(), "offset": message.offset()},
    }
    send_to_kafka(producer, ERROR_TOPIC, message.key(), json.dumps(report).encode())


def process_message(message, producer):
    event = {}
    try:
        event = unpack_event(message.value())
        result = database.save_event(event, message.offset())
    except (ValueError, InvalidRequest) as error:
        send_error(producer, message, event or None, error)
        result = "dlq"
    if result == "applied":
        event_count.labels(event["event_type"]).inc()
    logging.info("event_id=%s event_type=%s offset=%s partition=%s result=%s",
                 event.get("event_id"), event.get("event_type"), message.offset(), message.partition(), result)


def read_events():
    global database, active_consumer
    if database is None:
        database = Database(error_count)
    consumer = Consumer({
        **KAFKA_SETTINGS,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "session.timeout.ms": 10000,
    })
    producer = open_producer()
    consumer.subscribe([EVENT_TOPIC])
    active_consumer = consumer
    try:
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            with event_time.time():
                process_message(message, producer)
            for partition in consumer.commit(message=message, asynchronous=False):
                if partition.error:
                    raise KafkaException(partition.error)
    finally:
        active_consumer = None
        consumer.close()


def serve_http():
    app.run(host="0.0.0.0", port=8000)


def stop_service(signum, frame):
    raise SystemExit(0)


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
signal.signal(signal.SIGTERM, stop_service)
Thread(target=serve_http, daemon=True).start()

while True:
    try:
        read_events()
    except (DriverException, NoHostAvailable, KafkaException, requests.RequestException, RuntimeError) as error:
        logging.warning("retry from committed offset: %s", error)
        time.sleep(2)
