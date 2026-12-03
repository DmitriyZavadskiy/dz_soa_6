import io
import json
import struct
from functools import lru_cache

import requests
from confluent_kafka import Consumer, Producer, TopicPartition
from fastavro import schemaless_reader, schemaless_writer
from prometheus_client import CollectorRegistry, Gauge, generate_latest

KAFKA_SETTINGS = {"bootstrap.servers": "kafka:9092"}
EVENT_TOPIC = "warehouse-events"
ERROR_TOPIC = "warehouse-events-dlq"
CONSUMER_GROUP = "warehouse-state-consumer"
REGISTRY_URL = "http://registry:8081"


def call_registry(method, path, body=None):
    reply = requests.request(method, REGISTRY_URL + path, json=body, timeout=5)
    reply.raise_for_status()
    return reply.json()


@lru_cache(maxsize=32)
def load_schema(path):
    try:
        record = call_registry("GET", path)
    except requests.HTTPError as error:
        if error.response.status_code == 404:
            raise ValueError(f"unknown schema: {path}") from error
        raise
    return record.get("id"), json.loads(record["schema"])


def pack_event(event, version):
    if version < 1:
        raise ValueError("version must be positive")
    schema_name = "WarehouseOperation"
    if event["event_type"] == "PRODUCT_RECEIVED":
        schema_name = "ProductReceived"
    schema_id, schema = load_schema(f"/subjects/{schema_name}/versions/{version}")
    field_names = {field["name"] for field in schema["fields"]}
    if not event.keys() <= field_names:
        raise ValueError("unknown event field")

    packet = io.BytesIO()
    packet.write(struct.pack(">BI", 0, schema_id))
    schemaless_writer(packet, schema, event)
    return packet.getvalue()


def unpack_event(packet):
    if not packet or len(packet) < 5 or packet[0] != 0:
        raise ValueError("invalid Avro header")
    schema_id = int.from_bytes(packet[1:5], "big")
    _, schema = load_schema(f"/schemas/ids/{schema_id}")
    if not isinstance(schema, dict) or schema.get("name") not in ("ProductReceived", "WarehouseOperation"):
        raise ValueError("unknown event schema")

    payload = io.BytesIO(packet[5:])
    try:
        event = schemaless_reader(payload, schema)
        if payload.read(1):
            raise ValueError("extra bytes")
    except (ValueError, EOFError, IndexError, TypeError, OverflowError) as error:
        raise ValueError("invalid Avro payload") from error

    is_receipt = event["event_type"] == "PRODUCT_RECEIVED"
    if is_receipt != (schema["name"] == "ProductReceived"):
        raise ValueError("event type does not match schema")
    if is_receipt:
        event.setdefault("supplier_id", None)
    return event


def open_producer():
    return Producer({**KAFKA_SETTINGS, "enable.idempotence": True, "message.timeout.ms": 6000})


def send_to_kafka(producer, topic, key, payload):
    delivery = []

    def on_delivery(error, message):
        delivery.append((error, message.offset()))

    producer.produce(topic, key=key, value=payload, on_delivery=on_delivery)
    while not delivery:
        producer.poll(0.1)
    error, offset = delivery[0]
    if error:
        raise RuntimeError(str(error))
    return offset


def open_lag_reader():
    return Consumer({**KAFKA_SETTINGS, "group.id": CONSUMER_GROUP, "enable.auto.commit": False})


def read_metrics(lag_reader, service_metrics=None):
    lag_metrics = CollectorRegistry()
    pending_events = Gauge("consumer_lag", "Events waiting for the group", ["partition"], registry=lag_metrics)
    topic_info = lag_reader.list_topics(EVENT_TOPIC, timeout=3).topics[EVENT_TOPIC]
    for number in topic_info.partitions:
        partition = TopicPartition(EVENT_TOPIC, number)
        first_offset, end_offset = lag_reader.get_watermark_offsets(partition, timeout=3)
        committed_offset = lag_reader.committed([partition], timeout=3)[0].offset
        if committed_offset < 0:
            committed_offset = first_offset
        pending_events.labels(str(number)).set(end_offset - committed_offset)
    output = generate_latest(lag_metrics)
    if service_metrics is not None:
        output += generate_latest(service_metrics)
    return output
