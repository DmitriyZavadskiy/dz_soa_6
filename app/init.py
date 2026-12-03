import time
from pathlib import Path

import requests
from cassandra.cluster import Cluster
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from bus import ERROR_TOPIC, EVENT_TOPIC, KAFKA_SETTINGS, call_registry

CASSANDRA_NODES = ["cassandra-1", "cassandra-2", "cassandra-3"]


def create_tables():
    with Cluster(CASSANDRA_NODES, protocol_version=4) as cluster:
        connection = cluster.connect()
        for file in sorted(Path("db").glob("*.cql")):
            for statement in file.read_text().split(";"):
                if statement.strip():
                    connection.execute(statement)
            print(file.name)


def create_topics():
    kafka = AdminClient(KAFKA_SETTINGS)
    for name in (EVENT_TOPIC, ERROR_TOPIC):
        topic = NewTopic(name, num_partitions=1, replication_factor=1)
        result = kafka.create_topics([topic])
        try:
            result[name].result()
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise


def version_number(file):
    return int(file.stem.split(".v")[1])


def register_schemas():
    for file in sorted(Path("schemas").glob("*.avsc"), key=version_number):
        name = file.name.split(".")[0]
        version = version_number(file)
        schema = {"schema": file.read_text(), "schemaType": "AVRO"}
        call_registry("PUT", f"/config/{name}", {"compatibility": "BACKWARD"})
        if version > 1:
            previous_version = f"/compatibility/subjects/{name}/versions/{version - 1}"
            if not call_registry("POST", previous_version, schema)["is_compatible"]:
                raise ValueError(f"incompatible schema {file.name}")
        call_registry("POST", f"/subjects/{name}/versions", schema)
        record = call_registry("POST", f"/subjects/{name}", schema)
        if record["version"] != version:
            raise ValueError(f"unexpected version for {file.name}")
        print(file.name)


def wait_for_registry():
    for attempt in range(1, 61):
        try:
            call_registry("GET", "/subjects")
            return
        except requests.RequestException:
            if attempt == 60:
                raise
            time.sleep(2)


wait_for_registry()
create_topics()
create_tables()
register_schemas()
