import json
from functools import lru_cache

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import Cluster, NoHostAvailable
from cassandra.query import BatchStatement, BatchType

from stock import OldEvent, StockUpdate, read_id


class Database:
    def __init__(self, error_counter):
        self.error_counter = error_counter
        nodes = ["cassandra-1", "cassandra-2", "cassandra-3"]
        cluster = Cluster(nodes, protocol_version=4)
        try:
            self.connection = cluster.connect("warehouse")
        except Exception:
            cluster.shutdown()
            raise
        self.connection.default_consistency_level = ConsistencyLevel.QUORUM

    @lru_cache(maxsize=64)
    def statement(self, cql):
        return self.connection.prepare(cql)

    def read_row(self, table_name, **filters):
        condition = " AND ".join(f"{column}=?" for column in filters)
        select = self.statement(f"SELECT * FROM {table_name} WHERE {condition}")
        return self.connection.execute(select, tuple(filters.values())).one()

    def save(self, statement, values=None):
        try:
            self.connection.execute(statement, values)
        except (DriverException, NoHostAvailable):
            self.error_counter.inc()
            raise

    def plan_event(self, event, offset):
        update = StockUpdate(self, event["timestamp"])
        try:
            if event["event_type"] in ("ORDER_CREATED", "ORDER_COMPLETED"):
                update.update_order(event)
            else:
                update.update_product(event)
            rows = update.stock_rows()
        except OldEvent:
            rows = []
        insert = self.statement(
            "INSERT INTO processed_events (event_id, source_offset, changes, done) "
            "VALUES (?, ?, ?, false) IF NOT EXISTS")
        self.save(insert, (event["event_id"], offset, json.dumps(rows)))

    def save_event(self, event, offset):
        event_id = read_id(event, "event_id")
        saved_event = self.read_row("processed_events", event_id=event_id)
        if saved_event is None:
            self.plan_event(event, offset)
            saved_event = self.read_row("processed_events", event_id=event_id)
        if saved_event.done and saved_event.source_offset != offset:
            return "duplicate"

        rows = json.loads(saved_event.changes)
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        for table_name, row in rows:
            columns = ", ".join(row)
            placeholders = ", ".join("?" for column in row)
            insert = self.statement(f"INSERT INTO {table_name} ({columns}) VALUES ({placeholders}) USING TIMESTAMP ?")
            batch.add(insert, (*row.values(), saved_event.source_offset + 1))
        mark_done = self.statement("UPDATE processed_events SET done=true WHERE event_id=?")
        batch.add(mark_done, (event_id,))
        self.save(batch)
        return "applied" if rows else "stale"
