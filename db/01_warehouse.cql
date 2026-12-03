CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text, zone_id text, available bigint, reserved bigint,
    last_event bigint, PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY, total_available bigint, total_reserved bigint
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text, product_id text, available bigint, reserved bigint,
    PRIMARY KEY (zone_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.zones (
    zone_id text PRIMARY KEY, capacity bigint, used bigint
);

CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text PRIMARY KEY, status text, items frozen<list<tuple<text,text,bigint>>>, last_event bigint
);

CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text PRIMARY KEY, source_offset bigint, changes text, done boolean
);
