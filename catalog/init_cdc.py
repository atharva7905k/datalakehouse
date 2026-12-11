"""Add construction CDC tables to the application catalog."""


def initialize(conn):
    with conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS cdc_sources (
            topic TEXT PRIMARY KEY, cluster_id TEXT NOT NULL, topic_id TEXT NOT NULL UNIQUE,
            observed_end INTEGER NOT NULL CHECK(observed_end >= 0)
        )""")
        conn.execute("""CREATE TABLE IF NOT EXISTS cdc_events (
            topic TEXT NOT NULL REFERENCES cdc_sources(topic),
            partition_id INTEGER NOT NULL CHECK(partition_id = 0),
            kafka_offset INTEGER NOT NULL CHECK(kafka_offset >= 0),
            bucket TEXT NOT NULL, object_key TEXT NOT NULL UNIQUE,
            sha256 TEXT NOT NULL, size_bytes INTEGER NOT NULL,
            PRIMARY KEY(topic, partition_id, kafka_offset)
        )""")
