"""
init_catalog.py
Initializes the SQLite3 metadata catalog for the local data lakehouse.

This catalog tracks WHAT exists in MinIO and WHERE, and WHICH medallion
layer (bronze/silver/gold) it belongs to. It stores no file bytes itself
-- only pointers (object keys) and descriptive metadata. Apache Iceberg
(added later, Step 8) has its own separate table-format catalog; this
SQLite catalog is our own lightweight asset inventory, not a replacement
for it.
"""

import sqlite3
from pathlib import Path

CATALOG_PATH = Path(__file__).parent / "lakehouse_catalog.db"

# Valid medallion layers -- enforced at the application level via CHECK
# constraints below, so a typo like 'brnoze' fails loudly at insert time
# instead of silently corrupting your pipeline's lineage tracking.
VALID_LAYERS = ("bronze", "silver", "gold")


def get_connection() -> sqlite3.Connection:
    """
    Opens a SQLite connection with pragmas tuned for a single-user,
    concurrent read/write local workload.
    """
    conn = sqlite3.connect(CATALOG_PATH)

    # WAL mode: writes go to a separate -wal file instead of locking
    # the whole database, so a reader (e.g. DuckDB querying the catalog
    # later) doesn't get blocked by an ingestion script writing at the
    # same time.
    conn.execute("PRAGMA journal_mode = WAL;")

    # Foreign keys are OFF by default in SQLite for backward-compat
    # reasons -- we turn them ON explicitly since we want real
    # referential integrity enforcement.
    conn.execute("PRAGMA foreign_keys = ON;")

    return conn


def initialize_schema(conn: sqlite3.Connection) -> None:
    cursor = conn.cursor()

    # --- Media assets table -------------------------------------------------
    # One row per ingested binary/media file. minio_object_key is the
    # ONLY link between this catalog and the actual file bytes sitting
    # in MinIO -- SQLite never stores file content itself.
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS media_assets (
            asset_id            INTEGER PRIMARY KEY,
            original_filename   TEXT    NOT NULL,
            minio_bucket        TEXT    NOT NULL,
            minio_object_key    TEXT    NOT NULL UNIQUE,
            data_layer          TEXT    NOT NULL CHECK (data_layer IN ('bronze','silver','gold')),
            file_type           TEXT    NOT NULL,   -- e.g. 'image/jpeg', 'video/mp4'
            file_size_bytes     INTEGER NOT NULL,
            checksum_sha256     TEXT,
            ingested_at         TEXT    NOT NULL DEFAULT (datetime('now')),
            source_path         TEXT
        );
    """)

    # --- Telemetry batches table --------------------------------------------
    # One row per generated system-metrics telemetry file.
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS telemetry_batches (
            batch_id            INTEGER PRIMARY KEY,
            minio_bucket        TEXT    NOT NULL,
            minio_object_key    TEXT    NOT NULL UNIQUE,
            data_layer          TEXT    NOT NULL CHECK (data_layer IN ('bronze','silver','gold')),
            metric_type         TEXT    NOT NULL,   -- e.g. 'cpu', 'memory', 'disk_io'
            record_count        INTEGER NOT NULL,
            batch_start_ts      TEXT    NOT NULL,
            batch_end_ts        TEXT    NOT NULL,
            file_size_bytes     INTEGER NOT NULL,
            ingested_at         TEXT    NOT NULL DEFAULT (datetime('now'))
        );
    """)

    # --- Pipeline lineage table ----------------------------------------------
    # Tracks transformations: which bronze asset(s) produced which
    # silver/gold asset. This is what lets you later answer "where did
    # this gold-layer row actually come from?" -- a real lakehouse
    # concept, not just decoration.
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS lineage (
            lineage_id           INTEGER PRIMARY KEY,
            source_object_key    TEXT    NOT NULL,
            derived_object_key   TEXT    NOT NULL,
            transformation       TEXT    NOT NULL,  -- short description, e.g. 'aggregate_hourly_cpu'
            created_at           TEXT    NOT NULL DEFAULT (datetime('now'))
        );
    """)

    # --- Indexes -------------------------------------------------------------
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_media_layer ON media_assets (data_layer);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_media_ingested_at ON media_assets (ingested_at);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_media_file_type ON media_assets (file_type);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_telemetry_layer ON telemetry_batches (data_layer);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_telemetry_metric_type ON telemetry_batches (metric_type);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_telemetry_batch_start ON telemetry_batches (batch_start_ts);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_lineage_source ON lineage (source_object_key);")
    cursor.execute("CREATE INDEX IF NOT EXISTS idx_lineage_derived ON lineage (derived_object_key);")

    conn.commit()


def main():
    conn = get_connection()
    try:
        initialize_schema(conn)
        print(f"Catalog initialized at: {CATALOG_PATH.resolve()}")

        cursor = conn.execute("SELECT name FROM sqlite_master WHERE type = 'table';")
        tables = [row[0] for row in cursor.fetchall()]
        print(f"Tables present: {tables}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()