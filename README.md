# Telemetry Lakehouse

The construction pipeline shares this lakehouse with telemetry and media. PostgreSQL changes flow continuously through Debezium to Kafka. An operator advances Bronze, Silver and Iceberg Gold, then refreshes the Streamlit dashboard. For startup commands, a live demonstration and verified results, see the [construction runbook](docs/CONSTRUCTION_RUNBOOK.md).

> A secure, local-first telemetry lakehouse built with Docker, MinIO, DuckDB, SQLite, Apache Iceberg, and FastAPI.
>
> Runs entirely on localhost. No cloud services. No external databases. No internet dependency.

---

# Features

- Local S3-compatible object storage using MinIO (Chainguard distroless image)
- Bronze / Silver / Gold medallion architecture
- Synthetic telemetry generation (CPU, Memory, Disk I/O)
- Media upload & retrieval through object storage
- SHA-256 checksumming for uploaded media
- SQLite metadata catalog
- Asset lineage tracking
- DuckDB analytical query engine
- Apache Iceberg Gold layer with snapshot-based ACID guarantees
- FastAPI REST API
- Dockerized deployment

---

# Architecture

```text
                     ┌────────────────────────────────────┐
                     │            FastAPI API             │
                     │ /health /telemetry /lineage        │
                     └──────────────────┬─────────────────┘
                                        │
                     ┌──────────────────▼─────────────────┐
                     │      DuckDB Query Engine           │
                     │      SQL over MinIO Objects        │
                     └───────────────┬────────────────────┘
                                     │
        ┌────────────────────────────┼────────────────────────────┐
        │                            │                            │
┌───────▼────────┐         ┌────────▼────────┐         ┌──────────▼──────────┐
│ SQLite Catalog │         │ MinIO Object    │         │ Apache Iceberg      │
│ Metadata       │         │ Storage         │         │ Gold Table          │
│ Lineage        │         │ Bronze/Silver   │         │ Snapshot History    │
└────────────────┘         └─────────────────┘         └─────────────────────┘
```

---

# Medallion Architecture

## Bronze

Purpose:

- Raw landing zone
- Immutable uploaded data

Contains:

- Telemetry batches
- Uploaded media files

Nothing is modified after ingestion.

---

## Silver

Purpose:

- Cleaned datasets
- Aggregated telemetry
- Lineage generation

DuckDB reads Bronze telemetry directly from MinIO and transforms it into per-minute aggregates stored in the Silver layer.

---

## Gold

Purpose:

Trusted analytical layer.

Stores:

- Overall CPU statistics
- Memory statistics
- Disk I/O statistics
- System health summary

Gold summaries are also materialized as an Apache Iceberg table, providing:

- Atomic commits
- Snapshot history
- ACID guarantees

---

# Data Flow

```text
Telemetry Generator
        │
        ▼
Bronze (MinIO)
        │
        ▼
SQLite Catalog
        │
        ▼
DuckDB
        │
        ▼
Silver (MinIO)
        │
        ▼
DuckDB
        │
        ▼
Gold (MinIO)
        │
        ▼
Apache Iceberg
        │
        ▼
FastAPI
        │
        ▼
JSON API Response
```

Media follows a simpler flow:

```text
Local File
    │
    ▼
SHA-256 Checksum
    │
    ▼
Bronze (MinIO)
    │
    ▼
SQLite Catalog
    │
    ▼
CLI Retrieval
    │
    ▼
Local File
```

Each upload is checksummed (SHA-256) and cataloged in SQLite; downloads expose the recorded checksum for optional integrity verification.

---

# Technology Stack

| Technology | Purpose |
|------------|---------|
| Docker | Local deployment |
| MinIO | S3-compatible object storage |
| DuckDB | SQL analytics engine |
| SQLite | Metadata catalog |
| Apache Iceberg | Gold analytical table |
| PyArrow | Columnar processing |
| FastAPI | REST API |
| Python | Pipeline implementation |

---

# Security

- Services bound to localhost only
- No cloud storage
- No external database dependency
- Secrets stored in `.env`
- `.env` excluded from Git
- `.env.example` contains placeholders only
- SQLite databases excluded from Git
- Local storage artifacts excluded from Git
- MinIO uses a Chainguard distroless container image
- MinIO image pinned by SHA-256 digest
- Media objects identified using SHA-256 checksums

---

# Running

Create a local `.env` file using `.env.example` as a template:

```env
MINIO_ROOT_USER=your_username
MINIO_ROOT_PASSWORD=your_password
```

Start MinIO:

```powershell
docker compose -f docker/docker-compose.yml up -d
```

Initialize the metadata catalog:

```powershell
python catalog/init_catalog.py
```

Generate telemetry:

```powershell
python ingestion/telemetry/generate_telemetry.py cpu 200
python ingestion/telemetry/generate_telemetry.py memory 200
python ingestion/telemetry/generate_telemetry.py disk_io 200
```

Transform Bronze telemetry into Silver:

```powershell
python ingestion/telemetry/transform_to_silver.py cpu
python ingestion/telemetry/transform_to_silver.py memory
python ingestion/telemetry/transform_to_silver.py disk_io
```

Build the Gold summary:

```powershell
python ingestion/telemetry/transform_to_gold.py
```

Materialize the Gold layer as an Iceberg table:

```powershell
python iceberg/setup_iceberg.py
```

Start the API:

```powershell
uvicorn api.main:app --reload
```

Open:

```text
http://127.0.0.1:8000/docs
```

---

# Media Upload & Retrieval

Upload a media file:

```powershell
python ingestion/media/upload_media.py path/to/image.png
```

The file is:

1. SHA-256 checksummed
2. Uploaded to the Bronze MinIO bucket
3. Stored under a checksum-based object key
4. Registered in the SQLite metadata catalog

Retrieve by asset ID:

```powershell
python ingestion/media/download_media.py 1
```

Retrieve by original filename:

```powershell
python ingestion/media/download_media.py --filename image.png
```

Specify a custom output path:

```powershell
python ingestion/media/download_media.py --filename image.png downloaded_image.png
```

If no output path is supplied, the retrieved file is written to the current working directory using its original filename.

---

# Example API Endpoints

```text
GET /health

GET /telemetry/cpu

GET /telemetry/memory

GET /telemetry/disk_io

GET /telemetry/cpu?layer=silver

GET /lineage/{object_key}
```

The FastAPI layer provides telemetry aggregation and lineage inspection. Media ingestion and retrieval are currently handled through the CLI utilities.

---

# Metadata Catalog

The SQLite catalog tracks:

### Media Assets

- Original filename
- MinIO bucket
- Object key
- Data layer
- File type
- File size
- SHA-256 checksum
- Ingestion timestamp
- Source path

### Telemetry Batches

- Object location
- Medallion layer
- Metric type
- Record count
- Batch timestamps
- File size
- Ingestion timestamp

### Lineage

Tracks relationships between source and derived objects:

```text
Bronze → Silver → Gold
```

This allows derived assets to be traced back to the source objects used to generate them.

---

# Project Goals

- Learn modern lakehouse architecture
- Explore S3-compatible object storage
- Build metadata cataloging
- Track data lineage
- Perform analytical queries directly over object storage
- Implement Bronze / Silver / Gold transformations
- Use Apache Iceberg snapshots and ACID table semantics
- Build a secure local-first data platform
- Integrate the data platform with a REST API

---

# Future Improvements

- Scheduled ingestion
- Streaming telemetry
- Kafka integration
- Partitioned Iceberg tables
- API authentication
- Media endpoints through FastAPI
- Kubernetes deployment
