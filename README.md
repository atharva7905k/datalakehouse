# Telemetry Lakehouse

> A secure, local-first telemetry lakehouse built with Docker, MinIO, DuckDB, SQLite, Apache Iceberg, and FastAPI.
>
> Runs entirely on localhost. No cloud services. No external databases. No internet dependency.

---

# Features

- Local S3-compatible object storage using MinIO (Chainguard distroless image)
- Bronze / Silver / Gold medallion architecture
- Synthetic telemetry generation (CPU, Memory, Disk I/O)
- Media upload & retrieval through object storage
- SQLite metadata catalog
- Asset lineage tracking
- DuckDB analytical query engine
- Apache Iceberg Gold layer with snapshot-based ACID guarantees
- FastAPI REST API
- Dockerized deployment

---

# Architecture

```
                     ┌────────────────────────────────────┐
                     │            FastAPI API             │
                     │ /health /telemetry /lineage /media │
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

Nothing is modified.

---

## Silver

Purpose:

- Cleaned datasets
- Aggregated telemetry
- Lineage generation

DuckDB transforms Bronze into Silver using SQL.

---

## Gold

Purpose:

Trusted analytical layer.

Stores:

- Overall CPU statistics
- Memory statistics
- Disk statistics
- System health summary

Implemented as an Apache Iceberg table providing:

- Atomic commits
- Snapshot history
- ACID guarantees

---

# Data Flow

```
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
Silver
        │
        ▼
DuckDB
        │
        ▼
Gold (Iceberg)
        │
        ▼
FastAPI
        │
        ▼
JSON API Response
```

Media follows a simpler flow:

```
Upload
      │
      ▼
Bronze (MinIO)
      │
      ▼
SQLite Catalog
      │
      ▼
Download
```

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

- Localhost only
- No cloud storage
- Secrets stored in `.env`
- `.env` excluded from Git
- `.env.example` contains placeholders only
- MinIO uses Chainguard distroless image
- Docker image pinned by digest

---

# Running

```powershell
docker compose -f docker/docker-compose.yml up -d

python catalog/init_catalog.py

python ingestion/telemetry/generate_telemetry.py cpu 200

python ingestion/telemetry/transform_to_silver.py cpu

python ingestion/telemetry/transform_to_gold.py

python iceberg/setup_iceberg.py

uvicorn api.main:app --reload
```

Open:

```
http://127.0.0.1:8000/docs
```

---

# Example Endpoints

```
GET /health

GET /telemetry/cpu

GET /lineage/{object_key}

POST /media/upload

GET /media/download/{filename}
```

---

# Project Goals

- Learn modern lakehouse architecture
- Explore object storage
- Build metadata cataloging
- Track data lineage
- Use Apache Iceberg snapshots
- Build a secure local-first data platform

---

# Future Improvements

- Scheduled ingestion
- Streaming telemetry
- Kafka integration
- Partitioned Iceberg tables
- Authentication
- Kubernetes deployment