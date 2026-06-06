# Data Stack — Self-Hosted Data Lakehouse

A fully containerized, local data lakehouse built on **Apache Iceberg**, **Apache Spark**, **Trino**, and **MinIO**, implementing the **Medallion Architecture** (Bronze → Silver → Gold).

---

## Architecture Overview

```
Raw XML files
      │
      ▼
┌─────────────┐    parse + ingest    ┌──────────────────────────────────┐
│  Workit      │ ─────────────────► │  MinIO (S3-compatible lake)       │
│  Ingestor    │                    │  s3a://lakehouse/warehouse/        │
│  (PySpark)   │                    │                                    │
└─────────────┘                    │  bronze_db/workit/products_raw     │
                                   │  silver_db/workit/products_clean   │
                                   └────────────────┬─────────────────-─┘
                                                    │  Apache Iceberg
                                                    │  (table format)
                                        ┌───────────▼───────────┐
                                        │  Hive Metastore        │
                                        │  (MariaDB backend)     │
                                        └───────────┬────────────┘
                                                    │  Thrift / HMS catalog
                                         ┌──────────▼──────────┐
                                         │  Trino (SQL engine)  │
                                         │  Spark (PySpark)     │
                                         │  Jupyter Notebooks   │
                                         └─────────────────────┘
```

### Stack Components

| Component | Role | Version |
|---|---|---|
| **MinIO** | S3-compatible object storage (data lake) | `2023-08-23` |
| **Apache Iceberg** | Open table format (ACID, time-travel, schema evolution) | via Spark |
| **Apache Hive Metastore** | Metadata catalog (Thrift protocol) | 3.1.3 |
| **MariaDB** | Relational backend for Hive Metastore | latest |
| **Apache Spark** (PySpark) | Distributed processing & ingestion | tabulario/spark-iceberg |
| **Trino** | Distributed SQL query engine | 443 |
| **Mage AI** | Pipeline orchestration | latest |
| **Jupyter Notebooks** | Interactive data exploration | bundled with Spark |

---

## Data Architecture — Medallion Layers

```
Bronze  →  raw data as-is (strings, original values, append-only)
Silver  →  cleaned, typed, normalised (dates, doubles, availability flags)
Gold    →  aggregated / business-ready views (notebooks / Trino queries)
```

The Workit ingestion pipeline writes:
- **`hms.bronze_db_workit.products_raw`** — raw rows parsed from XML
- **`hms.silver_db_workit.products_clean`** — typed & deduplicated rows (`cpid`, `site`, `path`)

---

## Project Structure

```
data-stack/
├── docker-compose.yml          # Full stack definition
├── .env                        # Local secrets (never commit to VCS)
├── STACK.md                    # Tech stack summary & CV notes
│
├── docker/
│   ├── spark-iceberg/          # Custom Spark image (adds lxml)
│   ├── hive-metastore/         # Custom Hive Metastore image (JRE 8 + JDBC drivers)
│   └── trinodb/conf/           # Trino coordinator configuration
│
├── scripts/
│   ├── workit_ingestor.py      # Core ingestion logic (XML → Bronze → Silver)
│   ├── workit_ingestor_watch.py# Polling daemon (runs ingestor on an interval)
│   └── rebuild_workit_data.py  # One-shot rebuild of the last 30 days
│
├── notebooks/                  # Jupyter notebooks (mounted into Spark container)
│   ├── bronze_silver_gold.ipynb
│   ├── gen_parquet.ipynb
│   └── create_workit_data.ipynb
│
└── datasets/                   # Sample & reference datasets
    ├── uber_data.csv
    ├── olympics/
    └── suba/
```

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) with Compose v2
- A `.env` file at the project root (see below)

---

## Configuration

Copy and fill the `.env` file before starting the stack:

```ini
# MinIO credentials
MINIO_USER=admin
MINIO_USER_PASSWORD=changeme

# MariaDB (Hive Metastore backend)
MYSQL_USER=admin
MYSQL_PASSWORD=changeme
MYSQL_ROOT_PASSWORD=changeme

# S3 access keys — must match MinIO credentials
AWS_ACCESS_KEY_ID=<minio-access-key>
AWS_SECRET_ACCESS_KEY=<minio-secret-key>
AWS_REGION=us-east-1

# Absolute path on the host that contains the Workit XML dataset files
WORKIT_DATASET=/path/to/your/datasets

# Optional: polling interval for the continuous ingestor (default 300 s)
WORKIT_INGESTOR_POLL_INTERVAL_SECONDS=300
```

> **Never commit `.env` to version control.**

---

## Getting Started

### 1. Build custom images

```bash
docker compose build
```

### 2. Start the full stack

```bash
docker compose up -d
```

Services start in dependency order. `hive-metastore` waits for MariaDB to be healthy before starting.

### 3. Bootstrap Workit data (one-shot, last 30 days)

```bash
docker compose run --rm workit-bootstrap
```

### 4. Start the continuous Workit ingestor

```bash
docker compose up -d workit-ingestor
```

The ingestor polls `WORKIT_DATASET` every `WORKIT_INGESTOR_POLL_INTERVAL_SECONDS` seconds and processes new or updated `SELECTIS-BGB-DDMMYYYY_v3.xml` files.

---

## Service URLs

| Service | URL | Notes |
|---|---|---|
| Trino Web UI | http://localhost:8080 | SQL query engine |
| Jupyter Notebooks | http://localhost:8000 | PySpark environment |
| MinIO Console | http://localhost:9101 | Object storage browser |
| MinIO API | http://localhost:9000 | S3-compatible endpoint |
| Mage AI | http://localhost:6789 | Pipeline orchestration |

---

## Workit Ingestion — How It Works

The ingestor looks for files matching the pattern `SELECTIS-BGB-DDMMYYYY_v3.xml` in `WORKIT_DATASET`.

1. **Parse** — reads XML with `lxml`, extracting `CATALOGPRODUCT` and nested `PRODUCT` elements
2. **Bronze write** — appends raw string rows to the Iceberg Bronze table
3. **Silver transform** — applies type casting, trimming, normalisation, and deduplication, then overwrites the Silver table
4. **State tracking** — persists filename + mtime to a JSON state file to avoid reprocessing unchanged files

To rebuild from scratch:

```bash
docker compose run --rm workit-bootstrap
```

---

## Querying with Trino

Connect to Trino at `localhost:8080` (no auth by default) and query Iceberg tables:

```sql
-- List available catalogs
SHOW CATALOGS;

-- Query the Silver layer
SELECT brand, site, COUNT(*) AS listings, AVG(price) AS avg_price
FROM hms.silver_db_workit.products_clean
WHERE availability = 'AVAILABLE'
GROUP BY 1, 2
ORDER BY listings DESC;
```

---

## Notebooks

Jupyter is available at http://localhost:8000. Notebooks in `./notebooks/` are mounted directly into the Spark container — changes are persisted on the host.

Launch a PySpark session inside a notebook:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("exploration").getOrCreate()
df = spark.table("hms.silver_db_workit.products_clean")
df.show()
```

---

## Volumes

| Volume | Purpose |
|---|---|
| `minio-data` | Persisted object storage (lake files) |
| `mariadb-data` | Hive Metastore database |
| `spark-warehouse-data` | Iceberg warehouse metadata |
| `workit-ingestor-state` | Ingestor state file (tracks last processed file) |

---

## Stopping the Stack

```bash
docker compose down          # stop containers, keep volumes
docker compose down -v       # stop containers AND delete all volumes (destructive)
```
