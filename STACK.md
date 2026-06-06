# Data Stack

## Stack Overview

### Infrastructure & Containerization
- **Docker / Docker Compose** — the entire stack runs containerized locally

### Storage Layer
- **MinIO** — S3-compatible object storage serving as the data lake (configured with `s3a://lakehouse/` bucket)
- **Parquet** (Snappy compression) — columnar file format for the datasets
- **MariaDB** — relational database backend for the Hive Metastore

### Table Format & Catalog
- **Apache Iceberg** — open table format (ACID transactions, time-travel, schema evolution)
- **Apache Hive Metastore** (v3.1.3) — metadata catalog exposing tables via Thrift protocol

### Processing & Query Engines
- **Apache Spark** (PySpark) — distributed data processing; used for ingestion, transformation, Bronze/Silver/Gold layers
- **Trino** (v443) — distributed SQL query engine connected to the Iceberg catalog

### Orchestration & Pipelines
- **Mage AI** — data pipeline orchestration tool
- **Python** — ingestion scripts (`workit_ingestor.py`, `rebuild_workit_data.py`) with XML parsing via `lxml`

### Data Architecture Pattern
- **Medallion Architecture** (Bronze → Silver → Gold) — raw ingestion, cleaned/typed, aggregated layers

### Exploration
- **Jupyter Notebooks** — interactive data exploration on top of Spark

---

## CV-Ready Formulation

**Skills section (keywords list):**
> Apache Spark (PySpark), Apache Iceberg, Trino, Apache Hive Metastore, MinIO (S3), Parquet, MariaDB, Mage AI, Docker, Python, Jupyter, Medallion Architecture (Bronze/Silver/Gold)

**Project description bullet points:**
> - Designed and operated a self-hosted **data lakehouse** using **Apache Iceberg** on **MinIO** (S3-compatible storage), with **Hive Metastore** as the catalog and **Trino** as the SQL query engine
> - Built **PySpark** ingestion pipelines implementing the **Medallion Architecture** (Bronze → Silver → Gold) for automated XML dataset processing and transformation
> - Orchestrated end-to-end data workflows with **Mage AI** and containerized the full stack using **Docker Compose**
> - Stored data in **Parquet** (Snappy) format and enabled interactive exploration via **Jupyter Notebooks**

**One-liner summary:**
> Built a production-grade data lakehouse (Spark + Iceberg + Trino + MinIO) with automated ingestion pipelines and a Bronze/Silver/Gold medallion architecture, fully containerized with Docker.
