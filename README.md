# Open Brewery DB — Medallion Pipeline (Airflow + Spark + MinIO) + Kubernetes (k3d)

This repository implements a full data pipeline consuming the **Open Brewery DB API**, persisting into a local Data Lake (MinIO) following the Medallion architecture (**Bronze / Silver / Gold**), orchestrated by **Airflow** (test prerequisite), with Spark transformations and an optional Kubernetes mode (k3d).

---

## Table of Contents

- [1) Objective](#1-objective)
- [2) Stack / Technologies](#2-stack--technologies)
- [3) Architecture](#3-architecture)
- [4) Data Lake Layout](#4-data-lake-layout)
- [5) How to Run (main mode: Docker Compose + Airflow)](#5-how-to-run-main-mode-docker-compose--airflow)
- [6) Airflow: DAG, execution and validation](#6-airflow-dag-execution-and-validation)
- [7) Tests](#7-tests)
- [8) Data Quality / Monitoring](#8-data-quality--monitoring)
- [9) Kubernetes (alternative mode / extra points)](#9-kubernetes-alternative-mode--extra-points)
- [10) Monitoring/Alerting in production](#10-monitoringalerting-in-production)
- [11) Trade-offs and design choices](#11-trade-offs-and-design-choices)
- [12) Troubleshooting](#12-troubleshooting)

---

## 1) Objective

- Consume data from the Open Brewery DB API
- Persist raw data into the **Bronze** layer
- Transform into **Parquet** and partition by location in the **Silver** layer
- Create an aggregated **Gold** layer: brewery count by **type** and **location**
- Orchestrate and observe the pipeline with **Airflow** (manual trigger), including retries and logs
- Implement automated **tests** (pytest) and **data quality checks** (DQ)
- Demonstrate **Docker + Kubernetes** modularization (Kubernetes as an alternative mode)

---

## 2) Stack / Technologies

- **MinIO** (S3-compatible): local Data Lake storage
- **Apache Spark** (PySpark): transformations and DQ checks
- **Apache Airflow**: orchestration, retries, logs
- **Postgres**: Airflow metadata DB (not used to store pipeline data)
- **Python 3.12**: extractor and unit tests
- **Docker Compose**: main execution mode (easy for reviewers)
- **Kubernetes (k3d + kubectl)**: optional alternative mode for extra points

---

## 3) Architecture

### Components (main mode)
- MinIO: stores bronze/silver/gold
- Airflow: orchestrates tasks (DockerOperator) that run containers
- Spark: runs jobs via `spark-submit`
- Postgres: stores Airflow metadata

### Logical flow
Open Brewery DB API  
→ **Extract (Python)**  
→ **Bronze (raw JSON in MinIO)**  
→ **Spark Bronze→Silver (Parquet partitioned by location)**  
→ **DQ Silver (Spark checks)**  
→ **Spark Silver→Gold (aggregation)**  
→ **DQ Gold (Spark checks)**

---

## 4) Data Lake Layout

MinIO bucket: `datalake`

### Bronze (raw)
Files are written per execution and pagination:

- `bronze/openbrewery/run_id=<uuid>/ingestion_date=YYYY-MM-DD/page=00001.json`

Each file contains an envelope with metadata and the `records` list returned by the API.

### Silver (curated / parquet)
Parquet partitioned by location:

- `silver/openbrewery/breweries/country=<...>/state=<...>/city=<...>/*.parquet`

Main transformations:
- `explode(records)` into rows
- `dropDuplicates` by `brewery_id`
- defensive normalization (trim/upper/lower/coalesce)
- filter out null `brewery_id`
- cast longitude/latitude to double

### Gold (aggregated / parquet)
Aggregation output:

- `gold/openbrewery/breweries_by_type_location/*.parquet`

Computation:
- `groupBy(country, state, city, brewery_type)` + `countDistinct(brewery_id)` → `brewery_count`

---

## 5) How to Run (main mode: Docker Compose + Airflow)

### Requirements
- Docker Desktop (Windows/Mac/Linux)

### Start environment (single command)
From the project root:

```powershell
docker compose up -d --build
```

It will build and start the infrastructure services (MinIO, Postgres, Airflow, etc.) and load the DAG definition into Airflow.

It will not execute the ETL automatically, because the DAG is configured with schedule=None (manual runs only).
To execute the full pipeline end-to-end, follow the steps described in the next section: Section 6 — Airflow: DAG, execution and validation.

Note: An alternative execution mode is also available using Kubernetes (k3d). See Section 9 — Kubernetes (alternative mode).

## 6) Airflow: DAG, execution and validation

### Access
**Airflow UI**
- URL: `http://localhost:8080`
- user: `admin`
- pass: `admin`

**MinIO Console**
- URL: `http://localhost:9001`
- user: `minioadmin`
- pass: `minioadmin`

### DAG
- DAG ID: `brewery_medallion_manual`
- Schedule: `None` (manual)
- Tasks (full pipeline):
  1. `extract_to_bronze`
  2. `bronze_to_silver`
  3. `check_silver`
  4. `silver_to_gold`
  5. `check_gold`

### Run the pipeline (manual trigger)
1. Open Airflow UI
2. Find `brewery_medallion_manual`
3. **Unpause** (toggle)
4. Click **Trigger DAG (▶)**

### Validate output in MinIO
In MinIO console, open bucket `datalake` and validate:

- Bronze:
  - `bronze/openbrewery/run_id=.../ingestion_date=.../page=....json`
- Silver:
  - `silver/openbrewery/breweries/country=.../state=.../city=.../*.parquet`
- Gold:
  - `gold/openbrewery/breweries_by_type_location/*.parquet`


## 7) Tests

Unit tests cover:
- Bronze key/path generation (`build_bronze_key`)
- API pagination behavior
- Retry behavior for transient failures (e.g., HTTP 429)

### Run tests (inside container)
```powershell
docker compose run --rm py sh -lc "pip install -r requirements.txt && PYTHONPATH=/app pytest -q"
```

## 8) Data Quality / Monitoring

Data Quality (DQ) checks are implemented as Spark jobs and executed as tasks inside the Airflow DAG.  
If a check fails, the task fails, Airflow retries (based on DAG settings), and logs are available in the UI.

### Silver checks (`jobs/quality/check_silver.py`)
- `count(*) > 0`
- `brewery_id` is not null

### Gold checks (`jobs/quality/check_gold.py`)
- `count(*) > 0`
- `brewery_count >= 1` and not null

### Where checks run in the DAG
Pipeline order:

1. `extract_to_bronze`
2. `bronze_to_silver`
3. `check_silver`
4. `silver_to_gold`
5. `check_gold`


## 9) Kubernetes (alternative mode)

This mode is **optional** and demonstrates Kubernetes modularization without requiring cloud services.

### What it does
- Creates/uses a local cluster via **k3d**
- Deploys MinIO inside Kubernetes (PVC + Deployment + Service)
- Initializes the `datalake` bucket
- Imports local images into the cluster:
  - `brewery-extractor`
  - `brewery-sparkjob`
- Executes the pipeline as **Kubernetes Jobs**:
  - extract → bronze_to_silver → check_silver → silver_to_gold → check_gold

### Run in a single command
```powershell
.\scripts\k8s-up.ps1
```


## 10) Monitoring/Alerting in production

Beyond the implemented baseline (Airflow + DQ tasks), a production-grade setup would typically include:

- **Airflow alerting** (Slack/email callbacks) on failures and SLA misses  
- **Metrics and dashboards** (Prometheus/Grafana) for:
  - DAG/task duration
  - error rates
  - ingestion throughput
- **Centralized logging** (Loki/ELK)
- **Expanded data quality** (Great Expectations/Deequ) with persisted results and history
- **Schema/versioning and lineage/catalog** (in cloud environments)


## 11) Trade-offs and design choices

- **MinIO** was chosen to emulate S3 locally and keep the project runnable without cloud dependencies.
- **Parquet** was used for Silver/Gold due to columnar efficiency (columnar storage) and easy downstream analytics.
- **Airflow** fulfills the orchestration requirement and provides retries/logs/observability with minimal friction.
- **Kubernetes** is provided as an alternative “advanced mode” to demonstrate pod/job-based execution while keeping the main path simple for reviewers.


## 12) Troubleshooting

### Ports in use
- Airflow: `8080`
- MinIO: `9000` (S3 API), `9001` (console)

If binding fails, change ports in `docker-compose.yml` (e.g., `8081:8080`) and restart.
