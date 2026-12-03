# ontario-grid-data-platform
# VOLTA: Ontario Grid Data Platform

An end-to-end data platform for Ontario's electricity grid. It ingests public IESO demand and price data and builds a **Delta Lake lakehouse on AWS S3** (bronze → silver → gold), orchestrated by **Airflow**, transformed with **PySpark**, queried with **Athena**, provisioned with **Terraform** and shipped through **GitHub Actions CI/CD**. A **Kafka + Spark Structured Streaming** path adds near-real-time ingestion with exactly-once writes.

![CI](https://github.com/kandula-uday/ontario-grid-data-platform/actions/workflows/ci.yml/badge.svg)

---

## Why this project

IESO (Ontario's grid operator) publishes hourly demand and day-ahead prices as CSV and XML reports that get revised after publication. Turning that into trustworthy analytics needs the same problems solved as any production pipeline:

- **Revisions and reruns**: the same hour can arrive more than once and change, so every write must be idempotent.
- **Schema drift**: report formats change, so tables must evolve safely.
- **Bad data must never reach consumers**: gold is only published after passing a quality gate.
- **Batch and streaming**: a daily lakehouse plus an event stream with deduplication and late-data handling.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[IESO Demand CSV]
        B[IESO Day-Ahead Price XML]
    end

    subgraph Batch["Daily batch (Airflow, 19:00 UTC)"]
        I[ingest_bronze<br/>Python, idempotent]
        SD[silver_demand<br/>PySpark MERGE]
        SP[silver_price<br/>PySpark XML parse]
        GS[gold_stage<br/>replaceWhere window]
        Q[quality_check<br/>gate]
        P[publish_gold<br/>atomic]
    end

    subgraph Streaming
        PR[producer.py<br/>idempotent, key = event_id]
        K[(Kafka<br/>ieso.demand.v1<br/>3 partitions)]
        SS[Spark Structured Streaming<br/>watermark + dedup]
    end

    subgraph Lake["AWS S3 lakehouse (Delta Lake)"]
        BR[(bronze<br/>raw files)]
        SI[(silver<br/>clean Delta)]
        GO[(gold<br/>hourly + daily)]
    end

    ATH[Athena + Glue Catalog]
    SNS[SNS alerts]

    A --> I
    B --> I
    I --> BR
    BR --> SD --> SI
    BR --> SP --> SI
    SI --> GS --> Q --> P --> GO
    GO --> ATH
    A --> PR --> K --> SS --> SI
    Q -. on failure .-> SNS
    SS -. on failure .-> SNS
```

| Layer | What it holds | How it's written |
|---|---|---|
| **Bronze** | Raw IESO files, partitioned by dataset and run time | Idempotent download: the same run writes the same path |
| **Silver** | Typed, deduplicated hourly demand and prices (Delta) | `MERGE` on the natural key `(delivery_date, delivery_hour)` with a `row_hash` to skip unchanged rows |
| **Gold** | `hourly_demand_price` (demand × zonal price = energy cost), `daily_summary` (peak, avg and demand-weighted price) | Write-Audit-Publish: staging → quality gate → atomic publish |
| **Stream** | `stream/demand_events` (Delta) | `foreachBatch` with Delta `txnAppId` / `txnVersion` for exactly-once |

---

## Tech stack

| Area | Tools |
|---|---|
| Processing | PySpark 3.5, Delta Lake, Spark Structured Streaming |
| Orchestration | Apache Airflow (Docker), retries, failure callbacks |
| Streaming | Apache Kafka 3.9 (KRaft), confluent-kafka producer |
| Cloud | AWS S3, Athena, Glue Data Catalog, IAM, SNS, IAM Identity Center |
| Infrastructure as code | Terraform (S3 remote state with native locking) |
| CI/CD | GitHub Actions: ruff, pytest with local Spark, Docker build, image pushed to GHCR |
| Local development | Docker Compose (Airflow, Postgres, Spark, Kafka, optional MinIO) |

---

## Key engineering features

### Idempotency everywhere
- **Bronze**: deterministic paths per run, so reruns overwrite instead of duplicating.
- **Silver**: `MERGE` on the natural key plus a `row_hash`, so a rerun with no source changes updates **0 rows**.
- **Gold**: `replaceWhere` over the run's date window (yesterday → tomorrow, to catch revisions and day-ahead prices).
- **Airflow backfills** are safe because every task is idempotent (backfilled Nov 28 → Dec 1 with `--reprocess-behavior completed`).

### Write-Audit-Publish for gold
Gold is written to a **staging** location, checked by `quality_check.py`, and only then published atomically to production. Consumers never see unaudited data.

Quality checks cover five dimensions:

| Dimension | Check |
|---|---|
| Freshness | Demand lag ≤ 30 h from the run's logical time (backfill-safe); prices cover the run date |
| Uniqueness | No duplicate `(delivery_date, delivery_hour)` keys |
| Completeness | Every closed day has 24 hours |
| Validity | Demand within 8k–30k MW; price within −500..3000 $/MWh |
| Reconciliation | Gold daily totals equal the sum of gold hourly |

### Schema evolution
- Delta **column mapping** for renames without rewriting data (`migrations/001_rename_interval_start.py`).
- Additive columns with `autoMerge`, plus a backfilled `row_hash` (`migrations/002_add_row_hash.py`).
- Migrations are versioned and safe to rerun.

### Streaming with exactly-once results
- The producer builds a deterministic `event_id` (`demand-{date}-{hour}`) and uses it as the Kafka key. `enable.idempotence=true`, `acks=all`.
- Spark reads micro-batches (30 s trigger, `maxOffsetsPerTrigger` cap), applies a **2-hour watermark** on event time and **`dropDuplicatesWithinWatermark(["event_id"])`**.
- Each batch is written via `foreachBatch` with Delta `txnAppId` + `txnVersion = batch_id`, so a replayed batch after a crash is skipped.
- The checkpoint (offsets write-ahead log, commit log, state store) lives on S3.
- **Verified:** 25 messages including one deliberate duplicate produced 24 rows, and replays produced 0.

### Observability and operations
- **Structured JSON logs** with correlation fields (`dag_id`, `task_id`, `run_id`, `try_number`) and timed stages.
- **Run ledger**: every job appends a record (status, rows, duration, Delta operation metrics) to an `_ops/pipeline_runs` Delta table.
- **Alerts**: Airflow `on_failure_callback` publishes to an **SNS** topic (email).
- **Maintenance DAG** (weekly): `OPTIMIZE` for small files and `VACUUM` (168 h retention, dry run first).
- **PII handling**: masking and hashing helpers applied before data lands in shared layers.

### Infrastructure as code (Terraform)
- S3 buckets for bronze, silver, gold, Athena results and artifacts, with encryption, versioning, public access blocked, and lifecycle rules for old versions.
- Least-privilege IAM policy for the pipeline (read/write only on lake buckets, publish only to the alert topic).
- Glue database, Athena workgroup with a **1 GB per-query scan limit**, SNS topic and subscription.
- Remote state in S3 with native lock files.

### CI/CD
- **CI** (every push / PR): `ruff` lint + `pytest` unit tests that run real Spark transforms on a local SparkSession (Python 3.11, Java 17).
- **CD** (main): build the Airflow image, run the tests **inside the image**, verify every DAG imports, push to **GHCR** tagged with the commit SHA.
- Branch protection: merge only when CI is green.

---

## Repository layout

```
.
├── .github/workflows/     ci.yml (lint + tests), cd.yml (build, verify, push image)
├── Airflow/Dockerfile     Airflow image with Spark, Delta, Kafka connector jars
├── Ingest/                ieso_ingest.py: idempotent bronze ingestion
├── dags/                  ieso_pipeline.py (daily lakehouse), ieso_maintenance.py, common.py (alerts)
├── spark_jobs/
│   ├── lib/               config.py, transforms.py, obs.py (logging + run ledger)
│   ├── silver_demand.py   silver_price.py
│   ├── gold_demand_price.py   quality_check.py   publish_gold.py
│   ├── maintenance.py     OPTIMIZE + VACUUM
│   ├── stream_demand.py   Kafka → Delta streaming job
│   └── migrations/        versioned Delta schema migrations
├── streaming/producer.py  Kafka producer replaying IESO demand as events
├── infra/                 Terraform: S3, IAM, Athena/Glue, SNS
├── sql/athena/            Athena DDL for gold tables and views
├── tests/                 pytest unit tests (transforms, logging)
└── docker-compose.yaml    local stack
```

---

## Running it

### Prerequisites
Docker Desktop, Python 3.11, Terraform ≥ 1.10, an AWS account with the AWS CLI configured (SSO profile recommended).

### 1. Provision AWS
```bash
cd infra
echo 'alert_email = "you@example.com"' > terraform.tfvars   # git-ignored
terraform init
terraform apply
```

### 2. Configure the environment
Create `.env` in the repo root (it's git-ignored, never commit it):
```bash
S3_ENDPOINT=https://s3.ca-central-1.amazonaws.com
BRONZE_BUCKET=<your-bronze-bucket>
SILVER_BUCKET=<your-silver-bucket>
GOLD_BUCKET=<your-gold-bucket>
S3_ACCESS_KEY=<pipeline user key>
S3_SECRET_KEY=<pipeline user secret>
ALERT_TOPIC_ARN=<sns topic arn>
```
Leave `S3_ENDPOINT` pointing at MinIO (with the MinIO credentials) to run fully locally with no AWS account.

### 3. Start the stack and run the pipeline
```bash
docker compose up -d --build
# Airflow UI: http://localhost:8080 → trigger the "ieso_lakehouse" DAG
```

### 4. Query with Athena
Run `sql/athena/001_gold_tables.sql` in the `volta` workgroup, then for example:
```sql
SELECT delivery_date, peak_demand_mw, peak_hour, avg_price, demand_weighted_price
FROM volta_gold.daily_summary
WHERE is_complete
ORDER BY delivery_date DESC
LIMIT 7;
```

### 5. Streaming demo
```bash
docker compose up -d kafka
docker exec volta-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
  --create --topic ieso.demand.v1 --partitions 3 --replication-factor 1
docker exec -it volta-airflow spark-submit /opt/airflow/jobs/stream_demand.py   # terminal 1
python streaming/producer.py --hours 24 --rate 5                                 # terminal 2
```

### Tests
```bash
pip install -r requirements-dev.txt
ruff check .
pytest -q
```

---

## Design decisions

| Decision | Why |
|---|---|
| Delta Lake over plain Parquet | ACID MERGE, time travel, schema enforcement and evolution, concurrent readers |
| Natural key + `row_hash` MERGE | IESO revises data; reruns must be no-ops when nothing changed |
| Write-Audit-Publish | Bad data is caught in staging, never in production tables |
| Freshness measured from logical time | Backfills of old dates don't raise false alarms |
| Watermark 2 h + dedup on `event_id` | Bounded state while tolerating realistic lateness; the daily batch catches anything later |
| Delta `txnVersion` in `foreachBatch` | Exactly-once sink without a MERGE on every micro-batch |
| Athena scan limit (1 GB) and $10 budget alarm | Cost guardrails from day one |
| Terraform remote state with locking | Reproducible infra, safe for more than one operator |

---

## What I'd add next
- OIDC from GitHub Actions to AWS (no long-lived keys) and deploy on merge.
- Schema Registry (Avro) for the Kafka topic and a dead-letter table for malformed events.
- Streaming monitoring dashboard (lag, freshness, state size) from `StreamingQueryListener` events.
- Managed runtime: EMR Serverless or Glue for Spark, Amazon MSK for Kafka.

---

## Author
**Uday Kandula**: Data Engineer · [LinkedIn](https://www.linkedin.com/in/uday-data-engineer/) · [GitHub](https://github.com/kandula-uday)
