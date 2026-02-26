# AWS End-to-End Data Lakehouse

Bronze → Silver → Gold medallion architecture on AWS using **Apache Iceberg**, **PySpark (AWS Glue)**, and **Terraform**.

## Architecture

```
┌──────────────────────────────────────────────────────────────────┐
│                        AWS Glue 4.0 (Spark)                      │
│                                                                  │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐        │
│  │    Bronze     │───▶│    Silver     │───▶│     Gold     │        │
│  │  Ingestion    │    │   Staging     │    │   Summary    │        │
│  └──────┬───────┘    └──────┬───────┘    └──────┬───────┘        │
│         │                   │                   │                │
└─────────┼───────────────────┼───────────────────┼────────────────┘
          ▼                   ▼                   ▼
   ┌─────────────┐    ┌─────────────┐    ┌─────────────┐
   │  S3 Bronze   │    │  S3 Silver   │    │   S3 Gold   │
   │  (Iceberg)   │    │  (Iceberg)   │    │  (Iceberg)  │
   └─────────────┘    └─────────────┘    └─────────────┘
          │                   │                   │
          └───────────┬───────┘───────────────────┘
                      ▼
              Glue Data Catalog
              (Iceberg Catalog)
```

## Tech Stack

| Component        | Technology                          |
| ---------------- | ----------------------------------- |
| Compute          | AWS Glue 4.0 (PySpark)              |
| Table Format     | Apache Iceberg v2                   |
| File Format      | Parquet                             |
| Catalog          | AWS Glue Data Catalog (GlueCatalog) |
| Storage          | Amazon S3                           |
| IaC              | Terraform (~> 5.0 AWS provider)     |
| Region           | eu-central-1                        |

## Project Structure

```
.
├── src/
│   ├── bronze_ingestion.py      # Bronze layer — fake data generation + CDC
│   ├── silver_aggregation.py    # Silver layer — dedup staging (MERGE)
│   └── gold_daily_summary.py   # Gold layer — daily aggregation (MERGE)
├── terraform/
│   ├── main.tf                  # S3, Glue DB, Glue Jobs, IAM
│   ├── variables.tf             # Configurable parameters
│   └── providers.tf             # AWS provider config
├── pyproject.toml
└── README.md
```

## Medallion Layers

### Bronze — Raw Ingestion

**Table:** `demo_project_bronze_dev.raw_api_data`
**Partition:** `days(ingested_at)`

Append-only layer that simulates an event stream. Every record includes a `_cdc_operation` field (`INSERT`, `UPDATE`, or `DELETE`) to support change data capture downstream.

| Mode | Behavior |
| --- | --- |
| `seed` | Drops & recreates table. Generates ~10,000 INSERT records across 90 days (200 users, 15 products, 8 categories). Deterministic (`seed=42`). |
| `incremental` | Appends new data to existing table: 20–50 late-arriving INSERTs (30–75 days old), 10–30 UPDATEs (corrections to existing event_ids), 80–150 new today's INSERTs. |

**Schema (16 columns):**

```
event_id, event_type, user_id, user_name, product_id, product_name,
category, quantity, unit_price, total_amount, currency, status,
source_system, _cdc_operation, event_timestamp, ingested_at
```

### Silver — Deduplicated Staging

**Table:** `demo_project_silver_dev.staged_events`
**Partition:** `days(event_timestamp), days(silver_updated_at)`
**Sort Order:** `event_id, event_type`

Each `event_id` has exactly **one row** — the most recent version. CDC operations are resolved here:

- `INSERT` / `UPDATE` → upsert into silver
- `DELETE` → row removed from silver

**Incremental strategy:**

1. Read `MAX(silver_updated_at)` as high watermark
2. Fetch only bronze records where `ingested_at > watermark`
3. Deduplicate delta by `event_id` (keep latest `ingested_at`)
4. `MERGE INTO` silver: insert new, update existing, delete removed
5. First run (empty table) → full backfill from all bronze data

### Gold — Daily Summary

**Table:** `demo_project_gold_dev.daily_summary`

Aggregated business metrics per day. Only **affected days** are recomputed — not the entire table.

| Column | Description |
| --- | --- |
| `event_date` | Calendar date |
| `ct_event` | Number of events that day |
| `sum_quantity` | Total quantity |
| `sum_total_amount` | Total revenue |
| `gold_updated_at` | Last computation timestamp |

**Incremental strategy:**

1. Read `MAX(gold_updated_at)` as high watermark
2. Find distinct `event_date`s from silver where `silver_updated_at > watermark`
3. Re-aggregate only those dates from silver
4. `MERGE INTO` gold (upsert by `event_date`)
5. First run → full backfill

## Infrastructure (Terraform)

All resources are created via Terraform:

| Resource | Name Pattern |
| --- | --- |
| S3 Buckets (×3) | `demo-project-{bronze,silver,gold}-dev` |
| Glue Databases (×3) | `demo_project_{bronze,silver,gold}_dev` |
| Glue Jobs (×3) | `demo-project-{bronze-ingestion,silver-aggregation,gold-daily-summary}` |
| IAM Role | `demo-project-glue-role` |

**Terraform variables:**

| Variable | Default | Description |
| --- | --- | --- |
| `aws_region` | `eu-central-1` | AWS region |
| `environment` | `dev` | Environment suffix |
| `project_name` | `demo-project` | Resource name prefix |
| `glue_worker_type` | `G.1X` | Glue worker size |
| `glue_number_of_workers` | `2` | Number of Glue workers |

## Pipeline Execution

### 1. Deploy infrastructure

```bash
cd terraform
terraform init
terraform apply
```

### 2. Run Bronze (seed — first time)

The default `run_mode` is `seed`. Run the job as-is:

```bash
aws glue start-job-run \
  --job-name demo-project-bronze-ingestion \
  --region eu-central-1
```

For subsequent incremental runs, override the parameter:

```bash
aws glue start-job-run \
  --job-name demo-project-bronze-ingestion \
  --region eu-central-1 \
  --arguments '{"--run_mode":"incremental"}'
```

### 3. Run Silver

```bash
aws glue start-job-run \
  --job-name demo-project-silver-aggregation \
  --region eu-central-1
```

### 4. Run Gold

```bash
aws glue start-job-run \
  --job-name demo-project-gold-daily-summary \
  --region eu-central-1
```

### Monitor job status

```bash
aws glue get-job-runs \
  --job-name <JOB_NAME> \
  --region eu-central-1 \
  --query 'JobRuns[0].{Status:JobRunState,Duration:ExecutionTime}' \
  --output table
```

## Iceberg Features Used

| Feature | Where | Purpose |
| --- | --- | --- |
| **Append writes** | Bronze | Immutable raw data, CDC-friendly |
| **MERGE INTO** | Silver, Gold | Upsert + delete in single atomic operation |
| **Partition by transform** | Bronze (`days(ingested_at)`), Silver (`days(event_timestamp), days(silver_updated_at)`) | Automatic partition pruning without Hive-style folders |
| **Sort order** | Silver (`event_id, event_type`) | Improves file-level min/max pruning in manifests |
| **Format v2** | All tables | Row-level deletes (delete files), equality/position deletes |
| **Snapshots** | All tables | Time travel, audit trail, rollback capability |

## Incremental Processing Pattern

The pipeline avoids full-table scans on every run using **high watermark** strategy:

```
Bronze (append-only, partitioned by ingested_at)
    │
    │  delta: WHERE ingested_at > watermark
    ▼
Silver (dedup + MERGE, watermark = MAX(silver_updated_at))
    │
    │  affected days: WHERE silver_updated_at > watermark
    ▼
Gold (aggregate only affected days, watermark = MAX(gold_updated_at))
```

Each layer reads only the data that changed since its last run, making the pipeline efficient for both small incremental batches and large backfills.

## CDC (Change Data Capture) Flow

```
Bronze                          Silver                   Gold
─────────────────────────────   ──────────────────────   ────────────
evt_001  INSERT  qty=2          evt_001  qty=3           Aggregated
evt_001  UPDATE  qty=3          (latest version only)    by day
evt_002  INSERT  qty=1          evt_003  qty=5
evt_002  DELETE                 (evt_002 removed)
evt_003  INSERT  qty=5
```

- Bronze keeps **all versions** (append-only)
- Silver resolves to **one row per event_id** (most recent)
- Gold sees the **final truth** from silver
