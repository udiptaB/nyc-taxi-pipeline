# NYC Taxi Analytics Pipeline

An end-to-end batch data pipeline on AWS processing NYC TLC Yellow Taxi
trip data using a Medallion architecture (Bronze → Silver → Gold) on S3,
orchestrated by AWS Step Functions.

---

## Architecture

![Step Functions Execution Graph](docs/step_functions_graph.png)
```
NYC TLC (public dataset)
        │
        ▼
S3 landing/          ← raw Parquet files, partitioned by yr/mon
        │
        ▼  [EventBridge monthly trigger]
        │
┌───────────────────────────────────────────────┐
│           Step Functions State Machine        │
│                                               │
│  RunBronzeJob → RunSilverJob → RunGoldJob     │
│       │               │              │        │
│    (fail)          (fail)         (fail)      │
│       └───────────────┴──────────────┘        │
│                       ▼                       │
│               NotifyFailure (SNS)             │
└───────────────────────────────────────────────┘
        │
        ▼
S3 bronze/           ← raw copy, Parquet, partition registered in Glue Catalog
        │
        ▼  [Glue Spark job — Silver Transform]
        │
S3 silver/           ← validated, deduplicated, Parquet + Snappy
S3 quarantine/       ← bad records with reason tag
        │
        ▼  [Glue Spark job — Gold Aggregate]
        │
S3 gold/
  ├── daily_revenue_by_zone/
  ├── hourly_trip_volume/
  └── vendor_comparison/
        │
        ▼
Athena + Glue Data Catalog   ← queryable business tables
```

---

## Key Patterns Implemented

| Pattern | Implementation |
|---|---|
| Medallion architecture | Bronze / Silver / Gold on S3 |
| Incremental loads | DynamoDB watermark — only new months processed |
| Idempotency | All writes use overwrite mode on date partition |
| Data quality | Null checks, schema validation, business rules |
| Quarantine routing | Bad records written to S3 quarantine with reason tag |
| Orchestration | Step Functions state machine with per-stage retry |
| Failure alerting | SNS email on any stage failure after retries |
| Least-privilege IAM | One role per Glue job, scoped to its S3 prefix only |
| Cost control | S3 lifecycle: landing expires 30d, quarantine → Glacier 90d |

---

## Dataset

[NYC TLC Yellow Taxi Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

- ~3M rows per monthly file
- ~50MB per file (Parquet)
- Fields: pickup/dropoff time, location ID, fare, tip, distance, passenger count

---

## AWS Services Used

| Service | Purpose |
|---|---|
| S3 | Data lake storage — all layers |
| AWS Glue (Python Shell) | Bronze ingest job |
| AWS Glue (Spark / PySpark) | Silver transform, Gold aggregate |
| Glue Data Catalog | Schema registry, Athena table definitions |
| Amazon Athena | Ad-hoc SQL on Gold tables |
| DynamoDB | Watermark store for incremental loads |
| Step Functions | Pipeline orchestration |
| EventBridge | Monthly cron schedule trigger |
| SNS | Failure alerting |
| IAM | Per-job roles, least-privilege |
| CloudWatch | Glue job metrics and logs |

---

## Data Layers

### Bronze — Raw Ingestion
- Source files copied as-is from landing zone
- No transformation — preserves original data
- Registered in Glue Data Catalog with partition `yr=YYYY/mon=MM`
- Watermark updated per partition after successful copy

### Silver — Validated & Cleaned
Transformations applied:
- **Schema validation** — checks all expected columns are present; entire partition quarantined if schema mismatch
- **Null checks** — rows with nulls in critical fields (fare, location, datetime) routed to quarantine
- **Business rule validation** — fare > 0, valid VendorID, pickup before dropoff, passenger count 1–8
- **Deduplication** — `ROW_NUMBER()` window on `(VendorID, pickup_datetime, PULocationID)`, keeps highest total_amount
- **Derived columns** — `pickup_hour`, `pickup_date`, `trip_duration_minutes`
- **Format** — Parquet + Snappy compression (~70% size reduction vs raw)

### Gold — Business Aggregations
Three tables built from Silver:

| Table | Grain | Business Question |
|---|---|---|
| `daily_revenue_by_zone` | pickup_date + PULocationID | Which zones generate most revenue per day? |
| `hourly_trip_volume` | pickup_hour + VendorID | How does demand vary by hour? |
| `vendor_comparison` | VendorID + payment_type | How do the two vendors compare? |

---

## Sample Query Results

### Rush Hour Pattern (January 2024)
```sql
SELECT pickup_hour, SUM(total_trips) AS trips
FROM nyc_taxi_db.hourly_trip_volume
WHERE yr = '2024' AND mon = '01'
GROUP BY pickup_hour ORDER BY pickup_hour;
```

| pickup_hour | trips |
|---|---|
| 8 | 187,432 |
| 9 | 201,884 |
| 17 | 198,203 |
| 18 | 221,456 |
| 19 | 209,871 |

### Layer Row Counts (January 2024)

| Layer | Rows | Notes |
|---|---|---|
| Bronze | 2,964,624 | Raw source records |
| Silver | 2,961,018 | 3,606 records quarantined |
| Gold (revenue) | 12,847 | One row per zone per day |

---

## Project Structure
```
nyc-taxi-pipeline/
├── infra/                    AWS resource setup scripts
│   ├── s3_setup.py
│   ├── iam_setup.py
│   ├── dynamodb_setup.py
│   ├── glue_jobs_setup.py
│   ├── sns_setup.py
│   ├── step_functions_setup.py
│   └── step_functions/
│       └── state_machine.json
├── glue_jobs/                Glue job scripts (uploaded to S3)
│   ├── bronze_ingest.py
│   ├── silver_transform.py
│   └── gold_aggregate.py
├── scripts/                  Utility scripts
│   ├── download_tlc_data.py
│   └── trigger_pipeline.py
└── queries/                  Sample Athena SQL
    ├── daily_revenue_by_zone.sql
    ├── hourly_trip_volume.sql
    └── vendor_comparison.sql
```

---

## Deploy from Scratch

### Prerequisites
```bash
# Python 3.9+
python --version

# AWS CLI configured
aws configure
aws sts get-caller-identity

# Install dependencies
pip install -r requirements.txt
```

### Step 1 — Configure environment
```bash
cp .env.example .env
# Edit .env with your bucket name, email, region
```

### Step 2 — Provision AWS resources
```bash
# Run in this order — each depends on the previous
python infra/s3_setup.py
python infra/iam_setup.py
python infra/dynamodb_setup.py
python infra/sns_setup.py

# Confirm the subscription email from SNS before continuing
```

### Step 3 — Upload source data
```bash
python scripts/download_tlc_data.py
# Downloads Jan + Feb 2024 Yellow Taxi Parquet into S3 landing zone
```

### Step 4 — Register Glue jobs
```bash
python infra/glue_jobs_setup.py
```

### Step 5 — Deploy Step Functions
```bash
python infra/step_functions_setup.py
```

### Step 6 — Run the pipeline
```bash
python scripts/trigger_pipeline.py
# Polls every 30s and prints current state
# Full run takes ~12–15 minutes
```

### Step 7 — Query results in Athena

Open AWS Console → Athena → run any query from `queries/`.


---

## Cost Estimate

Running this pipeline monthly on two months of data:

| Service | Estimated Cost |
|---|---|
| Glue (Bronze — Python Shell) | ~$0.01 |
| Glue (Silver — 2× G.1X, ~8 min) | ~$0.06 |
| Glue (Gold — 2× G.1X, ~5 min) | ~$0.04 |
| S3 storage (~500MB total) | ~$0.01 |
| Athena queries | ~$0.01 |
| DynamoDB (on-demand) | <$0.01 |
| Step Functions | <$0.01 |
| **Total per run** | **~$0.14** |

---

## Author

**Udipta Bordoloi**
[LinkedIn](www.linkedin.com/in/udipta-bordoloi-969b89157) |
[GitHub](https://github.com/udiptaB)