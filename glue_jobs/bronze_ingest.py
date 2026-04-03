"""
Bronze Ingest Job — Glue Python Shell
Reads unprocessed months from S3 landing zone,
copies them to bronze with partition structure,
registers partitions in Glue Data Catalog,
and updates DynamoDB watermark on success.
"""

import boto3
import logging
from datetime import datetime

# ── Config ────────────────────────────────────────────────────────────────
BUCKET          = "nyc-taxi-pipeline-udip"
LANDING_PREFIX  = "landing/yellow"
BRONZE_PREFIX   = "bronze/yellow"
WATERMARK_TABLE = "nyc-taxi-watermark"
PIPELINE_KEY    = "yellow-taxi-bronze"
GLUE_DB         = "nyc_taxi_db"
GLUE_TABLE      = "bronze_yellow_trips"
REGION          = "ap-south-1"

# ── Clients ───────────────────────────────────────────────────────────────
s3      = boto3.client("s3",       region_name=REGION)
ddb     = boto3.resource("dynamodb", region_name=REGION)
glue    = boto3.client("glue",     region_name=REGION)

logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)


# ── Watermark helpers ─────────────────────────────────────────────────────

def get_watermark():
    """Returns last processed month as 'YYYY-MM' string."""
    table = ddb.Table(WATERMARK_TABLE)
    resp  = table.get_item(Key={"pipeline": PIPELINE_KEY})
    month = resp["Item"]["last_processed_month"]
    log.info(f"Watermark read: {month}")
    return month


def update_watermark(month):
    """Updates watermark only after successful copy."""
    table = ddb.Table(WATERMARK_TABLE)
    table.put_item(Item={
        "pipeline":              PIPELINE_KEY,
        "last_processed_month":  month,
        "last_updated":          datetime.utcnow().isoformat(),
        "status":                "success"
    })
    log.info(f"Watermark updated: {month}")


# ── S3 helpers ────────────────────────────────────────────────────────────

def list_available_months():
    """
    Lists all yr=YYYY/mon=MM/ partitions present in landing/.
    Returns sorted list of (yr, mon) tuples.
    e.g. [('2024', '01'), ('2024', '02')]
    """
    paginator = s3.get_paginator("list_objects_v2")
    pages     = paginator.paginate(
        Bucket    = BUCKET,
        Prefix    = f"{LANDING_PREFIX}/",
        Delimiter = "/"
    )

    months = []
    for page in pages:
        for prefix in page.get("CommonPrefixes", []):
            yr_prefix = prefix["Prefix"]  # e.g. landing/yellow/yr=2024/
            yr = yr_prefix.split("yr=")[1].rstrip("/")

            inner = s3.list_objects_v2(
                Bucket    = BUCKET,
                Prefix    = yr_prefix,
                Delimiter = "/"
            )
            for mon_obj in inner.get("CommonPrefixes", []):
                mon = mon_obj["Prefix"].split("mon=")[1].rstrip("/")
                months.append((yr, mon))

    return sorted(months)


def is_after_watermark(yr, mon, watermark):
    """
    Returns True if yr/mon is strictly after the watermark month.
    Watermark format: 'YYYY-MM'
    """
    current = f"{yr}-{mon}"
    return current > watermark


def copy_partition(yr, mon):
    """
    Copies all files from landing/yellow/yr=YY/mon=MM/
    to bronze/yellow/yr=YY/mon=MM/.
    Uses S3 server-side copy — no data leaves AWS, no download needed.
    """
    src_prefix = f"{LANDING_PREFIX}/yr={yr}/mon={mon}/"
    dst_prefix = f"{BRONZE_PREFIX}/yr={yr}/mon={mon}/"

    paginator = s3.get_paginator("list_objects_v2")
    pages     = paginator.paginate(Bucket=BUCKET, Prefix=src_prefix)

    copied = 0
    for page in pages:
        for obj in page.get("Contents", []):
            src_key  = obj["Key"]
            filename = src_key.split("/")[-1]

            # Skip zero-byte folder markers
            if not filename:
                continue

            dst_key = f"{dst_prefix}{filename}"

            s3.copy_object(
                Bucket     = BUCKET,
                CopySource = {"Bucket": BUCKET, "Key": src_key},
                Key        = dst_key
            )
            log.info(f"  Copied: {src_key} → {dst_key}")
            copied += 1

    log.info(f"  Total files copied for yr={yr}/mon={mon}: {copied}")
    return copied


# ── Glue Data Catalog helpers ─────────────────────────────────────────────

def ensure_glue_database():
    """Creates the Glue database if it doesn't exist."""
    try:
        glue.create_database(
            DatabaseInput={"Name": GLUE_DB}
        )
        log.info(f"Glue database created: {GLUE_DB}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Glue database exists: {GLUE_DB}")


def ensure_glue_table():
    """
    Creates the Glue catalog table for bronze if it doesn't exist.
    Defines schema based on NYC Yellow Taxi Parquet fields.
    """
    try:
        glue.create_table(
            DatabaseName = GLUE_DB,
            TableInput   = {
                "Name": GLUE_TABLE,
                "StorageDescriptor": {
                    "Columns": [
                        {"Name": "VendorID",               "Type": "bigint"},
                        {"Name": "tpep_pickup_datetime",   "Type": "timestamp"},
                        {"Name": "tpep_dropoff_datetime",  "Type": "timestamp"},
                        {"Name": "passenger_count",        "Type": "double"},
                        {"Name": "trip_distance",          "Type": "double"},
                        {"Name": "RatecodeID",             "Type": "double"},
                        {"Name": "store_and_fwd_flag",     "Type": "string"},
                        {"Name": "PULocationID",           "Type": "bigint"},
                        {"Name": "DOLocationID",           "Type": "bigint"},
                        {"Name": "payment_type",           "Type": "bigint"},
                        {"Name": "fare_amount",            "Type": "double"},
                        {"Name": "extra",                  "Type": "double"},
                        {"Name": "mta_tax",                "Type": "double"},
                        {"Name": "tip_amount",             "Type": "double"},
                        {"Name": "tolls_amount",           "Type": "double"},
                        {"Name": "improvement_surcharge",  "Type": "double"},
                        {"Name": "total_amount",           "Type": "double"},
                        {"Name": "congestion_surcharge",   "Type": "double"},
                        {"Name": "Airport_fee",            "Type": "double"},
                    ],
                    "Location": f"s3://{BUCKET}/{BRONZE_PREFIX}/",
                    "InputFormat":  "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                    },
                },
                "PartitionKeys": [
                    {"Name": "yr",  "Type": "string"},
                    {"Name": "mon", "Type": "string"},
                ],
                "TableType": "EXTERNAL_TABLE",
            }
        )
        log.info(f"Glue table created: {GLUE_DB}.{GLUE_TABLE}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Glue table exists: {GLUE_DB}.{GLUE_TABLE}")


def register_partition(yr, mon):
    """
    Registers a new yr/mon partition in the Glue Data Catalog.
    Without this, Athena can't see the newly copied files.
    """
    try:
        glue.create_partition(
            DatabaseName   = GLUE_DB,
            TableName      = GLUE_TABLE,
            PartitionInput = {
                "Values": [yr, mon],
                "StorageDescriptor": {
                    "Location": f"s3://{BUCKET}/{BRONZE_PREFIX}/yr={yr}/mon={mon}/",
                    "InputFormat":  "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                    },
                }
            }
        )
        log.info(f"Partition registered: yr={yr}/mon={mon}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Partition already registered: yr={yr}/mon={mon}")


# ── Main ──────────────────────────────────────────────────────────────────

def main():
    log.info("=== Bronze Ingest Job Started ===")

    watermark       = get_watermark()
    available       = list_available_months()
    to_process      = [
        (yr, mon) for yr, mon in available
        if is_after_watermark(yr, mon, watermark)
    ]

    if not to_process:
        log.info("No new months to process. Exiting.")
        return

    log.info(f"Months to process: {to_process}")

    ensure_glue_database()
    ensure_glue_table()

    latest_processed = watermark

    for yr, mon in to_process:
        log.info(f"Processing: yr={yr} mon={mon}")

        count = copy_partition(yr, mon)

        if count == 0:
            log.warning(f"No files found for yr={yr}/mon={mon} — skipping")
            continue

        register_partition(yr, mon)

        # Update watermark incrementally after each month
        # so a mid-run failure doesn't reprocess already-copied months
        latest_processed = f"{yr}-{mon}"
        update_watermark(latest_processed)

        log.info(f"Done: yr={yr}/mon={mon}")

    log.info(f"=== Bronze Ingest Complete. Last processed: {latest_processed} ===")


if __name__ == "__main__":
    main()