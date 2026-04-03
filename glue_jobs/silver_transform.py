"""
Silver Transform Job — Glue Spark (PySpark)
Reads from bronze, applies data quality checks,
deduplicates, converts to clean Parquet in silver.
Bad records routed to quarantine with reason column.
"""

import sys
import logging
from datetime import datetime

import boto3
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    StructType, StructField,
    LongType, DoubleType, StringType, TimestampType
)

# ── Logging ───────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────
BUCKET          = "nyc-taxi-pipeline-udip"
BRONZE_PREFIX   = "bronze/yellow"
SILVER_PREFIX   = "silver/yellow"
QUARANTINE_PREFIX = "quarantine/yellow"
WATERMARK_TABLE = "nyc-taxi-watermark"
BRONZE_PIPELINE_KEY = "yellow-taxi-bronze"
SILVER_PIPELINE_KEY = "yellow-taxi-silver"
GLUE_DB         = "nyc_taxi_db"
SILVER_TABLE    = "silver_yellow_trips"
REGION          = "ap-south-1"

# ── Expected schema ───────────────────────────────────────────────────────
# Used for schema validation against incoming bronze data
EXPECTED_SCHEMA = StructType([
    StructField("VendorID",              LongType(),      True),
    StructField("tpep_pickup_datetime",  TimestampType(), True),
    StructField("tpep_dropoff_datetime", TimestampType(), True),
    StructField("passenger_count",       DoubleType(),    True),
    StructField("trip_distance",         DoubleType(),    True),
    StructField("RatecodeID",            DoubleType(),    True),
    StructField("store_and_fwd_flag",    StringType(),    True),
    StructField("PULocationID",          LongType(),      True),
    StructField("DOLocationID",          LongType(),      True),
    StructField("payment_type",          LongType(),      True),
    StructField("fare_amount",           DoubleType(),    True),
    StructField("extra",                 DoubleType(),    True),
    StructField("mta_tax",               DoubleType(),    True),
    StructField("tip_amount",            DoubleType(),    True),
    StructField("tolls_amount",          DoubleType(),    True),
    StructField("improvement_surcharge", DoubleType(),    True),
    StructField("total_amount",          DoubleType(),    True),
    StructField("congestion_surcharge",  DoubleType(),    True),
    StructField("Airport_fee",           DoubleType(),    True),
])

EXPECTED_COLUMNS = {field.name for field in EXPECTED_SCHEMA}

# Critical fields — null in any of these → quarantine
NULL_CHECK_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "fare_amount",
    "trip_distance",
]

# ── Spark + Glue context ──────────────────────────────────────────────────
sc    = SparkContext()
spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ── AWS clients ───────────────────────────────────────────────────────────
ddb  = boto3.resource("dynamodb", region_name=REGION)
glue = boto3.client("glue",      region_name=REGION)
s3   = boto3.client("s3",        region_name=REGION)


# ── Watermark helpers ─────────────────────────────────────────────────────

def get_watermark(pipeline_key):
    table = ddb.Table(WATERMARK_TABLE)
    resp  = table.get_item(Key={"pipeline": pipeline_key})
    month = resp["Item"]["last_processed_month"]
    log.info(f"[{pipeline_key}] Watermark: {month}")
    return month


def update_watermark(pipeline_key, month):
    table = ddb.Table(WATERMARK_TABLE)
    table.put_item(Item={
        "pipeline":             pipeline_key,
        "last_processed_month": month,
        "last_updated":         datetime.utcnow().isoformat(),
        "status":               "success"
    })
    log.info(f"[{pipeline_key}] Watermark updated: {month}")


# ── Month resolution ──────────────────────────────────────────────────────

def get_months_to_process():
    """
    Finds months present in bronze that are:
    - After the bronze watermark (so bronze is complete for them)
    - After the silver watermark (so we haven't processed them yet)
    """
    bronze_wm = get_watermark(BRONZE_PIPELINE_KEY)
    silver_wm = get_watermark(SILVER_PIPELINE_KEY)

    paginator = s3.get_paginator("list_objects_v2")
    months    = []

    pages = paginator.paginate(
        Bucket    = BUCKET,
        Prefix    = f"{BRONZE_PREFIX}/",
        Delimiter = "/"
    )

    for page in pages:
        for prefix in page.get("CommonPrefixes", []):
            yr = prefix["Prefix"].split("yr=")[1].rstrip("/")
            inner = s3.list_objects_v2(
                Bucket=BUCKET, Prefix=prefix["Prefix"], Delimiter="/"
            )
            for mon_obj in inner.get("CommonPrefixes", []):
                mon     = mon_obj["Prefix"].split("mon=")[1].rstrip("/")
                ym_str  = f"{yr}-{mon}"
                if ym_str <= bronze_wm and ym_str > silver_wm:
                    months.append((yr, mon))

    return sorted(months)


# ── Schema validation ─────────────────────────────────────────────────────

def validate_schema(df, yr, mon):
    """
    Checks incoming bronze DataFrame has all expected columns.
    If columns are missing → entire partition goes to quarantine.
    Returns (is_valid: bool, reason: str)
    """
    actual_columns  = set(df.columns)
    missing_columns = EXPECTED_COLUMNS - actual_columns

    if missing_columns:
        reason = f"missing_columns:{','.join(sorted(missing_columns))}"
        log.warning(f"Schema invalid for yr={yr}/mon={mon}: {reason}")
        return False, reason

    return True, None


# ── Data quality checks ───────────────────────────────────────────────────

def apply_null_checks(df):
    """
    Tags rows where any critical column is null.
    Returns (good_df, bad_df) split.
    """
    null_condition = F.lit(False)
    for col in NULL_CHECK_COLUMNS:
        null_condition = null_condition | F.col(col).isNull()

    bad  = df.filter(null_condition) \
             .withColumn("quarantine_reason", F.lit("null_in_critical_field"))
    good = df.filter(~null_condition)

    log.info(f"Null check — good: {good.count()}, bad: {bad.count()}")
    return good, bad


def apply_business_rules(df):
    """
    Removes rows that are technically non-null but logically invalid.
    Each rule is explicit so the quarantine reason is traceable.

    Rules:
    - fare_amount must be > 0
    - trip_distance must be >= 0
    - passenger_count must be between 1 and 8
    - pickup must be before dropoff
    - VendorID must be 1 or 2 (TLC spec)
    """
    invalid_condition = (
        (F.col("fare_amount")      <= 0)                                      |
        (F.col("trip_distance")    < 0)                                       |
        (F.col("passenger_count")  < 1) | (F.col("passenger_count") > 8)     |
        (F.col("tpep_pickup_datetime") >= F.col("tpep_dropoff_datetime"))     |
        (~F.col("VendorID").isin(1, 2))
    )

    bad  = df.filter(invalid_condition) \
             .withColumn("quarantine_reason", F.lit("failed_business_rule"))
    good = df.filter(~invalid_condition)

    log.info(f"Business rule check — good: {good.count()}, bad: {bad.count()}")
    return good, bad


# ── Deduplication ─────────────────────────────────────────────────────────

def deduplicate(df):
    """
    Natural key for NYC taxi: VendorID + pickup_datetime + PULocationID.
    If the same trip appears twice, keep the one with the higher total_amount
    (most complete record). Window function approach — production standard.
    """
    window = Window \
        .partitionBy("VendorID", "tpep_pickup_datetime", "PULocationID") \
        .orderBy(F.col("total_amount").desc())

    deduped = df \
        .withColumn("_row_num", F.row_number().over(window)) \
        .filter(F.col("_row_num") == 1) \
        .drop("_row_num")

    original_count = df.count()
    deduped_count  = deduped.count()
    dupes_removed  = original_count - deduped_count
    log.info(f"Deduplication — removed {dupes_removed} duplicate rows")

    return deduped


# ── Derived columns ───────────────────────────────────────────────────────

def add_derived_columns(df, yr, mon):
    """
    Adds columns useful for Gold aggregations downstream.
    Adding them here keeps Gold job simple and clean.
    """
    return df \
        .withColumn("pickup_hour",
            F.hour("tpep_pickup_datetime")) \
        .withColumn("pickup_date",
            F.to_date("tpep_pickup_datetime")) \
        .withColumn("trip_duration_minutes",
            (F.unix_timestamp("tpep_dropoff_datetime") -
             F.unix_timestamp("tpep_pickup_datetime")) / 60) \
        .withColumn("yr",  F.lit(yr)) \
        .withColumn("mon", F.lit(mon))


# ── Write helpers ─────────────────────────────────────────────────────────

def write_silver(df, yr, mon):
    """
    Writes clean records to silver as Parquet, overwrite on partition.
    Overwrite mode = idempotent: re-running the job never creates duplicates.
    """
    output_path = f"s3://{BUCKET}/{SILVER_PREFIX}/yr={yr}/mon={mon}/"

    df.write \
      .mode("overwrite") \
      .parquet(output_path)

    count = df.count()
    log.info(f"Silver written: {count} rows → {output_path}")
    return count


def write_quarantine(df, yr, mon):
    """
    Writes bad records to quarantine with reason column.
    Append mode — we want a full audit trail, never overwrite.
    """
    if df.rdd.isEmpty():
        log.info("No quarantine records for this partition.")
        return 0

    output_path = f"s3://{BUCKET}/{QUARANTINE_PREFIX}/yr={yr}/mon={mon}/"

    # Add audit metadata to every quarantine record
    df.withColumn("quarantine_timestamp", F.lit(datetime.utcnow().isoformat())) \
      .withColumn("source_partition", F.lit(f"yr={yr}/mon={mon}")) \
      .write \
      .mode("append") \
      .parquet(output_path)

    count = df.count()
    log.info(f"Quarantine written: {count} rows → {output_path}")
    return count


# ── Glue Catalog registration ─────────────────────────────────────────────

def ensure_silver_table():
    try:
        glue.create_table(
            DatabaseName = GLUE_DB,
            TableInput   = {
                "Name": SILVER_TABLE,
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
                        # Derived columns
                        {"Name": "pickup_hour",            "Type": "int"},
                        {"Name": "pickup_date",            "Type": "date"},
                        {"Name": "trip_duration_minutes",  "Type": "double"},
                    ],
                    "Location": f"s3://{BUCKET}/{SILVER_PREFIX}/",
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
        log.info(f"Glue silver table created: {GLUE_DB}.{SILVER_TABLE}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Glue silver table exists: {GLUE_DB}.{SILVER_TABLE}")


def register_silver_partition(yr, mon):
    try:
        glue.create_partition(
            DatabaseName   = GLUE_DB,
            TableName      = SILVER_TABLE,
            PartitionInput = {
                "Values": [yr, mon],
                "StorageDescriptor": {
                    "Location": f"s3://{BUCKET}/{SILVER_PREFIX}/yr={yr}/mon={mon}/",
                    "InputFormat":  "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                    },
                }
            }
        )
        log.info(f"Silver partition registered: yr={yr}/mon={mon}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Silver partition already registered: yr={yr}/mon={mon}")


# ── Main ──────────────────────────────────────────────────────────────────

def process_partition(yr, mon):
    """Full pipeline for a single yr/mon partition."""
    log.info(f"--- Processing partition: yr={yr} mon={mon} ---")

    # 1. Read from bronze
    bronze_path = f"s3://{BUCKET}/{BRONZE_PREFIX}/yr={yr}/mon={mon}/"
    df = spark.read.parquet(bronze_path)
    log.info(f"Bronze records read: {df.count()}")

    quarantine_frames = []

    # 2. Schema validation — fail fast if columns are missing
    is_valid, reason = validate_schema(df, yr, mon)
    if not is_valid:
        # Entire partition is bad — quarantine everything
        df.withColumn("quarantine_reason", F.lit(reason)) \
          .withColumn("quarantine_timestamp", F.lit(datetime.utcnow().isoformat())) \
          .withColumn("source_partition", F.lit(f"yr={yr}/mon={mon}")) \
          .write.mode("append").parquet(
              f"s3://{BUCKET}/{QUARANTINE_PREFIX}/yr={yr}/mon={mon}/"
          )
        log.error(f"Entire partition quarantined — {reason}")
        return  # Do not update watermark — needs investigation

    # 3. Null checks
    df, bad_nulls = apply_null_checks(df)
    if not bad_nulls.rdd.isEmpty():
        quarantine_frames.append(bad_nulls)

    # 4. Business rule validation
    df, bad_rules = apply_business_rules(df)
    if not bad_rules.rdd.isEmpty():
        quarantine_frames.append(bad_rules)

    # 5. Deduplication
    df = deduplicate(df)

    # 6. Add derived columns + partition columns
    df = add_derived_columns(df, yr, mon)

    # 7. Write silver (overwrite — idempotent)
    silver_count = write_silver(df, yr, mon)

    # 8. Write quarantine (all bad records combined, append)
    if quarantine_frames:
        from functools import reduce
        all_bad = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True),
                         quarantine_frames)
        write_quarantine(all_bad, yr, mon)

    # 9. Register partition in Glue Catalog
    register_silver_partition(yr, mon)

    # 10. Log summary for CloudWatch metrics
    log.info(
        f"PARTITION_SUMMARY | yr={yr} | mon={mon} | "
        f"silver_rows={silver_count}"
    )


def main():
    log.info("=== Silver Transform Job Started ===")

    to_process = get_months_to_process()

    if not to_process:
        log.info("No new months to process. Exiting.")
        return

    log.info(f"Months to process: {to_process}")

    ensure_silver_table()

    for yr, mon in to_process:
        process_partition(yr, mon)

        # Update watermark per month — safe to retry on failure
        update_watermark(SILVER_PIPELINE_KEY, f"{yr}-{mon}")
        log.info(f"Completed: yr={yr}/mon={mon}")

    log.info("=== Silver Transform Job Complete ===")


if __name__ == "__main__":
    main()