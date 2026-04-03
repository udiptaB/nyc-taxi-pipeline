"""
Gold Aggregation Job — Glue Spark (PySpark)
Reads clean Silver data and produces three
business-level aggregated tables.
Each aggregation is written as a separate
Gold prefix, partitioned by yr/mon.
"""

import sys
import logging
from datetime import datetime

import boto3
from pyspark.context import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ── Logging ───────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────
BUCKET          = "nyc-taxi-pipeline-udip"
SILVER_PREFIX   = "silver/yellow"
GOLD_PREFIX     = "gold"
WATERMARK_TABLE = "nyc-taxi-watermark"
SILVER_PIPELINE_KEY = "yellow-taxi-silver"
GOLD_PIPELINE_KEY   = "yellow-taxi-gold"
GLUE_DB         = "nyc_taxi_db"
REGION          = "ap-south-1"

# Gold table names — each maps to a separate S3 prefix
GOLD_TABLES = {
    "daily_revenue_by_zone": f"{GOLD_PREFIX}/daily_revenue_by_zone",
    "hourly_trip_volume":    f"{GOLD_PREFIX}/hourly_trip_volume",
    "vendor_comparison":     f"{GOLD_PREFIX}/vendor_comparison",
}

# ── Spark context ─────────────────────────────────────────────────────────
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


def get_months_to_process():
    """
    Months present in silver that are ahead of gold watermark.
    Silver watermark acts as the upper bound — only process
    months that silver has fully completed.
    """
    silver_wm = get_watermark(SILVER_PIPELINE_KEY)
    gold_wm   = get_watermark(GOLD_PIPELINE_KEY)

    paginator = s3.get_paginator("list_objects_v2")
    months    = []

    pages = paginator.paginate(
        Bucket    = BUCKET,
        Prefix    = f"{SILVER_PREFIX}/",
        Delimiter = "/"
    )

    for page in pages:
        for prefix in page.get("CommonPrefixes", []):
            yr = prefix["Prefix"].split("yr=")[1].rstrip("/")
            inner = s3.list_objects_v2(
                Bucket    = BUCKET,
                Prefix    = prefix["Prefix"],
                Delimiter = "/"
            )
            for mon_obj in inner.get("CommonPrefixes", []):
                mon    = mon_obj["Prefix"].split("mon=")[1].rstrip("/")
                ym_str = f"{yr}-{mon}"
                if ym_str <= silver_wm and ym_str > gold_wm:
                    months.append((yr, mon))

    return sorted(months)


# ── Aggregations ──────────────────────────────────────────────────────────

def build_daily_revenue_by_zone(df):
    """
    Business question: Which pickup zones generate the most
    revenue per day, and what is the tipping behaviour?

    Grain: one row per pickup_date + PULocationID
    """
    return df.groupBy("pickup_date", "PULocationID") \
             .agg(
                 F.count("*")                          .alias("total_trips"),
                 F.round(F.sum("fare_amount"),    2)   .alias("total_fare"),
                 F.round(F.sum("tip_amount"),     2)   .alias("total_tips"),
                 F.round(F.sum("total_amount"),   2)   .alias("total_revenue"),
                 F.round(F.avg("fare_amount"),    2)   .alias("avg_fare"),
                 F.round(F.avg("trip_distance"),  2)   .alias("avg_distance"),
                 F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_min"),
                 F.round(
                     F.sum("tip_amount") / F.sum("fare_amount") * 100, 2
                 )                                     .alias("tip_pct")
             ) \
             .orderBy("pickup_date", "PULocationID")


def build_hourly_trip_volume(df):
    """
    Business question: How does trip demand vary by hour of day?
    Useful for driver allocation and surge pricing analysis.

    Grain: one row per pickup_hour + VendorID
    """
    return df.groupBy("pickup_hour", "VendorID") \
             .agg(
                 F.count("*")                          .alias("total_trips"),
                 F.round(F.avg("fare_amount"),    2)   .alias("avg_fare"),
                 F.round(F.avg("trip_distance"),  2)   .alias("avg_distance"),
                 F.round(F.avg("passenger_count"),2)   .alias("avg_passengers"),
                 F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_min"),
                 F.countDistinct("PULocationID")        .alias("unique_zones_served")
             ) \
             .orderBy("pickup_hour", "VendorID")


def build_vendor_comparison(df):
    """
    Business question: How do the two vendors (1=CMT, 2=VeriFone)
    compare on fare, distance, and service quality?

    Grain: one row per VendorID + payment_type
    """
    return df.groupBy("VendorID", "payment_type") \
             .agg(
                 F.count("*")                          .alias("total_trips"),
                 F.round(F.avg("fare_amount"),    2)   .alias("avg_fare"),
                 F.round(F.avg("tip_amount"),     2)   .alias("avg_tip"),
                 F.round(F.avg("trip_distance"),  2)   .alias("avg_distance"),
                 F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_min"),
                 F.round(F.avg("passenger_count"),2)   .alias("avg_passengers"),
                 F.round(
                     F.sum("tip_amount") / F.sum("fare_amount") * 100, 2
                 )                                     .alias("tip_rate_pct"),
                 F.round(F.sum("total_amount"),   2)   .alias("total_revenue")
             ) \
             .orderBy("VendorID", "payment_type")


# ── Write helper ──────────────────────────────────────────────────────────

def write_gold_table(df, table_name, yr, mon):
    """
    Writes aggregated DataFrame to gold prefix.
    Overwrite mode — re-running for same month replaces output.
    Repartition to 1: aggregated data is small, no need for
    multiple part files that complicate Athena queries.
    """
    output_path = f"s3://{BUCKET}/{GOLD_TABLES[table_name]}/yr={yr}/mon={mon}/"

    df.repartition(1) \
      .write \
      .mode("overwrite") \
      .parquet(output_path)

    count = df.count()
    log.info(f"Gold written: {table_name} | {count} rows → {output_path}")
    return count


# ── Glue Catalog registration ─────────────────────────────────────────────

def ensure_gold_table(table_name, columns):
    """Registers a gold table in Glue Data Catalog if not present."""
    try:
        glue.create_table(
            DatabaseName = GLUE_DB,
            TableInput   = {
                "Name": table_name,
                "StorageDescriptor": {
                    "Columns": columns,
                    "Location": f"s3://{BUCKET}/{GOLD_TABLES[table_name]}/",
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
        log.info(f"Gold table created: {GLUE_DB}.{table_name}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Gold table exists: {GLUE_DB}.{table_name}")


def register_gold_partition(table_name, yr, mon):
    try:
        glue.create_partition(
            DatabaseName   = GLUE_DB,
            TableName      = table_name,
            PartitionInput = {
                "Values": [yr, mon],
                "StorageDescriptor": {
                    "Location": f"s3://{BUCKET}/{GOLD_TABLES[table_name]}/yr={yr}/mon={mon}/",
                    "InputFormat":  "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                    },
                }
            }
        )
        log.info(f"Gold partition registered: {table_name}/yr={yr}/mon={mon}")
    except glue.exceptions.AlreadyExistsException:
        log.info(f"Gold partition exists: {table_name}/yr={yr}/mon={mon}")


def setup_gold_catalog():
    """Ensures all three Gold tables exist in Glue Catalog."""
    ensure_gold_table("daily_revenue_by_zone", [
        {"Name": "pickup_date",      "Type": "date"},
        {"Name": "PULocationID",     "Type": "bigint"},
        {"Name": "total_trips",      "Type": "bigint"},
        {"Name": "total_fare",       "Type": "double"},
        {"Name": "total_tips",       "Type": "double"},
        {"Name": "total_revenue",    "Type": "double"},
        {"Name": "avg_fare",         "Type": "double"},
        {"Name": "avg_distance",     "Type": "double"},
        {"Name": "avg_duration_min", "Type": "double"},
        {"Name": "tip_pct",          "Type": "double"},
    ])

    ensure_gold_table("hourly_trip_volume", [
        {"Name": "pickup_hour",       "Type": "int"},
        {"Name": "VendorID",          "Type": "bigint"},
        {"Name": "total_trips",       "Type": "bigint"},
        {"Name": "avg_fare",          "Type": "double"},
        {"Name": "avg_distance",      "Type": "double"},
        {"Name": "avg_passengers",    "Type": "double"},
        {"Name": "avg_duration_min",  "Type": "double"},
        {"Name": "unique_zones_served","Type": "bigint"},
    ])

    ensure_gold_table("vendor_comparison", [
        {"Name": "VendorID",          "Type": "bigint"},
        {"Name": "payment_type",      "Type": "bigint"},
        {"Name": "total_trips",       "Type": "bigint"},
        {"Name": "avg_fare",          "Type": "double"},
        {"Name": "avg_tip",           "Type": "double"},
        {"Name": "avg_distance",      "Type": "double"},
        {"Name": "avg_duration_min",  "Type": "double"},
        {"Name": "avg_passengers",    "Type": "double"},
        {"Name": "tip_rate_pct",      "Type": "double"},
        {"Name": "total_revenue",     "Type": "double"},
    ])


# ── Main ──────────────────────────────────────────────────────────────────

def process_partition(yr, mon):
    log.info(f"--- Gold: Processing yr={yr} mon={mon} ---")

    # Read full silver partition for this month
    silver_path = f"s3://{BUCKET}/{SILVER_PREFIX}/yr={yr}/mon={mon}/"
    df = spark.read.parquet(silver_path)

    # Cache — we run three aggregations on the same DataFrame.
    # Without caching, Spark re-reads from S3 for each action.
    df.cache()
    total_input = df.count()
    log.info(f"Silver rows loaded: {total_input}")

    # Build and write each aggregation
    daily_rev  = build_daily_revenue_by_zone(df)
    hourly_vol = build_hourly_trip_volume(df)
    vendor_cmp = build_vendor_comparison(df)

    write_gold_table(daily_rev,  "daily_revenue_by_zone", yr, mon)
    write_gold_table(hourly_vol, "hourly_trip_volume",    yr, mon)
    write_gold_table(vendor_cmp, "vendor_comparison",     yr, mon)

    # Register partitions in Glue Catalog
    register_gold_partition("daily_revenue_by_zone", yr, mon)
    register_gold_partition("hourly_trip_volume",    yr, mon)
    register_gold_partition("vendor_comparison",     yr, mon)

    df.unpersist()

    log.info(
        f"GOLD_SUMMARY | yr={yr} | mon={mon} | "
        f"input_rows={total_input}"
    )


def main():
    log.info("=== Gold Aggregation Job Started ===")

    to_process = get_months_to_process()

    if not to_process:
        log.info("No new months to process. Exiting.")
        return

    log.info(f"Months to process: {to_process}")

    setup_gold_catalog()

    for yr, mon in to_process:
        process_partition(yr, mon)
        update_watermark(GOLD_PIPELINE_KEY, f"{yr}-{mon}")
        log.info(f"Completed: yr={yr}/mon={mon}")

    log.info("=== Gold Aggregation Job Complete ===")


if __name__ == "__main__":
    main()