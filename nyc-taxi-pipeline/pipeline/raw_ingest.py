"""
raw_ingest.py
-------------
Stage 1 of the NYC Taxi Batch Pipeline.

Reads raw CSV files from the source zone, adds metadata columns,
and writes Parquet to the raw zone (partitioned by year/month).

Usage:
    spark-submit raw_ingest.py \
        --source s3://your-bucket/source/taxi/ \
        --raw-zone s3://your-bucket/raw/taxi/
"""

import argparse
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, input_file_name, current_timestamp


def get_args():
    parser = argparse.ArgumentParser(description="NYC Taxi Raw Ingestion")
    parser.add_argument("--source", required=True, help="Path to raw CSV files")
    parser.add_argument("--raw-zone", required=True, help="Output path for raw Parquet")
    return parser.parse_args()


def create_spark_session():
    return (
        SparkSession.builder
        .appName("nyc_taxi_raw_ingest")
        .config("spark.sql.parquet.compression.codec", "snappy")
        # Uncomment for local MinIO / S3-compatible storage:
        # .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9000")
        # .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        # .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        # .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .getOrCreate()
    )


def ingest(spark, source_path: str, raw_zone_path: str):
    print(f"[raw_ingest] Reading CSVs from: {source_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(source_path)
    )

    print(f"[raw_ingest] Row count: {df.count():,}")
    print(f"[raw_ingest] Schema:")
    df.printSchema()

    # Add metadata columns — never modify source data, only enrich
    df = (
        df
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .withColumn("_batch_date", lit(datetime.utcnow().strftime("%Y-%m-%d")))
    )

    # Derive partition columns from pickup datetime
    # NYC Taxi CSVs use 'tpep_pickup_datetime' (yellow) or 'lpep_pickup_datetime' (green)
    pickup_col = "tpep_pickup_datetime" if "tpep_pickup_datetime" in df.columns else "lpep_pickup_datetime"

    df = (
        df
        .withColumn("year", col(pickup_col).substr(1, 4).cast("int"))
        .withColumn("month", col(pickup_col).substr(6, 2).cast("int"))
    )

    output_path = raw_zone_path
    print(f"[raw_ingest] Writing partitioned Parquet to: {output_path}")

    (
        df.write
        .mode("append")
        .partitionBy("year", "month")
        .parquet(output_path)
    )

    print(f"[raw_ingest] Done.")


def main():
    args = get_args()
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        ingest(spark, args.source, args.raw_zone)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
