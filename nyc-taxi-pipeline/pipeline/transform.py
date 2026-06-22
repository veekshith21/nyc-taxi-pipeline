"""
transform.py
------------
Stage 2 of the NYC Taxi Batch Pipeline.

Reads raw Parquet from the raw zone, applies:
  - Deduplication
  - Type casting
  - Filtering invalid rows
  - Aggregations (daily totals, 7-day rolling averages)

Writes clean, validated Parquet to the clean zone.

Usage:
    spark-submit transform.py \
        --raw-zone s3://your-bucket/raw/taxi/ \
        --clean-zone s3://your-bucket/clean/taxi/ \
        [--year 2023] [--month 1]
"""

import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, to_timestamp, year, month, dayofmonth,
    sum as _sum, count as _count, avg, round as _round,
    row_number, lag
)


def get_args():
    parser = argparse.ArgumentParser(description="NYC Taxi Transform")
    parser.add_argument("--raw-zone", required=True, help="Path to raw Parquet")
    parser.add_argument("--clean-zone", required=True, help="Output path for clean Parquet")
    parser.add_argument("--year", type=int, default=None, help="Process specific year only")
    parser.add_argument("--month", type=int, default=None, help="Process specific month only")
    return parser.parse_args()


def create_spark_session():
    return (
        SparkSession.builder
        .appName("nyc_taxi_transform")
        .config("spark.sql.shuffle.partitions", "100")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def cast_and_clean(df):
    """
    Cast columns to correct types and filter clearly invalid records.
    """
    pickup_col = "tpep_pickup_datetime" if "tpep_pickup_datetime" in df.columns else "lpep_pickup_datetime"
    dropoff_col = "tpep_dropoff_datetime" if "tpep_dropoff_datetime" in df.columns else "lpep_dropoff_datetime"

    df = (
        df
        .withColumn("pickup_datetime", to_timestamp(col(pickup_col)))
        .withColumn("dropoff_datetime", to_timestamp(col(dropoff_col)))
        .withColumn("trip_distance", col("trip_distance").cast("double"))
        .withColumn("fare_amount", col("fare_amount").cast("double"))
        .withColumn("total_amount", col("total_amount").cast("double"))
        .withColumn("passenger_count", col("passenger_count").cast("int"))
        .withColumn("PULocationID", col("PULocationID").cast("int"))
        .withColumn("DOLocationID", col("DOLocationID").cast("int"))
        .withColumn("trip_date", col("pickup_datetime").cast("date"))
        .withColumn("trip_year", year(col("pickup_datetime")))
        .withColumn("trip_month", month(col("pickup_datetime")))
    )

    # Drop rows with nulls in critical columns
    df = df.dropna(subset=["pickup_datetime", "dropoff_datetime", "fare_amount", "total_amount"])

    # Filter out nonsensical values
    df = df.filter(
        (col("trip_distance") > 0) &
        (col("fare_amount") > 0) &
        (col("total_amount") > 0) &
        (col("passenger_count") > 0) &
        (col("passenger_count") <= 8) &
        (col("dropoff_datetime") > col("pickup_datetime"))
    )

    # Filter future dates (watermark for late-arriving data handling)
    # If you need to handle late data: reprocess the affected year/month partition
    df = df.filter(col("pickup_datetime") <= "2024-12-31")

    return df


def deduplicate(df):
    """
    Remove duplicate trips using a window function on VendorID + pickup_datetime + PULocationID.
    Keeps the first occurrence per combination.
    """
    window = Window.partitionBy("VendorID", "pickup_datetime", "PULocationID").orderBy("pickup_datetime")
    df = df.withColumn("_row_num", row_number().over(window))
    df = df.filter(col("_row_num") == 1).drop("_row_num")
    return df


def compute_daily_aggregations(df):
    """
    Compute daily summary stats — this becomes the analytics table.
    """
    daily = (
        df.groupBy("trip_date", "trip_year", "trip_month")
        .agg(
            _count("*").alias("total_trips"),
            _round(_sum("fare_amount"), 2).alias("total_fare"),
            _round(_sum("total_amount"), 2).alias("total_revenue"),
            _round(avg("trip_distance"), 2).alias("avg_distance_miles"),
            _round(avg("passenger_count"), 2).alias("avg_passengers"),
            _round(avg("fare_amount"), 2).alias("avg_fare"),
        )
        .orderBy("trip_date")
    )

    # 7-day rolling average of revenue
    window_7d = (
        Window
        .orderBy(col("trip_date").cast("long"))
        .rowsBetween(-6, 0)
    )
    daily = daily.withColumn("rolling_7d_avg_revenue", _round(avg("total_revenue").over(window_7d), 2))

    return daily


def transform(spark, raw_zone: str, clean_zone: str, year_filter=None, month_filter=None):
    print(f"[transform] Reading raw Parquet from: {raw_zone}")

    df = spark.read.parquet(raw_zone)

    # Optionally process just one partition (useful for daily incremental runs)
    if year_filter:
        df = df.filter(col("year") == year_filter)
    if month_filter:
        df = df.filter(col("month") == month_filter)

    print(f"[transform] Raw row count: {df.count():,}")

    df = cast_and_clean(df)
    print(f"[transform] After cast + clean: {df.count():,}")

    df = deduplicate(df)
    print(f"[transform] After deduplication: {df.count():,}")

    # Write cleaned trips table
    trips_output = f"{clean_zone}/trips/"
    print(f"[transform] Writing clean trips to: {trips_output}")
    (
        df.write
        .mode("overwrite")
        .partitionBy("trip_year", "trip_month")
        .parquet(trips_output)
    )

    # Write daily aggregations table
    daily_df = compute_daily_aggregations(df)
    daily_output = f"{clean_zone}/daily_summary/"
    print(f"[transform] Writing daily summary to: {daily_output}")
    (
        daily_df.write
        .mode("overwrite")
        .partitionBy("trip_year", "trip_month")
        .parquet(daily_output)
    )

    print("[transform] Done.")
    return df


def main():
    args = get_args()
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        transform(
            spark,
            args.raw_zone,
            args.clean_zone,
            year_filter=args.year,
            month_filter=args.month,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
