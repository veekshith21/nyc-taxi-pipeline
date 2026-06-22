"""
data_quality.py
---------------
Stage 3 of the NYC Taxi Batch Pipeline.

Runs Great Expectations checks against the clean Parquet output.
Fails loudly (non-zero exit) if any expectation is violated so the
Airflow DAG marks the task as failed and sends an alert.

Usage:
    python data_quality.py \
        --clean-zone s3://your-bucket/clean/taxi/ \
        --year 2023 --month 1

Install:
    pip install great-expectations pyspark
"""

import argparse
import sys
import json
from datetime import date

from pyspark.sql import SparkSession
import great_expectations as ge
from great_expectations.dataset import SparkDFDataset


def get_args():
    parser = argparse.ArgumentParser(description="NYC Taxi Data Quality Checks")
    parser.add_argument("--clean-zone", required=True)
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True)
    return parser.parse_args()


def create_spark_session():
    return (
        SparkSession.builder
        .appName("nyc_taxi_data_quality")
        .getOrCreate()
    )


def run_checks(spark, clean_zone: str, check_year: int, check_month: int):
    trips_path = f"{clean_zone}/trips/trip_year={check_year}/trip_month={check_month}/"
    daily_path = f"{clean_zone}/daily_summary/"

    print(f"[data_quality] Loading clean trips from: {trips_path}")
    trips_df = spark.read.parquet(trips_path)

    print(f"[data_quality] Row count: {trips_df.count():,}")

    # Wrap in Great Expectations SparkDFDataset
    ge_df = SparkDFDataset(trips_df)

    results = []

    # ── 1. Row count sanity check ──────────────────────────────────────────────
    # NYC Taxi typically has 2M+ rows per month. Adjust min_value to your dataset.
    result = ge_df.expect_table_row_count_to_be_between(min_value=10_000, max_value=10_000_000)
    results.append(("Row count in expected range", result["success"]))

    # ── 2. No nulls in critical columns ───────────────────────────────────────
    for col_name in ["fare_amount", "total_amount", "pickup_datetime", "dropoff_datetime"]:
        result = ge_df.expect_column_values_to_not_be_null(col_name)
        results.append((f"No nulls in {col_name}", result["success"]))

    # ── 3. fare_amount always positive ────────────────────────────────────────
    result = ge_df.expect_column_values_to_be_between("fare_amount", min_value=0.01, max_value=5000)
    results.append(("fare_amount within valid range", result["success"]))

    # ── 4. trip_distance always positive ──────────────────────────────────────
    result = ge_df.expect_column_values_to_be_between("trip_distance", min_value=0.01, max_value=500)
    results.append(("trip_distance within valid range", result["success"]))

    # ── 5. passenger_count in valid range ────────────────────────────────────
    result = ge_df.expect_column_values_to_be_between("passenger_count", min_value=1, max_value=8)
    results.append(("passenger_count in 1–8 range", result["success"]))

    # ── 6. No future dates ────────────────────────────────────────────────────
    today_str = date.today().isoformat()
    result = ge_df.expect_column_values_to_be_between(
        "trip_date",
        min_value="2009-01-01",
        max_value=today_str,
        parse_strings_as_datetimes=True,
    )
    results.append(("No future trip dates", result["success"]))

    # ── 7. PULocationID is a known zone (1–265 for NYC) ──────────────────────
    result = ge_df.expect_column_values_to_be_between("PULocationID", min_value=1, max_value=265)
    results.append(("PULocationID in valid zone range", result["success"]))

    # ── 8. DOLocationID is a known zone ───────────────────────────────────────
    result = ge_df.expect_column_values_to_be_between("DOLocationID", min_value=1, max_value=265)
    results.append(("DOLocationID in valid zone range", result["success"]))

    # ── Print results ─────────────────────────────────────────────────────────
    print("\n" + "=" * 60)
    print(f"DATA QUALITY REPORT — {check_year}-{check_month:02d}")
    print("=" * 60)

    all_passed = True
    for check_name, passed in results:
        status = "PASS" if passed else "FAIL"
        icon = "✓" if passed else "✗"
        print(f"  {icon} [{status}] {check_name}")
        if not passed:
            all_passed = False

    print("=" * 60)

    if all_passed:
        print("All checks passed.")
    else:
        print("One or more checks FAILED. Pipeline will halt.")

    return all_passed


def main():
    args = get_args()
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        passed = run_checks(spark, args.clean_zone, args.year, args.month)
    finally:
        spark.stop()

    # Non-zero exit causes Airflow to mark this task as failed
    if not passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
