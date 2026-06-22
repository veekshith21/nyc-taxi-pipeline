"""
nyc_taxi_dag.py
---------------
Airflow DAG for the NYC Taxi End-to-End Batch Pipeline.

DAG flow:
    raw_ingest >> transform >> data_quality

Schedule: daily at 3 AM UTC (after TLC typically publishes new data).

Place this file in your $AIRFLOW_HOME/dags/ folder.

Prerequisites:
    - Apache Airflow 2.x (docker-compose setup recommended)
    - Airflow connections configured:
        - spark_default  (SparkSubmitHook connection)
    - Environment variables:
        - RAW_ZONE_PATH   e.g. s3://your-bucket/raw/taxi/
        - CLEAN_ZONE_PATH e.g. s3://your-bucket/clean/taxi/
        - SOURCE_PATH     e.g. s3://your-bucket/source/taxi/
"""

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# ── Config ────────────────────────────────────────────────────────────────────
SOURCE_PATH = os.environ.get("SOURCE_PATH", "/data/source/taxi/")
RAW_ZONE_PATH = os.environ.get("RAW_ZONE_PATH", "/data/raw/taxi/")
CLEAN_ZONE_PATH = os.environ.get("CLEAN_ZONE_PATH", "/data/clean/taxi/")

PIPELINE_DIR = os.environ.get("PIPELINE_DIR", "/opt/airflow/pipeline")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
    "email": ["your-email@example.com"],  # Replace with your email
    "email_on_retry": False,
}

# ── DAG ───────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="nyc_taxi_batch_pipeline",
    description="End-to-end NYC Taxi batch pipeline: ingest → transform → quality",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 3 * * *",  # Daily at 3 AM UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["nyc-taxi", "batch", "portfolio"],
) as dag:

    # ── Task 1: Raw Ingestion ─────────────────────────────────────────────────
    raw_ingest = SparkSubmitOperator(
        task_id="raw_ingest",
        application=f"{PIPELINE_DIR}/raw_ingest.py",
        application_args=[
            "--source", SOURCE_PATH,
            "--raw-zone", RAW_ZONE_PATH,
        ],
        conn_id="spark_default",
        executor_memory="2g",
        driver_memory="1g",
        name="nyc_taxi_raw_ingest_{{ ds }}",
        verbose=False,
    )

    # ── Task 2: Transform ─────────────────────────────────────────────────────
    transform = SparkSubmitOperator(
        task_id="transform",
        application=f"{PIPELINE_DIR}/transform.py",
        application_args=[
            "--raw-zone", RAW_ZONE_PATH,
            "--clean-zone", CLEAN_ZONE_PATH,
            "--year", "{{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }}",
            "--month", "{{ macros.ds_format(ds, '%Y-%m-%d', '%-m') }}",
        ],
        conn_id="spark_default",
        executor_memory="4g",
        driver_memory="2g",
        conf={
            "spark.sql.shuffle.partitions": "100",
            "spark.sql.adaptive.enabled": "true",
        },
        name="nyc_taxi_transform_{{ ds }}",
        verbose=False,
    )

    # ── Task 3: Data Quality ──────────────────────────────────────────────────
    data_quality = BashOperator(
        task_id="data_quality",
        bash_command=(
            "python {{ params.pipeline_dir }}/data_quality.py "
            "--clean-zone {{ params.clean_zone }} "
            "--year {{ macros.ds_format(ds, '%Y-%m-%d', '%Y') }} "
            "--month {{ macros.ds_format(ds, '%Y-%m-%d', '%-m') }}"
        ),
        params={
            "pipeline_dir": PIPELINE_DIR,
            "clean_zone": CLEAN_ZONE_PATH,
        },
    )

    # ── Pipeline order ────────────────────────────────────────────────────────
    raw_ingest >> transform >> data_quality
