# NYC Taxi End-to-End Batch Pipeline

A production-style data engineering pipeline that ingests, transforms, validates, and serves NYC Taxi trip data using PySpark, Apache Airflow, and Great Expectations.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Apache Airflow DAG                        │
│                                                                  │
│   ┌─────────────┐     ┌─────────────┐     ┌─────────────────┐  │
│   │  raw_ingest │────▶│  transform  │────▶│  data_quality   │  │
│   │  (PySpark)  │     │  (PySpark)  │     │ (Gt. Expectns.) │  │
│   └─────────────┘     └─────────────┘     └─────────────────┘  │
│          │                   │                      │            │
└──────────┼───────────────────┼──────────────────────┼───────────┘
           ▼                   ▼                      ▼
     ┌──────────┐        ┌──────────┐          ┌──────────┐
     │ Raw Zone │        │Clean Zone│          │  Report  │
     │ Parquet  │        │ Parquet  │          │  (exit)  │
     │/raw/taxi/│        │/clean/   │          └──────────┘
     └──────────┘        │  trips/  │
                         │  daily_  │
                         │ summary/ │
                         └──────────┘
```

**Pipeline stages:**

1. **Raw Ingest** — reads raw CSVs, adds metadata columns (`_ingestion_timestamp`, `_source_file`, `_batch_date`), and writes partitioned Parquet to the raw zone. Never transforms source data.
2. **Transform** — deduplicates, casts types, filters invalid rows, computes daily aggregations and 7-day rolling revenue averages. Writes to the clean zone.
3. **Data Quality** — runs 8 Great Expectations checks (row counts, nulls, value ranges, date validity). Fails the pipeline and triggers an email alert if any check fails.

---

## Tech Stack

| Tool | Purpose |
|---|---|
| PySpark 3.x | Distributed data processing |
| Apache Airflow 2.x | Pipeline orchestration & scheduling |
| Great Expectations | Data quality validation |
| Parquet + Snappy | Columnar storage format |
| MinIO (local) / AWS S3 (cloud) | Object storage |

---

## Dataset

**NYC TLC Trip Record Data** — Yellow Taxi, 2019–2023  
Source: [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

Download the Parquet files directly:
```bash
# Example: download 2023 yellow taxi data
wget https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet
```

The dataset contains ~3M rows/month with fields including pickup/dropoff times, trip distance, fare amount, passenger count, and pickup/dropoff location IDs.

**Known data quality issues handled by this pipeline:**
- Null fare amounts and timestamps
- Negative trip distances and fares
- Future pickup dates
- Duplicate trip records
- Invalid location IDs (outside 1–265 range)

---

## Project Structure

```
nyc-taxi-pipeline/
├── dags/
│   └── nyc_taxi_dag.py        # Airflow DAG definition
├── pipeline/
│   ├── raw_ingest.py          # Stage 1: raw ingestion
│   ├── transform.py           # Stage 2: cleaning + aggregation
│   └── data_quality.py        # Stage 3: GE validation
├── docker-compose.yml         # Airflow + MinIO local setup
├── requirements.txt
└── README.md
```

---

## Local Setup

### Prerequisites

- Docker + Docker Compose
- Python 3.9+
- Java 11 (required by PySpark)

### 1. Clone and install

```bash
git clone https://github.com/YOUR_USERNAME/nyc-taxi-pipeline.git
cd nyc-taxi-pipeline
pip install -r requirements.txt
```

### 2. Start Airflow + MinIO via Docker

```bash
docker-compose up -d
```

- Airflow UI: http://localhost:8080 (admin / admin)
- MinIO UI: http://localhost:9001 (minioadmin / minioadmin)

### 3. Create MinIO buckets

```bash
# Install MinIO client
mc alias set local http://localhost:9000 minioadmin minioadmin
mc mb local/nyc-taxi-source
mc mb local/nyc-taxi-raw
mc mb local/nyc-taxi-clean
```

### 4. Upload source data

```bash
mc cp yellow_tripdata_2023-01.parquet local/nyc-taxi-source/taxi/
```

### 5. Run the pipeline manually

```bash
# Stage 1
spark-submit pipeline/raw_ingest.py \
  --source s3a://nyc-taxi-source/taxi/ \
  --raw-zone s3a://nyc-taxi-raw/taxi/

# Stage 2
spark-submit pipeline/transform.py \
  --raw-zone s3a://nyc-taxi-raw/taxi/ \
  --clean-zone s3a://nyc-taxi-clean/taxi/ \
  --year 2023 --month 1

# Stage 3
python pipeline/data_quality.py \
  --clean-zone s3a://nyc-taxi-clean/taxi/ \
  --year 2023 --month 1
```

### 6. Trigger via Airflow

Copy the DAG to Airflow's dags folder and trigger it from the UI, or:

```bash
airflow dags trigger nyc_taxi_batch_pipeline
```

---

## Output Schema

### `clean/trips/` (partitioned by `trip_year` / `trip_month`)

| Column | Type | Description |
|---|---|---|
| `pickup_datetime` | timestamp | Trip start time |
| `dropoff_datetime` | timestamp | Trip end time |
| `trip_distance` | double | Miles traveled |
| `fare_amount` | double | Base fare (USD) |
| `total_amount` | double | Total charged (USD) |
| `passenger_count` | int | Number of passengers |
| `PULocationID` | int | Pickup zone (1–265) |
| `DOLocationID` | int | Dropoff zone (1–265) |
| `trip_date` | date | Date of pickup |
| `trip_year` | int | Partition column |
| `trip_month` | int | Partition column |

### `clean/daily_summary/` (partitioned by `trip_year` / `trip_month`)

| Column | Type | Description |
|---|---|---|
| `trip_date` | date | Date |
| `total_trips` | long | Number of trips |
| `total_fare` | double | Sum of base fares (USD) |
| `total_revenue` | double | Sum of total amounts (USD) |
| `avg_distance_miles` | double | Mean trip distance |
| `avg_passengers` | double | Mean passenger count |
| `avg_fare` | double | Mean fare amount |
| `rolling_7d_avg_revenue` | double | 7-day rolling average of total revenue |

---

## Data Quality Checks

The pipeline runs 8 checks via Great Expectations. If any check fails, the Airflow task exits with code 1 and triggers an email alert.

| Check | Rule |
|---|---|
| Row count | Between 10,000 and 10,000,000 rows |
| `fare_amount` not null | No nulls allowed |
| `total_amount` not null | No nulls allowed |
| `pickup_datetime` not null | No nulls allowed |
| `dropoff_datetime` not null | No nulls allowed |
| `fare_amount` range | Between $0.01 and $5,000 |
| `trip_distance` range | Between 0.01 and 500 miles |
| `passenger_count` range | Between 1 and 8 |
| No future dates | `trip_date` ≤ today |
| Valid location IDs | `PULocationID` and `DOLocationID` in 1–265 |

---

## Key Design Decisions

**Why append to raw, overwrite clean?**  
Raw zone is an audit trail — we never modify it. If the transform logic has a bug, we reprocess from raw without re-calling the source. Clean zone is safe to overwrite per partition.

**How to handle late-arriving data?**  
Add a `_watermark` column with the batch date. For late records, re-run the transform job with `--year` and `--month` pointing to the affected partition. Only that partition is overwritten.

**Why 100 shuffle partitions instead of Spark's default 200?**  
For monthly taxi data (~3M rows), 200 partitions produces too many small files. 100 is a better fit. For the full multi-year dataset, tune this up. Use `spark.sql.adaptive.enabled=true` to let Spark auto-coalesce.

---

## requirements.txt

```
pyspark==3.5.0
apache-airflow==2.8.0
apache-airflow-providers-apache-spark==4.7.0
great-expectations==0.18.0
boto3==1.34.0
```
