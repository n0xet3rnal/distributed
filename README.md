[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/pesOmrUm)

# DA5402 Assignment 8 — Distributed NYC Taxi Pipeline: Spark vs Ray

Implements an identical large-scale data preprocessing pipeline in both **Apache Spark** and **Ray Data**, deployed across a 2-node cluster. Benchmarks execution time, resource utilization, and UDF overhead between the two frameworks on ~60 million rows of NYC Yellow Taxi trip data.

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Repository Structure](#2-repository-structure)
3. [Input Data](#3-input-data)
4. [Pipeline Description](#4-pipeline-description)
5. [Framework Comparison Design](#5-framework-comparison-design)
6. [Infrastructure](#6-infrastructure)
7. [Configuration Reference](#7-configuration-reference)
8. [Monitoring Stack](#8-monitoring-stack)
9. [Dependencies](#9-dependencies)
10. [Output Artifacts](#10-output-artifacts)
11. [Metrics and Benchmarking](#11-metrics-and-benchmarking)

---

## 1. Project Overview

The assignment benchmarks two distributed data processing frameworks on an identical pipeline:

| Dimension | Apache Spark (PySpark) | Ray (Ray Data) |
|---|---|---|
| Execution model | JVM-based DAG engine, Python via Py4J bridge | Python-native actor model, no JVM |
| API | `pyspark.sql.SparkSession`, DataFrame API | `ray.data.Dataset`, `map_batches` |
| UDF execution | Python serialized through JVM via Py4J (overhead) | Pure Python functions, no serialization layer |
| Cluster mode | Standalone Master/Worker | GCS Head/Worker nodes |
| Join strategy | `F.broadcast()` hint on small table | `ray.put()` into object store, fetched per batch |

The central question: **how much slower is Spark's JVM-bridged Python UDF compared to Ray's native Python UDF** when processing the same 60M-row dataset?

---

## 2. Repository Structure

```
assignment-8-n0xet3rnal/
│
├── spark_clean.py          # Spark pipeline: ingestion → cleanse → join → UDF → export
├── ray_clean.py            # Ray pipeline: identical logic, Ray Data API
├── push_metrics.py         # Pushes timing/resource metrics to Prometheus Pushgateway
├── benchmark.py            # Loads both metrics JSONs, prints table, saves charts
├── fetch_zone_lookup.py    # One-time download of taxi zone lookup CSV
│
├── setup_master.sh         # Starts Spark Master + Ray Head Node on this machine
├── run_spark.sh            # spark-submit wrapper (sets env, calls spark-submit)
├── run_ray.sh              # python wrapper for the Ray pipeline
├── install_spark.sh        # Downloads/extracts Apache Spark 3.5.3 binary (~382 MB)
├── sync_worker.sh          # rsync project + data to worker node over SSH
│
├── requirements.txt        # All Python dependencies
├── taxi_zone_lookup.csv    # 265-row NYC taxi zone dimension table (downloaded)
│
├── data/                   # Input Parquet files — gitignored, ~973 MB total
│   ├── yellow_tripdata_2025-01.parquet
│   │   ...
│   └── yellow_tripdata_2026-03.parquet
│
├── output_spark/           # Written by spark_clean.py — gitignored
│   ├── trips_clean/        # Cleaned + enriched trip records (partitioned Parquet)
│   └── hourly_stats/       # 24-row per-hour aggregation (Parquet)
│
├── output_ray/             # Written by ray_clean.py — gitignored
│   ├── trips_clean/
│   └── hourly_stats/
│
├── metrics/                # Benchmark results
│   ├── spark_metrics.json  # Timing + resource numbers from Spark run
│   ├── ray_metrics.json    # Timing + resource numbers from Ray run
│   └── benchmark_comparison.png  # Generated chart
│
└── monitoring/             # Prometheus + Grafana Docker Compose stack
    ├── docker-compose.yml
    ├── setup_monitoring.sh
    ├── prometheus/
    │   └── prometheus.yml
    └── grafana/
        ├── dashboards/
        │   └── pipeline_benchmarks.json   # Pre-built benchmark dashboard
        └── provisioning/
            ├── datasources/ds.yml
            └── dashboards/dashboard_provider.yml
```

---

## 3. Input Data

### Source
NYC TLC Yellow Taxi Trip Records — monthly Parquet files.

### Dataset Summary

| Property | Value |
|---|---|
| Files | 15 monthly files: Jan 2025 – Mar 2026 |
| Total rows | 59,799,808 (~60 million) |
| Total size on disk | ~973 MB |
| Per-file size | 56 MB – 74 MB |
| Per-file rows | ~3.5 – 4.2 million |
| Format | Apache Parquet (columnar, snappy-compressed) |

### Schema (20 columns)

| Column | Type | Description |
|---|---|---|
| `VendorID` | int32 | Taxi vendor (1 = Creative Mobile, 2 = VeriFone) |
| `tpep_pickup_datetime` | timestamp[us] | Trip start |
| `tpep_dropoff_datetime` | timestamp[us] | Trip end |
| `passenger_count` | int64 | Passengers (nullable) |
| `trip_distance` | double | Distance in miles |
| `RatecodeID` | int64 | Rate code (1=Standard, 2=JFK, 3=Newark…) |
| `store_and_fwd_flag` | string | Whether record was held before forwarding |
| `PULocationID` | int32 | Pickup taxi zone ID (1–265) |
| `DOLocationID` | int32 | Dropoff taxi zone ID (1–265) |
| `payment_type` | int64 | Payment method (1=Credit, 2=Cash…) |
| `fare_amount` | double | Metered fare (USD) |
| `extra` | double | Extras and surcharges |
| `mta_tax` | double | MTA tax ($0.50) |
| `tip_amount` | double | Tip (credit card only) |
| `tolls_amount` | double | Bridge/tunnel tolls |
| `improvement_surcharge` | double | Improvement surcharge ($0.30) |
| `total_amount` | double | Total charged to passenger |
| `congestion_surcharge` | double | NYC congestion pricing surcharge |
| `Airport_fee` | double | JFK/LGA airport pickup fee |
| `cbd_congestion_fee` | double | Central Business District fee |

### Zone Lookup (`taxi_zone_lookup.csv`)
265 rows mapping `LocationID` → `Borough`, `Zone`, `service_zone`. Used in the broadcast join step to annotate trips with human-readable pickup and dropoff location names.

---

## 4. Pipeline Description

Both `spark_clean.py` and `ray_clean.py` implement **identical logic** in 6 steps. API calls differ; the data transformations are the same.

### Step 1 — Ingestion
Load all `.parquet` files from `DATA_DIR` into a distributed dataset, then count rows.

- **Spark**: `spark.read.parquet(DATA_DIR)` — reads directory, infers schema from Parquet metadata, creates a lazy DataFrame.
- **Ray**: `ray.data.read_parquet(file_list)` — reads explicit file list into a `Dataset` of Arrow record batches.

### Step 2 — Cleansing
Run in parallel across all partitions/batches.

1. **Null drop** on key columns: `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `trip_distance`, `PULocationID`, `DOLocationID`, `fare_amount`, `total_amount`
2. **Deduplication**: exact duplicate rows removed
3. **Validity filters**: drop rows where `trip_distance ≤ 0`, `fare_amount ≤ 0`, or `dropoff ≤ pickup`
4. **Derived column** `trip_duration_sec`: `(dropoff − pickup)` in seconds
5. **Derived column** `pickup_hour`: hour-of-day from pickup timestamp (0–23)

### Step 3 — Heavy Join (Zone Enrichment)
Left join the zone lookup table on `PULocationID` (pickup) and again on `DOLocationID` (dropoff), adding `PU_Borough`, `PU_Zone`, `DO_Borough`, `DO_Zone` to every row.

- **Spark**: `F.broadcast(zone_df)` — optimizer broadcasts the 265-row table to every executor, avoiding a shuffle join.
- **Ray**: `ray.put(zone_pd)` — stores the Pandas DataFrame in the Ray object store once; every batch worker calls `ray.get(zone_ref)` to retrieve a shared in-memory copy. Equivalent broadcast with zero additional copies.

Applied to ~60M rows twice — this is the most data-heavy step.

### Step 4 — Python UDF: Average Speed
**The key step for the JVM overhead comparison.**

Formula: `avg_speed_mph = trip_distance / (trip_duration_sec / 3600.0)`

- **Spark**: `F.udf(fn, DoubleType())` — every row crosses the JVM→Python boundary via Py4J. The executor serializes each row, sends to a Python subprocess, runs the function, deserializes the result back into the JVM. At 60M rows this serialization round-trip is measurable.
- **Ray**: `map_batches(compute_avg_speed, batch_format="pandas")` — the function receives a whole Pandas DataFrame partition, computes via `numpy.where` vectorization, returns the modified DataFrame. Pure Python, zero JVM involvement.

After the UDF, rows where `avg_speed_mph ≤ 0` are filtered.

### Step 5 — Aggregation (per hour)
Group by `pickup_hour` and compute:

| Output Column | Aggregation |
|---|---|
| `avg_speed_mph` | mean |
| `avg_distance_miles` | mean of `trip_distance` |
| `avg_duration_sec` | mean of `trip_duration_sec` |
| `trip_count` | count |
| `avg_fare` | mean of `fare_amount` |

### Step 6 — Export
Write two Parquet outputs:
- **`trips_clean/`** — all cleaned, enriched, speed-annotated trip records
- **`hourly_stats/`** — 24-row aggregated table

---

## 5. Framework Comparison Design

### Timing methodology
Each pipeline records `time.perf_counter()` boundaries around each phase. A background thread samples `psutil` CPU and RSS memory every 0.5 seconds and tracks peak values.

| Metric | Description |
|---|---|
| `wall_total_sec` | End-to-end from session init to last file written |
| `ingest_sec` | Load all Parquet files + count rows |
| `clean_sec` | Null drop, dedup, filter, add duration/hour columns |
| `join_sec` | Both pickup + dropoff zone joins |
| `udf_sec` | Avg-speed UDF + filter + per-hour aggregation |
| `export_sec` | Write trips_clean + hourly_stats |
| `peak_cpu_pct` | Peak CPU% on driver/head node |
| `peak_mem_mb` | Peak RSS memory (MB) on driver/head node |

### UDF overhead rationale

Spark's Python UDF execution path per row:
```
JVM Executor → pickle row → send to Python worker subprocess
  → execute Python function → pickle result → return to JVM
```
Ray's `map_batches` execution path per partition:
```
Ray worker process → call Python function with Pandas DataFrame → return DataFrame
```
The `udf_sec` values from both runs directly quantify this overhead difference at scale.

---

## 6. Infrastructure

### Master Node (this machine)

| Property | Value |
|---|---|
| Hostname | `paladin` |
| IP address | `192.168.0.181` |
| OS | Ubuntu 24.04 LTS (Linux 6.17.0-22-generic) |
| CPU | 16 cores |
| RAM | 30 GB |
| Disk | 938 GB NVMe |
| Python | 3.13.12 (Miniconda3) |
| Java | OpenJDK 17.0.18 (`/usr/lib/jvm/java-17-openjdk-amd64`) |
| Docker | 29.3.1 |
| Spark binary | 3.5.3 at `~/spark-3.5.3-bin-hadoop3` (symlinked as `~/spark`) |
| PySpark (pip) | 3.5.3 |
| Ray (pip) | 2.55.1 |

### Port Reference

| Port | Service | Access |
|---|---|---|
| 7077 | Spark Master (cluster comms) | Worker needs this to register |
| 8080 | Spark Master Web UI | `http://192.168.0.181:8080` |
| 6379 | Ray GCS (cluster comms) | Worker needs this to join |
| 8265 | Ray Dashboard | `http://192.168.0.181:8265` |
| 10001 | Ray Client API | `ray://192.168.0.181:10001` |
| 9090 | Prometheus | `http://192.168.0.181:9090` |
| 3000 | Grafana | `http://192.168.0.181:3000` (admin/admin) |
| 9091 | Pushgateway | `http://192.168.0.181:9091` |
| 9100 | Node Exporter (master) | `http://192.168.0.181:9100/metrics` |
| 9100 | Node Exporter (worker) | Scraped by Prometheus from worker IP |

### Worker Node Requirements
- Java 17+ installed
- Python 3.10+ with pip
- `requirements.txt` installed
- Spark 3.5.3 binary extracted (`install_spark.sh`)
- Ports 9100 accessible from master (node exporter scraping)
- SSH access from master (for `sync_worker.sh`)
- Same path to project directory as master (`~/assignment-8/`)

---

## 7. Configuration Reference

All runtime configuration is through environment variables.

### `spark_clean.py`

| Variable | Default | Description |
|---|---|---|
| `SPARK_MASTER` | `local[*]` | Spark master URL. Use `spark://192.168.0.181:7077` for cluster. |
| `DATA_DIR` | `./data` | Directory with input `.parquet` files |
| `OUTPUT_DIR` | `./output_spark` | Where to write output Parquet |
| `ZONE_CSV` | `./taxi_zone_lookup.csv` | Zone dimension table path |
| `PUSHGATEWAY_URL` | `localhost:9091` | Prometheus Pushgateway `host:port` |

### `ray_clean.py`

| Variable | Default | Description |
|---|---|---|
| `RAY_HEAD_ADDRESS` | `auto` | Ray address. `auto` = connect to existing local cluster. |
| `DATA_DIR` | `./data` | Directory with input `.parquet` files |
| `OUTPUT_DIR` | `./output_ray` | Where to write output Parquet |
| `ZONE_CSV` | `./taxi_zone_lookup.csv` | Zone dimension table path |
| `PUSHGATEWAY_URL` | `localhost:9091` | Prometheus Pushgateway `host:port` |

### Spark executor resource config (`run_spark.sh`)

```
--driver-memory   4g       JVM heap for the driver process
--executor-memory 4g       JVM heap per executor
--executor-cores  4        CPU cores per executor
spark.sql.shuffle.partitions=200
```

Adjust these based on the available RAM and core count of your worker nodes.

---

## 8. Monitoring Stack

Defined in `monitoring/docker-compose.yml`. Runs on the master node.

### Containers

| Container | Image | Port | Role |
|---|---|---|---|
| `prometheus` | `prom/prometheus:v2.52.0` | 9090 | Scrapes all targets every 5s; 7-day TSDB retention |
| `grafana` | `grafana/grafana:10.4.3` | 3000 | Auto-provisioned dashboard (admin / admin) |
| `pushgateway` | `prom/pushgateway:v1.8.0` | 9091 | Receives batch-push metrics from pipeline scripts |
| `node_exporter` | `prom/node-exporter:v1.8.1` | 9100 | Exposes CPU, mem, disk, network from master host |

### Metrics pushed by pipeline scripts

| Metric name | Labels | Value |
|---|---|---|
| `pipeline_execution_seconds` | `framework={spark\|ray}`, `phase` | Seconds |
| `pipeline_peak_cpu_percent` | `framework` | % |
| `pipeline_peak_memory_mb` | `framework` | MB |

Phases: `total`, `ingest`, `clean`, `join`, `udf`, `export`

### Grafana Dashboard (`pipeline_benchmarks.json`)
Auto-provisioned at startup. Panels:
- **Stat panels**: Spark total, Ray total, Spark UDF, Ray UDF, UDF speedup ratio
- **Horizontal bar chart**: Per-phase breakdown, Spark vs Ray
- **Table**: Full metrics table
- **Time series**: CPU%, Memory%, Network I/O, Disk I/O — per node (master and worker)

---

## 9. Dependencies

### Python packages

| Package | Min version | Role |
|---|---|---|
| `pyspark` | 3.5.3 | Spark Python API |
| `ray[data]` | 2.40.0 | Ray cluster + Ray Data pipeline |
| `pyarrow` | 14.0.0 | Parquet I/O for both frameworks |
| `pandas` | 2.0.0 | Batch UDFs (Ray), zone join in Spark |
| `numpy` | 1.26.0 | Vectorised speed UDF in Ray |
| `psutil` | 5.9.0 | CPU/memory sampling |
| `matplotlib` | 3.8.0 | Benchmark charts |
| `seaborn` | 0.13.0 | Chart styling |
| `prometheus_client` | 0.20.0 | Pushgateway metric push |
| `requests` | 2.31.0 | HTTP utilities |

### System

| Requirement | Where needed | Notes |
|---|---|---|
| Java 17+ | Master + Worker | Required for Spark JVM processes |
| Docker + Compose | Master only | Monitoring stack |
| wget | Master + Worker | `install_spark.sh` download |
| rsync + ssh | Master → Worker | `sync_worker.sh` |

### Spark Binary
The `pyspark` pip package does **not** bundle `start-master.sh` / `start-worker.sh`. A full Apache Spark 3.5.3 binary distribution (~382 MB) is required on both nodes. `install_spark.sh` downloads it automatically if not already present.

---

## 10. Output Artifacts

### `trips_clean/` (Parquet, partitioned)
Cleaned + enriched trip records. Adds to the original 20 columns:

| Added Column | Type | Description |
|---|---|---|
| `trip_duration_sec` | double | Trip length in seconds |
| `pickup_hour` | int | Hour of day at pickup (0–23) |
| `PU_Borough` | string | Pickup borough |
| `PU_Zone` | string | Pickup zone name |
| `DO_Borough` | string | Dropoff borough |
| `DO_Zone` | string | Dropoff zone name |
| `avg_speed_mph` | double | Average speed for the trip |

### `hourly_stats/` (Parquet, 24 rows)

| Column | Description |
|---|---|
| `pickup_hour` | 0–23 |
| `avg_speed_mph` | Mean speed across all trips in that hour |
| `avg_distance_miles` | Mean trip distance |
| `avg_duration_sec` | Mean trip duration |
| `trip_count` | Number of valid trips |
| `avg_fare` | Mean fare amount |

### `metrics/spark_metrics.json` / `metrics/ray_metrics.json`
Written at the end of each pipeline run. Feed into `benchmark.py`.

### `metrics/benchmark_comparison.png`
Two-panel chart:
- Left panel: grouped bar chart, all phases, Spark (orange) vs Ray (blue)
- Right panel: zoomed UDF-time comparison with label highlighting JVM vs Python-native

---

## 11. Metrics and Benchmarking

After both pipelines have completed, generate the comparison:

```bash
python3 benchmark.py
```

This prints a formatted table and saves `metrics/benchmark_comparison.png`. Example output structure:

```
╔══════════════════════════════════════════════════════════╗
║            Benchmark Comparison                         ║
╠══════════════════════════╦═══════════╦═══════════╦══════╣
║ Phase                    ║ Spark (s) ║  Ray (s)  ║  Δ%  ║
╠══════════════════════════╬═══════════╬═══════════╬══════╣
║ Ingestion                ║    xx.xxx ║    xx.xxx ║      ║
║ Cleansing                ║    xx.xxx ║    xx.xxx ║      ║
║ Join                     ║    xx.xxx ║    xx.xxx ║      ║
║ UDF                      ║    xx.xxx ║    xx.xxx ║      ║  ← key metric
║ Export                   ║    xx.xxx ║    xx.xxx ║      ║
║ TOTAL                    ║    xx.xxx ║    xx.xxx ║      ║
╠══════════════════════════╬═══════════╬═══════════╬══════╣
║ Peak CPU (%)             ║      xx.x ║      xx.x ║      ║
║ Peak Memory (MB)         ║      xx.x ║      xx.x ║      ║
╚══════════════════════════╩═══════════╩═══════════╩══════╝
```

`Δ%` = `(Ray − Spark) / Spark × 100`. Negative means Ray was faster for that phase.

The Grafana dashboard at `http://192.168.0.181:3000` shows the same data as live time series and bar charts, updated automatically as metrics are pushed.
