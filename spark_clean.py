"""
spark_clean.py — NYC Taxi pipeline (PySpark, standalone cluster)

Usage:
    spark-submit --master spark://MASTER_IP:7077 spark_clean.py
    # or locally:
    python spark_clean.py

Environment variables:
    SPARK_MASTER      spark://MASTER_IP:7077  (default: local[*])
    DATA_DIR          path to parquet files   (default: ./data)
    OUTPUT_DIR        where to write output   (default: ./output_spark)
    PUSHGATEWAY_URL   host:port               (default: localhost:9091)
"""

import os
import time
import threading
import json

import psutil
from push_metrics import push as push_metrics
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
import pandas as pd

# ── Config ────────────────────────────────────────────────────────────────────
SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[*]")
DATA_DIR     = os.environ.get("DATA_DIR",    "./data")
OUTPUT_DIR   = os.environ.get("OUTPUT_DIR",  "./output_spark")
ZONE_CSV     = os.environ.get("ZONE_CSV",    "./taxi_zone_lookup.csv")

# ── Resource sampler (background thread) ──────────────────────────────────────
class ResourceSampler:
    def __init__(self, interval=0.5):
        self.interval = interval
        self._stop = threading.Event()
        self.peak_cpu   = 0.0
        self.peak_mem   = 0.0          # MB
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self._thread.start()
        return self

    def stop(self):
        self._stop.set()
        self._thread.join()

    def _run(self):
        while not self._stop.is_set():
            cpu = psutil.cpu_percent(interval=None)
            mem = psutil.Process().memory_info().rss / 1024 / 1024
            self.peak_cpu = max(self.peak_cpu, cpu)
            self.peak_mem = max(self.peak_mem, mem)
            time.sleep(self.interval)


# ── Python UDF: average speed (mph) ──────────────────────────────────────────
def _avg_speed_fn(distance, duration_sec):
    """distance (miles) / duration (hours) → mph; returns 0.0 for invalid rows."""
    try:
        if duration_sec is None or duration_sec <= 0 or distance is None or distance < 0:
            return 0.0
        return float(distance) / (float(duration_sec) / 3600.0)
    except Exception:
        return 0.0

avg_speed_udf = F.udf(_avg_speed_fn, DoubleType())


def main():
    sampler = ResourceSampler().start()
    wall_start = time.perf_counter()

    # ── 1. Spark session ──────────────────────────────────────────────────────
    spark = (
        SparkSession.builder
        .appName("NYC-Taxi-Spark-Pipeline")
        .master(SPARK_MASTER)
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.driver.memory", "4g")
        .config("spark.executor.memory", "4g")
        .config("spark.executor.cores", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── 2. Ingestion ──────────────────────────────────────────────────────────
    t_ingest = time.perf_counter()
    trips = spark.read.parquet(DATA_DIR)
    print(f"[spark] Loaded {trips.count():,} rows from {DATA_DIR}")
    t_ingest = time.perf_counter() - t_ingest

    # ── 3. Cleansing ─────────────────────────────────────────────────────────
    t_clean = time.perf_counter()
    key_cols = [
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "trip_distance", "PULocationID", "DOLocationID",
        "fare_amount", "total_amount",
    ]
    trips = trips.dropna(subset=key_cols)
    trips = trips.dropDuplicates()

    # Ensure timestamps are proper TimestampType (not strings)
    trips = (
        trips
        .withColumn("tpep_pickup_datetime",  F.to_timestamp("tpep_pickup_datetime"))
        .withColumn("tpep_dropoff_datetime", F.to_timestamp("tpep_dropoff_datetime"))
    )

    # Remove obviously bad rows
    trips = trips.filter(
        (F.col("trip_distance") > 0) &
        (F.col("fare_amount")   > 0) &
        (F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
    )

    # Compute trip duration in seconds
    trips = trips.withColumn(
        "trip_duration_sec",
        (F.unix_timestamp("tpep_dropoff_datetime") -
         F.unix_timestamp("tpep_pickup_datetime")).cast("double")
    )
    t_clean = time.perf_counter() - t_clean

    # ── 4. Transformation — Heavy Join ────────────────────────────────────────
    t_join = time.perf_counter()

    # Load (or generate) zone lookup
    if os.path.exists(ZONE_CSV):
        zone_pd = pd.read_csv(ZONE_CSV)
    else:
        # Minimal synthetic lookup so the script always works standalone
        zone_pd = pd.DataFrame({
            "LocationID":    range(1, 266),
            "Borough":       ["Unknown"] * 265,
            "Zone":          [f"Zone_{i}" for i in range(1, 266)],
            "service_zone":  ["Boro Taxi"] * 265,
        })

    zone_df = spark.createDataFrame(zone_pd)

    # Broadcast the small dimension table for efficiency
    trips = (
        trips.join(
            F.broadcast(zone_df.withColumnRenamed("LocationID", "PULocationID")
                               .withColumnRenamed("Borough",    "PU_Borough")
                               .withColumnRenamed("Zone",       "PU_Zone")
                               .drop("service_zone")),
            on="PULocationID", how="left"
        ).join(
            F.broadcast(zone_df.withColumnRenamed("LocationID", "DOLocationID")
                               .withColumnRenamed("Borough",    "DO_Borough")
                               .withColumnRenamed("Zone",       "DO_Zone")
                               .drop("service_zone")),
            on="DOLocationID", how="left"
        )
    )
    t_join = time.perf_counter() - t_join

    # ── 5. Transformation — UDF (avg speed per trip) ─────────────────────────
    t_udf = time.perf_counter()
    trips = trips.withColumn(
        "avg_speed_mph",
        avg_speed_udf(F.col("trip_distance"), F.col("trip_duration_sec"))
    )
    trips = trips.filter(F.col("avg_speed_mph") > 0)

    # Add hour-of-day and compute per-hour aggregation
    trips = trips.withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))

    hourly_stats = (
        trips.groupBy("pickup_hour")
        .agg(
            F.avg("avg_speed_mph").alias("avg_speed_mph"),
            F.avg("trip_distance").alias("avg_distance_miles"),
            F.avg("trip_duration_sec").alias("avg_duration_sec"),
            F.count("*").alias("trip_count"),
            F.avg("fare_amount").alias("avg_fare"),
        )
        .orderBy("pickup_hour")
    )
    t_udf = time.perf_counter() - t_udf

    # ── 6. Export ────────────────────────────────────────────────────────────
    t_export = time.perf_counter()
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    trips.write.mode("overwrite").parquet(os.path.join(OUTPUT_DIR, "trips_clean"))
    hourly_stats.write.mode("overwrite").parquet(os.path.join(OUTPUT_DIR, "hourly_stats"))
    t_export = time.perf_counter() - t_export

    wall_total = time.perf_counter() - wall_start
    sampler.stop()

    # ── 7. Metrics ────────────────────────────────────────────────────────────
    metrics = {
        "framework":        "spark",
        "spark_master":     SPARK_MASTER,
        "wall_total_sec":   round(wall_total, 3),
        "ingest_sec":       round(t_ingest,   3),
        "clean_sec":        round(t_clean,    3),
        "join_sec":         round(t_join,     3),
        "udf_sec":          round(t_udf,      3),
        "export_sec":       round(t_export,   3),
        "peak_cpu_pct":     round(sampler.peak_cpu, 1),
        "peak_mem_mb":      round(sampler.peak_mem, 1),
    }

    os.makedirs("./metrics", exist_ok=True)
    with open("./metrics/spark_metrics.json", "w") as fh:
        json.dump(metrics, fh, indent=2)

    print("\n=== Spark Pipeline Metrics ===")
    for k, v in metrics.items():
        print(f"  {k:25s}: {v}")

    push_metrics(metrics)
    spark.stop()


if __name__ == "__main__":
    main()
