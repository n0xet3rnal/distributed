"""
ray_clean.py — NYC Taxi pipeline (Ray Data, distributed cluster)

Usage:
    # On a live Ray cluster (head already started):
    python ray_clean.py

Environment variables:
    RAY_HEAD_ADDRESS   e.g. ray://MASTER_IP:10001  or  auto  (default: auto)
    DATA_DIR           path to parquet files        (default: ./data)
    OUTPUT_DIR         where to write output        (default: ./output_ray)
    PUSHGATEWAY_URL    host:port                    (default: localhost:9091)
"""

import os
import time
import threading
import json

import psutil
import numpy as np
import pandas as pd
import ray
import ray.data
from push_metrics import push as push_metrics

# ── Config ────────────────────────────────────────────────────────────────────
RAY_HEAD   = os.environ.get("RAY_HEAD_ADDRESS", "auto")
DATA_DIR   = os.environ.get("DATA_DIR",         "./data")
OUTPUT_DIR = os.environ.get("OUTPUT_DIR",        "./output_ray")
ZONE_CSV   = os.environ.get("ZONE_CSV",          "./taxi_zone_lookup.csv")

# ── Resource sampler ──────────────────────────────────────────────────────────
class ResourceSampler:
    def __init__(self, interval=0.5):
        self.interval = interval
        self._stop = threading.Event()
        self.peak_cpu = 0.0
        self.peak_mem = 0.0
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


# ── Python UDF: average speed (mph) — pure Python, no JVM ───────────────────
# This function runs natively in Ray workers (no serialization through JVM).
def compute_avg_speed(batch: pd.DataFrame) -> pd.DataFrame:
    """Vectorised avg-speed UDF applied to a Pandas batch."""
    dur = batch["trip_duration_sec"].astype(float)
    dist = batch["trip_distance"].astype(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        speed = np.where(dur > 0, dist / (dur / 3600.0), 0.0)
    batch["avg_speed_mph"] = speed
    return batch


def clean_batch(batch: pd.DataFrame) -> pd.DataFrame:
    """Drop nulls, bad rows, add derived columns — runs per partition."""
    key_cols = [
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "trip_distance", "PULocationID", "DOLocationID",
        "fare_amount", "total_amount",
    ]
    batch = batch.dropna(subset=key_cols)
    batch = batch.drop_duplicates()

    # Parse timestamps if they came in as strings
    for col in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        if batch[col].dtype == object:
            batch[col] = pd.to_datetime(batch[col], errors="coerce")

    # Remove bad rows
    batch = batch[
        (batch["trip_distance"] > 0) &
        (batch["fare_amount"]   > 0) &
        (batch["tpep_dropoff_datetime"] > batch["tpep_pickup_datetime"])
    ]

    # Duration
    batch["trip_duration_sec"] = (
        batch["tpep_dropoff_datetime"] - batch["tpep_pickup_datetime"]
    ).dt.total_seconds()

    batch["pickup_hour"] = batch["tpep_pickup_datetime"].dt.hour
    return batch


def join_zones(batch: pd.DataFrame, zone_df: pd.DataFrame) -> pd.DataFrame:
    """Broadcast join with zone lookup (small table replicated to all workers)."""
    pu_zone = zone_df.rename(columns={
        "LocationID": "PULocationID",
        "Borough":    "PU_Borough",
        "Zone":       "PU_Zone",
    }).drop(columns=["service_zone"], errors="ignore")

    do_zone = zone_df.rename(columns={
        "LocationID": "DOLocationID",
        "Borough":    "DO_Borough",
        "Zone":       "DO_Zone",
    }).drop(columns=["service_zone"], errors="ignore")

    batch = batch.merge(pu_zone, on="PULocationID", how="left")
    batch = batch.merge(do_zone, on="DOLocationID", how="left")
    return batch


def main():
    sampler = ResourceSampler().start()
    wall_start = time.perf_counter()

    # ── 1. Initialise Ray ─────────────────────────────────────────────────────
    if RAY_HEAD == "auto":
        ray.init(ignore_reinit_error=True)
    else:
        ray.init(address=RAY_HEAD, ignore_reinit_error=True)

    print(f"[ray] Cluster resources: {ray.cluster_resources()}")

    # ── 2. Ingestion ──────────────────────────────────────────────────────────
    t_ingest = time.perf_counter()
    # Read all parquet files in DATA_DIR
    parquet_files = sorted([
        os.path.join(DATA_DIR, f)
        for f in os.listdir(DATA_DIR)
        if f.endswith(".parquet")
    ])
    ds = ray.data.read_parquet(parquet_files)
    row_count = ds.count()
    print(f"[ray] Loaded {row_count:,} rows from {DATA_DIR}")
    t_ingest = time.perf_counter() - t_ingest

    # ── 3. Cleansing + duration/hour columns ─────────────────────────────────
    t_clean = time.perf_counter()
    ds = ds.map_batches(clean_batch, batch_format="pandas")
    t_clean = time.perf_counter() - t_clean

    # ── 4. Heavy Join (broadcast small zone table into every partition) ───────
    t_join = time.perf_counter()
    if os.path.exists(ZONE_CSV):
        zone_pd = pd.read_csv(ZONE_CSV)
    else:
        zone_pd = pd.DataFrame({
            "LocationID":    range(1, 266),
            "Borough":       ["Unknown"] * 265,
            "Zone":          [f"Zone_{i}" for i in range(1, 266)],
            "service_zone":  ["Boro Taxi"] * 265,
        })

    # Put the small table in Ray object store so all workers share one copy
    zone_ref = ray.put(zone_pd)

    def join_zones_with_ref(batch: pd.DataFrame) -> pd.DataFrame:
        return join_zones(batch, ray.get(zone_ref))

    ds = ds.map_batches(join_zones_with_ref, batch_format="pandas")
    t_join = time.perf_counter() - t_join

    # ── 5. UDF — avg speed per trip (Python-native, no JVM) ──────────────────
    t_udf = time.perf_counter()
    ds = ds.map_batches(compute_avg_speed, batch_format="pandas")
    ds = ds.filter(lambda row: row["avg_speed_mph"] > 0)
    t_udf = time.perf_counter() - t_udf

    # ── 6. Aggregation — avg speed per hour ──────────────────────────────────
    # Materialise for groupby (Ray Data's native groupby)
    hourly = (
        ds.groupby("pickup_hour")
        .aggregate(
            ray.data.aggregate.Mean("avg_speed_mph",     alias_name="avg_speed_mph"),
            ray.data.aggregate.Mean("trip_distance",     alias_name="avg_distance_miles"),
            ray.data.aggregate.Mean("trip_duration_sec", alias_name="avg_duration_sec"),
            ray.data.aggregate.Count(alias_name="trip_count"),
            ray.data.aggregate.Mean("fare_amount",       alias_name="avg_fare"),
        )
    )

    # ── 7. Export ─────────────────────────────────────────────────────────────
    t_export = time.perf_counter()
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    ds.write_parquet(os.path.join(OUTPUT_DIR, "trips_clean"))
    hourly.write_parquet(os.path.join(OUTPUT_DIR, "hourly_stats"))
    t_export = time.perf_counter() - t_export

    wall_total = time.perf_counter() - wall_start
    sampler.stop()

    # ── 8. Metrics ────────────────────────────────────────────────────────────
    metrics = {
        "framework":      "ray",
        "ray_address":    RAY_HEAD,
        "wall_total_sec": round(wall_total, 3),
        "ingest_sec":     round(t_ingest,   3),
        "clean_sec":      round(t_clean,    3),
        "join_sec":       round(t_join,     3),
        "udf_sec":        round(t_udf,      3),
        "export_sec":     round(t_export,   3),
        "peak_cpu_pct":   round(sampler.peak_cpu, 1),
        "peak_mem_mb":    round(sampler.peak_mem, 1),
    }

    os.makedirs("./metrics", exist_ok=True)
    with open("./metrics/ray_metrics.json", "w") as fh:
        json.dump(metrics, fh, indent=2)

    print("\n=== Ray Pipeline Metrics ===")
    for k, v in metrics.items():
        print(f"  {k:25s}: {v}")

    push_metrics(metrics)
    ray.shutdown()


if __name__ == "__main__":
    main()
