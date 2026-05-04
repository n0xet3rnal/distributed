"""
push_metrics.py — Push pipeline benchmark metrics to the Prometheus Pushgateway.

Used by spark_clean.py and ray_clean.py after their runs complete.
"""

import os
from prometheus_client import (
    CollectorRegistry, Gauge, push_to_gateway
)

PUSHGATEWAY = os.environ.get("PUSHGATEWAY_URL", "localhost:9091")


def push(metrics: dict):
    """
    Push all timing and resource metrics for one pipeline run.

    Expected keys in `metrics`:
        framework, wall_total_sec, ingest_sec, clean_sec, join_sec,
        udf_sec, export_sec, peak_cpu_pct, peak_mem_mb
    """
    fw  = metrics["framework"]   # "spark" | "ray"
    reg = CollectorRegistry()

    time_gauge = Gauge(
        "pipeline_execution_seconds",
        "Pipeline phase execution time in seconds",
        ["framework", "phase"],
        registry=reg,
    )
    cpu_gauge = Gauge(
        "pipeline_peak_cpu_percent",
        "Peak CPU usage during pipeline run (%)",
        ["framework"],
        registry=reg,
    )
    mem_gauge = Gauge(
        "pipeline_peak_memory_mb",
        "Peak RSS memory during pipeline run (MB)",
        ["framework"],
        registry=reg,
    )

    phase_map = {
        "total":  "wall_total_sec",
        "ingest": "ingest_sec",
        "clean":  "clean_sec",
        "join":   "join_sec",
        "udf":    "udf_sec",
        "export": "export_sec",
    }
    for phase, key in phase_map.items():
        time_gauge.labels(framework=fw, phase=phase).set(metrics[key])

    cpu_gauge.labels(framework=fw).set(metrics["peak_cpu_pct"])
    mem_gauge.labels(framework=fw).set(metrics["peak_mem_mb"])

    try:
        push_to_gateway(PUSHGATEWAY, job=f"nyc_taxi_{fw}", registry=reg)
        print(f"[metrics] Pushed to Pushgateway ({PUSHGATEWAY})  job=nyc_taxi_{fw}")
    except Exception as exc:
        print(f"[metrics] WARNING: Could not reach Pushgateway — {exc}")
        print("[metrics]  (metrics still saved to ./metrics/*.json)")
