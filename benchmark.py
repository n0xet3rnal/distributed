"""
benchmark.py — Load both metrics JSON files and produce comparison charts + table.

Run after both spark_clean.py and ray_clean.py have completed:
    python benchmark.py
"""

import json
import os
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

METRICS_DIR = "./metrics"
OUT_DIR     = "./metrics"


def load(fname):
    path = os.path.join(METRICS_DIR, fname)
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing: {path}  — run the pipeline first")
    with open(path) as f:
        return json.load(f)


def main():
    spark = load("spark_metrics.json")
    ray   = load("ray_metrics.json")

    # ── 1. Summary table ──────────────────────────────────────────────────────
    phases = ["ingest_sec", "clean_sec", "join_sec", "udf_sec", "export_sec", "wall_total_sec"]
    labels = ["Ingestion", "Cleansing", "Join", "UDF", "Export", "TOTAL"]

    print("\n╔══════════════════════════════════════════════════════════╗")
    print("║            Benchmark Comparison                         ║")
    print("╠══════════════════════════╦═══════════╦═══════════╦══════╣")
    print(f"║ {'Phase':24s} ║ {'Spark (s)':9s} ║ {'Ray (s)':9s} ║ {'Δ%':4s} ║")
    print("╠══════════════════════════╬═══════════╬═══════════╬══════╣")
    for phase, label in zip(phases, labels):
        sv = spark[phase]
        rv = ray[phase]
        delta = (rv - sv) / sv * 100 if sv > 0 else 0
        sign  = "+" if delta >= 0 else ""
        print(f"║ {label:24s} ║ {sv:9.3f} ║ {rv:9.3f} ║ {sign}{delta:3.0f}% ║")
    print("╠══════════════════════════╬═══════════╬═══════════╬══════╣")
    print(f"║ {'Peak CPU (%)':24s} ║ {spark['peak_cpu_pct']:9.1f} ║ {ray['peak_cpu_pct']:9.1f} ║      ║")
    print(f"║ {'Peak Memory (MB)':24s} ║ {spark['peak_mem_mb']:9.1f} ║ {ray['peak_mem_mb']:9.1f} ║      ║")
    print("╚══════════════════════════╩═══════════╩═══════════╩══════╝\n")

    # ── 2. Grouped bar chart — phase breakdown ────────────────────────────────
    x      = np.arange(len(labels))
    width  = 0.35
    spark_vals = [spark[p] for p in phases]
    ray_vals   = [ray[p]   for p in phases]

    fig, axes = plt.subplots(1, 2, figsize=(14, 5))

    ax = axes[0]
    bars1 = ax.bar(x - width/2, spark_vals, width, label="Spark",  color="#E87722")
    bars2 = ax.bar(x + width/2, ray_vals,   width, label="Ray",    color="#1E88E5")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, rotation=20, ha="right")
    ax.set_ylabel("Seconds")
    ax.set_title("Execution Time by Phase")
    ax.legend()
    ax.yaxis.set_minor_locator(mticker.AutoMinorLocator())
    ax.grid(axis="y", linestyle="--", alpha=0.5)
    for bar in (*bars1, *bars2):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.3,
                f"{bar.get_height():.1f}", ha="center", va="bottom", fontsize=7)

    # ── 3. UDF-specific zoom ──────────────────────────────────────────────────
    ax2 = axes[1]
    udf_vals = [spark["udf_sec"], ray["udf_sec"]]
    colors   = ["#E87722", "#1E88E5"]
    bars = ax2.bar(["Spark UDF\n(JVM overhead)", "Ray UDF\n(Python-native)"],
                   udf_vals, color=colors, width=0.4)
    ax2.set_ylabel("Seconds")
    ax2.set_title("UDF Execution Time Deep-Dive")
    ax2.grid(axis="y", linestyle="--", alpha=0.5)
    for bar, val in zip(bars, udf_vals):
        ax2.text(bar.get_x() + bar.get_width()/2, val + 0.05,
                 f"{val:.3f}s", ha="center", va="bottom", fontweight="bold")

    plt.tight_layout()
    chart_path = os.path.join(OUT_DIR, "benchmark_comparison.png")
    plt.savefig(chart_path, dpi=150)
    print(f"Chart saved → {chart_path}")
    plt.show()


if __name__ == "__main__":
    main()
