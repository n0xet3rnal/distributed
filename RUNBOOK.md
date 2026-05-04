# RUNBOOK — Complete Execution Guide

This document covers every command required to go from the current state (master configured, clusters started) to a fully benchmarked, documented submission. Commands are ordered by sequence and annotated with which machine to run them on.

---

## Current State (as of setup)

The master node (`paladin`, `192.168.0.181`) already has:

- [x] All Python scripts ready (`spark_clean.py`, `ray_clean.py`, etc.)
- [x] Python dependencies installed (`pyspark==3.5.3`, `ray==2.55.1`, etc.)
- [x] Apache Spark 3.5.3 binary extracted at `~/spark-3.5.3-bin-hadoop3` (symlinked as `~/spark`)
- [x] `taxi_zone_lookup.csv` downloaded
- [x] `monitoring/` config files written
- [x] Spark Master running at `spark://192.168.0.181:7077` (UI: `:8080`)
- [x] Ray Head Node running at `192.168.0.181:6379` (Dashboard: `:8265`)

---

## Phase 1 — Connect the Worker Node

### 1.1 — Sync the project to the worker

Run on **MASTER**:

```bash
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal
bash sync_worker.sh USER@WORKER_IP
```

Replace `USER@WORKER_IP` with the worker's SSH login (e.g. `jerry@192.168.0.200`). This rsyncs the entire project including the `data/` directory (~973 MB) to `~/assignment-8/` on the worker. You will be prompted for the SSH password unless you have key-based auth set up.

> **Tip — set up SSH key auth first (optional but saves time):**
> ```bash
> ssh-keygen -t ed25519 -C "master-to-worker" -f ~/.ssh/id_worker -N ""
> ssh-copy-id -i ~/.ssh/id_worker.pub USER@WORKER_IP
> ```

---

### 1.2 — Install dependencies on the worker

SSH into the worker and run:

```bash
ssh USER@WORKER_IP
cd ~/assignment-8
pip install -r requirements.txt
```

This installs pyspark, ray[data], pandas, numpy, pyarrow, psutil, prometheus_client, matplotlib, seaborn, requests.

> If pip is slow, use the Tsinghua mirror:
> ```bash
> pip install -r requirements.txt -i https://pypi.tuna.tsinghua.edu.cn/simple/
> ```

---

### 1.3 — Install Spark binary on the worker

Still on **WORKER**:

```bash
bash ~/assignment-8/install_spark.sh
```

This downloads Apache Spark 3.5.3 (~382 MB) from the Apache archive and extracts it to `~/spark-3.5.3-bin-hadoop3`, then creates a `~/spark` symlink. If the tarball is already present at `~/spark-3.5.3-bin-hadoop3.tgz`, it skips the download.

Verify it worked:
```bash
ls ~/spark/sbin/start-worker.sh
```

---

### 1.4 — Start Spark Worker on the worker

Still on **WORKER**:

```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64    # adjust if Java is elsewhere
~/spark/sbin/start-worker.sh spark://192.168.0.181:7077
```

Check the Spark Master UI from your browser on the master:
```
http://192.168.0.181:8080
```
You should see **1 worker** listed with its CPU and memory.

> If Java is not at the default path, find it with: `dirname $(dirname $(readlink -f $(which java)))`

---

### 1.5 — Join the worker to the Ray cluster

Still on **WORKER**:

```bash
ray start --address='192.168.0.181:6379' --disable-usage-stats
```

Verify from the **MASTER**:

```bash
ray status
```

Expected output shows **2 active nodes**:
```
Active:
 1 node_<hash>    ← master
 1 node_<hash>    ← worker
```

Also check the Ray Dashboard:
```
http://192.168.0.181:8265
```
The cluster view should show both nodes with their resource counts.

---

## Phase 2 — Start the Monitoring Stack

Run on **MASTER**. You need the worker's IP for Prometheus to scrape its node exporter.

### 2.1 — Start node exporter on the worker

On **WORKER**:

```bash
docker run -d --pid=host --network=host \
  -v /proc:/host/proc:ro \
  -v /sys:/host/sys:ro \
  prom/node-exporter:v1.8.1 \
  --path.procfs=/host/proc \
  --path.sysfs=/host/sys
```

Verify it's running:
```bash
curl -s http://localhost:9100/metrics | head -5
```

---

### 2.2 — Start Prometheus + Grafana + Pushgateway on the master

On **MASTER**, from the monitoring directory:

```bash
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal/monitoring
bash setup_monitoring.sh WORKER_IP
```

Replace `WORKER_IP` with the worker's actual IP (e.g. `192.168.0.200`). This patches `prometheus.yml` with the worker IP and runs `docker compose up -d`.

After ~10 seconds, verify all containers are up:
```bash
docker compose ps
```
Expected: 4 containers all in `running` state (`prometheus`, `grafana`, `pushgateway`, `node_exporter`).

---

### 2.3 — Verify monitoring endpoints

| Service | URL | Expected |
|---|---|---|
| Grafana | `http://192.168.0.181:3000` | Login page (admin / admin) |
| Prometheus | `http://192.168.0.181:9090/targets` | All 4 targets green / UP |
| Pushgateway | `http://192.168.0.181:9091` | Empty pushgateway UI |

In Prometheus targets (`/targets`), you should see:
- `prometheus` — UP
- `pushgateway` — UP
- `node_master` (via `node_exporter:9100`) — UP
- `node_worker` (via `WORKER_IP:9100`) — UP

> If `node_worker` is DOWN, verify node exporter is running on the worker (`curl http://WORKER_IP:9100/metrics`) and that port 9100 is not firewalled.

In Grafana, navigate to **Dashboards → NYC Taxi Pipeline — Spark vs Ray Benchmarks**. Panels will be empty until pipelines run.

---

## Phase 3 — Run the Spark Pipeline

### 3.1 — Take a screenshot of the Spark Master UI (before run)

Open `http://192.168.0.181:8080` in a browser. Take a screenshot showing both nodes in the Workers table. This is required for the submission (evidence of 2-node cluster).

---

### 3.2 — Submit the Spark job

Run on **MASTER**:

```bash
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal
bash run_spark.sh
```

This calls:
```bash
~/spark/bin/spark-submit \
  --master spark://192.168.0.181:7077 \
  --driver-memory 4g \
  --executor-memory 4g \
  --executor-cores 4 \
  --conf spark.sql.shuffle.partitions=200 \
  --py-files push_metrics.py \
  spark_clean.py
```

**Expected runtime**: 5–20 minutes depending on hardware (60M rows across 2 nodes).

Watch progress in the Spark UI at `http://192.168.0.181:8080` — you will see active jobs appear. The terminal will print:
```
[spark] Loaded XX,XXX,XXX rows from ./data
=== Spark Pipeline Metrics ===
  framework               : spark
  wall_total_sec          : XXX.XXX
  ingest_sec              : XX.XXX
  ...
[metrics] Pushed to Pushgateway (localhost:9091)  job=nyc_taxi_spark
```

After completion, verify the output:
```bash
ls output_spark/trips_clean/
ls output_spark/hourly_stats/
cat metrics/spark_metrics.json
```

---

### 3.3 — Take a screenshot of the Spark Master UI (after run)

Refresh `http://192.168.0.181:8080` and take a screenshot of the Completed Applications section showing the job finished successfully.

---

## Phase 4 — Run the Ray Pipeline

### 4.1 — Take a screenshot of the Ray Dashboard (before run)

Open `http://192.168.0.181:8265` and navigate to the **Cluster** tab. Take a screenshot showing both nodes listed with their CPU/memory resources. This is required for the submission.

---

### 4.2 — Run the Ray job

Run on **MASTER**:

```bash
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal
bash run_ray.sh
```

This runs `python3 ray_clean.py` with `RAY_HEAD_ADDRESS=auto`, which connects to the already-running Ray cluster.

**Expected runtime**: 3–15 minutes (Ray Data pipelines are typically faster on UDFs due to no JVM overhead).

The terminal will print:
```
[ray] Cluster resources: {'CPU': XX.0, 'memory': XXXXXXXXX.0, ...}
[ray] Loaded XX,XXX,XXX rows from ./data
=== Ray Pipeline Metrics ===
  framework               : ray
  wall_total_sec          : XXX.XXX
  ...
[metrics] Pushed to Pushgateway (localhost:9091)  job=nyc_taxi_ray
```

After completion:
```bash
ls output_ray/trips_clean/
ls output_ray/hourly_stats/
cat metrics/ray_metrics.json
```

---

### 4.3 — Take a screenshot of the Ray Dashboard (after run)

Refresh `http://192.168.0.181:8265` and screenshot the Jobs page showing the completed job.

---

## Phase 5 — Generate Benchmark Report

### 5.1 — Run the benchmark script

Run on **MASTER**:

```bash
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal
python3 benchmark.py
```

This reads `metrics/spark_metrics.json` and `metrics/ray_metrics.json` and:
1. Prints a comparison table to the terminal
2. Saves `metrics/benchmark_comparison.png` (two-panel chart)

---

### 5.2 — Take a screenshot of the Grafana dashboard

Open `http://192.168.0.181:3000`, log in (admin / admin), and navigate to:
**Dashboards → NYC Taxi Pipeline — Spark vs Ray Benchmarks**

The dashboard should now show all panels populated:
- Spark and Ray total times
- UDF time comparison
- Phase breakdown bar chart
- CPU/memory time series for both nodes

Take screenshots of the full dashboard. This replaces or supplements the `benchmark_comparison.png` chart in the report.

---

### 5.3 — Verify output parity (optional but graded)

Confirm both frameworks produced the same result for the hourly stats:

```bash
python3 - <<'EOF'
import pyarrow.parquet as pq
import pandas as pd

spark_h = pq.read_table("output_spark/hourly_stats").to_pandas().sort_values("pickup_hour").reset_index(drop=True)
ray_h   = pq.read_table("output_ray/hourly_stats").to_pandas().sort_values("pickup_hour").reset_index(drop=True)

# Align column names (Ray uses trip_count, Spark uses count)
for col in ["avg_speed_mph", "avg_distance_miles", "avg_duration_sec", "avg_fare"]:
    diff = (spark_h[col] - ray_h[col]).abs().max()
    print(f"{col:30s}  max_diff = {diff:.6f}")
EOF
```

All differences should be very small (floating point rounding only). If values match, pipelines have **parity**.

---

## Phase 6 — Collect Screenshots and Write Report

### Required screenshots for submission

| # | Screenshot | Where |
|---|---|---|
| 1 | Spark Master UI with 2 workers registered | `http://192.168.0.181:8080` |
| 2 | Spark Master UI showing completed application | `http://192.168.0.181:8080` |
| 3 | Ray Dashboard — Cluster view with 2 nodes | `http://192.168.0.181:8265` → Cluster tab |
| 4 | Ray Dashboard — Job completed | `http://192.168.0.181:8265` → Jobs tab |
| 5 | Grafana — Full benchmark dashboard | `http://192.168.0.181:3000` |
| 6 | `benchmark_comparison.png` | `metrics/benchmark_comparison.png` |

### Report structure (3–5 pages)

Suggested sections:

1. **Setup** — architecture diagram, node specs, port map, how clusters were configured
2. **Pipeline** — describe each step, note the identical logic across both frameworks
3. **Performance Table** — copy the `benchmark.py` output table; add Grafana screenshots
4. **UDF Deep-Dive** — compare `udf_sec` values; explain why Ray is faster (no Py4J bridge, vectorized numpy vs per-row serialization)
5. **Conclusion** — which framework for AI-first vs BI-first projects:
   - **AI-first**: Ray — Python-native, fits naturally into ML training loops, no JVM, lower UDF overhead
   - **BI-first**: Spark — mature SQL engine, better for joins/aggregations, wider ecosystem (Hive, JDBC, Delta Lake)

---

## Troubleshooting Reference

### Spark worker not appearing in Master UI

```bash
# On worker — check if worker process is running
ps aux | grep Worker
# On master — check the Spark Master logs
cat ~/spark/logs/spark-*-Master-*.out | tail -30
# Restart worker with explicit master IP
~/spark/sbin/start-worker.sh spark://192.168.0.181:7077
```

### Ray worker not appearing in `ray status`

```bash
# On worker — retry joining
ray stop
ray start --address='192.168.0.181:6379'
# On master — check Ray logs
cat /tmp/ray/session_latest/logs/gcs_server.out | tail -20
```

### Monitoring containers not starting

```bash
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal/monitoring
docker compose logs prometheus
docker compose logs grafana
# If port conflict:
docker compose down && docker compose up -d
```

### Spark job fails with "Connection refused" to master

The Spark Master might have stopped. Restart it:
```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export SPARK_HOME=~/spark
~/spark/sbin/stop-master.sh
~/spark/sbin/start-master.sh
```
Then re-register the worker:
```bash
# On worker
~/spark/sbin/stop-worker.sh
~/spark/sbin/start-worker.sh spark://192.168.0.181:7077
```

### Ray pipeline crashes with "address already in use"

```bash
ray stop
ray start --head --port=6379 --dashboard-host=0.0.0.0 --dashboard-port=8265 --disable-usage-stats
# Then re-connect worker
```

### Pushgateway metrics not appearing in Grafana

Check the pipeline completed and see:
```
[metrics] Pushed to Pushgateway (localhost:9091)
```
If it printed a WARNING instead:
```bash
# Check if pushgateway container is up
docker ps | grep pushgateway
# Test push manually
curl -X DELETE http://localhost:9091/metrics/job/test
```

### `ray_clean.py` crashes on groupby aggregate

Verify the `alias_name` parameter (not `alias`):
```python
ray.data.aggregate.Mean("avg_speed_mph", alias_name="avg_speed_mph")
```
The current code already uses `alias_name` — this is fixed.

---

## Quick Command Reference

### Start everything on master (if restarting from scratch)
```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
~/spark/sbin/start-master.sh
ray start --head --port=6379 --dashboard-host=0.0.0.0 --dashboard-port=8265 --disable-usage-stats
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal/monitoring && bash setup_monitoring.sh WORKER_IP
```

### Start worker (on worker machine)
```bash
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
~/spark/sbin/start-worker.sh spark://192.168.0.181:7077
ray start --address='192.168.0.181:6379' --disable-usage-stats
```

### Run pipelines (on master, from project dir)
```bash
cd ~/Desktop/DA5402/assignment-8-n0xet3rnal
bash run_spark.sh          # ~10 min
bash run_ray.sh            # ~5 min
python3 benchmark.py       # instant
```

### Check cluster health
```bash
# Spark
curl -s http://192.168.0.181:8080 | grep -o "Workers:.*"

# Ray
ray status

# Monitoring
docker compose -f monitoring/docker-compose.yml ps
```

### Stop everything
```bash
# On master
~/spark/sbin/stop-master.sh
ray stop
docker compose -f ~/Desktop/DA5402/assignment-8-n0xet3rnal/monitoring/docker-compose.yml down

# On worker
~/spark/sbin/stop-worker.sh
ray stop
docker stop $(docker ps -q --filter ancestor=prom/node-exporter:v1.8.1)
```
