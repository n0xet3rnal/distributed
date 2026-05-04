#!/usr/bin/env bash
# setup_master.sh — Run on the MASTER node after:
#   1. pip install -r requirements.txt
#   2. bash install_spark.sh        (creates ~/spark symlink)
#
# Starts: Spark Master + Ray Head Node

set -euo pipefail

# ── Locate Spark binary ───────────────────────────────────────────────────────
if [[ -d "${HOME}/spark" ]]; then
    export SPARK_HOME="${HOME}/spark"
elif [[ -d "${HOME}/spark-3.5.3-bin-hadoop3" ]]; then
    export SPARK_HOME="${HOME}/spark-3.5.3-bin-hadoop3"
else
    echo "ERROR: Spark binary not found. Run:  bash install_spark.sh" >&2
    exit 1
fi

export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"
MASTER_IP=$(hostname -I | awk '{print $1}')
echo ">>> Master IP   : $MASTER_IP"
echo ">>> SPARK_HOME  : $SPARK_HOME"
echo ">>> JAVA_HOME   : $JAVA_HOME"

# ── Spark ─────────────────────────────────────────────────────────────────────
echo ""
echo ">>> Starting Spark Master..."
"$SPARK_HOME/sbin/start-master.sh"
echo ">>> Spark Master UI  → http://${MASTER_IP}:8080"
echo ">>> Spark Master URL → spark://${MASTER_IP}:7077"

# ── Ray ───────────────────────────────────────────────────────────────────────
echo ""
echo ">>> Starting Ray Head Node..."
ray start --head \
    --port=6379 \
    --dashboard-host=0.0.0.0 \
    --dashboard-port=8265 \
    --disable-usage-stats

echo ""
echo ">>> Ray Dashboard   → http://${MASTER_IP}:8265"
echo ">>> Ray client addr → ray://${MASTER_IP}:10001"

# ── Print worker instructions ─────────────────────────────────────────────────
echo ""
echo "=========================================================="
echo "  Now run the following on the WORKER node:"
echo "=========================================================="
echo ""
echo "  # 1. Install dependencies:"
echo "  pip install -r requirements.txt"
echo "  bash install_spark.sh"
echo ""
echo "  # 2. Start Spark Worker:"
echo "  ~/spark/sbin/start-worker.sh spark://${MASTER_IP}:7077"
echo ""
echo "  # 3. Join Ray cluster:"
echo "  ray start --address='${MASTER_IP}:6379'"
echo ""
echo "=========================================================="
