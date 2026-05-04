#!/usr/bin/env bash
# run_spark.sh — Submit the Spark pipeline to the running cluster
# Run this on the MASTER node after setup_master.sh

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
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

export SPARK_MASTER="${SPARK_MASTER:-spark://${MASTER_IP}:7077}"
export DATA_DIR="${DATA_DIR:-${SCRIPT_DIR}/data}"
export OUTPUT_DIR="${OUTPUT_DIR:-${SCRIPT_DIR}/output_spark}"
export ZONE_CSV="${ZONE_CSV:-${SCRIPT_DIR}/taxi_zone_lookup.csv}"
export PYTHONPATH="${SCRIPT_DIR}:${PYTHONPATH:-}"

echo ">>> Submitting Spark job to ${SPARK_MASTER}"
echo ">>> Data dir : ${DATA_DIR}"

"$SPARK_HOME/bin/spark-submit" \
    --master "${SPARK_MASTER}" \
    --driver-memory 4g \
    --executor-memory 4g \
    --executor-cores 4 \
    --conf "spark.sql.shuffle.partitions=200" \
    --py-files "${SCRIPT_DIR}/push_metrics.py" \
    "${SCRIPT_DIR}/spark_clean.py"
