#!/usr/bin/env bash
# run_ray.sh — Run the Ray pipeline against the running Ray cluster

set -euo pipefail

MASTER_IP=$(hostname -I | awk '{print $1}')
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

export RAY_HEAD_ADDRESS="${RAY_HEAD_ADDRESS:-auto}"
export DATA_DIR="${DATA_DIR:-${SCRIPT_DIR}/data}"
export OUTPUT_DIR="${OUTPUT_DIR:-${SCRIPT_DIR}/output_ray}"
export ZONE_CSV="${ZONE_CSV:-${SCRIPT_DIR}/taxi_zone_lookup.csv}"

echo ">>> Connecting to Ray cluster (address=${RAY_HEAD_ADDRESS})"
echo ">>> Data dir: ${DATA_DIR}"

python3 "${SCRIPT_DIR}/ray_clean.py"
