#!/usr/bin/env bash
# setup_monitoring.sh
# Run on the MASTER node — starts the full monitoring stack and patches
# prometheus.yml with the actual worker IP.
#
# Usage:
#   cd monitoring/
#   ./setup_monitoring.sh WORKER_IP

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
MASTER_IP=$(hostname -I | awk '{print $1}')
WORKER_IP="${1:?Usage: $0 WORKER_IP}"

echo ">>> Master IP : ${MASTER_IP}"
echo ">>> Worker IP : ${WORKER_IP}"

# ── Patch prometheus.yml with real worker IP ──────────────────────────────────
PROM_CFG="${SCRIPT_DIR}/prometheus/prometheus.yml"
sed -i "s/WORKER_IP/${WORKER_IP}/g" "$PROM_CFG"
echo ">>> Patched prometheus.yml → worker target = ${WORKER_IP}:9100"

# ── Start stack ───────────────────────────────────────────────────────────────
cd "$SCRIPT_DIR"
docker compose up -d

echo ""
echo ">>> Waiting for services to start..."
sleep 5

echo ""
echo "╔══════════════════════════════════════════════════════════╗"
echo "║  Monitoring Stack is UP                                  ║"
echo "╠══════════════════════════════════════════════════════════╣"
printf "║  Grafana      →  http://%-30s  ║\n" "${MASTER_IP}:3000  (admin/admin)"
printf "║  Prometheus   →  http://%-30s  ║\n" "${MASTER_IP}:9090"
printf "║  Pushgateway  →  http://%-30s  ║\n" "${MASTER_IP}:9091"
echo "╠══════════════════════════════════════════════════════════╣"
echo "║  On the WORKER node, run:                                ║"
echo "║                                                          ║"
echo "║  docker run -d --pid=host --network=host \\               ║"
echo "║    -v /proc:/host/proc:ro                \\               ║"
echo "║    -v /sys:/host/sys:ro                  \\               ║"
echo "║    prom/node-exporter:v1.8.1             \\               ║"
echo "║    --path.procfs=/host/proc              \\               ║"
echo "║    --path.sysfs=/host/sys                                ║"
echo "╚══════════════════════════════════════════════════════════╝"
