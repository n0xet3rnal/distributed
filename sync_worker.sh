#!/usr/bin/env bash
# sync_worker.sh — Copy project files + data to the worker node.
# Run from the MASTER after setup_master.sh.
#
# Usage:  bash sync_worker.sh WORKER_USER@WORKER_IP
#
# The worker must have ssh-key access (or you'll be prompted for a password).

set -euo pipefail

TARGET="${1:?Usage: $0 user@worker_ip}"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

echo ">>> Syncing project to ${TARGET}:~/assignment-8/ ..."

rsync -avz --progress \
    --exclude '.git' \
    --exclude 'output_spark' \
    --exclude 'output_ray' \
    --exclude '__pycache__' \
    --exclude '*.pyc' \
    "${SCRIPT_DIR}/" \
    "${TARGET}:~/assignment-8/"

echo ""
echo ">>> Done. Now SSH into the worker and run:"
echo ""
echo "   ssh ${TARGET}"
echo "   cd ~/assignment-8"
echo "   pip install -r requirements.txt"
echo "   bash install_spark.sh"
echo "   ~/spark/sbin/start-worker.sh spark://\$(hostname -I | awk '{print \$1}'):7077"
echo "   # replace MASTER_IP above with the actual master IP shown by setup_master.sh"
