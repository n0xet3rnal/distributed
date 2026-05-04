#!/usr/bin/env bash
# install_spark.sh — Extract the Apache Spark 3.5.3 binary and create ~/spark symlink.
# Run once on BOTH the master and the worker node.
#
#   Usage:  bash install_spark.sh

set -euo pipefail

TARBALL="${HOME}/spark-3.5.3-bin-hadoop3.tgz"
DEST_DIR="${HOME}/spark-3.5.3-bin-hadoop3"
LINK="${HOME}/spark"

if [[ ! -f "$TARBALL" ]]; then
    echo ">>> Tarball not found: $TARBALL"
    echo ">>> Downloading Apache Spark 3.5.3..."
    wget -q --show-progress \
        "https://archive.apache.org/dist/spark/spark-3.5.3/spark-3.5.3-bin-hadoop3.tgz" \
        -O "$TARBALL"
fi

if [[ -d "$DEST_DIR" ]]; then
    echo ">>> Already extracted: $DEST_DIR"
else
    echo ">>> Extracting to ${HOME}/ ..."
    tar -xzf "$TARBALL" -C "${HOME}/"
    echo ">>> Extracted OK"
fi

if [[ -L "$LINK" ]]; then
    rm "$LINK"
fi
ln -s "$DEST_DIR" "$LINK"
echo ">>> Symlink created: $LINK -> $DEST_DIR"

echo ""
echo ">>> SPARK_HOME = ${DEST_DIR}"
echo ">>> Add to your shell profile:"
echo "    export SPARK_HOME=${DEST_DIR}"
echo "    export PATH=\$SPARK_HOME/bin:\$SPARK_HOME/sbin:\$PATH"
