#!/bin/bash
set -e

mkdir -p /data/data

echo "===================================="
echo "Starting DataNode and NodeManager"
echo "===================================="

# Démarrer le NodeManager
yarn nodemanager &
YARN_PID=$!

# Démarrer le DataNode
hdfs datanode &
HDFS_PID=$!

# Arrêt propre des deux démons
cleanup() {
    echo "Stopping DataNode and NodeManager..."

    kill "$HDFS_PID" "$YARN_PID" 2>/dev/null || true

    wait "$HDFS_PID" 2>/dev/null || true
    wait "$YARN_PID" 2>/dev/null || true
}

trap cleanup SIGTERM SIGINT

# Surveiller le DataNode
set +e
wait "$HDFS_PID"
STATUS=$?
set -e

# Le DataNode s'est arrêté : arrêter le NodeManager
kill "$YARN_PID" 2>/dev/null || true
wait "$YARN_PID" 2>/dev/null || true

exit "$STATUS"