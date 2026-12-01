#!/bin/bash

set -e

HOSTNAME=$(hostname)

echo "===================================="
echo "Starting Hadoop NameNode: $HOSTNAME"
echo "===================================="

mkdir -p /data/name
mkdir -p /tmp/hadoop-logs

# NameNode initialization
if [ -f /data/name/current/VERSION ]; then

    echo "NameNode metadata already exists."
    echo "Skipping initialization."

else

    if [ "$HOSTNAME" = "nn1" ]; then

        echo "Formatting NameNode..."
        hdfs namenode -format -nonInteractive

    else

        echo "Unknown NameNode hostname: $HOSTNAME"
        exit 1

    fi

fi

# Start NameNode
echo "Starting NameNode..."

hdfs namenode > /tmp/hadoop-logs/namenode.log 2>&1 &
NN_PID=$!

sleep 5

if ! kill -0 "$NN_PID" 2>/dev/null; then
    echo "ERROR: NameNode failed!"
    cat /tmp/hadoop-logs/namenode.log
    exit 1
fi

# Start ResourceManager
echo "Starting YARN ResourceManager..."

yarn resourcemanager > /tmp/hadoop-logs/resourcemanager.log 2>&1 &
RM_PID=$!

sleep 10

if ! kill -0 "$RM_PID" 2>/dev/null; then
    echo "ERROR: ResourceManager failed!"
    cat /tmp/hadoop-logs/resourcemanager.log
    kill "$NN_PID" 2>/dev/null || true
    exit 1
fi

echo "===================================="
echo "NameNode PID: $NN_PID"
echo "ResourceManager PID: $RM_PID"
echo "===================================="

# Monitor services
while kill -0 "$NN_PID" 2>/dev/null && \
      kill -0 "$RM_PID" 2>/dev/null; do
    sleep 5
done

echo "A Hadoop service has stopped."

kill "$NN_PID" "$RM_PID" 2>/dev/null || true

wait || true

