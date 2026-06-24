#!/usr/bin/env bash
set -euo pipefail

LOCAL_FILE=${1:-/data/raw/traffic_events/events.jsonl}
HDFS_DIR=${2:-/urbanflow/raw/traffic_events}

# The ./data directory is mounted as /data inside the Hadoop namenode container.
docker compose exec namenode hdfs dfs -mkdir -p "$HDFS_DIR"
docker compose exec namenode hdfs dfs -put -f "$LOCAL_FILE" "$HDFS_DIR/"
docker compose exec namenode hdfs dfs -ls "$HDFS_DIR"
