#!/usr/bin/env bash
set -euo pipefail

INPUT=${1:-/urbanflow/raw/traffic_events}
OUTPUT=${2:-/urbanflow/processed/vehicle_count}

if [ ! -f hadoop-mapreduce/target/hadoop-mapreduce-1.0.0.jar ]; then
  mvn -f hadoop-mapreduce/pom.xml clean package
fi

docker compose cp hadoop-mapreduce/target/hadoop-mapreduce-1.0.0.jar namenode:/tmp/urbanflow-mapreduce.jar

docker compose exec namenode hdfs dfs -rm -r -f "$OUTPUT" || true
docker compose exec namenode hadoop jar /tmp/urbanflow-mapreduce.jar tn.urbanflow.mapreduce.VehicleCountJob "$INPUT" "$OUTPUT"
docker compose exec namenode hdfs dfs -cat "$OUTPUT/part-r-00000" | head -20
