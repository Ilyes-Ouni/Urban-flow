#!/usr/bin/env bash
set -euo pipefail

INPUT_PATH=${1:-/opt/spark-data/raw/traffic_events}
OUTPUT_PATH=${2:-/opt/spark-data/processed/vehicle_distribution}

if [ ! -f spark-batch/target/spark-batch-1.0.0.jar ]; then
  mvn -f spark-batch/pom.xml clean package
fi

docker compose exec spark-master spark-submit \
  --class tn.urbanflow.batch.VehicleTypeDistributionJob \
  --master spark://spark-master:7077 \
  /opt/urbanflow/spark-batch/target/spark-batch-1.0.0.jar \
  "$INPUT_PATH" \
  "$OUTPUT_PATH"
