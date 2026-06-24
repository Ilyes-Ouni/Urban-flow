#!/usr/bin/env bash
set -euo pipefail

INPUT_PATH=${1:-/opt/spark-data/raw/traffic_events}
OUTPUT_PATH=${2:-/opt/spark-data/processed/batch_kpis}

if [ ! -f spark-batch/target/spark-batch-1.0.0.jar ]; then
  echo "Missing Spark batch JAR. Building it now..."
  mvn -f spark-batch/pom.xml clean package
fi

docker compose exec spark-master spark-submit \
  --class tn.urbanflow.batch.DailyTrafficKpiJob \
  --master spark://spark-master:7077 \
  /opt/urbanflow/spark-batch/target/spark-batch-1.0.0.jar \
  "$INPUT_PATH" \
  "$OUTPUT_PATH"

echo "Batch output written to data/processed/batch_kpis"
