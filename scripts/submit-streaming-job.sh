#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP=${1:-kafka:29092}
TOPIC=${2:-traffic-events}

if [ ! -f spark-streaming/target/spark-streaming-1.0.0.jar ]; then
  echo "Missing Spark streaming JAR. Building it now..."
  mvn -f spark-streaming/pom.xml clean package
fi

docker compose exec spark-master spark-submit \
  --class tn.urbanflow.streaming.TrafficStreamingJob \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  /opt/urbanflow/spark-streaming/target/spark-streaming-1.0.0.jar \
  "$BOOTSTRAP" \
  "$TOPIC"
