#!/usr/bin/env bash
set -euo pipefail

docker compose up -d

echo "Spark UI:  http://localhost:8080"
echo "HDFS UI:   http://localhost:9870"
echo "Kafka:     localhost:9092"
