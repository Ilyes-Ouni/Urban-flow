# UrbanFlow Setup Guide

## Prerequisites

- Docker Desktop or Docker Engine
- Java 8 or 11
- Maven 3.8+
- Python 3.10+

## Local Data Generation

```bash
python3 data-generator/generator.py --mode file --count 5000 --output data/raw/traffic_events/events.jsonl
```

## Docker Stack

```bash
bash scripts/start-stack.sh
```

Services:

- Spark Master UI: http://localhost:8080
- HDFS NameNode UI: http://localhost:9870
- Kafka broker: localhost:9092

## Build Jobs

```bash
bash scripts/build-jobs.sh
```

## Run Batch Pipeline

```bash
bash scripts/submit-batch-job.sh
```

Output:

```text
data/processed/batch_kpis/csv/
data/processed/batch_kpis/parquet/
```

## Run Streaming Pipeline

Terminal 1:

```bash
bash scripts/submit-streaming-job.sh
```

Terminal 2:

```bash
python3 data-generator/generator.py --mode kafka --count 10000 --delay-ms 50
```

## Run Alert Pipeline

```bash
bash scripts/submit-alert-job.sh
```

Alerts are saved under:

```text
data/alerts/congestion/
```

## Run Hadoop MapReduce Pipeline

```bash
bash scripts/load-hdfs-data.sh
bash scripts/submit-mapreduce-job.sh
```
