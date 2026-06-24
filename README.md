# UrbanFlow — Scalable Big Data Traffic Analytics Platform

UrbanFlow is an academic, portfolio-ready Big Data project that processes smart-city traffic events using **Apache Spark**, **Hadoop HDFS**, **Kafka**, **Docker**, and **Java**.

It demonstrates a complete data engineering workflow:

- distributed storage with HDFS
- batch analytics with Spark SQL
- real-time analytics with Spark Structured Streaming
- Kafka event ingestion
- Dockerized master/worker cluster
- Maven-packaged Spark and Hadoop jobs
- simple dashboard layer for analytics visualization

## Problem Statement

Modern cities generate continuous traffic data from GPS devices, sensors, road cameras, and connected vehicles. UrbanFlow processes these events to detect congestion, calculate traffic KPIs, and produce actionable analytics for road monitoring.

## Architecture

```mermaid
flowchart LR
    G[Traffic Event Generator] --> K[Kafka Topic: traffic-events]
    G --> R[Raw JSON files]
    R --> H[HDFS / Data Lake]
    H --> B[Spark Batch Jobs]
    K --> S[Spark Structured Streaming]
    B --> P[Processed KPIs]
    S --> A[Real-time Alerts]
    P --> D[Dashboard / Reports]
    A --> D
```

## Features

### Batch Analytics

- daily traffic volume per road
- average, minimum and maximum speed per road
- congestion ratio by road
- vehicle type distribution
- clean processed output in CSV and Parquet

### Streaming Analytics

- real-time average speed by road
- sliding/windowed traffic volume
- congestion alert generation
- Kafka-based ingestion pipeline

### Hadoop MapReduce

- classic distributed vehicle-count job
- demonstrates Map, Shuffle/Sort, Reduce principles
- compatible with Hadoop cluster execution

## Repository Structure

```text
urbanflow-bigdata-platform/
├── docker-compose.yml
├── data-generator/
│   └── generator.py
├── spark-batch/
│   ├── pom.xml
│   └── src/main/java/tn/urbanflow/batch/
├── spark-streaming/
│   ├── pom.xml
│   └── src/main/java/tn/urbanflow/streaming/
├── hadoop-mapreduce/
│   ├── pom.xml
│   └── src/main/java/tn/urbanflow/mapreduce/
├── dashboard/
│   └── app.py
├── scripts/
├── docs/
└── data/
```

## Quick Start

You can use the provided `Makefile` for the common workflow: `make data`, `make up`, `make build`, `make batch`, `make dashboard`.

A small sample dataset is already available in `data/samples/traffic_events_sample.jsonl`.

### 1. Generate sample data locally

```bash
python3 data-generator/generator.py --mode file --count 5000 --output data/raw/traffic_events/events.jsonl
```

### 2. Start the Docker stack

```bash
docker compose up -d
```

### 3. Build Java jobs

```bash
mvn -f spark-batch/pom.xml clean package
mvn -f spark-streaming/pom.xml clean package
mvn -f hadoop-mapreduce/pom.xml clean package
```

### 4. Run Spark batch analytics

```bash
bash scripts/submit-batch-job.sh
```

### 5. Run Kafka traffic generator

```bash
python3 data-generator/generator.py --mode kafka --bootstrap-servers localhost:9092 --topic traffic-events --count 10000 --delay-ms 50
```

### 6. Run Spark streaming analytics

```bash
bash scripts/submit-streaming-job.sh
```

### 7. Open dashboard

```bash
pip install -r requirements.txt
streamlit run dashboard/app.py
```

## Example Event

```json
{
  "event_id": "EVT-20260624-000001",
  "vehicle_id": "VH-2910",
  "timestamp": "2026-06-24T10:15:20",
  "city": "Tunis",
  "road_id": "A1",
  "speed": 24.7,
  "vehicle_type": "car",
  "latitude": 36.8065,
  "longitude": 10.1815
}
```

## Main Spark KPIs

| KPI | Description |
|---|---|
| `traffic_volume` | Number of events per road and time window |
| `avg_speed` | Average speed by road |
| `congestion_ratio` | Ratio of events below congestion threshold |
| `vehicle_type_distribution` | Vehicle count by type |
| `severity` | LOW, MEDIUM or HIGH congestion level |

## CV Description

> Built UrbanFlow, a scalable Big Data traffic analytics platform using Apache Spark, Hadoop HDFS, Kafka and Docker. Implemented batch and streaming pipelines to process vehicle GPS events, compute traffic KPIs, detect congestion, and generate analytical outputs for dashboarding.

## Academic Concepts Covered

- Hadoop HDFS distributed storage
- MapReduce Mapper/Reducer programming
- Spark Driver, Cluster Manager, Workers and Executors
- Spark transformations and actions
- Spark SQL/DataFrame API
- Spark Structured Streaming
- Lambda-style architecture with batch and speed layers
- Dockerized distributed systems

## Future Improvements

- add Airflow for orchestration
- add Delta Lake for ACID data lake management
- add Grafana + Prometheus monitoring
- deploy on Kubernetes
- add ML model for congestion prediction
