# UrbanFlow Technical Report

## 1. Introduction

UrbanFlow is a distributed data engineering platform for smart-city traffic analytics. It processes vehicle events generated from simulated GPS and road sensor data. The platform supports both historical batch analytics and real-time streaming analytics.

## 2. Data Model

Each traffic event contains:

- event identifier
- vehicle identifier
- timestamp
- city
- road identifier
- vehicle speed
- vehicle type
- GPS coordinates

## 3. Architecture

UrbanFlow follows a Lambda-inspired architecture:

- the batch layer stores historical events and computes accurate analytics
- the speed layer processes events as they arrive and detects congestion
- the serving layer exposes results through CSV, Parquet, JSON and dashboard views

## 4. Hadoop Layer

Hadoop HDFS is used as the distributed data lake. Raw traffic events are stored in HDFS before being processed by Spark or MapReduce jobs. The MapReduce module demonstrates the classical mapper, combiner and reducer model.

## 5. Spark Batch Layer

Spark batch jobs read raw JSON files and compute daily KPIs. The main job uses DataFrame transformations including filtering, timestamp parsing, grouping and aggregation.

KPIs:

- traffic volume
- average speed
- minimum and maximum speed
- congestion ratio
- severity level

## 6. Spark Streaming Layer

Spark Structured Streaming consumes events from Kafka. It computes windowed aggregations and emits real-time congestion alerts.

## 7. Scalability

The project is scalable because:

- storage is distributed through HDFS
- Spark can add more workers
- Kafka decouples ingestion from processing
- batch and streaming jobs are separated
- outputs are partitionable and dashboard-friendly

## 8. Limitations

- the event source is simulated
- no production-grade orchestration is included
- no schema registry is included
- the dashboard is intentionally lightweight

## 9. Future Work

- integrate Airflow for orchestration
- add Delta Lake
- add model-based congestion prediction
- deploy on Kubernetes
- add Grafana/Prometheus monitoring
