#!/usr/bin/env bash
set -euo pipefail

mvn -f spark-batch/pom.xml clean package
mvn -f spark-streaming/pom.xml clean package
mvn -f hadoop-mapreduce/pom.xml clean package
