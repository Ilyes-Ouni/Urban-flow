.PHONY: data up down build batch stream alerts dashboard test clean

data:
	python3 data-generator/generator.py --mode file --count 5000 --output data/raw/traffic_events/events.jsonl

up:
	docker compose up -d

down:
	docker compose down

build:
	bash scripts/build-jobs.sh

batch:
	bash scripts/submit-batch-job.sh

stream:
	bash scripts/submit-streaming-job.sh

alerts:
	bash scripts/submit-alert-job.sh

dashboard:
	streamlit run dashboard/app.py

test:
	pytest -q

clean:
	rm -rf data/raw/traffic_events/*.jsonl data/processed/* data/alerts/* data/checkpoints/*
	rm -rf spark-batch/target spark-streaming/target hadoop-mapreduce/target
