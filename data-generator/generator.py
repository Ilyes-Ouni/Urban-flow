#!/usr/bin/env python3
"""Traffic event generator for UrbanFlow.

Modes:
  file  -> writes JSON Lines events to a local file
  kafka -> publishes events to a Kafka topic
"""

from __future__ import annotations

import argparse
import json
import random
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterator, Optional

try:
    from kafka import KafkaProducer
except Exception:  # pragma: no cover - optional dependency for local file mode
    KafkaProducer = None


ROADS = ["A1", "A3", "X20", "GP9", "Route-La-Marsa", "Centre-Urbain-Nord", "Lac-2"]
CITIES = ["Tunis", "Ariana", "Ben Arous", "Manouba"]
VEHICLE_TYPES = ["car", "taxi", "bus", "truck", "motorcycle"]
ROAD_BASE_SPEED = {
    "A1": 78,
    "A3": 72,
    "X20": 60,
    "GP9": 50,
    "Route-La-Marsa": 44,
    "Centre-Urbain-Nord": 36,
    "Lac-2": 32,
}


@dataclass(frozen=True)
class TrafficEvent:
    event_id: str
    vehicle_id: str
    timestamp: str
    city: str
    road_id: str
    speed: float
    vehicle_type: str
    latitude: float
    longitude: float


def _speed_for(road_id: str, current_time: datetime) -> float:
    base = ROAD_BASE_SPEED[road_id]
    rush_hour_penalty = 22 if current_time.hour in {7, 8, 9, 17, 18, 19} else 0
    incident_penalty = random.choice([0, 0, 0, 10, 18])
    noise = random.gauss(0, 7)
    return round(max(3, base - rush_hour_penalty - incident_penalty + noise), 2)


def generate_events(count: int, start_time: Optional[datetime] = None) -> Iterator[TrafficEvent]:
    current = start_time or datetime.now().replace(microsecond=0)
    for index in range(count):
        road = random.choice(ROADS)
        city = random.choice(CITIES)
        vehicle_type = random.choice(VEHICLE_TYPES)
        timestamp = current + timedelta(seconds=index * random.randint(1, 5))
        yield TrafficEvent(
            event_id=f"EVT-{timestamp:%Y%m%d}-{index:06d}",
            vehicle_id=f"VH-{random.randint(1000, 9999)}",
            timestamp=timestamp.isoformat(),
            city=city,
            road_id=road,
            speed=_speed_for(road, timestamp),
            vehicle_type=vehicle_type,
            latitude=round(36.75 + random.random() * 0.15, 6),
            longitude=round(10.10 + random.random() * 0.18, 6),
        )


def write_file(count: int, output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as f:
        for event in generate_events(count):
            f.write(json.dumps(asdict(event), ensure_ascii=False) + "\n")
    print(f"Wrote {count} events to {output}")


def publish_kafka(count: int, bootstrap_servers: str, topic: str, delay_ms: int) -> None:
    if KafkaProducer is None:
        raise RuntimeError("kafka-python is not installed. Run: pip install -r requirements.txt")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
    )

    for event in generate_events(count):
        payload = asdict(event)
        producer.send(topic, key=event.road_id, value=payload)
        print(json.dumps(payload))
        if delay_ms > 0:
            time.sleep(delay_ms / 1000)

    producer.flush()
    producer.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="UrbanFlow traffic event generator")
    parser.add_argument("--mode", choices=["file", "kafka"], default="file")
    parser.add_argument("--count", type=int, default=1000)
    parser.add_argument("--output", default="data/raw/traffic_events/events.jsonl")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="traffic-events")
    parser.add_argument("--delay-ms", type=int, default=0)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.mode == "file":
        write_file(args.count, Path(args.output))
    else:
        publish_kafka(args.count, args.bootstrap_servers, args.topic, args.delay_ms)


if __name__ == "__main__":
    main()
