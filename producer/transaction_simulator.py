"""Generate synthetic credit card transactions for local or Kafka-style streaming.

The default mode writes one JSON transaction per file into storage/delta_tables/incoming,
which lets the PySpark Structured Streaming job run without external services. If a Kafka
broker is supplied, the same events can be published to a topic that mimics Azure Event Hubs.
"""

from __future__ import annotations

import argparse
import json
import random
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable


MERCHANTS = [
    "PNC Grocery",
    "Target",
    "Walmart",
    "Apple Store",
    "BestBuy Online",
    "Shell Fuel",
    "Starbucks",
    "Amazon Marketplace",
    "Walgreens",
    "Delta Airlines",
]

COUNTRIES = [
    "United States",
    "Canada",
    "United Kingdom",
    "Mexico",
    "Singapore",
    "Germany",
]


@dataclass(frozen=True)
class Transaction:
    user_id: str
    amount: float
    location: str
    timestamp: str
    merchant: str


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def generate_transaction(user_pool: int = 50, fraud_bias: float = 0.18) -> Transaction:
    user_id = f"U{random.randint(1001, 1000 + user_pool)}"
    amount = round(random.uniform(5, 450), 2)
    location = "United States"

    if random.random() < fraud_bias:
        scenario = random.choice(["high_amount", "foreign_location"])
        if scenario == "high_amount":
            amount = round(random.uniform(1200, 5000), 2)
        else:
            location = random.choice([country for country in COUNTRIES if country != "United States"])

    return Transaction(
        user_id=user_id,
        amount=amount,
        location=location,
        timestamp=now_utc(),
        merchant=random.choice(MERCHANTS),
    )


def write_file_stream(output_dir: Path, events: Iterable[Transaction], delay_seconds: float) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    for index, event in enumerate(events, start=1):
        target = output_dir / f"transaction_{int(time.time() * 1000)}_{index}.json"
        target.write_text(json.dumps(asdict(event)) + "\n", encoding="utf-8")
        print(f"wrote {target.name}: {event}")
        time.sleep(delay_seconds)


def write_kafka_stream(bootstrap_servers: str, topic: str, events: Iterable[Transaction], delay_seconds: float) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError as exc:
        raise SystemExit("Install kafka-python to publish to Kafka/Event Hubs: pip install kafka-python") from exc

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )

    for event in events:
        payload = asdict(event)
        producer.send(topic, payload)
        producer.flush()
        print(f"published to {topic}: {payload}")
        time.sleep(delay_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description="Simulate streaming credit card transactions.")
    parser.add_argument("--count", type=int, default=100, help="Number of transactions to generate.")
    parser.add_argument("--delay", type=float, default=0.5, help="Delay between events in seconds.")
    parser.add_argument("--output-dir", default="storage/delta_tables/incoming", help="File-stream output directory.")
    parser.add_argument("--bootstrap-servers", help="Optional Kafka/Event Hubs bootstrap server.")
    parser.add_argument("--topic", default="credit-card-transactions", help="Kafka/Event Hubs topic name.")
    args = parser.parse_args()

    events = (generate_transaction() for _ in range(args.count))
    if args.bootstrap_servers:
        write_kafka_stream(args.bootstrap_servers, args.topic, events, args.delay)
    else:
        write_file_stream(Path(args.output_dir), events, args.delay)


if __name__ == "__main__":
    main()
