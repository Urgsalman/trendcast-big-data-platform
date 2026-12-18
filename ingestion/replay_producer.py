"""Publish genuine observations and logical barriers to a dedicated partition."""

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import time

from streaming.replay_clock import plan, event_id


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--csv", required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument(
        "--manifest", required=True, help="Verified model manifest JSON"
    )
    parser.add_argument("--start-date", required=True)
    parser.add_argument("--end-date", required=True)
    parser.add_argument("--replay-id", required=True)
    parser.add_argument("--delay", type=float, default=2)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument(
        "--scenario", choices=["normal", "robustness"], default="normal"
    )
    args = parser.parse_args()
    if args.delay < 0:
        parser.error("delay must be nonnegative")
    path = Path(args.csv)
    if hashlib.sha256(path.read_bytes()).hexdigest() != args.sha256.lower():
        raise ValueError("Observation export checksum mismatch")
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    with path.open(encoding="utf-8-sig", newline="") as source:
        messages = list(
            plan(
                csv.DictReader(source),
                replay_id=args.replay_id,
                start=args.start_date,
                end=args.end_date,
                panel=manifest["panel"]["pages"],
                project=manifest["panel"]["project"],
                scenario=args.scenario,
            )
        )
    opening = {
        "kind": "session",
        "replay_id": args.replay_id,
        "config": {
            "sha256": args.sha256.lower(),
            "start": args.start_date,
            "end": args.end_date,
            "delay": args.delay,
            "scenario": args.scenario,
            "manifest": manifest,
        },
    }
    opening["event_id"] = event_id(opening)
    messages.insert(0, opening)
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda value: json.dumps(value).encode(),
    )
    topic = "trendcast.events.replay"
    try:
        if producer.partitions_for(topic) != {0}:
            raise ValueError("Replay topic must have exactly one partition")
        for message in messages:
            message["actual_ingestion_timestamp"] = datetime.now(
                timezone.utc
            ).isoformat()
            receipt = producer.send(
                topic, partition=0, key=args.replay_id.encode(), value=message
            ).get(timeout=30)
            print(
                json.dumps(
                    {
                        "event_id": message["event_id"],
                        "topic": receipt.topic,
                        "partition": receipt.partition,
                        "offset": receipt.offset,
                    }
                ),
                flush=True,
            )
            if message["kind"] == "decision":
                time.sleep(args.delay)
    finally:
        producer.close()


if __name__ == "__main__":
    main()
