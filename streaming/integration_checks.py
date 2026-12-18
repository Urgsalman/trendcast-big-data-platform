"""Real Kafka boundary checks using only verified observed values."""

import csv
from datetime import datetime, timezone, timedelta
import hashlib
import json
from pathlib import Path
from streaming.test_db import Reader
from contextlib import closing
import time

from kafka import KafkaProducer
from streaming.replay_clock import plan, event_id, utc


def main():
    root = Path("shared_data/replay")
    manifest = json.loads((root / "manifest.json").read_text())
    with (root / "observations.csv").open() as source:
        rows = list(csv.DictReader(source))
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        acks="all",
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda v: json.dumps(v).encode(),
    )
    if producer.partitions_for("trendcast.events.replay") != {0}:
        raise AssertionError("Unexpected topic partitions")
    names = {}
    cutoff = utc("2026-11-18T23:59:59+00:00")
    page = manifest["panel"]["pages"][0]
    for case in ["warm", "exact", "after", "future"]:
        session = f"boundary-{case}-{stamp}"
        names[case] = session
        messages = list(
            plan(
                rows,
                replay_id=session,
                start="2026-11-18",
                end="2026-11-18",
                panel=manifest["panel"]["pages"],
                project=manifest["panel"]["project"],
            )
        )
        if case in {"exact", "after"}:
            target = next(
                m
                for m in messages
                if m["kind"] == "observation"
                and m["page_title"] == page
                and m["event_date"] == "2026-11-17"
            )
            target["simulated_available_at"] = (
                cutoff + timedelta(seconds=int(case == "after"))
            ).isoformat()
        if case == "future":
            original = next(
                r
                for r in rows
                if r["page_title"] == page and r["event_date"] == "2026-11-19"
            )
            messages.insert(
                -1,
                dict(
                    kind="observation",
                    replay_id=session,
                    project=original["project"],
                    page_title=page,
                    event_date=original["event_date"],
                    views=int(original["views"]),
                    simulated_available_at=(cutoff - timedelta(seconds=1)).isoformat(),
                ),
            )
        messages[-1]["expected_observations"] = sum(
            m["kind"] == "observation" and utc(m["simulated_available_at"]) < cutoff
            for m in messages
        )
        config = dict(
            start="2026-11-18",
            end="2026-11-18",
            manifest=manifest,
            scenario=case,
            delay=0,
            sha256=hashlib.sha256((root / "observations.csv").read_bytes()).hexdigest(),
        )
        messages.insert(0, dict(kind="session", replay_id=session, config=config))
        for message in messages:
            message["event_id"] = event_id(message)
            message["actual_ingestion_timestamp"] = datetime.now(
                timezone.utc
            ).isoformat()
            producer.send(
                "trendcast.events.replay",
                partition=0,
                key=session.encode(),
                value=message,
            ).get(timeout=30)
        print("Published", session, flush=True)
    producer.close()
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        with closing(Reader()) as db:
            saved = {
                case: db.execute(
                    "SELECT payload,latency_seconds FROM decisions WHERE replay_id=?",
                    (session,),
                ).fetchone()
                for case, session in names.items()
            }
        if all(saved.values()):
            break
        time.sleep(1)
    if not all(saved.values()):
        raise AssertionError("Timed out waiting for boundary decisions")
    panels = {
        case: {r["page_title"]: r for r in json.loads(value[0])}
        for case, value in saved.items()
    }
    assert panels["warm"][page]["route"] == "J-1"
    assert panels["exact"][page]["route"] == "J-2"
    assert panels["after"][page]["route"] == "J-2"
    for title in panels["warm"]:
        for key in ["predicted_views", "trend_score", "trend_rank", "route"]:
            assert panels["warm"][title][key] == panels["future"][title][key], (
                title,
                key,
            )
    report = {
        "sessions": names,
        "checks": [
            "exact cutoff excluded",
            "after cutoff excluded",
            "future observation excluded",
            "sessions isolated",
        ],
        "latency_seconds": {case: value[1] for case, value in saved.items()},
    }
    (root / "evidence/boundary-tests.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    main()
