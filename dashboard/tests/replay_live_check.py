"""Measure real database-to-browser visibility without reloading the page."""

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
from contextlib import closing
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from streaming.test_db import Reader
from streaming.replay_clock import plan, event_id
from kafka import KafkaProducer
from playwright.sync_api import sync_playwright, expect


def main():
    root = Path("shared_data/replay")
    manifest = json.loads((root / "manifest.json").read_text())
    session = "ui-live-" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    with (root / "observations.csv").open() as source:
        messages = list(
            plan(
                csv.DictReader(source),
                replay_id=session,
                start="2026-11-18",
                end="2026-11-18",
                panel=manifest["panel"]["pages"],
                project=manifest["panel"]["project"],
            )
        )
    marker = messages.pop()
    messages.insert(
        0,
        dict(
            kind="session",
            replay_id=session,
            config=dict(
                start="2026-11-18",
                end="2026-11-18",
                manifest=manifest,
                scenario="normal",
                delay=0,
            ),
        ),
    )
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        acks="all",
        max_in_flight_requests_per_connection=1,
        value_serializer=lambda v: json.dumps(v).encode(),
    )

    def send(message):
        message["event_id"] = event_id(message)
        message["actual_ingestion_timestamp"] = datetime.now(timezone.utc).isoformat()
        producer.send(
            "trendcast.events.replay", partition=0, key=session.encode(), value=message
        ).get(timeout=30)

    try:
        for message in messages:
            send(message)
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            with closing(Reader()) as db:
                count = db.execute(
                    "SELECT count(*) FROM receipts WHERE replay_id=?", (session,)
                ).fetchone()[0]
            if count == 560:
                break
            time.sleep(0.5)
        assert count == 560
        with sync_playwright() as pw:
            browser = pw.chromium.launch(channel="msedge", headless=True)
            page = browser.new_page(viewport={"width": 1440, "height": 1100})
            page.goto("http://127.0.0.1:8502")
            page.get_by_role("combobox").first.click()
            page.get_by_role("option", name="Streaming Replay", exact=True).click()
            expect(
                page.get_by_text(
                    "En attente de la première décision logique complète.", exact=True
                )
            ).to_be_visible(timeout=30000)
            send(marker)
            deadline = time.monotonic() + 120
            persisted = None
            while time.monotonic() < deadline:
                with closing(Reader()) as db:
                    row = db.execute(
                        "SELECT persisted_at FROM decisions WHERE replay_id=?",
                        (session,),
                    ).fetchone()
                if row:
                    persisted = row[0]
                    break
                time.sleep(0.1)
            assert persisted
            expect(
                page.get_by_role("heading", name="Technology Radar", exact=True)
            ).to_be_visible(timeout=20000)
            appeared = datetime.now(timezone.utc)
            expect(
                page.get_by_role("button", name="Exporter le replay CSV")
            ).to_be_visible(timeout=20000)
            expect(page.locator(".js-plotly-plot").first).to_be_visible(timeout=20000)
            page.wait_for_timeout(1200)
            expect(page.get_by_test_id("stException")).to_have_count(0)
            page.screenshot(
                path=str(root / "evidence/final-streaming-replay.png"), full_page=True
            )
            browser.close()
        report = dict(
            session=session,
            persisted_at=persisted,
            observed_in_browser_at=appeared.isoformat(),
            visibility_delay_seconds=(
                appeared - datetime.fromisoformat(persisted)
            ).total_seconds(),
            poll_interval_seconds=5,
            reloaded=False,
        )
        (root / "evidence/dashboard-refresh.json").write_text(
            json.dumps(report, indent=2)
        )
        print(json.dumps(report, indent=2))
    finally:
        producer.close()


if __name__ == "__main__":
    main()
