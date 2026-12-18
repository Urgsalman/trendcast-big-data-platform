"""Exercise live polling against an isolated, temporary test DB and dashboard."""

import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from playwright.sync_api import sync_playwright, expect

ROOT = Path(__file__).resolve().parents[1]


def run():
    with tempfile.TemporaryDirectory() as temp, socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        base = f"http://127.0.0.1:{port}"
        path = Path(temp) / "fixture.db"
        env = {**os.environ, "TRENDCAST_SERVING_DB": str(path)}
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "streamlit",
                "run",
                "app.py",
                "--server.port",
                str(port),
                "--server.address",
                "127.0.0.1",
                "--server.headless",
                "true",
            ],
            cwd=ROOT,
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            for _ in range(40):
                try:
                    with urlopen(base + "/_stcore/health", timeout=1):
                        break
                except URLError:
                    time.sleep(0.3)
            with sync_playwright() as pw:
                browser = pw.chromium.launch(
                    channel=os.getenv("TRENDCAST_BROWSER", "msedge")
                )
                page = browser.new_page()
                page.goto(base)
                page.get_by_text("Historique", exact=True).first.click()
                page.get_by_role("option", name="Base connectée").click()
                expect(
                    page.get_by_text("Base de restitution non disponible", exact=False)
                ).to_be_visible()
                with closing(sqlite3.connect(path)) as db:
                    db.executescript((ROOT / "data/serving.sql").read_text())
                    insert = """INSERT INTO trendcast_decisions(policy_version,project,page_title,prediction_date,
                        prediction_timestamp,received_at,route,abstention_reason,provenance)
                        VALUES ('fixture','fixture',?,'2026-01-02','2026-01-01T23:00:00Z','2026-01-01T23:00:01Z',
                        'abstention','no_admissible_history','live')"""
                    db.execute(insert, ("fixture-a",))
                    db.commit()
                    expect(
                        page.get_by_role("button", name="Exporter CSV · 1 lignes")
                    ).to_be_visible(timeout=45000)
                    db.execute(insert, ("fixture-b",))
                    db.commit()
                    expect(
                        page.get_by_role("button", name="Exporter CSV · 2 lignes")
                    ).to_be_visible(timeout=45000)
                path.rename(path.with_suffix(".offline"))
                expect(
                    page.get_by_text("Base de restitution non disponible", exact=False)
                ).to_be_visible(timeout=45000)
                path.with_suffix(".offline").rename(path)
                expect(
                    page.get_by_role("button", name="Exporter CSV · 2 lignes")
                ).to_be_visible(timeout=45000)
                browser.close()
                print(
                    "PASS refresh: missing database, next panel, interruption and recovery",
                    flush=True,
                )
        finally:
            proc.terminate()
            proc.wait(timeout=15)


if __name__ == "__main__":
    run()
