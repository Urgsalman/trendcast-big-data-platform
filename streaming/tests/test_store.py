import sqlite3
from contextlib import closing
import tempfile
import unittest
from pathlib import Path
from streaming.store import SCHEMA, connect, register, persist_predictions


class StoreTests(unittest.TestCase):
    def test_sessions_atomicity_and_concurrent_reader(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "replay.sqlite3"
            with connect(path) as db:
                db.executescript(SCHEMA)
                message = dict(
                    replay_id="test",
                    config={"scenario": "normal"},
                    actual_ingestion_timestamp="2026-12-18T00:00:00+00:00",
                )
                register(db, message)
                register(db, message)
            with self.assertRaises(ValueError), connect(path) as db:
                register(db, dict(message, config={"scenario": "robustness"}))
            with self.assertRaises(sqlite3.IntegrityError), connect(path) as db:
                row = dict(
                    project="test",
                    page_title="test",
                    predicted_views=100,
                    historical_reference=50,
                )
                persist_predictions(
                    db, "test", "decision", [row, row], "2026-12-18T00:00:00+00:00"
                )
            with connect(path) as db:
                self.assertEqual(
                    db.execute("SELECT count(*) FROM predictions").fetchone()[0], 0
                )
                register(db, dict(message, replay_id="second"))
                with closing(
                    sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
                ) as reader:
                    self.assertEqual(
                        reader.execute("SELECT count(*) FROM sessions").fetchone()[0], 1
                    )
            with connect(path) as db:
                self.assertEqual(
                    db.execute("SELECT count(*) FROM sessions").fetchone()[0], 2
                )
