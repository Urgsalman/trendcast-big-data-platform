"""Relational replay sink. Single writer, concurrent read-only dashboard."""

import json
import sqlite3
from contextlib import contextmanager

SCHEMA = """
CREATE TABLE IF NOT EXISTS consumer_state(id INTEGER PRIMARY KEY CHECK(id=1), status TEXT, heartbeat TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS session_errors(replay_id TEXT PRIMARY KEY, detail TEXT, occurred_at TEXT);
CREATE TABLE IF NOT EXISTS decision_timings(replay_id TEXT, decision_id TEXT, queue_seconds REAL,
 history_seconds REAL, plan_seconds REAL, execution_seconds REAL, sqlite_seconds REAL,
 PRIMARY KEY(replay_id,decision_id));
CREATE TABLE IF NOT EXISTS sessions(replay_id TEXT PRIMARY KEY, config TEXT NOT NULL, started_at TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS observations(replay_id TEXT, event_id TEXT, project TEXT, page_title TEXT,
 event_date TEXT, views INTEGER, simulated_available_at TEXT, ingestion_timestamp TEXT,
 persisted_at TEXT, topic TEXT, partition_id INTEGER, offset_id INTEGER, PRIMARY KEY(replay_id,event_id));
CREATE TABLE IF NOT EXISTS predictions(replay_id TEXT, decision_id TEXT, project TEXT, page_title TEXT,
 prediction_date TEXT, prediction_timestamp TEXT, policy_version TEXT, model_version TEXT, route TEXT,
 latest_observation_date TEXT, latest_views INTEGER, latest_age INTEGER, historical_reference REAL,
 predicted_views REAL, predicted_growth REAL, trend_direction TEXT, trend_score REAL, trend_rank INTEGER,
 abstention_reason TEXT, persisted_at TEXT, PRIMARY KEY(replay_id,decision_id,project,page_title));
CREATE TABLE IF NOT EXISTS technical_metrics(replay_id TEXT, batch_id INTEGER, messages INTEGER,
 first_offset INTEGER, last_offset INTEGER, duration_seconds REAL, persisted_at TEXT,
 PRIMARY KEY(replay_id,batch_id));
CREATE TABLE IF NOT EXISTS batch_indicators(dataset_id TEXT, project TEXT, page_title TEXT,
 observations INTEGER, total_views INTEGER, first_date TEXT, last_date TEXT,
 PRIMARY KEY(dataset_id,project,page_title));
CREATE VIEW IF NOT EXISTS comparisons AS
 SELECT DISTINCT p.*, o.views actual_views, o.simulated_available_at label_available_at, abs(p.predicted_views-o.views) absolute_error,
 CASE WHEN o.views > 0 THEN abs(p.predicted_views-o.views)*1.0/o.views END relative_error
 FROM predictions p JOIN observations o ON o.replay_id=p.replay_id AND o.project=p.project
 AND o.page_title=p.page_title AND o.event_date=p.prediction_date
 WHERE p.predicted_views IS NOT NULL
 AND o.simulated_available_at < (SELECT max(prediction_timestamp) FROM decisions d WHERE d.replay_id=p.replay_id)
 AND NOT EXISTS (SELECT 1 FROM observations x WHERE x.replay_id=o.replay_id AND x.project=o.project
 AND x.page_title=o.page_title AND x.event_date=o.event_date AND x.views<>o.views);
"""


@contextmanager
def connect(path):
    db = sqlite3.connect(path, timeout=60)
    try:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA busy_timeout=60000")
        with db:
            yield db
    finally:
        db.close()


def register(db, message):
    config = json.dumps(message["config"], sort_keys=True)
    row = db.execute(
        "SELECT config FROM sessions WHERE replay_id=?", (message["replay_id"],)
    ).fetchone()
    if row and row[0] != config:
        raise ValueError(
            "Replay session configuration is immutable; choose a new replay_id"
        )
    db.execute(
        "INSERT OR IGNORE INTO sessions VALUES (?,?,?)",
        (message["replay_id"], config, message["actual_ingestion_timestamp"]),
    )


def persist_predictions(db, session, identity, result, now):
    for row in result:
        reference, prediction = (
            row.get("historical_reference"),
            row.get("predicted_views"),
        )
        growth = (
            None
            if reference is None or prediction is None
            else round((prediction - reference) / max(1, reference), 12)
        )
        names = [
            "project",
            "page_title",
            "prediction_date",
            "prediction_timestamp",
            "policy_version",
            "model_version",
            "route",
            "latest_observation_date",
            "latest_views",
            "latest_age",
            "historical_reference",
            "predicted_views",
        ]
        values = [row.get(key) for key in names]
        values = [v.isoformat() if hasattr(v, "isoformat") else v for v in values]
        db.execute(
            "INSERT INTO predictions VALUES (" + ",".join(["?"] * 20) + ")",
            [
                session,
                identity,
                *values,
                growth,
                row.get("trend_direction"),
                row.get("trend_score"),
                row.get("trend_rank"),
                row.get("abstention_reason"),
                now,
            ],
        )
