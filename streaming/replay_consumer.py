"""Kafka Structured Streaming adapter for the unchanged Wikimedia candidate.

SQLite is a dedicated persistent replay sink, separate from the live sink.
One ordered Kafka partition provides barriers across micro-batch boundaries.
"""

import json
import os
import sqlite3
import time
import threading
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, types as T
from analytics.ml.candidate import WikimediaCandidate, OBSERVATION_SCHEMA
from streaming.replay_clock import event_id, utc
from streaming.store import (
    SCHEMA as RELATIONAL_SCHEMA,
    connect,
    register,
    persist_predictions,
)


SCHEMA = """
CREATE TABLE IF NOT EXISTS receipts (
 replay_id TEXT, event_id TEXT, payload TEXT NOT NULL,
 topic TEXT, partition_id INTEGER, offset_id INTEGER, persisted_at TEXT,
 PRIMARY KEY(replay_id,event_id));
CREATE TABLE IF NOT EXISTS decisions (
 replay_id TEXT, event_id TEXT, prediction_timestamp TEXT, payload TEXT,
 persisted_at TEXT, latency_seconds REAL,
 PRIMARY KEY(replay_id,event_id));
CREATE TABLE IF NOT EXISTS batches (
 batch_id INTEGER PRIMARY KEY, rows_count INTEGER, persisted_at TEXT);
"""


def main():
    spark = SparkSession.builder.appName("TrendCastHistoricalReplay").getOrCreate()
    if not spark.sparkContext.master.startswith("spark://"):
        raise ValueError("Distributed Spark master required")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    properties = spark._jvm.java.util.Properties()
    properties.setProperty(
        "bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    )
    properties.setProperty(
        "key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer"
    )
    properties.setProperty(
        "value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer"
    )
    verifier = spark._jvm.org.apache.kafka.clients.consumer.KafkaConsumer(properties)
    try:
        partitions = verifier.partitionsFor("trendcast.events.replay")
        if partitions.size() != 1 or partitions.get(0).partition() != 0:
            raise ValueError("Replay topic must contain exactly partition zero")
    finally:
        verifier.close()
    model = WikimediaCandidate.load(spark, os.environ["TRENDCAST_MODEL_URI"])
    print(
        json.dumps(
            {
                "model_loaded": model.manifest["policy_version"],
                "master": spark.sparkContext.master,
            }
        ),
        flush=True,
    )
    db_path = Path(os.environ["TRENDCAST_REPLAY_DB"])
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as db:
        db.executescript(SCHEMA)
        db.executescript(RELATIONAL_SCHEMA)

    def heartbeat():
        while True:
            try:
                with connect(db_path) as db:
                    db.execute(
                        "INSERT OR REPLACE INTO consumer_state VALUES (1,?,?,?)",
                        (
                            "running",
                            datetime.now(timezone.utc).isoformat(),
                            spark.sparkContext.applicationId,
                        ),
                    )
            except sqlite3.Error:
                pass
            time.sleep(5)

    threading.Thread(target=heartbeat, daemon=True).start()
    history_schema = T.StructType(
        [T.StructField(k, v) for k, v in OBSERVATION_SCHEMA.items()]
    )

    def consume(batch, batch_id):
        started = time.monotonic()
        # A bounded micro-batch and single partition preserve marker order.
        rows = batch.orderBy("offset").collect()
        with connect(db_path) as db:
            for row in rows:
                if row.partition != 0:
                    raise ValueError("Replay requires partition zero only")
                message = json.loads(row.value)
                if event_id(message) != message["event_id"]:
                    raise ValueError("Invalid message identity")
                session, identity = message["replay_id"], message["event_id"]
                if message["kind"] == "session":
                    if message["config"]["manifest"] != model.manifest:
                        raise ValueError("Producer and loaded model manifests differ")
                    register(db, message)
                    db.commit()
                    continue
                if not db.execute(
                    "SELECT 1 FROM sessions WHERE replay_id=?", (session,)
                ).fetchone():
                    raise ValueError("Session declaration missing")
                if message["kind"] == "observation":
                    if (
                        message["project"] != model.manifest["panel"]["project"]
                        or message["page_title"] not in model.manifest["panel"]["pages"]
                    ):
                        raise ValueError("Observation outside model panel")
                    if type(message["views"]) is not int or message["views"] < 0:
                        raise ValueError("Invalid observation")
                    db.execute(
                        "INSERT OR IGNORE INTO receipts VALUES (?,?,?,?,?,?,?)",
                        (
                            session,
                            identity,
                            json.dumps(message),
                            row.topic,
                            row.partition,
                            row.offset,
                            datetime.now(timezone.utc).isoformat(),
                        ),
                    )
                    db.execute(
                        "INSERT OR IGNORE INTO observations VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            session,
                            identity,
                            message["project"],
                            message["page_title"],
                            message["event_date"],
                            message["views"],
                            message["simulated_available_at"],
                            message["actual_ingestion_timestamp"],
                            datetime.now(timezone.utc).isoformat(),
                            row.topic,
                            row.partition,
                            row.offset,
                        ),
                    )
                elif message["kind"] == "decision":
                    # Persist the complete observation group before evaluating its barrier.
                    # A batch without a barrier commits on context exit; checkpoint retry
                    # remains idempotent if the process stops before that commit.
                    db.commit()
                    if db.execute(
                        "SELECT 1 FROM decisions WHERE replay_id=? AND event_id=?",
                        (session, identity),
                    ).fetchone():
                        continue
                    decision_started = time.monotonic()
                    queue_seconds = (
                        datetime.now(timezone.utc)
                        - utc(message["actual_ingestion_timestamp"])
                    ).total_seconds()
                    cutoff = utc(message["prediction_timestamp"])
                    stored = [
                        json.loads(r[0])
                        for r in db.execute(
                            "SELECT payload FROM receipts WHERE replay_id=?", (session,)
                        )
                    ]
                    admitted = [
                        r for r in stored if utc(r["simulated_available_at"]) < cutoff
                    ]
                    if len(admitted) != message["expected_observations"]:
                        raise ValueError(
                            "Barrier incomplete or session reused with different input"
                        )
                    history = spark.createDataFrame(
                        [
                            (
                                r["project"],
                                r["page_title"],
                                date.fromisoformat(r["event_date"]),
                                r["views"],
                                utc(r["simulated_available_at"]),
                            )
                            for r in admitted
                        ],
                        history_schema,
                    )
                    history_seconds = time.monotonic() - decision_started
                    planning_started = time.monotonic()
                    plan = model.evaluate(history, cutoff)
                    plan_seconds = time.monotonic() - planning_started
                    execution_started = time.monotonic()
                    result = [r.asDict() for r in plan.collect()]
                    execution_seconds = time.monotonic() - execution_started
                    sqlite_started = time.monotonic()
                    now = datetime.now(timezone.utc)
                    db.execute(
                        "INSERT INTO decisions VALUES (?,?,?,?,?,?)",
                        (
                            session,
                            identity,
                            cutoff.isoformat(),
                            json.dumps(result, default=str),
                            now.isoformat(),
                            (
                                now - utc(message["actual_ingestion_timestamp"])
                            ).total_seconds(),
                        ),
                    )
                    persist_predictions(db, session, identity, result, now.isoformat())
                    db.commit()
                    db.execute(
                        "INSERT OR IGNORE INTO decision_timings VALUES (?,?,?,?,?,?,?)",
                        (
                            session,
                            identity,
                            queue_seconds,
                            history_seconds,
                            plan_seconds,
                            execution_seconds,
                            time.monotonic() - sqlite_started,
                        ),
                    )
                    db.commit()
                else:
                    raise ValueError("Unknown replay message")
            db.execute(
                "INSERT OR IGNORE INTO batches VALUES (?,?,?)",
                (batch_id, len(rows), datetime.now(timezone.utc).isoformat()),
            )
            for session in {json.loads(row.value)["replay_id"] for row in rows}:
                offsets = [
                    row.offset
                    for row in rows
                    if json.loads(row.value)["replay_id"] == session
                ]
                db.execute(
                    "INSERT OR IGNORE INTO technical_metrics VALUES (?,?,?,?,?,?,?)",
                    (
                        session,
                        batch_id,
                        len(offsets),
                        min(offsets),
                        max(offsets),
                        time.monotonic() - started,
                        datetime.now(timezone.utc).isoformat(),
                    ),
                )

    def guarded_consume(batch, batch_id):
        try:
            consume(batch, batch_id)
        except Exception as exc:
            sessions = {
                json.loads(row.value)["replay_id"]
                for row in batch.select("value").collect()
            }
            with connect(db_path) as db:
                for session in sessions:
                    db.execute(
                        "INSERT OR REPLACE INTO session_errors VALUES (?,?,?)",
                        (
                            session,
                            type(exc).__name__,
                            datetime.now(timezone.utc).isoformat(),
                        ),
                    )
            raise

    source = (
        spark.readStream.format("kafka")
        .option(
            "kafka.bootstrap.servers",
            os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
        )
        .option("subscribe", "trendcast.events.replay")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 1000)
        .load()
        .selectExpr("CAST(value AS STRING) value", "topic", "partition", "offset")
    )
    (
        source.writeStream.foreachBatch(guarded_consume)
        .option("checkpointLocation", os.environ["TRENDCAST_REPLAY_CHECKPOINT"])
        .trigger(processingTime="5 seconds")
        .start()
        .awaitTermination()
    )


if __name__ == "__main__":
    main()
