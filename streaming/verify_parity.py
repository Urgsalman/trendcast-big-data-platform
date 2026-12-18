"""Recompute every persisted decision with the unchanged batch candidate."""

import json
import math
import os
import sqlite3
from contextlib import closing
from datetime import date

from pyspark.sql import SparkSession, types as T
from analytics.ml.candidate import WikimediaCandidate, OBSERVATION_SCHEMA
from streaming.replay_clock import utc


def main():
    spark = SparkSession.builder.appName("TrendCastReplayParity").getOrCreate()
    if not spark.sparkContext.master.startswith("spark://"):
        raise ValueError("Distributed Spark required")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    model = WikimediaCandidate.load(spark, os.environ["TRENDCAST_MODEL_URI"])
    schema = T.StructType([T.StructField(k, v) for k, v in OBSERVATION_SCHEMA.items()])
    checked = 0
    with closing(
        sqlite3.connect(
            "file:" + os.environ["TRENDCAST_REPLAY_DB"] + "?mode=ro", uri=True
        )
    ) as db:
        prefix = os.environ.get("TRENDCAST_PARITY_PREFIX", "")
        for session, cutoff, payload in db.execute(
            "SELECT replay_id,prediction_timestamp,payload FROM decisions WHERE substr(replay_id,1,?)=?",
            (len(prefix), prefix),
        ):
            records = [
                json.loads(r[0])
                for r in db.execute(
                    "SELECT payload FROM receipts WHERE replay_id=?", (session,)
                )
            ]
            known = [
                (
                    r["project"],
                    r["page_title"],
                    date.fromisoformat(r["event_date"]),
                    r["views"],
                    utc(r["simulated_available_at"]),
                )
                for r in records
                if utc(r["simulated_available_at"]) < utc(cutoff)
            ]
            batch = model.evaluate(
                spark.createDataFrame(known, schema), utc(cutoff)
            ).collect()
            saved = {r["page_title"]: r for r in json.loads(payload)}
            if len(batch) != len(saved):
                raise AssertionError("Panel mismatch")
            for row in batch:
                for key in [
                    "predicted_views",
                    "trend_score",
                    "trend_rank",
                    "route",
                    "trend_direction",
                    "abstention_reason",
                ]:
                    expected = saved[row.page_title][key]
                    actual = row[key]
                    if isinstance(actual, float) and expected is not None:
                        assert math.isclose(
                            actual, expected, rel_tol=1e-10, abs_tol=1e-8
                        ), (session, row.page_title, key)
                    else:
                        assert actual == expected, (
                            session,
                            row.page_title,
                            key,
                            actual,
                            expected,
                        )
            checked += 1
    if not checked:
        raise AssertionError("No streaming decisions to verify")
    print(
        json.dumps(
            {
                "parity": "passed",
                "decisions": checked,
                "relative_tolerance": 1e-10,
                "absolute_tolerance": 1e-8,
            }
        ),
        flush=True,
    )
    spark.stop()


if __name__ == "__main__":
    main()
