"""Compute cold-path indicators with distributed Spark SQL from verified observations."""

import hashlib
import os
import sqlite3
from pyspark.sql import SparkSession

from streaming.store import SCHEMA, connect


def main():
    spark = SparkSession.builder.appName("TrendCastReplayBatchIndicators").getOrCreate()
    if not spark.sparkContext.master.startswith("spark://"):
        raise ValueError("Distributed Spark required")
    path = os.environ["TRENDCAST_OBSERVATIONS_CSV"]
    with open(path, "rb") as source:
        dataset = hashlib.sha256(source.read()).hexdigest()
    # Shared HDFS URI must be readable on every executor.
    frame = (
        spark.read.option("header", True)
        .schema("project string, page_title string, event_date date, views long")
        .csv(os.environ["TRENDCAST_OBSERVATIONS_HDFS"])
    )
    frame.createOrReplaceTempView("observations")
    result = spark.sql(
        "SELECT project,page_title,count(*) observations,sum(views) total_views,min(event_date) first_date,max(event_date) last_date FROM observations GROUP BY project,page_title"
    ).collect()
    with sqlite3.connect(os.environ["TRENDCAST_REPLAY_DB"]) as db:
        db.executescript(SCHEMA)
    with connect(os.environ["TRENDCAST_REPLAY_DB"]) as db:
        for row in result:
            db.execute(
                "INSERT OR IGNORE INTO batch_indicators VALUES (?,?,?,?,?,?,?)",
                (
                    dataset,
                    row.project,
                    row.page_title,
                    row.observations,
                    row.total_views,
                    str(row.first_date),
                    str(row.last_date),
                ),
            )
    print({"dataset": dataset, "technologies": len(result)})
    spark.stop()


if __name__ == "__main__":
    main()
