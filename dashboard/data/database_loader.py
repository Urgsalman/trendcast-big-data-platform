import sqlite3
from contextlib import closing
import pandas as pd


def latest_panel(path):
    """One consistent, read-only transaction. ISO timestamps must be canonical UTC."""
    with closing(
        sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)
    ) as db:
        db.execute("BEGIN")
        key = db.execute("""SELECT prediction_date,prediction_timestamp,policy_version,project
            FROM trendcast_decisions WHERE provenance='live'
            ORDER BY prediction_date DESC,prediction_timestamp DESC,policy_version DESC,project LIMIT 1""").fetchone()
        if not key:
            return pd.DataFrame(), 0
        count = db.execute(
            "SELECT COUNT(predicted_views) FROM trendcast_decisions WHERE provenance='live'"
        ).fetchone()[0]
        panel = pd.read_sql_query(
            """SELECT * FROM trendcast_decisions WHERE provenance='live'
            AND prediction_date=? AND prediction_timestamp=? AND policy_version=? AND project=?
            ORDER BY trend_rank IS NULL,trend_rank,page_title""",
            db,
            params=key,
        )
        return panel, count
