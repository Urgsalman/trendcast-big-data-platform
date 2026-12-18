import sqlite3
from contextlib import closing
import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import ZIP
from data.database_loader import latest_panel
from data.repository import load_release, validate
from services.analytics import anomalies, descriptive_series, growth, policy_history


class ArchiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = load_release(ZIP, ZIP.stat().st_mtime_ns)
        cls.history = policy_history(cls.data)

    def test_metrics_from_individual_forecasts(self):
        ref = self.data["reference"].query("fold != 'retrospective'").copy()
        row = (
            self.data["routes"]
            .query("candidate=='tout_J1' and scope=='externes'")
            .iloc[0]
        )
        self.assertEqual(
            (len(ref), ref.prediction_date.nunique(), len(self.data["official"])),
            (2520, 126, 20),
        )
        e = ref.d1_log - ref.target
        for expected, computed in [
            (row.mae, e.abs().mean()),
            (row.rmse, np.sqrt((e**2).mean())),
            (row.wape, e.abs().sum() / ref.target.sum()),
            (
                row.r2,
                1
                - e.var(ddof=0) / ref.target.var(ddof=0)
                - e.mean() ** 2 / ref.target.var(ddof=0),
            ),
        ]:
            self.assertAlmostEqual(expected, computed, places=6)
        gain = 1 - e.abs().mean() / (ref.d1_weekly - ref.target).abs().mean()
        self.assertAlmostEqual(gain, 0.2784208352, places=7)

    def test_direction_and_statistical_ranking(self):
        ref = self.data["reference"].query("fold!='retrospective'").copy()
        actual = growth(ref.target, ref.common_median)
        pred = growth(ref.d1_log, ref.common_median)

        def direction(score):
            return np.select([score.gt(0.1), score.lt(-0.1)], [1, -1], default=0)

        a, b = direction(actual), direction(pred)
        f1 = np.mean(
            [
                2 * np.sum((a == k) & (b == k)) / (np.sum(a == k) + np.sum(b == k))
                for k in [-1, 0, 1]
            ]
        )
        self.assertAlmostEqual(f1, 0.592129396446)
        ref["score"] = growth(ref.d1_pers, ref.common_median)
        ref["truth"] = actual

        def top_weights(x):
            cut = x.nlargest(5).min()
            return (
                x.gt(cut).astype(float)
                + x.eq(cut) * (5 - x.gt(cut).sum()) / x.eq(cut).sum()
            )

        p5 = np.mean(
            [
                (top_weights(g.score) * top_weights(g.truth)).sum() / 5
                for _, g in ref.groupby("prediction_date")
            ]
        )
        self.assertAlmostEqual(p5, 0.495238095238)
        off = self.data["official"]
        np.testing.assert_allclose(
            growth(off.latest_views, off.historical_reference), off.trend_score
        )
        np.testing.assert_array_equal(
            off.trend_score.rank(method="dense", ascending=False), off.trend_rank
        )

    def test_decision_dates_and_routes(self):
        h = self.history
        self.assertFalse(
            h.duplicated(["project", "page_title", "prediction_date"]).any()
        )
        self.assertTrue((h.prediction_timestamp < h.prediction_date).all())
        self.assertTrue((h.latest_observation_date < h.prediction_timestamp).all())
        official = self.data["official"]
        self.assertTrue(
            official.model_version.eq(
                self.data["manifest"]["routes"]["1"]["model_version"]
            ).all()
        )
        self.assertEqual(len(h), len(self.data["reference"]))
        proof = self.data["proof"]
        self.assertEqual(
            proof["requested"], proof["J-1"] + proof["J-2"] + proof["abstentions"]
        )
        examples = pd.DataFrame(proof["replay_examples"])
        self.assertTrue(
            examples.loc[examples.route == "abstention", "predicted_views"].isna().all()
        )
        self.assertTrue(examples.loc[examples.route == "J-2", "fallback_used"].all())
        self.assertTrue(
            examples.loc[examples.historical_reference.isna(), "trend_rank"]
            .isna()
            .all()
        )

    def test_missing_days_and_anomaly(self):
        index = pd.date_range("2026-01-01", periods=10).delete(2)
        obs = pd.DataFrame(
            {"event_date": index, "page_title": "test", "views": [10] * 8 + [100]}
        )
        series = descriptive_series(obs, "Jour", False)
        self.assertTrue(
            series.loc[series.event_date.eq("2026-01-03"), "volume"].isna().all()
        )
        self.assertEqual(anomalies(obs).iloc[0]["écart"], 90)
        self.assertAlmostEqual(descriptive_series(obs, "Jour", True).volume.mean(), 100)
        with self.assertRaises(ValueError):
            validate(pd.concat([obs, obs]), "views", ["page_title", "event_date"])


class ServingTests(unittest.TestCase):
    def test_readonly_reconnect_and_no_duplicate(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "serving.db"
            with self.assertRaises(sqlite3.OperationalError):
                latest_panel(path)
            self.assertFalse(path.exists())
            with closing(sqlite3.connect(path)) as db:
                db.executescript(
                    (
                        Path(__file__).resolve().parents[1] / "data/serving.sql"
                    ).read_text()
                )
                insert = """INSERT INTO trendcast_decisions(policy_version,project,page_title,prediction_date,
                    prediction_timestamp,received_at,route,abstention_reason,provenance)
                    VALUES (?,?,?,?,?,?,'abstention','no_admissible_history',?)"""
                fixture = (
                    "test",
                    "test",
                    "test",
                    "2026-01-02",
                    "2026-01-01T23:00:00Z",
                    "2026-01-01T23:00:01Z",
                )
                db.execute(insert, fixture + ("replay",))
                db.commit()
                self.assertTrue(latest_panel(path)[0].empty)
                fixture = ("test2", *fixture[1:])
                db.execute(insert, fixture + ("live",))
                db.commit()
                with self.assertRaises(sqlite3.IntegrityError):
                    db.execute(insert, fixture + ("live",))
                panel, count = latest_panel(path)
                self.assertEqual(len(panel), 1)
                self.assertEqual(count, 0)
                self.assertTrue(panel.predicted_views.isna().all())


if __name__ == "__main__":
    unittest.main()
