import numpy as np
import pandas as pd

from config import GOLD
from data.repository import parquet_path, read_export, validate


def growth(values, median):
    return ((values - median) / median.clip(lower=1)).round(12)


def policy_history(data):
    """Restore the documented all-J−1 experiment from its saved predictions."""
    ref = data["reference"]
    frame = ref.rename(
        columns={
            "target": "actual_views",
            "d1_log": "predicted_views",
            "common_median": "historical_reference",
            "d1_pers": "latest_views",
        }
    ).copy()
    frame["prediction_date"] = pd.to_datetime(frame.prediction_date)
    frame["trend_score"] = growth(frame.latest_views, frame.historical_reference)
    frame["trend_rank"] = frame.groupby(
        ["project", "prediction_date"]
    ).trend_score.rank(method="dense", ascending=False)
    relative = growth(frame.predicted_views, frame.historical_reference)
    frame["trend_direction"] = pd.Series(
        np.select(
            [relative.gt(0.1), relative.lt(-0.1)],
            ["hausse", "baisse"],
            default="stable",
        ),
        index=frame.index,
    ).where(relative.notna())
    frame["latest_observation_date"] = frame.prediction_date - pd.Timedelta(days=2)
    frame["route"] = "J-1"
    frame["model_version"] = "Forêt log · ajustement " + frame.fold
    frame["scenario"] = "Validation historique · tout J−1"
    official = data["official"].copy()
    official["prediction_date"] = pd.to_datetime(official.prediction_date)
    official["latest_observation_date"] = pd.to_datetime(
        official.latest_observation_date
    )
    official["scenario"] = "Replay officiel · full-j1"
    frame = pd.concat(
        [frame[~frame.prediction_date.isin(official.prediction_date)], official],
        ignore_index=True,
    )
    frame["prediction_timestamp"] = frame.prediction_date - pd.Timedelta(seconds=1)
    return enrich(frame)


def enrich(frame):
    frame = frame.copy()
    frame["relative_prediction"] = growth(
        frame.predicted_views, frame.historical_reference
    )
    frame["absolute_error"] = (frame.predicted_views - frame.actual_views).abs()
    frame["residual"] = frame.predicted_views - frame.actual_views
    frame["relative_error"] = frame.residual.div(
        frame.actual_views.where(frame.actual_views.gt(0))
    )
    return frame


def observations(data):
    pages = tuple(data["manifest"]["panel"]["pages"])
    path = parquet_path(GOLD, "ml_dataset")
    if path:
        obs = read_export(path, ("project", "page_title", "event_date", "views"), pages)
        obs = obs[obs.project.eq(data["manifest"]["panel"]["project"])].copy()
        source = "Export Gold · ml_dataset"
    else:
        obs = (
            data["reference"][["project", "page_title", "prediction_date", "target"]]
            .rename(columns={"prediction_date": "event_date", "target": "views"})
            .copy()
        )
        source = "Release r2 · observations des fenêtres évaluées"
    obs["event_date"] = pd.to_datetime(obs.event_date)
    validate(obs, "views", ["project", "page_title", "event_date"])
    if (obs.views.dropna() < 0).any():
        raise ValueError("Volumes négatifs dans l’export.")
    return obs.sort_values(["page_title", "event_date"]), source


def descriptive_series(obs, frequency, indexed):
    rule = {"Jour": "D", "Semaine": "W-SUN", "Mois": "ME"}[frequency]
    series = (
        obs.set_index("event_date")
        .groupby("page_title")
        .views.resample(rule)
        .sum(min_count=1)
    )
    frame = series.rename("volume").reset_index()
    # Each non-empty period keeps its observed total. Missing periods remain gaps.
    if indexed:
        mean = frame.groupby("page_title").volume.transform("mean")
        frame["volume"] = 100 * frame.volume / mean.where(mean.gt(0))
    return frame


def anomalies(obs):
    parts = []
    for _, group in obs.groupby("page_title"):
        part = group.sort_values("event_date").set_index("event_date").copy()
        window = part.views.rolling("28D", closed="left", min_periods=7)
        part["médiane"] = window.median()
        part["seuil_P95"] = window.quantile(0.95)
        part["écart"] = part.views - part["médiane"]
        parts.append(part[part.views > part.seuil_P95].reset_index())
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
