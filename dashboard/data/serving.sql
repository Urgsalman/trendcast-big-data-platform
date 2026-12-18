-- Optional read contract. The producer commits an entire panel in one transaction.
CREATE TABLE IF NOT EXISTS trendcast_decisions (
  policy_version TEXT NOT NULL, project TEXT NOT NULL, page_title TEXT NOT NULL,
  prediction_date TEXT NOT NULL, prediction_timestamp TEXT NOT NULL,
  available_at TEXT, received_at TEXT NOT NULL,
  route TEXT NOT NULL CHECK (route IN ('J-1','J-2','abstention')),
  model_version TEXT, predicted_views REAL, actual_views REAL,
  latest_observation_date TEXT, latest_views INTEGER, historical_reference REAL,
  trend_direction TEXT, trend_score REAL, trend_rank INTEGER, abstention_reason TEXT,
  provenance TEXT NOT NULL CHECK (provenance IN ('live','replay')),
  CHECK ((route='abstention' AND predicted_views IS NULL AND abstention_reason IS NOT NULL)
    OR (route <> 'abstention' AND predicted_views IS NOT NULL AND predicted_views >= 0 AND model_version IS NOT NULL)),
  PRIMARY KEY (policy_version, prediction_date, prediction_timestamp, project, page_title)
);
CREATE INDEX IF NOT EXISTS decisions_recent ON trendcast_decisions(provenance, prediction_date DESC, prediction_timestamp DESC);
