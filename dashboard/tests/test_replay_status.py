from datetime import datetime, timezone, timedelta
import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from data.replay_status import session_status


class StatusTests(unittest.TestCase):
    def test_completed_session_does_not_follow_consumer_state(self):
        config = {"start": "2026-11-18", "end": "2026-11-20"}
        now = datetime.now(timezone.utc)
        for heartbeat, error in [
            (None, None),
            (now.isoformat(), None),
            (None, "failure"),
        ]:
            self.assertEqual(
                session_status(config, 3, 600, heartbeat, error, now), ("Terminée", 3)
            )

    def test_observed_lifecycle(self):
        config = {"start": "2026-11-18", "end": "2026-11-20"}
        now = datetime.now(timezone.utc)
        self.assertEqual(session_status(config, 0, 0, None, None, now)[0], "En attente")
        self.assertEqual(
            session_status(config, 1, 560, now.isoformat(), None, now)[0], "En cours"
        )
        self.assertEqual(
            session_status(
                config, 1, 560, (now - timedelta(seconds=31)).isoformat(), None, now
            )[0],
            "Interrompue",
        )
        self.assertEqual(
            session_status(config, 1, 560, now.isoformat(), "failure", now)[0],
            "En erreur",
        )
