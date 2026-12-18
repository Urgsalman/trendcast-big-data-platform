import unittest
from streaming.replay_clock import event_id, plan, utc


class ClockTests(unittest.TestCase):
    def messages(self, scenario="normal"):
        panel = [f"test-{i}" for i in range(20)]
        rows = [
            dict(
                project="test", page_title=p, event_date=f"2026-11-{d:02}", views="100"
            )
            for d in range(1, 5)
            for p in panel
        ]
        return list(
            plan(
                rows,
                replay_id="unit-test",
                start="2026-11-04",
                end="2026-11-05",
                panel=panel,
                project="test",
                scenario=scenario,
            )
        )

    def test_barrier_count_and_cutoff(self):
        seen = []
        for message in self.messages():
            if message["kind"] == "observation":
                seen.append(message)
            else:
                self.assertEqual(len(seen), message["expected_observations"])
                self.assertTrue(
                    all(
                        utc(o["simulated_available_at"])
                        < utc(message["prediction_timestamp"])
                        for o in seen
                    )
                )

    def test_retry_identity(self):
        message = self.messages()[0]
        original = message["event_id"]
        message["actual_ingestion_timestamp"] = "2026-12-18T12:00:00+00:00"
        self.assertEqual(event_id(message), original)

    def test_robustness_delays(self):
        messages = self.messages("robustness")
        first = next(m for m in messages if m["kind"] == "decision")
        admitted = messages[: messages.index(first)]
        latest = {}
        for message in admitted:
            latest[message["page_title"]] = message["event_date"]
        self.assertEqual(sum(v == "2026-11-03" for v in latest.values()), 10)
        self.assertEqual(sum(v == "2026-11-02" for v in latest.values()), 5)
        self.assertEqual(sum(v == "2026-11-01" for v in latest.values()), 5)
