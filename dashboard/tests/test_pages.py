import sys
import unittest
from pathlib import Path

from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def by_label(widgets, label):
    return next(w for w in widgets if w.label == label)


class PageTests(unittest.TestCase):
    def setUp(self):
        self.app = AppTest.from_file(str(ROOT / "app.py"), default_timeout=30).run()

    def good(self):
        self.assertFalse([e.value for e in self.app.exception])

    def navigate(self, name):
        self.app.radio(key="navbar").set_value(name).run()
        self.good()

    def test_filters_period_and_scenario(self):
        app = self.app
        app.multiselect(key="pick_pages").set_value(["Linux", "OpenAI"]).run()
        self.assertTrue(any("2 / 20" in c.value for c in app.caption))
        import datetime as dt

        app.date_input(key="date-range").set_value(
            (dt.date(2026, 11, 20), dt.date(2026, 11, 23))
        ).run()
        self.navigate("Évaluation ML")
        self.navigate("Prévisions J+1")
        self.assertEqual(len(app.multiselect(key="pick_pages").value), 2)
        self.assertEqual(
            app.date_input(key="date-range").value[0], dt.date(2026, 11, 20)
        )
        by_label(app.button, "Réinitialiser les filtres").click().run()
        by_label(app.selectbox, "Replay").set_value(
            "Robustesse · exemples archivés"
        ).run()
        app.multiselect(key="routes").set_value(["abstention"]).run()
        self.good()
        self.assertTrue(any("Abstention" in a.value for a in app.info))
        self.assertFalse(any("Concordance" in t.value for t in app.subheader))
        app.toggle[0].set_value(True).run()
        self.good()

    def test_campaign_sources_and_failure(self):
        app = self.app
        self.navigate("Évaluation ML")
        by_label(app.selectbox, "Fenêtre de validation").set_value(
            "retrospective"
        ).run()
        self.assertTrue(any("1100" in c.value for c in app.caption))
        for camp in ["Ancien test V1", "Ancien test V2"]:
            by_label(app.selectbox, "Campagne").set_value(camp).run()
            self.good()
        self.navigate("Sources & pipeline")
        for source in ["Hacker News", "Google Trends"]:
            by_label(app.selectbox, "Source analytique").set_value(source).run()
            self.good()
            self.assertTrue(
                any("Snapshots disponibles" in t.value for t in app.subheader)
            )
        by_label(app.selectbox, "Source de restitution").set_value(
            "Base connectée"
        ).run()
        self.good()


if __name__ == "__main__":
    unittest.main()
