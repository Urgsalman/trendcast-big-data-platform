import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "shared_data"
RELEASE = "hala-ml-j1-20261126-r2"
ZIP = Path(
    os.getenv(
        "TRENDCAST_RELEASE_ZIP",
        DATA / "dashboard" / "TrendCast_Hala_ML_Final_hala-j1-20261126-r2.zip",
    )
)
SHA256 = "e653e3ace8c4bc040190873ea3078a41011691e584d64f1915f70177017bd609"
ML = ROOT / "analytics" / "ml"
GOLD = Path(os.getenv("TRENDCAST_GOLD", DATA / "gold"))
SILVER = Path(os.getenv("TRENDCAST_SILVER", DATA / "silver"))
DB = Path(os.getenv("TRENDCAST_SERVING_DB", DATA / "serving.sqlite3"))
BLUE, PURPLE, GREEN, RED = "#509EE3", "#A989C5", "#88BF4D", "#EF8C8C"
ORANGE, TEAL, GRAY, INK = "#F2A86F", "#5CBDBA", "#A9BBCB", "#34495E"
DIRECTIONS = {"hausse": GREEN, "stable": TEAL, "baisse": RED, "Indéterminée": GRAY}
PAGES = [
    "Vue d’ensemble",
    "Tendances",
    "Exploration",
    "Prévisions J+1",
    "Évaluation ML",
    "Sources & pipeline",
]
