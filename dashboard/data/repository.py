"""Read the pinned release, optional upstream Parquet exports and report-only tables."""

import ast
import gzip
import hashlib
import io
import json
import zipfile
from pathlib import Path

import pandas as pd
import pyarrow.dataset as ds
import streamlit as st

from config import ML, SHA256

TABLES = {
    "comparison": ("comparaison-fenetres", "scope candidate n mae rmse r2 wape"),
    "retrospective": ("comparaison-retrospective", "scope candidate n mae"),
    "routes": (
        "repli-disponibilite",
        "scope candidate requested n macro_f1 precision5 coverage",
    ),
    "segments": ("pages-et-segments", "scope candidate group_type group n mae"),
    "cohorts": ("avec-et-sans-pics", "scope candidate cohort n mae"),
    "peaks": ("alertes-pics", "scope candidate threshold tp fp fn precision recall"),
    "direction": ("direction-comparee", "scope n pers weekly log raw_log"),
}


def validate(frame, columns, keys=()):
    missing = set(columns.split()) - set(frame)
    if missing:
        raise ValueError(f"Colonnes absentes : {', '.join(sorted(missing))}")
    if keys and (
        frame[list(keys)].isna().any().any() or frame.duplicated(list(keys)).any()
    ):
        raise ValueError(f"Clés nulles ou dupliquées : {keys}")
    return frame


@st.cache_data(show_spinner=False, max_entries=2)
def load_release(path: Path, stamp: int):
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != SHA256:
        raise ValueError("L’empreinte du ZIP ne correspond pas à la release r2.")
    with zipfile.ZipFile(io.BytesIO(raw)) as archive:
        prefix = "hala-j1-20261126-v1/"

        def read(name):
            return archive.read(prefix + name)

        def csv(name):
            return pd.read_csv(io.BytesIO(read(name)))

        result = {}
        for key, (name, cols) in TABLES.items():
            result[key] = validate(csv(f"mesures/{name}.csv"), cols)
        result["manifest"] = json.loads(read("manifest/part-00000"))
        result["proof"] = json.loads(read("verification/preuve-spark.json"))
        result["model_metadata"] = {
            route: json.loads(
                archive.read(
                    next(
                        n
                        for n in archive.namelist()
                        if f"pipelines/{route}/stages/1_" in n
                        and n.endswith("/metadata/part-00000")
                    )
                )
            )
            for route in ("j1_log", "j2_v2")
        }
        ref = pd.read_csv(
            io.BytesIO(gzip.decompress(read("evaluation/reference.csv.gz")))
        )
        keys = ["project", "page_title", "prediction_date"]
        result["reference"] = validate(
            ref,
            "target fold d1_log d1_pers d1_weekly common_median cut95 spike_ratio",
            keys,
        )
        official = csv("mesures/previsions-j1-2026-11-23.csv")
        result["official"] = validate(
            official,
            "latest_views latest_age predicted_views actual_views trend_score trend_rank route",
            keys,
        )
        result["receipts"] = csv("replay/receipts.csv")
    return result


@st.cache_data(show_spinner=False)
def report_table(prefix):
    """Table identified by its header, preserving all source rows and their order."""
    lines = (ML / "RESULTATS.md").read_text(encoding="utf-8").splitlines()
    start = next(
        i for i, line in enumerate(lines) if line.startswith("| " + prefix + " |")
    )

    def cells(row):
        return [
            s.strip().replace("**", "").strip("`") for s in row.strip("|").split("|")
        ]

    rows = []
    for line in lines[start + 2 :]:
        if not line.startswith("|"):
            break
        rows.append(cells(line))
    return pd.DataFrame(rows, columns=cells(lines[start]))


def numeric(series):
    return pd.to_numeric(
        series.str.replace(r"[\s%]", "", regex=True).str.replace(",", "."),
        errors="coerce",
    )


def feature_groups():
    tree = ast.parse((ML / "features.py").read_text(encoding="utf8"))
    return next(
        ast.literal_eval(n.value)
        for n in tree.body
        if isinstance(n, ast.Assign)
        and getattr(n.targets[0], "id", "") == "FEATURE_GROUPS"
    )


def parquet_path(root, name):
    for path in (root / name, root / (name + ".parquet")):
        if path.exists():
            return path
    return None


@st.cache_data(ttl=60, show_spinner=False, max_entries=12)
def read_export(path, columns, titles=(), limit=100000):
    dataset = ds.dataset(str(path), format="parquet", exclude_invalid_files=True)
    predicate = ds.field("page_title").isin(list(titles)) if titles else None
    scanner = dataset.scanner(columns=list(columns), filter=predicate)
    table = scanner.head(limit + 1)
    if len(table) > limit:
        raise ValueError(
            "Export trop volumineux pour cette vue. Fournir un agrégat Spark borné."
        )
    return table.to_pandas()
