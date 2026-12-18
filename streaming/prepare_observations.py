"""Extract observed labels only, never model outputs, from the pinned release."""

import gzip
import hashlib
import io
import json
from pathlib import Path
import zipfile

import pandas as pd


def main():
    archive = Path(
        "shared_data/dashboard/TrendCast_Hala_ML_Final_hala-j1-20261126-r2.zip"
    )
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    if digest != "e653e3ace8c4bc040190873ea3078a41011691e584d64f1915f70177017bd609":
        raise ValueError("Release checksum mismatch")
    prefix = "hala-j1-20261126-v1/"
    with zipfile.ZipFile(archive) as package:
        manifest = json.loads(package.read(prefix + "manifest/part-00000"))
        reference = pd.read_csv(
            io.BytesIO(
                gzip.decompress(package.read(prefix + "evaluation/reference.csv.gz"))
            )
        )
    data = reference.loc[
        reference.fold.eq("retrospective"),
        ["project", "page_title", "prediction_date", "target"],
    ].rename(columns={"prediction_date": "event_date", "target": "views"})
    panel = manifest["panel"]
    if (
        data.isna().any().any()
        or data.duplicated(["project", "page_title", "event_date"]).any()
    ):
        raise ValueError("Missing or duplicate observations")
    if set(data.page_title) != set(panel["pages"]) or set(data.project) != {
        panel["project"]
    }:
        raise ValueError("Panel mismatch")
    if (data.views < 0).any() or (data.views % 1 != 0).any():
        raise ValueError("Invalid views")
    expected = set(pd.date_range("2026-09-30", "2026-11-23").strftime("%Y-%m-%d"))
    if len(data) != 1100 or any(
        set(group.event_date) != expected for _, group in data.groupby("page_title")
    ):
        raise ValueError("Incomplete daily coverage")
    data["views"] = data.views.astype("int64")
    destination = Path("shared_data/replay")
    destination.mkdir(parents=True, exist_ok=True)
    csv = destination / "observations.csv"
    data.sort_values(["event_date", "page_title"]).to_csv(csv, index=False)
    (destination / "manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )
    evidence = dict(
        source=str(archive),
        sha256=digest,
        member=prefix + "evaluation/reference.csv.gz",
        selection="fold=retrospective; target is observed label; no prediction columns extracted",
        rows=len(data),
        technologies=20,
        days=55,
        first="2026-09-30",
        last="2026-11-23",
        missing=0,
        duplicates=0,
        output_sha256=hashlib.sha256(csv.read_bytes()).hexdigest(),
        independent_validation=False,
        suggested_decision_start="2026-10-28",
        suggested_decision_end="2026-11-22",
    )
    (destination / "provenance.json").write_text(
        json.dumps(evidence, indent=2), encoding="utf-8"
    )
    print(json.dumps(evidence, indent=2))


if __name__ == "__main__":
    main()
