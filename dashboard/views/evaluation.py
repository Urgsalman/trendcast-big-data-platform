import pandas as pd
import plotly.express as px
import streamlit as st

from components.ui import LABELS, chart, kpis, number, table
from config import BLUE, GRAY, ML, PURPLE
from data.repository import feature_groups, numeric, report_table

METRICS = {
    "MAE": "mae",
    "RMSE": "rmse",
    "R²": "r2",
    "WAPE": "wape",
    "MASE": "mase",
    "Biais": "bias",
    "P95 absolu": "p95_abs",
    "F1 macro": "macro_f1",
}
UNITS = {
    "mae": "vues",
    "rmse": "vues",
    "p95_abs": "vues",
    "bias": "vues",
    "wape": "ratio",
    "r2": "coefficient",
    "mase": "ratio",
    "macro_f1": "score",
}
MODEL_NAMES = {
    "log": "Forêt log",
    "pers": "Persistance",
    "weekly": "Hebdomadaire",
    "raw_log": "Mélange brut–log",
    "v2": "Arbre V2",
    "raw_week": "Mélange brut–hebdo",
    "A": "Arbre relatif",
    "B": "Logistique directionnelle",
    "C": "Classement appris",
}
SCENARIOS = {
    "tout_J1": "Toutes les J−1",
    "sans_J1": "Repli intégral J−2",
    "J1_partiel": "J−1 partiellement disponible",
    "insuffisant": "J−1 et J−2 manquantes",
    "J1_tardif": "Réceptions J−1 tardives",
}


def experimental_details(data):
    with st.expander("Features, ablation de l’arbre V2 et réglages"):
        st.write(
            "Entrées des modèles sauvegardés : "
            + ", ".join(data["manifest"]["feature_order"])
        )
        st.dataframe(
            pd.DataFrame(
                [
                    {"Groupe": g, "Variables étudiées": ", ".join(v)}
                    for g, v in feature_groups().items()
                ]
            ),
            hide_index=True,
        )
        ab = report_table("Variables ajoutées à la base")
        ab["MAE"] = numeric(ab.MAE)
        chart(
            "Ablation historique du Decision Tree",
            px.bar(ab, x=ab.columns[0], y="MAE", color_discrete_sequence=[PURPLE]),
            "Même fenêtre de criblage • aucune ablation dédiée à la forêt finale",
        )
        trials = report_table("Essai")
        trials["MAE"] = numeric(trials.MAE)
        trials["RMSE"] = numeric(trials.RMSE)
        chart(
            "Compromis des configurations testées",
            px.scatter(
                trials,
                x="MAE",
                y="RMSE",
                hover_name="Essai",
                color="Features",
                color_discrete_sequence=[BLUE, PURPLE, GRAY],
            ),
            "Essais du criblage V2 · erreurs en vues",
        )
        table(trials, "Paramètres initiaux, tuning et mélanges", "tuning")
        for route, meta in data["model_metadata"].items():
            st.write(route + " · " + meta["class"].split(".")[-1])
            st.json({**meta["defaultParamMap"], **meta["paramMap"]}, expanded=False)
    with st.expander("Calendrier d’apprentissage et arbitrage final"):
        windows = report_table("Fenêtre")
        windows.columns = [
            "Pli",
            "Entraînement",
            "n train",
            "Validation",
            "n validation",
        ]
        st.dataframe(windows, hide_index=True)
        report = (ML / "RESULTATS_CANDIDAT_J1.md").read_text(encoding="utf8")
        st.write(
            next(p for p in report.split("\n\n") if p.startswith("La forêt utilise"))
        )
        st.write(
            "Les enrichissements ont dégradé le score de criblage de l’arbre. La proximité du mélange et de la forêt a favorisé un seul estimateur. La saisonnalité hebdomadaire explique la compétitivité de la baseline. Les pics rares et les signaux externes absents limitent la précision. Les fenêtres déjà examinées et la simulation de réception nécessitent une validation prospective avec available_at durable."
        )


def render(data):
    campaign = st.sidebar.selectbox(
        "Campagne", ["Politique J−1 / J−2", "Ancien test V2", "Ancien test V1"]
    )
    if campaign != "Politique J−1 / J−2":
        prefix = "Technique" if campaign.endswith("V2") else "Technique v1, ancien test"
        frame = report_table(prefix)
        choices = [c for c in frame if c.startswith(("MAE", "RMSE"))]
        metric = st.sidebar.selectbox("Métrique", choices)
        frame[metric] = numeric(frame[metric])
        chart(
            "Comparaison sur l’ancien test",
            px.bar(
                frame,
                x=metric,
                y=frame.columns[0],
                orientation="h",
                color_discrete_sequence=[BLUE],
            ),
            "30 septembre–23 novembre 2026 · 1 100 pages-jours · résultats archivés de la campagne",
            height=420,
        )
        table(frame, campaign, "anciens-modeles")
        experimental_details(data)
        return
    scopes = data["routes"].scope.drop_duplicates().tolist()
    scope = st.sidebar.selectbox(
        "Fenêtre de validation",
        scopes,
        format_func=lambda s: {
            "externes": "Trois fenêtres réunies",
            "retrospective": "Rétrospective connue",
        }.get(s, s),
    )
    label = st.sidebar.selectbox("Métrique", list(METRICS))
    metric = METRICS[label]
    policy = st.sidebar.selectbox(
        "Scénario de disponibilité",
        data["routes"].candidate.unique(),
        format_func=lambda s: SCENARIOS.get(s, s),
    )
    scores = data["routes"].query("scope == @scope and candidate == @policy").iloc[0]
    comparisons = (
        data["retrospective"] if scope == "retrospective" else data["comparison"]
    ).query("scope == @scope")
    age = st.sidebar.radio(
        "Disponibilité des modèles comparés", ["J1", "J2"], horizontal=True
    )
    comparisons = comparisons[comparisons.candidate.str.startswith(age + "_")].copy()
    baseline = data["comparison"] if scope != "retrospective" else data["retrospective"]
    weekly = baseline.query("scope == @scope and candidate == 'J1_weekly'").iloc[0]
    gain = 100 * (1 - scores.mae / weekly.mae) if scores.n == weekly.n else None
    kpis(
        [
            ("MAE", number(scores.mae, 2), "vues"),
            ("RMSE", number(scores.rmse, 2), "vues"),
            ("R²", number(scores.r2, 3), f"{int(scores.n)} pages-jours"),
            (
                "Gain MAE / hebdomadaire",
                number(gain, 2) + " %" if gain is not None else "Non comparable",
                "sur les clés communes",
            ),
        ]
    )
    st.caption(
        f"{scope} · {int(scores.n)} prévisions sur {int(scores.requested)} demandées · disponibilité simulée"
    )
    left, right = st.columns([1.5, 1])
    with left:
        comparisons["Modèle"] = (
            comparisons.candidate.str.split("_", n=1).str[1].map(MODEL_NAMES)
        )
        palette = {name: GRAY for name in comparisons["Modèle"]}
        palette.update({"Forêt log": BLUE, "Mélange brut–log": PURPLE})
        chart(
            "Comparaison des modèles",
            px.bar(
                comparisons.sort_values(metric),
                x=metric,
                y="Modèle",
                orientation="h",
                color="Modèle",
                color_discrete_map=palette,
                labels={**LABELS, metric: label},
            ).update_layout(showlegend=False),
            f"{label} en {UNITS[metric]} · même fenêtre et même disponibilité",
            height=370,
        )
    with right:
        with st.container(border=True):
            st.subheader("Volume, direction et classement")
            st.write(
                f"WAPE **{number(100 * scores.wape, 2)} %** · {SCENARIOS.get(policy, policy)}"
            )
            st.write(
                f"MASE **{number(scores.mase, 3)}** · Biais **{number(scores.bias, 2)} vues**"
            )
            st.write(
                f"P95 absolu **{number(scores.p95_abs, 2)} vues** · F1 macro **{number(scores.macro_f1, 3)}**"
            )
            st.divider()
            st.write(
                f"Precision@5 **{number(100 * scores.precision5, 2)} %** · NDCG@5 **{number(scores.ndcg5, 3)}** · Spearman **{number(scores.spearman, 3)}**"
            )
            st.caption(
                "Le classement publié utilise la persistance normalisée. La direction vient du volume prévu."
            )
    for baseline in ("weekly", "pers"):
        value = comparisons.loc[
            comparisons.candidate.eq(age + "_" + baseline), "mae"
        ].iloc[0]
        comparisons["Gain MAE / " + baseline + " (%)"] = 100 * (
            1 - comparisons.mae / value
        )
    table(comparisons, "Résultats par candidat", "comparaison")
    windows = data["direction"][
        ~data["direction"].scope.isin(["externes", "retrospective"])
    ]
    chart(
        "F1 macro au fil des fenêtres",
        px.line(
            windows,
            x="scope",
            y=["pers", "weekly", "log", "raw_log"],
            markers=True,
            labels={"value": "F1 macro", "scope": "Début du pli"},
        ),
        "Validation J−1 · direction de chaque modèle",
    )
    experimental_details(data)
    with st.expander("Erreurs, pics et stabilité par technologie"):
        # The row-level archive contains the two pure routes; mixed scenarios have aggregate reports.
        age_col = {"tout_J1": "d1_log", "sans_J1": "d2_v2"}.get(policy)
        ref = data["reference"]
        scoped = (
            ref[ref.fold.ne("retrospective")]
            if scope == "externes"
            else ref[ref.fold == scope]
        )
        if age_col:
            errors = scoped.assign(residual=scoped[age_col] - scoped.target)
            chart(
                "Prévisions archivées et labels",
                px.scatter(
                    errors, x="target", y=age_col, hover_name="page_title", opacity=0.55
                ),
                f"{policy} · {len(errors)} clés",
            )
            chart(
                "Résidus par technologie",
                px.box(errors, x="page_title", y="residual", labels=LABELS),
            )
            chart(
                "Histogramme des résidus",
                px.histogram(errors, x="residual", labels=LABELS),
            )
        seg = data["segments"].query(
            "scope == @scope and candidate == @policy and group_type == 'page_title'"
        )
        table(
            seg.sort_values("mae", ascending=False),
            "Erreurs par technologie",
            "segments",
        )
        table(
            data["cohorts"].query("scope == @scope and candidate == @policy"),
            "Diagnostic avec et sans pics",
            "cohortes",
        )
        peaks = data["peaks"].query(
            "scope == @scope and threshold == 'cut95' and candidate in ['J1_log','J1_pers','J1_weekly']"
        )
        chart(
            "Détection des pics P95",
            px.bar(peaks, x="candidate", y=["precision", "recall"], barmode="group"),
            "Diagnostic J−1 · les pics restent dans les métriques officielles",
        )
        linux = data["official"].query("page_title == 'Linux'")
        if len(linux):
            row = linux.iloc[0]
            st.write(
                f"Linux · {row.prediction_date} : {number(row.actual_views)} vues observées, {number(row.predicted_views, 2)} prévues. L’origine du pic est inconnue."
            )
