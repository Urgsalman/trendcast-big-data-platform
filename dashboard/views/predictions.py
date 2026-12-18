import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from components.ui import LABELS, bars, chart, kpis, number, table
from config import BLUE, ORANGE, PURPLE


def render(frame, obs):
    page = st.selectbox("Fiche technologie", sorted(frame.page_title.unique()))
    row = frame[frame.page_title == page].iloc[0]
    st.caption(
        f"Décision UTC {row.prediction_timestamp} · cible {row.prediction_date:%d/%m/%Y} · {row.scenario}"
    )
    latest = (
        str(row.latest_observation_date.date())
        if pd.notna(row.latest_observation_date)
        else "Aucun reçu admissible"
    )
    kpis(
        [
            ("Prévision J+1", number(row.predicted_views), "vues"),
            ("Dernière observation", number(row.latest_views), latest),
            (
                "Niveau habituel",
                number(row.historical_reference, 1),
                "médiane admissible",
            ),
            ("Route du modèle", row.route, str(row.model_version)),
        ]
    )
    reveal = st.toggle(
        "Révéler les valeurs réelles et les erreurs",
        key="reveal-" + str(row.prediction_date.date()),
    )
    st.caption(
        f"Direction : {row.trend_direction} · Rang global : {number(row.trend_rank)} · "
        f"Label {'disponible' if pd.notna(row.actual_views) else 'non disponible'} · disponibilité J−1 simulée"
    )
    past = obs[
        (obs.page_title == page) & (obs.event_date <= row.latest_observation_date)
    ].copy()
    # Include the actual admissible input even when the evaluation archive has a calendar gap.
    last = pd.DataFrame(
        {"event_date": [row.latest_observation_date], "views": [row.latest_views]}
    ).dropna()
    past = (
        pd.concat([past[["event_date", "views"]], last])
        .drop_duplicates("event_date", keep="last")
        .sort_values("event_date")
    )
    series = past.set_index("event_date").views
    if not series.empty:
        series = series.reindex(pd.date_range(series.index.min(), series.index.max()))
    if pd.isna(row.predicted_views):
        st.info("Abstention · " + str(row.get("abstention_reason", "Non disponible")))
    fig = go.Figure(
        go.Scatter(
            x=series.index,
            y=series,
            mode="lines",
            name="Historique observé",
            line_color=PURPLE,
        )
    )
    fig.add_scatter(
        x=[row.prediction_date],
        y=[row.predicted_views],
        mode="markers",
        name="Prévision J+1",
        marker=dict(size=13, color=BLUE, symbol="diamond"),
    )
    if reveal and pd.notna(row.actual_views):
        fig.add_scatter(
            x=[row.prediction_date],
            y=[row.actual_views],
            mode="markers",
            name="Réel révélé",
            marker=dict(size=13, color=PURPLE),
        )
    fig.update_yaxes(title="Consultations (vues)")
    chart(
        "Historique et prévision · " + page,
        fig,
        "Historique descriptif borné au dernier jour admissible · dernière entrée issue de l’archive",
    )
    columns = [
        "page_title",
        "prediction_date",
        "prediction_timestamp",
        "latest_observation_date",
        "latest_views",
        "predicted_views",
        "trend_direction",
        "trend_rank",
        "route",
        "model_version",
    ]
    if reveal:
        matched = frame.dropna(subset=["predicted_views", "actual_views"])
        left, right = st.columns(2)
        with left:
            tidy = matched.melt(
                id_vars="page_title",
                value_vars=["actual_views", "predicted_views"],
                var_name="série",
                value_name="vues",
            )
            chart(
                "Réel et prévision par technologie",
                px.bar(
                    tidy,
                    x="page_title",
                    y="vues",
                    color="série",
                    barmode="group",
                    color_discrete_map={
                        "actual_views": PURPLE,
                        "predicted_views": BLUE,
                    },
                    labels=LABELS,
                ),
            )
        with right:
            fig = px.scatter(
                matched,
                x="actual_views",
                y="predicted_views",
                hover_name="page_title",
                labels=LABELS,
            )
            if len(matched):
                top = matched[["actual_views", "predicted_views"]].max().max()
                fig.add_shape(
                    type="line",
                    x0=0,
                    y0=0,
                    x1=top,
                    y1=top,
                    line=dict(dash="dot", color="#9eafbb"),
                )
            chart(
                "Concordance réel / prévu",
                fig,
                "Diagonale : prévision égale à l’observation",
            )
        left, right = st.columns(2)
        with left:
            chart(
                "Distribution des erreurs signées",
                px.histogram(
                    matched,
                    x="residual",
                    labels=LABELS,
                    color_discrete_sequence=[ORANGE],
                ),
            )
        with right:
            chart(
                "Erreurs absolues par technologie",
                bars(
                    matched.sort_values("absolute_error"),
                    "absolute_error",
                    "page_title",
                    True,
                    color=ORANGE,
                ),
            )
        chart(
            "Écarts relatifs au volume réel",
            bars(
                matched.dropna(subset=["relative_error"]).sort_values("relative_error"),
                "relative_error",
                "page_title",
                True,
                color=ORANGE,
            ),
            "Ratio (prévu − réel) / réel · labels strictement positifs",
        )
        columns += ["actual_views", "absolute_error", "relative_error"]
    table(frame, "Décisions du jour", "replay", columns)
