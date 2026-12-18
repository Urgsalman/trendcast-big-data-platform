import pandas as pd
import plotly.express as px
import streamlit as st
from components.ui import LABELS, bars, chart, donut, table, tree
from config import DIRECTIONS


def render(frame, history):
    left, right = st.columns([1.2, 1])
    with left:
        chart(
            "Classement des tendances",
            bars(
                frame.sort_values("trend_score"),
                "trend_score",
                "page_title",
                True,
                True,
            ),
            "Persistance normalisée · rang calculé sur le panel complet",
            True,
            height=450,
        )
    with right:
        fig = px.scatter(
            frame,
            x="trend_score",
            y="predicted_views",
            color="trend_direction",
            custom_data=["page_title"],
            hover_name="page_title",
            labels=LABELS,
            color_discrete_map=DIRECTIONS,
        )
        fig.update_traces(marker_size=12)
        chart(
            "Popularité et progression relative",
            fig,
            "Cliquez ou encadrez plusieurs points pour filtrer",
            True,
            height=450,
        )
    left, right = st.columns(2)
    with left:
        chart(
            "Variation prévue par technologie",
            bars(
                frame.sort_values("relative_prediction"),
                "relative_prediction",
                "page_title",
                True,
                True,
            ),
            "Écart du volume prévu à la médiane historique · ratio",
            True,
        )
    with right:
        chart("Distribution des directions", donut(frame))
    if not history.empty:
        grid = history.pivot(
            index="page_title", columns="prediction_date", values="trend_score"
        )
        grid = grid.reindex(
            columns=pd.date_range(grid.columns.min(), grid.columns.max())
        )
        chart(
            "Évolution du score de tendance",
            px.imshow(
                grid,
                aspect="auto",
                color_continuous_scale="RdBu",
                color_continuous_midpoint=0,
                labels={"x": "Date cible UTC", "y": "Technologie", "color": "Score"},
            ),
        )
    chart("Volumes prévus par technologie", tree(frame))
    table(
        frame.sort_values("trend_rank"),
        "Détail du classement",
        "tendances",
        [
            "page_title",
            "trend_rank",
            "latest_views",
            "latest_observation_date",
            "historical_reference",
            "predicted_views",
            "relative_prediction",
            "trend_direction",
            "trend_score",
            "route",
        ],
    )
    with st.expander("Lire le classement"):
        st.write(
            "Le score utilise (dernières vues − médiane) / max(1, médiane). La direction applique une bande stable de ±10 % aux vues prévues rapportées à la même médiane. Les ex æquo conservent leur rang dense."
        )
