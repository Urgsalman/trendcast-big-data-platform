import pandas as pd
import plotly.express as px
import streamlit as st

from components.ui import LABELS, bars, chart, donut, kpis, nav_to, number, table, tree
from config import PURPLE


def render(frame, obs, period, eligible):
    count = frame.predicted_views.count()
    total = len(eligible)
    with st.container():
        kpis(
            [
                ("Technologies suivies", number(total), "panel filtré • date cible"),
                (
                    "Prévisions disponibles",
                    f"{count} / {total}",
                    f"Couverture {number(100 * count / total, 1)} %"
                    if total
                    else "Aucune page",
                ),
                (
                    "Consultations observées",
                    number(obs.views.sum(min_count=1)),
                    "vues • période sélectionnée",
                ),
                (
                    "Hausses / baisses",
                    f"{frame.trend_direction.eq('hausse').sum()} / {frame.trend_direction.eq('baisse').sum()}",
                    "direction prévue à J+1",
                ),
            ]
        )
    st.caption(
        f"Dernière observation admissible : {frame.latest_observation_date.max():%d/%m/%Y}"
        if frame.latest_observation_date.notna().any()
        else "Dernière observation admissible : non disponible"
    )
    left, right = st.columns([1.55, 1])
    with left:
        daily = obs.groupby("event_date").views.sum(min_count=1)
        daily = (
            daily.reindex(pd.date_range(*period))
            .rename_axis("event_date")
            .reset_index()
        )
        chart(
            "Consultations du panel",
            px.line(
                daily,
                x="event_date",
                y="views",
                labels=LABELS,
                color_discrete_sequence=[PURPLE],
            ),
            "Somme des observations disponibles par jour · vues",
        )
    with right:
        chart(
            "Directions prévues",
            donut(frame),
            "Sélection par direction dans les filtres",
        )
    left, right = st.columns(2)
    with left:
        top = (
            frame.dropna(subset=["trend_rank"])
            .nsmallest(5, "trend_rank")
            .sort_values("trend_score")
        )
        chart(
            "Cinq tendances à surveiller",
            bars(top, "trend_score", "page_title", True, True),
            "Rang global conservé · cliquez sur une barre",
            True,
        )
    with right:
        popular = (
            obs.groupby("page_title", as_index=False)
            .views.sum(min_count=1)
            .nlargest(10, "views")
            .sort_values("views")
        )
        chart(
            "Technologies les plus consultées",
            bars(popular, "views", "page_title", True, True, PURPLE),
            "Vues observées sur la période · sélection interactive",
            True,
        )
    chart(
        "Répartition du trafic prévu",
        tree(frame),
        "Surface proportionnelle aux vues prévues le jour cible",
    )
    table(
        frame.sort_values("trend_rank"),
        "Synthèse du panel",
        "panel",
        [
            "page_title",
            "predicted_views",
            "trend_direction",
            "trend_score",
            "trend_rank",
            "route",
        ],
    )
    st.button(
        "Explorer les technologies sélectionnées",
        on_click=nav_to,
        args=("Exploration",),
    )
