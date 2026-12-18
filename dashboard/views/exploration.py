import plotly.express as px
import streamlit as st
from components.ui import LABELS, chart, table
from services.analytics import anomalies, descriptive_series


def render(obs):
    freq = st.sidebar.selectbox("Granularité", ["Jour", "Semaine", "Mois"])
    metric = st.sidebar.selectbox(
        "Mesure descriptive", ["Vues observées", "Indice base 100"]
    )
    log = st.sidebar.checkbox("Axe logarithmique")
    rolling = st.sidebar.checkbox("Moyenne glissante", value=True)
    series = descriptive_series(obs, freq, metric != "Vues observées")
    kind = st.sidebar.selectbox("Type de graphique", ["Courbes", "Colonnes groupées"])
    args = dict(
        x="event_date",
        y="volume",
        color="page_title",
        log_y=log,
        labels={**LABELS, "volume": metric},
    )
    fig = (
        px.line(series, **args)
        if kind == "Courbes"
        else px.bar(series, barmode="group", **args)
    )
    if rolling and not series.empty:
        smooth = series.groupby("page_title").volume.transform(
            lambda s: s.rolling(7, min_periods=3).mean()
        )
        for page, g in series.assign(smooth=smooth).groupby("page_title"):
            fig.add_scatter(
                x=g.event_date,
                y=g.smooth,
                name=page + " · moyenne",
                line=dict(dash="dot", width=1),
                showlegend=False,
            )
    chart(
        "Comparaison des technologies",
        fig,
        "Indice 100 = moyenne des totaux disponibles de chaque série sur la période choisie. Pointillés : moyenne sur 7 périodes (3 observations minimum).",
        height=440,
    )
    left, right = st.columns(2)
    with left:
        week = (
            obs.assign(jour=obs.event_date.dt.dayofweek)
            .pivot_table(
                index="page_title", columns="jour", values="views", aggfunc="mean"
            )
            .reindex(columns=range(7))
        )
        week.columns = ["Lun", "Mar", "Mer", "Jeu", "Ven", "Sam", "Dim"]
        chart(
            "Saisonnalité hebdomadaire",
            px.imshow(
                week,
                aspect="auto",
                color_continuous_scale="Blues",
                labels={"color": "Vues moyennes"},
            ),
        )
    with right:
        chart(
            "Dispersion par technologie",
            px.box(obs, x="page_title", y="views", labels=LABELS, log_y=log),
        )
    chart(
        "Distribution des consultations",
        px.histogram(obs, x="views", nbins=45, labels=LABELS),
        "Nombre de pages-jours par classe de volume",
    )
    table(anomalies(obs), "Pics observés", "pics-observes")
    st.caption(
        "Une journée dépasse le 95e percentile des 28 jours calendaires précédents disponibles dans la sélection, avec au moins 7 observations. La cause reste à documenter."
    )
    table(
        obs.groupby("page_title").views.describe().reset_index(),
        "Statistiques descriptives",
        "statistiques",
    )
