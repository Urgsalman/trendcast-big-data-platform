from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st

from components.ui import STYLE, brand, clear_filters
from config import PAGES, ZIP
from data.repository import load_release
from services.analytics import enrich, observations, policy_history
from views import (
    connected,
    evaluation,
    exploration,
    overview,
    pipeline,
    predictions,
    trends,
    streaming_replay,
)

st.set_page_config(
    page_title="TrendCast · Observatoire technologique",
    page_icon="▦",
    layout="wide",
    initial_sidebar_state="expanded",
    menu_items={"About": "TrendCast · ESI"},
)
# Preserve shared widget values while a scientific or monitoring page hides them.
for name in ("search", "date-range", "directions", "routes", "target-day"):
    if name in st.session_state:
        st.session_state[name] = st.session_state[name]
st.markdown(STYLE, unsafe_allow_html=True)
with st.sidebar:
    brand()
    mode = st.selectbox(
        "Source de restitution",
        ["Historique", "Base connectée", "Streaming Replay"],
        key="mode",
    )
    st.divider()
if mode == "Streaming Replay":
    streaming_replay.render()
    st.stop()
if mode == "Base connectée":
    connected.render()
    st.stop()

try:
    data = load_release(ZIP, ZIP.stat().st_mtime_ns)
    history = policy_history(data)
    observations_all, source = observations(data)
except (OSError, ValueError, KeyError) as exc:
    st.error(f"Lecture impossible : {exc}")
    st.code(r".\dashboard\prepare.ps1", language="powershell")
    st.stop()

page = st.radio(
    "Navigation", PAGES, key="navbar", horizontal=True, label_visibility="collapsed"
)
with st.sidebar:
    st.subheader("Filtres")
    st.button("Réinitialiser les filtres", on_click=clear_filters, width="stretch")
st.caption("Mode historique — disponibilité simulée lorsque applicable")
headings = [
    "Vue d’ensemble",
    "Tendances technologiques",
    "Exploration et comparaison",
    "Prévisions et replay J+1",
    "Évaluation du Machine Learning",
    "Sources, qualité et pipeline",
]
st.title(headings[PAGES.index(page)])
if page == PAGES[4]:
    evaluation.render(data)
elif page == PAGES[5]:
    pipeline.render(data, observations_all, source)
else:
    pages = sorted(data["manifest"]["panel"]["pages"])
    with st.sidebar:
        search = st.text_input(
            "Rechercher une technologie", placeholder="Python, Linux…", key="search"
        )
        if "pick_pages" not in st.session_state:
            st.session_state.pick_pages = st.session_state.get("chosen", [])
        picked = st.multiselect(
            "Technologies",
            pages,
            key="pick_pages",
            placeholder="Toutes les technologies",
        )
        st.session_state.chosen = picked
        matching = [
            p
            for p in (picked or pages)
            if search.casefold() in p.replace("_", " ").casefold()
        ]
        low = observations_all.event_date.min().date()
        high = observations_all.event_date.max().date()
        period = st.date_input(
            "Période descriptive UTC",
            (max(low, high - timedelta(days=27)), high),
            min_value=low,
            max_value=high,
            key="date-range",
            format="DD/MM/YYYY",
        )
        if len(period) != 2:
            st.info("Choisissez la fin de la période.")
            st.stop()
    lo, hi = map(pd.Timestamp, period)
    obs = observations_all[
        observations_all.event_date.between(lo, hi)
        & observations_all.page_title.isin(matching)
    ]
    available = history[history.prediction_date.between(lo, hi)]
    if page == PAGES[2]:
        st.caption(
            f"{source} · {len(obs):,} observations · {len(matching)} technologies"
        )
        if obs.empty:
            st.info("Aucune observation pour les filtres sélectionnés.")
        else:
            exploration.render(obs)
    else:
        dates = sorted(available.prediction_date.dt.date.unique(), reverse=True)
        if not dates:
            st.info("Aucune décision archivée dans la période sélectionnée.")
            st.stop()
        with st.sidebar:
            date = st.selectbox(
                "Date cible UTC",
                dates,
                key="target-day",
                format_func=lambda d: d.strftime("%d/%m/%Y"),
            )
            scope = available[available.prediction_date.eq(pd.Timestamp(date))]
            if page == PAGES[3] and str(date) == data["proof"]["target"]:
                scenario = st.selectbox(
                    "Replay", ["Politique tout J−1", "Robustesse · exemples archivés"]
                )
                if scenario.startswith("Robustesse"):
                    samples = pd.DataFrame(data["proof"]["replay_examples"])
                    samples["prediction_date"] = pd.to_datetime(samples.prediction_date)
                    samples["prediction_timestamp"] = pd.to_datetime(
                        samples.prediction_timestamp
                    )
                    samples["latest_observation_date"] = pd.to_datetime(
                        samples.latest_observation_date
                    )
                    samples = samples.merge(
                        data["official"][["page_title", "actual_views"]],
                        on="page_title",
                        validate="1:1",
                    )
                    samples["scenario"] = "Robustesse · exemples archivés uniquement"
                    scope = enrich(samples)
            dirs = st.multiselect(
                "Direction prévue",
                ["hausse", "stable", "baisse", "Indéterminée"],
                key="directions",
                placeholder="Toutes les directions",
            )
            routes = st.multiselect(
                "Route du modèle",
                sorted(scope.route.unique()),
                key="routes",
                placeholder="Toutes les routes",
            )
        subset = scope[scope.page_title.isin(matching)]
        if dirs:
            subset = subset[subset.trend_direction.fillna("Indéterminée").isin(dirs)]
        if routes:
            subset = subset[subset.route.isin(routes)]
        obs = obs[obs.page_title.isin(subset.page_title)]
        active = [*picked, *dirs, *routes] + ([search] if search else [])
        st.caption(
            f"Wikimedia · cible du {date:%d/%m/%Y} · {len(subset)} / {len(scope)} technologies · "
            + (", ".join(active) if active else "panel complet")
        )
        if subset.empty:
            st.info(
                "Aucune décision pour ces filtres. Vous pouvez réinitialiser la sélection."
            )
        elif page == PAGES[0]:
            st.caption(f"{source} · observations du {lo:%d/%m/%Y} au {hi:%d/%m/%Y}")
            overview.render(subset, obs, period, subset.page_title)
        elif page == PAGES[1]:
            trends.render(
                subset, available[available.page_title.isin(subset.page_title)]
            )
        else:
            predictions.render(subset, obs)
st.sidebar.divider()
st.sidebar.caption(
    "Dernière lecture du dashboard · "
    + datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
)
st.sidebar.caption("Source · release ML r2 et résultats Spark documentés")
