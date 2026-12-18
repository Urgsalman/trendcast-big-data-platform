import pandas as pd
import plotly.express as px
import streamlit as st
from components.ui import LABELS, chart, table
from config import BLUE, GOLD, GRAY, SILVER, TEAL
from data.repository import numeric, parquet_path, read_export, report_table
from services.monitoring import cluster_status


def render(data, obs, source):
    selected = st.sidebar.selectbox(
        "Source analytique", ["Wikimedia", "Hacker News", "Google Trends"]
    )
    if selected == "Wikimedia":
        st.subheader("Wikimedia · corpus global et panel")
        table(report_table("Indicateur"), "Profil Gold mesuré par Spark", "profil-gold")
        left, right = st.columns(2)
        with left:
            day = obs.groupby("event_date", as_index=False).agg(
                pages=("page_title", "nunique")
            )
            chart(
                "Couverture temporelle du panel",
                px.scatter(day, x="event_date", y="pages", labels=LABELS),
                source,
            )
        with right:
            chart(
                "Distribution des vues du panel",
                px.histogram(obs, x="views", nbins=50, labels=LABELS),
                source,
            )
        total = (
            obs.page_title.nunique()
            * ((obs.event_date.max() - obs.event_date.min()).days + 1)
            if len(obs)
            else 0
        )
        st.write(
            f"Périmètre chargé : {len(obs):,} observations · {obs.page_title.nunique()} pages · "
            f"{obs.views.isna().sum()} volumes nuls · {obs.duplicated(['project', 'page_title', 'event_date']).sum()} clés dupliquées · "
            f"{total - len(obs):,} pages-jours sans ligne dans cette période."
        )
        daily = parquet_path(GOLD, "daily_metrics")
        if daily:
            table(
                read_export(
                    daily,
                    (
                        "event_date",
                        "project",
                        "total_views",
                        "pages_count",
                        "average_views",
                    ),
                ),
                "Totaux du corpus Gold",
                "gold-global",
            )
    else:
        snapshots = report_table("Date du snapshot")
        is_hn = selected == "Hacker News"
        name = "hackernews" if is_hn else "google_trends"
        cols = (
            (
                "observation_date",
                "stories_count",
                "average_score",
                "maximum_score",
                "total_comments",
            )
            if is_hn
            else ("observation_date", "geo", "observations_count", "distinct_trends")
        )
        path = parquet_path(GOLD, name + "_metrics")
        if path:
            frame = read_export(path, cols)
            note = "Export Gold"
        else:
            ix = [0, 1, 2, 3] if is_hn else [0, 4, 5]
            frame = snapshots.iloc[:, ix].copy()
            frame.columns = (
                ["observation_date", "stories_count", "average_score", "total_comments"]
                if is_hn
                else ["observation_date", "observations_count", "distinct_trends"]
            )
            for c in frame.columns[1:]:
                frame[c] = numeric(frame[c])
            if is_hn:
                frame["maximum_score"] = None
            else:
                frame["geo"] = "MA"  # Geography in the source table header.
            note = "Snapshots documentés · RESULTATS.md"
        chart(
            "Activité Hacker News" if is_hn else "Couverture des recherches par région",
            px.bar(
                frame,
                x="observation_date",
                y="stories_count" if is_hn else "distinct_trends",
                color=None if is_hn else "geo",
            ),
            note,
        )
        table(frame, "Snapshots disponibles", name)
        detail = parquet_path(SILVER, name)
        if detail:
            columns = (
                (
                    "title",
                    "score",
                    "comments_count",
                    "event_timestamp",
                    "kafka_timestamp",
                )
                if is_hn
                else (
                    "title",
                    "geo",
                    "approx_traffic",
                    "event_timestamp",
                    "kafka_timestamp",
                )
            )
            rows = read_export(detail, columns)
            table(
                rows.sort_values(
                    "comments_count" if is_hn else "kafka_timestamp", ascending=False
                ),
                "Détail des observations",
                name + "-detail",
            )
        else:
            st.caption(
                "Détail des articles ou termes : non disponible. Fournir l’export Silver pour afficher les observations individuelles."
            )
    st.subheader("Chaîne de traitement")
    st.code(
        "API → Kafka → Bronze → Silver → Gold → Spark ML\n"
        "                                 Modèles → Replay → Dashboard\n"
        "Kafka → Historique disponible → Inférence → Base → Dashboard (intégration à vérifier)",
        language=None,
    )
    st.caption(
        "Soulaimane · ingestion, Silver et Gold  /  Zakaria · automatisation, Spark-HDFS et Bronze  /  Hala · modèles et validation  /  Nadir · intégration de restitution prévue"
    )
    stats = cluster_status()
    stats.update(
        {
            "Dernière ingestion": "Non disponible",
            "Dernier batch": "Non disponible",
            "Dernière inférence directe": "Non disponible",
        }
    )
    st.dataframe(
        pd.DataFrame(stats.items(), columns=["Mesure", "Lecture actuelle"]).astype(str),
        hide_index=True,
        width="stretch",
    )
    proof = data["proof"]
    counts = data["official"].route.value_counts()
    routes = ["J-1", "J-2", "abstention"]
    distribution = pd.DataFrame(
        [
            {"Scénario": "Replay officiel", "Route": r, "Pages": int(counts.get(r, 0))}
            for r in routes
        ]
        + [
            {
                "Scénario": "Robustesse simulée",
                "Route": r,
                "Pages": proof["abstentions" if r == "abstention" else r],
            }
            for r in routes
        ]
    )
    chart(
        "Couverture des routes en replay",
        px.bar(
            distribution,
            x="Pages",
            y="Scénario",
            color="Route",
            orientation="h",
            color_discrete_map={"J-1": BLUE, "J-2": TEAL, "abstention": GRAY},
        ),
        "Reçus simulés · deux scénarios archivés distincts",
    )
    st.caption(
        f"Robustesse : {proof['requested'] - proof['abstentions']} prévisions sur {proof['requested']} pages et {proof['ranked']} rangs disponibles. Les retards en production restent à mesurer."
    )
