"""BI view backed exclusively by the persisted historical streaming replay."""

from contextlib import closing
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3

import pandas as pd
import plotly.express as px
import streamlit as st
from components.ui import kpis, chart, LABELS
from data.replay_status import session_status


def render():
    st.title("Streaming Replay")
    st.caption(
        "Observations historiques réelles · disponibilité simulée · inférence calculée pendant le streaming"
    )
    path = Path(
        os.environ.get(
            "TRENDCAST_REPLAY_DB",
            str(
                Path(__file__).resolve().parents[2]
                / "shared_data/replay/replay.sqlite3"
            ),
        )
    )
    try:
        with closing(
            sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
        ) as db:
            sessions = db.execute(
                "SELECT replay_id,config FROM sessions ORDER BY started_at DESC"
            ).fetchall()
    except sqlite3.Error:
        st.warning("Base de replay indisponible. Démarrez le consommateur Spark.")
        return
    if not sessions:
        st.info("En attente d’une session publiée dans Kafka.")
        return
    with st.sidebar:
        st.subheader("Filtres du replay")
        session = st.selectbox(
            "Session de replay", [r[0] for r in sessions], key="replay-session"
        )
        config = json.loads(dict(sessions)[session])
        interval = st.selectbox("Actualisation du replay", [2, 5, 10], index=1)
        pages = st.multiselect(
            "Technologies du replay",
            config["manifest"]["panel"]["pages"],
            key="replay-pages",
        )
        routes = st.multiselect(
            "Routes ML", ["J-1", "J-2", "abstention"], key="replay-routes"
        )
        directions = st.multiselect(
            "Directions prévues",
            ["hausse", "stable", "baisse"],
            key="replay-directions",
        )
        follow = st.checkbox("Suivre la dernière décision", value=True)
        st.caption(
            "Les filtres restent actifs pendant l’actualisation. Une session terminée reste terminée."
        )

    @st.fragment(run_every=interval)
    def refresh():
        try:
            with closing(
                sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
            ) as db:
                db.execute("BEGIN")
                count = db.execute(
                    "SELECT count(*) FROM receipts WHERE replay_id=?", (session,)
                ).fetchone()[0]
                decisions = db.execute(
                    "SELECT prediction_timestamp,payload,persisted_at,latency_seconds FROM decisions WHERE replay_id=? ORDER BY prediction_timestamp",
                    (session,),
                ).fetchall()
                comparisons = pd.read_sql_query(
                    "SELECT * FROM comparisons WHERE replay_id=?", db, params=(session,)
                )
                metrics = pd.read_sql_query(
                    "SELECT * FROM technical_metrics WHERE replay_id=? ORDER BY batch_id",
                    db,
                    params=(session,),
                )
                tables = {
                    r[0]
                    for r in db.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    )
                }
                heartbeat = (
                    db.execute(
                        "SELECT heartbeat FROM consumer_state WHERE id=1"
                    ).fetchone()
                    if "consumer_state" in tables
                    else None
                )
                error = (
                    db.execute(
                        "SELECT detail FROM session_errors WHERE replay_id=?",
                        (session,),
                    ).fetchone()
                    if "session_errors" in tables
                    else None
                )
                total, generated = db.execute(
                    "SELECT count(*),sum(predicted_views IS NOT NULL) FROM predictions WHERE replay_id=?",
                    (session,),
                ).fetchone()
        except (sqlite3.Error, pd.errors.DatabaseError):
            st.warning(
                "Lecture momentanément indisponible ; nouvelle tentative au prochain rafraîchissement."
            )
            return
        status, expected = session_status(
            config, len(decisions), count, heartbeat[0] if heartbeat else None, error
        )
        generated = generated or 0
        latency = sum(r[3] for r in decisions) / len(decisions) if decisions else None
        st.caption(
            f"Session {session} · période logique {config['start']} → {config['end']} · actualisation réelle UTC {datetime.now(timezone.utc):%H:%M:%S}"
        )
        kpis(
            [
                (
                    "Événements consommés",
                    f"{count:,}",
                    "Observations uniques persistées",
                ),
                (
                    "Prévisions générées",
                    str(generated),
                    f"{total - generated} abstentions",
                ),
                (
                    "Couverture",
                    f"{generated / total:.0%}" if total else "—",
                    "Sur les décisions persistées",
                ),
            ]
        )
        kpis(
            [
                ("Décisions persistées", f"{len(decisions)} / {expected}", status),
                (
                    "Latence moyenne",
                    f"{latency:.2f} s" if latency is not None else "—",
                    "Publication du marqueur → persistance",
                ),
                ("Statut du replay", status, "Déduit des résultats et du heartbeat"),
            ]
        )
        st.progress(
            min(1.0, len(decisions) / expected),
            text=f"{len(decisions)} décisions sur {expected}",
        )
        with st.container(border=True):
            st.subheader("Monitoring du pipeline")
            st.markdown(
                "**Replay Producer → Kafka → Spark Structured Streaming → Spark ML → SQLite → Dashboard**"
            )
            st.caption(
                f"Publication reçue : {session} · offsets consommés : "
                + (
                    f"{metrics.first_offset.min()}–{metrics.last_offset.max()} · {len(metrics)} micro-batches"
                    if not metrics.empty
                    else "en attente"
                )
                + f" · modèle : {config['manifest']['policy_version']}"
            )
            st.caption(
                "Ces compteurs prouvent le traitement enregistré ; ils ne constituent pas un contrôle de santé instantané de tous les services."
            )
        if not decisions:
            st.info("En attente de la première décision logique complète.")
            return
        selected = (
            decisions[-1][0]
            if follow
            else st.selectbox(
                "Décision historique UTC",
                [r[0] for r in decisions],
                index=len(decisions) - 1,
                key="replay-date",
            )
        )
        current = next(r for r in decisions if r[0] == selected)
        frame = pd.DataFrame(json.loads(current[1]))
        st.subheader("Technology Radar")
        st.caption(
            f"Décision historique UTC : {selected} · cible : {frame.prediction_date.iloc[0]} · écriture réelle UTC : {current[2]}"
        )
        if pages:
            frame = frame[frame.page_title.isin(pages)]
        if routes:
            frame = frame[frame.route.isin(routes)]
        if directions:
            frame = frame[frame.trend_direction.isin(directions)]
        if frame.empty:
            st.info("Aucune décision pour ces filtres.")
            return
        left, right = st.columns([1.4, 1])
        with left:
            chart(
                "Top 5 des tendances",
                px.bar(
                    frame.dropna(subset=["trend_score"])
                    .nlargest(5, "trend_score")
                    .sort_values("trend_score"),
                    x="trend_score",
                    y="page_title",
                    orientation="h",
                    labels=LABELS,
                ),
                note="Classement relatif ; distinct du volume de consultations.",
            )
        with right:
            chart(
                "Routes du modèle",
                px.pie(
                    frame,
                    names="route",
                    hole=0.68,
                    color="route",
                    color_discrete_map={
                        "J-1": "#509ee3",
                        "J-2": "#a989c5",
                        "abstention": "#a9bdcf",
                    },
                ),
            )
        left, right = st.columns([1.4, 1])
        with left:
            with st.container(border=True):
                st.subheader("Popularité et Trend Score")
                fig = px.scatter(
                    frame.dropna(subset=["trend_score"]),
                    x="latest_views",
                    y="trend_score",
                    color="route",
                    hover_name="page_title",
                    custom_data=["page_title"],
                    labels=LABELS,
                    color_discrete_sequence=["#509ee3", "#a989c5"],
                )
                fig.update_layout(
                    template="plotly_white",
                    height=310,
                    margin=dict(l=10, r=10, t=20, b=10),
                )
                selection = st.plotly_chart(
                    fig,
                    key="replay-scatter-" + session,
                    on_select="rerun",
                    width="stretch",
                )
                st.caption(
                    "Sélectionnez des points pour filtrer les détails et les comparaisons ci-dessous."
                )
        with right:
            chart(
                "Directions prévues",
                px.pie(
                    frame.dropna(subset=["trend_direction"]),
                    names="trend_direction",
                    hole=0.68,
                    color="trend_direction",
                    color_discrete_map={
                        "hausse": "#84bf41",
                        "stable": "#54babc",
                        "baisse": "#ef8591",
                    },
                ),
            )
        if selection.selection.points:
            chosen = [point["customdata"][0] for point in selection.selection.points]
            frame = frame[frame.page_title.isin(chosen)]
        chart(
            "Dernières vues et prévisions J+1",
            px.bar(
                frame.melt(
                    id_vars="page_title",
                    value_vars=["latest_views", "predicted_views"],
                    var_name="Mesure",
                    value_name="Vues",
                ),
                x="page_title",
                y="Vues",
                color="Mesure",
                barmode="group",
                labels=LABELS,
            ),
        )
        columns = [
            "page_title",
            "latest_observation_date",
            "prediction_date",
            "latest_views",
            "predicted_views",
            "trend_score",
            "trend_direction",
            "trend_rank",
            "route",
            "abstention_reason",
        ]
        st.dataframe(
            frame[columns].rename(columns=LABELS), hide_index=True, width="stretch"
        )
        st.download_button(
            "Exporter le replay CSV",
            frame.to_csv(index=False).encode("utf-8-sig"),
            "streaming-replay.csv",
            "text/csv",
        )
        if not comparisons.empty:
            comparisons = comparisons[
                (
                    pd.to_datetime(comparisons.label_available_at, utc=True)
                    < pd.Timestamp(selected)
                )
                & comparisons.page_title.isin(frame.page_title)
            ]
            if not comparisons.empty:
                technology = st.selectbox(
                    "Explorer réel et prédit",
                    sorted(comparisons.page_title.unique()),
                    key="replay-detail",
                )
                detail = comparisons[comparisons.page_title.eq(technology)].sort_values(
                    "prediction_date"
                )
                chart(
                    "Réel et prédit devenu admissible",
                    px.line(
                        detail.melt(
                            id_vars="prediction_date",
                            value_vars=["actual_views", "predicted_views"],
                            var_name="Mesure",
                            value_name="Vues",
                        ),
                        x="prediction_date",
                        y="Vues",
                        color="Mesure",
                        markers=True,
                        labels=LABELS,
                    ),
                )
                errors = comparisons.predicted_views - comparisons.actual_views
                total_views = comparisons.actual_views.abs().sum()
                kpis(
                    [
                        (
                            "MAE du replay",
                            f"{errors.abs().mean():.2f}",
                            "Population filtrée",
                        ),
                        (
                            "RMSE du replay",
                            f"{errors.pow(2).mean() ** 0.5:.2f}",
                            "Population filtrée",
                        ),
                        (
                            "WAPE du replay",
                            f"{errors.abs().sum() / total_views:.2%}"
                            if total_views
                            else "—",
                            "Labels déjà admissibles uniquement",
                        ),
                    ]
                )
        left, right = st.columns(2)
        with left:
            if not metrics.empty:
                progress = metrics.copy()
                progress["Messages cumulés"] = progress.messages.cumsum()
                chart(
                    "Progression du transport",
                    px.line(
                        progress, x="persisted_at", y="Messages cumulés", markers=True
                    ),
                    note="Messages consommés, y compris marqueurs et répétitions.",
                )
        with right:
            timeline = pd.DataFrame(
                decisions,
                columns=[
                    "Décision historique",
                    "payload",
                    "Écriture réelle UTC",
                    "Latence (s)",
                ],
            )
            chart(
                "Latence des décisions",
                px.line(
                    timeline, x="Écriture réelle UTC", y="Latence (s)", markers=True
                ),
            )
        st.caption(
            "Démonstration technique historique ; ces métriques ne sont pas une nouvelle validation scientifique indépendante."
        )

    refresh()
