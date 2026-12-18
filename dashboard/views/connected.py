from datetime import datetime, timezone
import sqlite3
import pandas as pd
import streamlit as st
from components.ui import bars, chart, kpis, number, table
from config import DB
from data.database_loader import latest_panel


def render():
    seconds = st.sidebar.selectbox(
        "Interrogation de la base", [30, 60, 120], format_func=lambda s: f"{s} secondes"
    )
    st.title("Décisions connectées")
    st.caption("Dernier panel publié en base · lecture seule · provenance live")

    @st.fragment(run_every=seconds)
    def poll():
        st.caption(
            "Dernière interrogation UTC · "
            + datetime.now(timezone.utc).strftime("%d/%m/%Y %H:%M:%S")
        )
        try:
            frame, count = latest_panel(DB)
        except (OSError, sqlite3.Error, pd.errors.DatabaseError):
            st.warning(
                "Base de restitution non disponible. Aucune décision en direct ne peut être affichée."
            )
            return
        if frame.empty:
            st.info(
                "Connexion établie · aucune décision de provenance live enregistrée."
            )
            return
        st.success("Base accessible · résultats lus dans la dernière publication")
        kpis(
            [
                ("Prévisions enregistrées", number(count), "toutes les décisions live"),
                ("Date cible", str(frame.prediction_date.iloc[0]), "UTC"),
                ("Pages du lot", number(len(frame)), "abstentions incluses"),
                (
                    "Couverture",
                    number(100 * frame.predicted_views.notna().mean(), 1) + " %",
                    "dernier panel",
                ),
            ]
        )
        st.caption(
            f"Dernière donnée admissible : {frame.available_at.dropna().max() if frame.available_at.notna().any() else 'Non disponible'} · dernière publication : {frame.received_at.max()}"
        )
        routes = st.multiselect(
            "Routes du dernier lot", list(frame.route.unique()), key="live-routes"
        )
        rows = frame[frame.route.isin(routes)] if routes else frame
        chart(
            "Volumes de la dernière décision",
            bars(
                rows.dropna(subset=["predicted_views"]), "page_title", "predicted_views"
            ),
        )
        table(rows, "Journal de la décision", "decisions-live")

    poll()
