import html
import pandas as pd
import plotly.express as px
import streamlit as st

from config import BLUE, PURPLE, GREEN, RED, TEAL, GRAY, INK, DIRECTIONS

LABELS = {
    "page_title": "Technologie",
    "views": "Vues observées",
    "predicted_views": "Vues prévues",
    "actual_views": "Vues observées",
    "latest_views": "Dernières vues",
    "event_date": "Date UTC",
    "prediction_date": "Date cible",
    "trend_direction": "Direction",
    "trend_score": "Score de tendance",
    "trend_rank": "Rang",
    "latest_observation_date": "Dernière observation",
    "model_version": "Modèle",
    "historical_reference": "Médiane historique",
    "relative_prediction": "Variation prévue",
    "absolute_error": "Erreur absolue",
    "residual": "Prévu − réel",
    "relative_error": "Erreur relative",
    "candidate": "Candidat",
    "route": "Route",
    "scope": "Fenêtre",
    "volume": "Volume",
    "n": "Observations",
}

STYLE = """
<style>
[data-testid=stAppViewContainer],.stApp{background:#f4f6f9;color:#34495e}
[data-testid=stSidebar]{background:white;border-right:1px solid #e1e5eb}
[data-testid=stHeader]{background:transparent;height:2.4rem}
[data-testid=stAppDeployButton],.stAppDeployButton{display:none}
[data-testid=stSidebarHeader]{height:2.5rem;min-height:2.5rem}
[data-testid=stToolbar]{right:.5rem}
[data-testid=stMainBlockContainer]{padding:2.3rem 2rem 4rem;max-width:1620px}
[data-testid=stSidebarUserContent]{padding-top:1.3rem}
[data-testid=stVerticalBlockBorderWrapper]{background:white;border-color:#e1e5eb;border-radius:9px}
[data-testid=stVerticalBlock]:has(> div > div [data-testid=stHeadingWithActionElements]){font-family:Arial,sans-serif}
.st-key-navbar{background:white;border:1px solid #e1e5eb;border-radius:8px;padding:4px 8px}
.tc-panel,.st-key-navbar{box-shadow:0 1px 2px #34495e08}
[class*="st-key-card_"]{background:white;border-color:#e1e5eb!important}
[data-testid=stMainBlockContainer] [data-testid=stVerticalBlock][class*="st-key-card"]{background:#fff}
.st-key-navbar [role=radiogroup]{gap:4px;flex-wrap:wrap}
.st-key-navbar [role=radiogroup] label{border-radius:5px;padding:5px 10px;margin:0;color:#466178}
.st-key-navbar [role=radiogroup] label:has(input:checked){background:#e7f2fd;color:#226ca9;font-weight:600}
.st-key-navbar [role=radiogroup] label>div:first-child{display:none}
.tc-brand{font-size:25px;letter-spacing:-1px;font-weight:750;color:#3485c6}
.tc-mark{display:inline-grid;grid-template-columns:repeat(2,4px);gap:3px;vertical-align:middle;margin-right:8px}
.tc-mark i{width:4px;height:4px;background:#509ee3}
.tc-sub{color:#60798e;font-size:12px;margin:3px 0 18px}
h1{font-size:1.85rem!important;letter-spacing:-.045rem;padding:.5rem 0 .15rem!important}
h3{font-size:1.02rem!important;letter-spacing:0!important}
.tc-kpi{background:white;border:1px solid #dae3eb;border-top:3px solid var(--ac);border-radius:8px;padding:14px 15px;min-height:100px}
.tc-kpi small{color:#557088;font-size:13px}.tc-kpi b{display:block;font-size:26px;line-height:1.6;color:#314b61}
.tc-kpi span{color:#62798c;font-size:12px}
@media(max-width:800px){[data-testid=stMainBlockContainer]{padding:2.6rem 1rem 2rem}.tc-kpi{min-height:80px}}
</style>"""


def brand():
    st.markdown(
        '<div class="tc-brand"><span class="tc-mark">'
        + "<i></i>" * 6
        + '</span>TrendCast</div><div class="tc-sub">Analyse et prévision des tendances technologiques</div>',
        unsafe_allow_html=True,
    )


def number(x, digits=0):
    if pd.isna(x):
        return "Non disponible"
    return f"{x:,.{digits}f}".replace(",", " ").replace(".", ",")


def kpis(items):
    for col, (label, value, note), color in zip(
        st.columns(len(items)), items, [BLUE, PURPLE, TEAL, "#F2A86F"]
    ):
        col.markdown(
            f'<div class="tc-kpi" style="--ac:{color}"><small>{html.escape(label)}</small>'
            f"<b>{html.escape(str(value))}</b><span>{html.escape(note)}</span></div>",
            unsafe_allow_html=True,
        )


def apply_chart(key):
    event = st.session_state[key]
    points = event["selection"]["points"]
    titles = sorted({p["customdata"][0] for p in points if p.get("customdata")})
    if titles:
        st.session_state["chosen"] = titles
        st.session_state["pick_pages"] = titles


def chart(title, figure, note="", select=False, height=310):
    with st.container(border=True, key="card_" + title):
        st.subheader(title)
        if note:
            st.caption(note)
        if figure is None or not figure.data:
            st.info("Non disponible pour cette sélection.")
            return
        figure.update_layout(
            height=height,
            template="plotly_white",
            paper_bgcolor="white",
            plot_bgcolor="white",
            margin=dict(l=12, r=14, t=12, b=16),
            font=dict(color=INK, size=12),
            legend=dict(orientation="h", yanchor="bottom", y=1.01, x=0),
            colorway=[BLUE, PURPLE, TEAL, GREEN, RED, GRAY],
        )
        figure.update_xaxes(gridcolor="#eaf0f4", automargin=True)
        figure.update_yaxes(gridcolor="#eaf0f4", automargin=True)
        opts = {
            "config": {
                "displaylogo": False,
                "toImageButtonOptions": {"format": "png", "scale": 2},
            },
            "theme": None,
        }
        if select:
            key = f"chart-{title}"
            figure.update_layout(clickmode="event+select")
            st.plotly_chart(
                figure,
                key=key,
                on_select=lambda: apply_chart(key),
                selection_mode=("points", "box", "lasso"),
                **opts,
            )
        else:
            st.plotly_chart(figure, key="plot-" + title, **opts)


def bars(frame, x, y, horizontal=False, select=False, color=BLUE):
    return px.bar(
        frame,
        x=x,
        y=y,
        orientation="h" if horizontal else "v",
        labels=LABELS,
        custom_data=["page_title"] if select else None,
        color_discrete_sequence=[color],
    )


def donut(frame):
    counts = (
        frame.trend_direction.fillna("Indéterminée")
        .value_counts()
        .rename_axis("direction")
        .reset_index(name="pages")
    )
    fig = px.pie(
        counts,
        names="direction",
        values="pages",
        color="direction",
        hole=0.68,
        color_discrete_map=DIRECTIONS,
    )
    fig.update_layout(
        annotations=[
            dict(text=f"<b>{len(frame)}</b><br>pages", showarrow=False, font_size=18)
        ]
    )
    return fig


def tree(frame):
    valid = frame[frame.predicted_views.gt(0)]
    return (
        px.treemap(
            valid,
            path=["page_title"],
            values="predicted_views",
            color="trend_direction",
            color_discrete_map=DIRECTIONS,
            labels=LABELS,
        )
        if len(valid)
        else None
    )


def table(frame, title, file, columns=None):
    with st.container(border=True, key="card_" + file):
        st.subheader(title)
        view = frame.loc[:, [c for c in columns if c in frame]] if columns else frame
        st.dataframe(view.rename(columns=LABELS), hide_index=True, width="stretch")
        st.download_button(
            f"Exporter CSV · {len(view):,} lignes",
            view.to_csv(index=False).encode("utf-8-sig"),
            file_name=file + ".csv",
            mime="text/csv",
            key="csv-" + file,
        )


def clear_filters():
    for key in list(st.session_state):
        if key not in ("navbar", "mode"):
            del st.session_state[key]


def nav_to(page):
    st.session_state["navbar"] = page
