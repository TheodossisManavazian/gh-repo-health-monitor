"""Streamlit dashboard. Placeholder until Milestone 1 produces real metrics: it only proves it can read Postgres."""

import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

from src.common.settings import load_settings

st.set_page_config(page_title="OSS Health Monitor", layout="wide")
st.title("Open-Source Project Health Monitor")
st.caption(
    "Indicators support dependency review. They do not prove a repository is unsafe or abandoned. "
    "Data is a replay of historical GH Archive events (simulated streaming)."
)

TABLES = ["repos", "repo_week_metrics", "repo_response_metrics", "events", "coverage_hours"]


@st.cache_resource
def get_engine():
    return create_engine(load_settings().sqlalchemy_url)


try:
    with get_engine().connect() as conn:
        counts = {t: conn.execute(text(f"SELECT count(*) FROM {t}")).scalar_one() for t in TABLES}
except SQLAlchemyError as exc:
    st.error(f"Cannot reach Postgres: {exc}")
    st.stop()

st.success("Connected to Postgres")
st.subheader("Table row counts")
st.table({"table": list(counts), "rows": list(counts.values())})
if not any(counts.values()):
    st.info("No data yet. Metrics will appear here once the batch job has run.")
