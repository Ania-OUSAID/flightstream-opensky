from __future__ import annotations

import os
from datetime import datetime, timezone

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="FlightStream OpenSky", layout="wide")
st.title("FlightStream OpenSky — Dashboard Gold")
st.caption("Agrégats temps réel issus de Kafka/Flink, persistés dans PostgreSQL.")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "flightstream")
POSTGRES_USER = os.getenv("POSTGRES_USER", "flightstream")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "flightstream")


def get_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


@st.cache_data(ttl=10)
def load_data(limit: int = 300) -> pd.DataFrame:
    query = """
    SELECT
        aggregate_id,
        window_type,
        window_start,
        window_end,
        origin_country,
        flights_count,
        avg_altitude_m,
        avg_speed_kmh,
        on_ground_count,
        created_at
    FROM gold.aggregates
    ORDER BY created_at DESC
    LIMIT %s
    """
    with get_connection() as conn:
        return pd.read_sql(query, conn, params=(limit,))


try:
    df = load_data()
except Exception as exc:
    st.error(f"Impossible de lire PostgreSQL: {exc}")
    st.stop()

now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
st.write(f"Dernière actualisation : {now}")

if df.empty:
    st.warning("Aucun agrégat pour le moment. Lance le producer puis les jobs Flink.")
    st.stop()

col1, col2, col3, col4 = st.columns(4)
col1.metric("Agrégats reçus", len(df))
col2.metric("Pays", df["origin_country"].nunique())
col3.metric("Vols max/fenêtre", int(df["flights_count"].max()))
col4.metric("Vitesse moyenne max km/h", round(float(df["avg_speed_kmh"].max() or 0), 2))

window_type = st.selectbox("Type de fenêtre", ["Tous"] + sorted(df["window_type"].dropna().unique().tolist()))
filtered = df if window_type == "Tous" else df[df["window_type"] == window_type]

st.subheader("Derniers agrégats")
st.dataframe(filtered, use_container_width=True)

st.subheader("Nombre de vols par pays — derniers agrégats")
country_stats = (
    filtered.groupby("origin_country", as_index=False)["flights_count"]
    .sum()
    .sort_values("flights_count", ascending=False)
    .head(20)
)
st.bar_chart(country_stats.set_index("origin_country"))

st.subheader("Altitude moyenne par pays")
altitude_stats = (
    filtered.groupby("origin_country", as_index=False)["avg_altitude_m"]
    .mean()
    .sort_values("avg_altitude_m", ascending=False)
    .head(20)
)
st.bar_chart(altitude_stats.set_index("origin_country"))
