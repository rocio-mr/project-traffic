import streamlit as st
import pandas as pd
import psycopg2
import plotly.express as px

# -------------------------
# CONEXIÓN
# -------------------------
def get_conn():
    return psycopg2.connect(
        host="localhost",
        database="mobility",
        user="airflow",
        password="airflow",
        port=5432
    )

# -------------------------
# DATA
# -------------------------
def load_vehicles():
    conn = get_conn()
    df = pd.read_sql("SELECT * FROM fact_vehicle_traffic", conn)
    conn.close()
    return df

def load_metrics():
    conn = get_conn()
    df = pd.read_sql("SELECT * FROM metrics_history ORDER BY calculated_at DESC LIMIT 20", conn)
    conn.close()
    return df

# -------------------------
# UI
# -------------------------
st.title("🚗 Mobility Dashboard (Uber-style)")

df = load_vehicles()
metrics = load_metrics()

# -------------------------
# KPIs
# -------------------------
col1, col2, col3 = st.columns(3)

col1.metric("Vehicles", len(df))
col2.metric("Avg Speed", round(df["current_speed"].mean(), 2))
col3.metric("Avg Congestion", round(df["congestion_ratio"].mean(), 2))

# -------------------------
# MAPA
# -------------------------
st.subheader("🗺️ Vehicle Map")

st.map(df[["lat", "lon"]])

# -------------------------
# HEATMAP SIMPLE
# -------------------------
st.subheader("🔥 Congestion Distribution")

fig = px.histogram(df, x="congestion_ratio", nbins=30)
st.plotly_chart(fig)

# -------------------------
# METRICS TREND
# -------------------------
st.subheader("📈 Metrics History")

if not metrics.empty:
    fig2 = px.line(metrics, x="calculated_at", y="avg_congestion")
    st.plotly_chart(fig2)