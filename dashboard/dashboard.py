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
st.title("🚗 Mobility Dashboard of New York City")

df = load_vehicles()
metrics = load_metrics()

# -------------------------
# KPIs
# -------------------------
col1, col2, col3 = st.columns(3)

col1.metric("Vehículos", len(df))
col2.metric("Velocidad promedio", round(df["current_speed"].mean(), 2))
col3.metric("Congestión promedio", round(df["congestion_ratio"].mean(), 2))

# -------------------------
# MAPA
# -------------------------
st.subheader("🗺️ Mapa de Vehículos")

st.map(df[["lat", "lon"]])

# -------------------------
# HEATMAP SIMPLE
# -------------------------
st.subheader("🔥 Distribución del tráfico")

fig = px.histogram(
    df, 
    x="congestion_ratio", 
    nbins=30,
    labels={
        "congestion_ratio": "Nivel de congestión",
        "count": "Cantidad de registros"
    }
    )


fig.update_layout(
    xaxis_title="Nivel de congestión",
    yaxis_title="Cantidad de vehículos",
)

st.plotly_chart(fig, use_container_width=True)

# -------------------------
# METRICS TREND
# -------------------------
st.subheader("📈 Evolución de la congestión promedio")

if not metrics.empty:
    fig2 = px.line(
        metrics,
        x="calculated_at",
        y="avg_congestion",
        markers=True,
        labels={
            "calculated_at": "Fecha y hora",
            "avg_congestion": "Congestión promedio"
        }
    )

    fig2.update_layout(
        xaxis_title="Fecha y hora",
        yaxis_title="Congestión promedio",
    )

    st.plotly_chart(fig2, use_container_width=True)