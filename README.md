# 🚗 Mobility Data Pipeline (Airflow + Postgres + Dashboard)

Es un sistema de procesamiento de datos de movilidad que integra datos de buses, taxis simulados y tráfico en tiempo real para generar métricas y visualización gráfica.

---------------------------------------------------------------------------------
## Arquitectura del Sistema

El pipeline sigue este flujo:

GTFS Buses + Taxi Simulation + Traffic API
↓
Airflow DAG (ETL Pipeline)
↓
Transformación y Join espacial
↓
PostgreSQL (Fact + Metrics)
↓
Dashboard (Streamlit)

---

## Instalación y ejecución

### 1. Clonar el repositorio

```bash
git clone https://github.com/tu_usuario/project-uber.git
cd project-uber 

### 2.

### 3. Levantar el sistema con Docker

docker compose up -d --build

### 4. Acceder a Airflow

http://localhost:8080

Usuario: admin
Password: admin

### Ejecutar DAG

En Airflow UI:

mobility_pipeline

### 6. Levantar dashboard

cd dashboard
streamlit run dashboard.py

Dashboard:
http://localhost:8501

