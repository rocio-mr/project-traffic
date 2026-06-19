import psycopg2
import os


def get_conn():
    
    return psycopg2.connect(
        host="postgres",
        database="mobility",
        user="airflow",
        password="airflow",
        port=5432
    )
    
    