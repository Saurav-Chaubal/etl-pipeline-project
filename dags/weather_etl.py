from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import requests
import pandas as pd
import os

# ─── CONFIGURATION ───────────────────────────────────────
API_KEY = os.getenv("OPENWEATHER_API_KEY", "your_api_key_here")
CITIES = ["London", "New York", "Tokyo", "Mumbai", "Sydney"]

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
}

# ─── EXTRACT ─────────────────────────────────────────────
def extract(**kwargs):
    """
    Pull real-time weather data from OpenWeatherMap API for all cities
    """
    raw_data = []

    for city in CITIES:
        url = (
            f"http://api.openweathermap.org/data/2.5/weather"
            f"?q={city}&appid={API_KEY}&units=metric"
        )
        response = requests.get(url)
        data = response.json()

        raw_data.append({
            "city": city,
            "temperature": data["main"]["temp"],
            "humidity": data["main"]["humidity"],
            "description": data["weather"][0]["description"],
        })

    # Pass data to next task using Airflow XCom
    kwargs["ti"].xcom_push(key="raw_data", value=raw_data)
    print(f"✅ Extracted data for {len(raw_data)} cities")


# ─── TRANSFORM ───────────────────────────────────────────
def transform(**kwargs):
    """
    Clean and standardize the extracted weather data using Pandas
    """
    raw_data = kwargs["ti"].xcom_pull(key="raw_data", task_ids="extract_task")
    df = pd.DataFrame(raw_data)

    # Transformations
    df["temperature"] = df["temperature"].round(2)
    df["humidity"] = df["humidity"].round(2)
    df["description"] = df["description"].str.title()  # "clear sky" → "Clear Sky"
    df = df.dropna()

    kwargs["ti"].xcom_push(key="clean_data", value=df.to_dict("records"))
    print(f"✅ Transformed {len(df)} records")


# ─── LOAD ────────────────────────────────────────────────
def load(**kwargs):
    """
    Insert cleaned data into PostgreSQL database
    """
    clean_data = kwargs["ti"].xcom_pull(key="clean_data", task_ids="transform_task")

    hook = PostgresHook(postgres_conn_id="postgres_default")
    conn = hook.get_conn()
    cursor = conn.cursor()

    for row in clean_data:
        cursor.execute(
            """
            INSERT INTO weather_data (city, temperature, humidity, description)
            VALUES (%s, %s, %s, %s)
            """,
            (row["city"], row["temperature"], row["humidity"], row["description"])
        )

    conn.commit()
    cursor.close()
    conn.close()
    print(f"✅ Loaded {len(clean_data)} records into PostgreSQL")


# ─── DAG DEFINITION ──────────────────────────────────────
with DAG(
    dag_id="weather_etl_dag",
    default_args=default_args,
    schedule_interval="@hourly",   # Runs automatically every hour
    catchup=False,
    description="Hourly weather ETL: API → Pandas → PostgreSQL",
    tags=["etl", "weather", "portfolio"],
) as dag:

    t1 = PythonOperator(task_id="extract_task", python_callable=extract)
    t2 = PythonOperator(task_id="transform_task", python_callable=transform)
    t3 = PythonOperator(task_id="load_task", python_callable=load)

    t1 >> t2 >> t3  # Define execution order: Extract → Transform → Load