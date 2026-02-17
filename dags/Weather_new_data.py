from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.exceptions import AirflowException
import requests # REST API Operations
import json # JSON to read data
import pendulum
import pandas as pd
from psycopg2.extras import execute_batch
from datetime import date, datetime, timedelta
POSTGRES_CONN_ID = "postgresql_docker"

local_tz = pendulum.timezone("Europe/Athens")  # change to your timezone
url = "https://api.open-meteo.com/v1/forecast"    ### orizv to link
GreeceCoordinates=(39,22)       ### sintetagmenew tiw ellada
dic = {
    0:'Clear sky',
    1:'Mainly clear',
    2:'partly cloudy',
    3:'overcast',
    45:'Fog',
    48:'Depositing Rime Fog',
    51:'Light Drizzle',
    53:'Moderate Drizzle',
    55:'Dense Intensity Drizzle',
    56:'Light Freezing Drizzle',
    57:'Dense Intensity Freezing Drizzle',
    61:'Slight Rain',
    63:'Moderate Rain',
    65:'Heavy Intensity Rain',
    66:'Light Freezing Rain',
    67:'Heavy Intensity Freezing Rain',
    71:'Slight Snow fall',
    73:'Moderate Snow fall',
    75:'Heavy Intensity Snow fall',
    77: 'Snow grains',
    80:'Slight Rain showers',
    81:'Moderate Rain showers',
    82:'Violent Rain showers',
    85:'Slight Snow showers',
    86:'Heavy Snow showers',
    95:'Slight or Moderate Thunderstorm',
    96:'Thunderstorm with slight hail',
    99:'Thunderstorm with heavy hail'
}



def get_data(la,lo):     ### orizw thn synarthsh poy  san orismata pairnei syntetagmenes
    now_local = pendulum.now("Europe/Athens")
    tomorrow = now_local.add(days=1).date()
    tomorrow_str = tomorrow.to_date_string()  # YYYY-MM-DD
    response=requests.get(
        url,
        params = {
            "latitude": la,
            "longitude": lo,
            "hourly": ["temperature_2m", "weather_code", "wind_speed_10m","wind_speed_100m", "cloud_cover", "rain", "is_day", "sunshine_duration"],
            "start_date": tomorrow_str,
            "end_date": tomorrow_str,
            "timezone":"Europe/Athens",
            }
    )
    if response.status_code != 200:
        print(f"Error: {response.status_code}")
    return response.json()


def extract_weather(**context):
    data = get_data(GreeceCoordinates[0],GreeceCoordinates[1])
    return data["hourly"]   # μικρό JSON, safe για XCom


def transform_weather(**context):
    hourly = context["ti"].xcom_pull(task_ids="extract_weather")

    df = pd.DataFrame(hourly)

    df["weather_desc"] = df["weather_code"].map(dic)
    df["wind_speed"] = (
        df[["wind_speed_10m", "wind_speed_100m"]]
        .mean(axis=1)
        .round(1)
    )

    df["time"] = pd.to_datetime(df["time"]).astype(str)
    df["is_day"] = df["is_day"].astype(bool)

    df = df.drop(columns=["wind_speed_10m", "wind_speed_100m"])
    df = df.rename(columns={"temperature_2m": "temperature"})

    # XCom-safe format
    return df.to_dict(orient="records")


def load_weather(**context):
    records = context["ti"].xcom_pull(task_ids="transform_weather")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cur = conn.cursor()

    sql = """
        INSERT INTO weather_dim (
            date, temperature, weather_code, cloud_cover,
            rain, is_day, sunshine_duration, weather_desc, wind_speed,ingested_at
        )
        VALUES (
            %(time)s, %(temperature)s, %(weather_code)s, %(cloud_cover)s,
            %(rain)s, %(is_day)s, %(sunshine_duration)s, %(weather_desc)s,
            %(wind_speed)s,    TIMEZONE('Europe/Athens', now())
        )
        ON CONFLICT (date) DO UPDATE SET
            temperature = EXCLUDED.temperature,
            weather_code = EXCLUDED.weather_code,
            cloud_cover = EXCLUDED.cloud_cover,
            rain = EXCLUDED.rain,
            is_day = EXCLUDED.is_day,
            sunshine_duration = EXCLUDED.sunshine_duration,
            weather_desc = EXCLUDED.weather_desc,
            wind_speed = EXCLUDED.wind_speed,
            ingested_at = TIMEZONE('Europe/Athens', now());
    """

    execute_batch(cur, sql, records, page_size=500)

    cur.execute("""
            select
            id ,
            date ,
            temperature ,
            weather_code,
            weather_desc,
            cloud_cover ,
            rain ,
            is_day,
            sunshine_duration ,
            wind_speed,
            ingested_at from weather_dim
            where ingested_at =(select max(ingested_at) from weather_dim) ;
            """
    )

    rows=cur.fetchall()
    for row in rows:
        print(row)


    conn.commit()
    cur.close()
    conn.close()



with DAG(dag_id="Insert_New_Weather_Data",
         start_date=datetime(2025, 1, 1,tzinfo=local_tz),
         schedule="15 0 * * *",
         catchup=False) as dag:


    #create_table=SQLExecuteQueryOperator(
    #       task_id="create_weather_table",
    #        conn_id="my_local_database",
    #        sql="""
    #            CREATE TABLE IF NOT EXISTS weather_dim(
    #            id SERIAL PRIMARY KEY,
    #            date TIMESTAMP UNIQUE,
    #            temperature REAL,
    #            weather_code INT,
    #            weather_desc TEXT,
    #            cloud_cover INT,
    #            rain REAL,
    #            is_day BOOLEAN,
    #            sunshine_duration REAL,
    #            wind_speed REAL,
    #            ingested_at TIMESTAMP
    #            );
    #      """
    #)

    extract_data = PythonOperator(
        task_id="extract_weather",
        python_callable=extract_weather,
    )

    transform = PythonOperator(
        task_id="transform_weather",
        python_callable=transform_weather,
    )

    load = PythonOperator(
        task_id="load_weather",
        python_callable=load_weather,
    )

    extract_data >> transform >> load
