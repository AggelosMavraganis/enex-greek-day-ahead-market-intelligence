from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import pandas as pd
import requests
from io import BytesIO
import pendulum
from psycopg2.extras import execute_values

# -------------------------
# CONFIG
# -------------------------
local_tz = pendulum.timezone("Europe/Athens")
POSTGRES_CONN_ID = "postgresql_docker" 
BASE_URL = "https://www.enexgroup.gr/documents/20126/200106/{date}_EL-DAM_Results_EN_v01.xlsx"
headers = {'content-type':'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'}

# -------------------------
# HELPERS
# -------------------------
def get_db_cursor():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    return conn, conn.cursor()

def get_or_create_dimension(cur, table, column, value):#select the tables for the id and insert int o the table returning the id to return to the fact table
    if value is None or pd.isna(value):
        return None
    cur.execute(f"SELECT id FROM {table} WHERE {column} = %s", (value,))
    res = cur.fetchone()
    if res:
        return res[0]
    cur.execute(
        f"INSERT INTO {table} ({column}) VALUES (%s) RETURNING id",
        (value,)
    )
    return cur.fetchone()[0]

def get_dimension_target(asset_descr):

    if not asset_descr or pd.isna(asset_descr):
        return None
    
    asset_descr = str(asset_descr).strip().upper()
    
    # If it contains '-', check for country code
    if '-' in asset_descr:
        parts = asset_descr.split('-')
        for part in parts:
            part = part.strip().upper()
            if part != "GR":
                return part  # return the foreign country code
        return None  # if only GR is found
    
    # Otherwise, just return the ASSET_DESCR itself
    return asset_descr


def get_weather_dim(cur, full_daytime):
    full_daytime = pd.to_datetime(full_daytime)
    cur.execute(
        "Select id from weather_dim where weather_dim.date = date_trunc('hour', %s)",
        (full_daytime,)
    )
    res = cur.fetchone()
    if res:
        return res[0]
    else:
        return 1

def get_or_create_date_dim(cur, full_daytime):#date table insertion
    full_daytime = pd.to_datetime(full_daytime)
    cur.execute(
        "SELECT id FROM DATE_DIM WHERE full_daytime = %s",
        (full_daytime,)
    )
    res = cur.fetchone()
    if res:
        return res[0]

    cur.execute(
        """
        INSERT INTO DATE_DIM (
            full_daytime, year, month, day, hour, minute
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        RETURNING id
        """,
        (
            full_daytime,
            full_daytime.year,
            full_daytime.month,
            full_daytime.day,
            full_daytime.hour,
            full_daytime.minute,
        )
    )
    return cur.fetchone()[0]

def download_files_for_date(date):#downloading the files
    
    files = []
    date_str = date.strftime('%Y%m%d')
    url = BASE_URL.format(date=date_str)
    print(url)
    resp = requests.get(url,headers=headers)
    print(f"Downloading: {url}")
    excel_bytes = BytesIO(resp.content)
    files.append((excel_bytes))
    return files


def process_enex_dam(**context):
    logical_date = context["data_interval_start"]
    logical_date_next = logical_date + timedelta(days=1)
    files = download_files_for_date(logical_date_next)

    if not files:
        print(f"No files for {logical_date.date()}")
        return

    conn, cur = get_db_cursor()

    for excel_bytes in files:
        df = pd.read_excel(excel_bytes)
        facts = []

        for _, row in df.iterrows():
            classification_id = get_or_create_dimension(
                cur, "CLASSIFICATION_DIM", "type", row["CLASSIFICATION"]
            )

            delivery_mtu = row["DELIVERY_MTU"]
            if pd.isna(delivery_mtu):
                continue

            date_id = get_or_create_date_dim(cur, delivery_mtu)

            weather_id = get_weather_dim(cur,delivery_mtu)  

            side_descr = str(row.get("SIDE_DESCR", "")).strip().upper()
            asset_descr = row.get("ASSET_DESCR")
            target_value = get_dimension_target(asset_descr)
            
            sell_id = None
            buy_id = None

            if target_value:
                if side_descr == "SELL":
                    sell_id = get_or_create_dimension(cur, "SELL_DIM", "target", target_value)
                elif side_descr == "BUY":
                    buy_id = get_or_create_dimension(cur, "BUY_DIM", "target", target_value)

            facts.append((
                sell_id,
                buy_id,
                weather_id,
                date_id,
                classification_id,
                row["MCP"],
                row["TOTAL_TRADES"],
                row["SORT"],
                row["PUB_TIME"],
            ))

        if facts:
            execute_values(
                cur,
                """
                INSERT INTO ENEX_FACT (
                    sell_id, buy_id, weather_id, date_id, classification_id,
                    mcp, total_trades, sort, upload_datetime
                )
                VALUES %s
                ON CONFLICT (date_id, sell_id, buy_id, classification_id) DO NOTHING                
                """,
                facts
            )
            conn.commit()

    cur.close()
    conn.close()

# -------------------------
# DAG DEFINITION
# -------------------------
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="enex_dam_etl",
    start_date=datetime(2025, 1, 1,tzinfo=local_tz),
    schedule="0 17 * * *",
    catchup=True,
    default_args=default_args,
    max_active_runs=1,
    tags=["enex", "energy", "dam"],
) as dag:

    run_etl = PythonOperator(
        task_id="process_enex_dam",
        python_callable=process_enex_dam    
        )
