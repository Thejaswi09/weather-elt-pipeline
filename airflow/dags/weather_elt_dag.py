"""
airflow/dags/weather_elt_dag.py

Full ELT pipeline DAG:
  1. check_postgres   — confirm DB is reachable
  2. extract_load     — pull from API, insert into raw.weather_raw
  3. dbt_run          — build staging + mart models
  4. dbt_test         — run all data quality tests
  5. log_summary      — print final counts to logs
"""

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

sys.path.insert(0, "/opt/ingestion")

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "start_date": datetime(2024, 1, 1),
}

DBT_CMD = "dbt {cmd} --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse"

WAREHOUSE_ENV = {
    **os.environ,
    "WAREHOUSE_HOST":     os.environ.get("WAREHOUSE_HOST",     "postgres"),
    "WAREHOUSE_PORT":     os.environ.get("WAREHOUSE_PORT",     "5432"),
    "WAREHOUSE_DB":       os.environ.get("WAREHOUSE_DB",       "warehouse"),
    "WAREHOUSE_USER":     os.environ.get("WAREHOUSE_USER",     "pipeline_user"),
    "WAREHOUSE_PASSWORD": os.environ.get("WAREHOUSE_PASSWORD", "pipeline_pass"),
}

with DAG(
    dag_id="weather_elt_pipeline",
    description="Daily ELT: Open-Meteo API → PostgreSQL → dbt",
    schedule_interval="@daily",
    default_args=default_args,
    catchup=False,
    tags=["weather", "elt", "dbt"],
) as dag:

    # ------------------------------------------------------------------
    # TASK 1 — Check PostgreSQL is up
    # ------------------------------------------------------------------
    def check_postgres(**ctx):
        import psycopg2
        conn = psycopg2.connect(
            host=    os.environ.get("WAREHOUSE_HOST",     "postgres"),
            port=int(os.environ.get("WAREHOUSE_PORT",     "5432")),
            dbname=  os.environ.get("WAREHOUSE_DB",       "warehouse"),
            user=    os.environ.get("WAREHOUSE_USER",     "pipeline_user"),
            password=os.environ.get("WAREHOUSE_PASSWORD", "pipeline_pass"),
        )
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM raw.weather_raw")
        count = cur.fetchone()[0]
        conn.close()
        print(f"✅ Postgres OK. Existing raw rows: {count}")
        return count

    t1_check = PythonOperator(
        task_id="check_postgres",
        python_callable=check_postgres,
    )

    # ------------------------------------------------------------------
    # TASK 2 — Extract from API and Load into raw.weather_raw
    # ------------------------------------------------------------------
    def extract_and_load(**ctx):
        import extract_weather
        inserted = extract_weather.run()
        ctx["task_instance"].xcom_push(key="rows_inserted", value=inserted)
        print(f"✅ Ingestion done. New rows: {inserted}")
        return inserted

    t2_ingest = PythonOperator(
        task_id="extract_load",
        python_callable=extract_and_load,
    )

    # ------------------------------------------------------------------
    # TASK 3 — dbt run (build staging + mart models)
    # ------------------------------------------------------------------
    t3_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=DBT_CMD.format(cmd="run"),
        env=WAREHOUSE_ENV,
    )

    # ------------------------------------------------------------------
    # TASK 4 — dbt test (data quality checks)
    # ------------------------------------------------------------------
    t4_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=DBT_CMD.format(cmd="test"),
        env=WAREHOUSE_ENV,
    )

    # ------------------------------------------------------------------
    # TASK 5 — Log summary
    # ------------------------------------------------------------------
    def log_summary(**ctx):
        import psycopg2
        ti = ctx["task_instance"]
        new_rows = ti.xcom_pull(task_ids="extract_load", key="rows_inserted") or 0

        conn = psycopg2.connect(
            host=    os.environ.get("WAREHOUSE_HOST",     "postgres"),
            port=int(os.environ.get("WAREHOUSE_PORT",     "5432")),
            dbname=  os.environ.get("WAREHOUSE_DB",       "warehouse"),
            user=    os.environ.get("WAREHOUSE_USER",     "pipeline_user"),
            password=os.environ.get("WAREHOUSE_PASSWORD", "pipeline_pass"),
        )
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM raw.weather_raw")
        raw_total = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM marts.weather_daily")
        daily_total = cur.fetchone()[0]
        cur.execute("""
            SELECT city, date_day, avg_temp_c, dominant_condition
            FROM marts.weather_daily
            ORDER BY date_day DESC, city LIMIT 5
        """)
        rows = cur.fetchall()
        conn.close()

        print("=" * 55)
        print("  PIPELINE COMPLETE")
        print("=" * 55)
        print(f"  New rows this run   : {new_rows}")
        print(f"  Total raw rows      : {raw_total}")
        print(f"  Total daily records : {daily_total}")
        print("\n  Latest mart data:")
        for r in rows:
            print(f"    {r[0]:14s} | {r[1]} | {r[2]:5.1f}°C | {r[3]}")
        print("=" * 55)

    t5_summary = PythonOperator(
        task_id="log_summary",
        python_callable=log_summary,
    )

    # ------------------------------------------------------------------
    # DEPENDENCIES — linear chain
    # ------------------------------------------------------------------
    t1_check >> t2_ingest >> t3_dbt_run >> t4_dbt_test >> t5_summary
