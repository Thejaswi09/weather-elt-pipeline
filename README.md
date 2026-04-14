# Weather ELT Pipeline

End-to-end data engineering project using Python, Airflow, dbt, and PostgreSQL.

## Stack
- **Python** - extracts weather data from Open-Meteo API (free, no key needed)
- **PostgreSQL** - local data warehouse (raw + staging + marts schemas)
- **dbt** - SQL transformations + data quality tests
- **Airflow** - orchestration and scheduling
- **Docker Compose** - runs everything locally

## Architecture

```
Open-Meteo API
      │
      ▼
extract_weather.py  (Python)
      │
      ▼
raw.weather_raw  (PostgreSQL)
      │
      ▼
staging.stg_weather  (dbt view — clean + typed)
      │
      ▼
marts.weather_daily     (dbt table — daily aggregates per city)
marts.weather_summary   (dbt table — city comparison)
      │
      ▼
Airflow DAG  (schedules everything @daily)
```

## Quickstart

### Step 1 — Prerequisites
Install Docker Desktop: https://www.docker.com/products/docker-desktop

### Step 2 — Setup 
```bash
unzip weather-elt-pipeline.zip
cd weather-elt-pipeline
```

### Step 3 — Start everything
```bash
docker compose up -d
```
First run downloads images (~1.5GB). Takes 3–5 minutes.

### Step 4 — Check containers
```bash
docker compose ps
```
All should show "Up" except airflow_init (shows "Exited (0)" — normal).

### Step 5 — Test ingestion manually
```bash
docker exec -it airflow_webserver bash -c "
  cd /opt/ingestion &&
  WAREHOUSE_HOST=postgres WAREHOUSE_USER=pipeline_user WAREHOUSE_PASSWORD=pipeline_pass WAREHOUSE_DB=warehouse
  python extract_weather.py
"
```

### Step 6 — Verify data in Postgres
```bash
docker exec -it weather_postgres psql -U pipeline_user -d warehouse -c "SELECT city, COUNT(*) FROM raw.weather_raw GROUP BY city;"
```

### Step 7 — Run dbt
```bash
# Enter the Airflow container
docker exec -it airflow_webserver bash

# Inside container:
cd /opt/dbt
dbt debug --profiles-dir /opt/dbt
dbt run --profiles-dir /opt/dbt
dbt test --profiles-dir /opt/dbt
exit
```

### Step 8 — Open Airflow UI
```
http://localhost:8080
Username: admin
Password: admin
```
Enable the DAG "weather_elt_pipeline" → click the play button to run.

### Step 9 — Query your final tables
```bash
docker exec -it weather_postgres psql -U pipeline_user -d warehouse -c "
SELECT city, date_day, avg_temp_c, dominant_condition
FROM marts.weather_daily
ORDER BY date_day DESC, city
LIMIT 10;
"
```

## Stop everything
```bash
docker compose down       # stop containers, keep data
docker compose down -v    # stop containers + delete all data (fresh start)
```
