"""
ingestion/extract_weather.py

Extracts hourly weather data from the Open-Meteo API (free, no API key)
and loads it into raw.weather_raw in PostgreSQL.

Run directly:  python extract_weather.py
Run via Airflow: called by weather_elt_dag.py as a PythonOperator
"""

import os
import requests
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime, timezone
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)

CITIES = [
    {"name": "Austin",      "lat": 30.2672,  "lon": -97.7431},
    {"name": "New York",    "lat": 40.7128,  "lon": -74.0060},
    {"name": "Chicago",     "lat": 41.8781,  "lon": -87.6298},
    {"name": "Los Angeles", "lat": 34.0522,  "lon": -118.2437},
    {"name": "Seattle",     "lat": 47.6062,  "lon": -122.3321},
]

HOURLY_VARS = [
    "temperature_2m",
    "relative_humidity_2m",
    "windspeed_10m",
    "precipitation",
    "weathercode",
]


def fetch_weather(city: dict) -> list:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude":  city["lat"],
        "longitude": city["lon"],
        "hourly":    ",".join(HOURLY_VARS),
        "past_days": 1,
        "forecast_days": 1,
        "timezone":  "UTC",
    }
    logger.info(f"Fetching weather for {city['name']}")
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()
    hourly = data["hourly"]

    records = []
    for i, ts in enumerate(hourly["time"]):
        records.append({
            "city":             city["name"],
            "latitude":         city["lat"],
            "longitude":        city["lon"],
            "timestamp_utc":    datetime.fromisoformat(ts).replace(tzinfo=timezone.utc),
            "temperature_c":    hourly["temperature_2m"][i],
            "humidity_pct":     hourly["relative_humidity_2m"][i],
            "windspeed_kmh":    hourly["windspeed_10m"][i],
            "precipitation_mm": hourly["precipitation"][i],
            "weathercode":      hourly["weathercode"][i],
        })
    logger.info(f"  Fetched {len(records)} records for {city['name']}")
    return records


def get_db_connection():
    return psycopg2.connect(
        host=    os.environ.get("WAREHOUSE_HOST",     "localhost"),
        port=int(os.environ.get("WAREHOUSE_PORT",     "5432")),
        dbname=  os.environ.get("WAREHOUSE_DB",       "warehouse"),
        user=    os.environ.get("WAREHOUSE_USER",     "pipeline_user"),
        password=os.environ.get("WAREHOUSE_PASSWORD", "pipeline_pass"),
    )


def load_records(conn, records: list) -> int:
    if not records:
        logger.warning("No records to load.")
        return 0

    sql = """
        INSERT INTO raw.weather_raw (
            city, latitude, longitude, timestamp_utc,
            temperature_c, humidity_pct, windspeed_kmh,
            precipitation_mm, weathercode
        )
        VALUES %s
        ON CONFLICT (city, timestamp_utc) DO NOTHING
    """
    values = [
        (r["city"], r["latitude"], r["longitude"], r["timestamp_utc"],
         r["temperature_c"], r["humidity_pct"], r["windspeed_kmh"],
         r["precipitation_mm"], r["weathercode"])
        for r in records
    ]
    with conn.cursor() as cur:
        execute_values(cur, sql, values)
        count = cur.rowcount
    conn.commit()
    return count


def run():
    logger.info("=== Weather Ingestion Start ===")
    all_records = []
    for city in CITIES:
        try:
            all_records.extend(fetch_weather(city))
        except Exception as e:
            logger.error(f"Failed for {city['name']}: {e}")

    logger.info(f"Total records fetched: {len(all_records)}")
    conn = get_db_connection()
    try:
        inserted = load_records(conn, all_records)
        logger.info(f"New rows inserted: {inserted}")
    finally:
        conn.close()
    logger.info("=== Weather Ingestion Complete ===")
    return inserted


if __name__ == "__main__":
    run()
