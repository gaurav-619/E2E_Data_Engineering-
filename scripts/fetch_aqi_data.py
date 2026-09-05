import requests
from datetime import datetime, timezone
import time
import os
import pandas as pd
from sqlalchemy import create_engine

# API config
API_KEY = "d3690f5c07a35b0b9ef306266d4f3e03"  # Replace securely in prod

# Postgres config
POSTGRES_USER = os.environ.get("POSTGRES_USER", "admin")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "adminpassword")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "crop_weather_ds")
# Use 5432 for inside docker, 5433 for local execution
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres-dw")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")

POSTGRES_URL = f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
POSTGRES_TABLE = "live_aqi_data"

def fetch_aqi_to_postgres():
    state_city_coords = {
        "Delhi": (28.61, 77.20),
        "Maharashtra": (19.07, 72.87),
        "West Bengal": (22.57, 88.36),
        "Karnataka": (12.97, 77.59),
        "Tamil Nadu": (13.08, 80.27),
        "Telangana": (17.39, 78.49),
        "Uttar Pradesh": (26.85, 80.95),
        "Bihar": (25.60, 85.13),
        "Punjab": (30.91, 75.85),
        "Haryana": (28.47, 77.03),
        "Odisha": (20.27, 85.84),
        "Assam": (26.14, 91.76),
        "Madhya Pradesh": (23.25, 77.41),
        "Rajasthan": (26.91, 75.79),
        "Kerala": (8.52, 76.93),
        "Chhattisgarh": (21.25, 81.63),
        "Uttarakhand": (30.32, 78.03),
        "Jharkhand": (23.34, 85.31),
    }

    BASE_URL = "http://api.openweathermap.org/data/2.5/air_pollution"
    rows = []

    print("Fetching live AQI data from OpenWeatherMap...")
    for state, (lat, lon) in state_city_coords.items():
        try:
            res = requests.get(BASE_URL, params={
                "lat": lat, "lon": lon, "appid": API_KEY
            })
            res.raise_for_status()
            pollution = res.json()["list"][0]
            components = pollution["components"]
            rows.append({
                "State": state,
                "Latitude": lat,
                "Longitude": lon,
                "Timestamp": datetime.fromtimestamp(pollution["dt"], tz=timezone.utc).isoformat(),
                "PM2_5": components.get("pm2_5"),
                "PM10": components.get("pm10"),
                "NO2": components.get("no2"),
                "CO": components.get("co"),
                "O3": components.get("o3"),
                "SO2": components.get("so2"),
            })
            print(f"  Got data for {state}")
        except Exception as e:
            print(f"Error fetching for {state}: {e}")
        time.sleep(1)

    if not rows:
        print("No data fetched. Exiting.")
        return

    # Save to PostgreSQL
    print(f"Writing {len(rows)} rows to Postgres: {POSTGRES_TABLE} at {POSTGRES_HOST}:{POSTGRES_PORT}")
    import psycopg2
    
    try:
        conn = psycopg2.connect(
            dbname=POSTGRES_DB,
            user=POSTGRES_USER,
            password=POSTGRES_PASSWORD,
            host=POSTGRES_HOST,
            port=POSTGRES_PORT
        )
        cursor = conn.cursor()
        
        # Create table if not exists
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {POSTGRES_TABLE} (
                "State" TEXT,
                "Latitude" FLOAT,
                "Longitude" FLOAT,
                "Timestamp" TEXT,
                "PM2_5" FLOAT,
                "PM10" FLOAT,
                "NO2" FLOAT,
                "CO" FLOAT,
                "O3" FLOAT,
                "SO2" FLOAT
            )
        """)
        
        # Insert rows
        insert_query = f"""
            INSERT INTO {POSTGRES_TABLE} 
            ("State", "Latitude", "Longitude", "Timestamp", "PM2_5", "PM10", "NO2", "CO", "O3", "SO2") 
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """
        for r in rows:
            cursor.execute(insert_query, (
                r["State"], r["Latitude"], r["Longitude"], r["Timestamp"],
                r.get("PM2_5"), r.get("PM10"), r.get("NO2"), r.get("CO"), r.get("O3"), r.get("SO2")
            ))
            
        conn.commit()
        cursor.close()
        conn.close()
        print("Successfully inserted AQI data to Postgres")
    except Exception as e:
        print(f"Postgres insert error: {e}")

if __name__ == "__main__":
    fetch_aqi_to_postgres()
