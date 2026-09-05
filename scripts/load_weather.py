"""
Python Loader: Historical Weather Data -> PostgreSQL

Fetches daily weather data from Meteostat API for Indian states
(1997-2020), then loads to PostgreSQL using pandas to_sql.

This script uses the pandas/sqlalchemy (not Spark) because
the data volume is small (~28 states x 8,000 days = ~224K rows).
Using Spark for this would be over-engineering.

Source: Meteostat API (via meteostat Python package)
Grain: state x date

Usage:
    python load_weather.py
"""

import os
import pandas as pd
from datetime import datetime
from meteostat import Point, Daily
from sqlalchemy import create_engine, text

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres-dw")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = "crop_weather_ds"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = "adminpassword"
POSTGRES_TABLE = "raw_weather_daily"
POSTGRES_URL = f"postgresql://{POSTGRES_USER}:{POSTGRES_PASSWORD}@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"

# Date range matching crop data
START_DATE = datetime(1997, 1, 1)
END_DATE = datetime(2020, 12, 31)

# Indian state capitals with coordinates
# These are the same states that appear in our crop dataset
STATE_COORDS = {
    "Andhra Pradesh": (16.5193, 80.6305),
    "Arunachal Pradesh": (27.0844, 93.6053),
    "Assam": (26.1433, 91.7898),
    "Bihar": (25.5941, 85.1376),
    "Chhattisgarh": (21.2514, 81.6296),
    "Delhi": (28.6139, 77.2090),
    "Goa": (15.4909, 73.8278),
    "Gujarat": (23.2156, 72.6369),
    "Haryana": (30.7333, 76.7794),
    "Himachal Pradesh": (31.1048, 77.1734),
    "Jammu And Kashmir": (34.0837, 74.7973),
    "Jharkhand": (23.3441, 85.3096),
    "Karnataka": (12.9716, 77.5946),
    "Kerala": (8.5241, 76.9366),
    "Madhya Pradesh": (23.2599, 77.4126),
    "Maharashtra": (19.0760, 72.8777),
    "Manipur": (24.8170, 93.9368),
    "Meghalaya": (25.5788, 91.8933),
    "Mizoram": (23.7271, 92.7176),
    "Nagaland": (25.6701, 94.1077),
    "Odisha": (20.2961, 85.8245),
    "Puducherry": (11.9139, 79.8145),
    "Punjab": (30.7333, 76.7794),
    "Sikkim": (27.3314, 88.6138),
    "Tamil Nadu": (13.0827, 80.2707),
    "Telangana": (17.3850, 78.4867),
    "Tripura": (23.8315, 91.2868),
    "Uttar Pradesh": (26.8467, 80.9462),
    "Uttarakhand": (30.3165, 78.0322),
    "West Bengal": (22.5726, 88.3639),
}


def fetch_weather_data():
    """
    Fetch daily weather from Meteostat for all states.

    Returns a pandas DataFrame with columns:
    state, date, avg_temp, min_temp, max_temp, precipitation, wind_speed
    """
    all_data = []

    for i, (state, (lat, lon)) in enumerate(STATE_COORDS.items(), start=1):
        print(f"[{i}/{len(STATE_COORDS)}] Fetching weather for {state}...")

        location = Point(lat, lon)
        data = Daily(location, START_DATE, END_DATE).fetch()

        if not data.empty:
            data = data.copy()
            data["state"] = state
            data["date"] = data.index
            all_data.append(data)
            print(f"  Got {len(data)} daily records")
        else:
            print(f"  WARNING: No data for {state}")

    if not all_data:
        raise ValueError("No weather data fetched for any state!")

    df = pd.concat(all_data, ignore_index=True)

    # Rename and select relevant columns
    df = df.rename(columns={
        "tavg": "avg_temp",
        "tmin": "min_temp",
        "tmax": "max_temp",
        "prcp": "precipitation_mm",
        "wspd": "wind_speed_kmh",
    })

    df = df[["state", "date", "avg_temp", "min_temp", "max_temp",
             "precipitation_mm", "wind_speed_kmh"]]

    # Add metadata
    df["_loaded_at"] = datetime.utcnow().isoformat()

    print(f"\nTotal weather records: {len(df)}")
    print(f"States covered: {df['state'].nunique()}")
    print(f"Date range: {df['date'].min()} to {df['date'].max()}")
    print(f"Null summary:")
    print(df.isnull().sum())

    return df


def load_to_postgres(df):
    """Load the pandas DataFrame to PostgreSQL using TRUNCATE then append."""
    print(f"Writing {len(df)} rows to Postgres: {POSTGRES_TABLE} at {POSTGRES_HOST}:{POSTGRES_PORT}")
    engine = create_engine(POSTGRES_URL)
    
    try:
        # Truncate to avoid dropping the table and breaking dependent views
        with engine.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE {POSTGRES_TABLE}"))
            
        # Append data
        df.to_sql(POSTGRES_TABLE, engine, if_exists='append', index=False)
        print(f"Successfully loaded {len(df)} rows to {POSTGRES_TABLE}")
    except Exception as e:
        print(f"Postgres insert error: {e}")


if __name__ == "__main__":
    df = fetch_weather_data()

    # Also save a local CSV backup
    backup_path = os.path.join(os.path.dirname(__file__), "..", "data", "weather_daily_backup.csv")
    os.makedirs(os.path.dirname(backup_path), exist_ok=True)
    df.to_csv(backup_path, index=False)
    print(f"Local backup saved to {backup_path}")

    load_to_postgres(df)
