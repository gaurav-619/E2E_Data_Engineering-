"""
PySpark Loader: Air Quality Index (AQI) Data -> PostgreSQL

Reads the Kaggle AQI city_day.csv, joins with stations.csv to map
city -> state, applies data cleaning, and writes to PostgreSQL.

Source: https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india
Grain: city x date (will be aggregated to state x year in dbt)

Usage:
    python scripts/spark_load_aqi.py
"""

import os
import kagglehub
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)
from pyspark.sql.functions import (
    col, trim, initcap, current_timestamp, to_date, year, when, lit
)

# Set JAVA_HOME for Airflow container
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-11-openjdk-amd64"


# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres-dw")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = "crop_weather_ds"
POSTGRES_TABLE = "raw_aqi_daily"
POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = "adminpassword"
POSTGRES_DRIVER = "org.postgresql.Driver"

# Kaggle dataset dynamic download
aqi_dataset_path = kagglehub.dataset_download("rohanrao/air-quality-data-in-india")
AQI_CSV_PATH = os.path.join(aqi_dataset_path, "city_day.csv")
STATIONS_CSV_PATH = os.path.join(aqi_dataset_path, "stations.csv")


# ──────────────────────────────────────────────
# Explicit Schemas
# ──────────────────────────────────────────────
AQI_SCHEMA = StructType([
    StructField("City", StringType(), True),
    StructField("Date", StringType(), True),
    StructField("PM2.5", StringType(), True),
    StructField("PM10", StringType(), True),
    StructField("NO", StringType(), True),
    StructField("NO2", StringType(), True),
    StructField("NOx", StringType(), True),
    StructField("NH3", StringType(), True),
    StructField("CO", StringType(), True),
    StructField("SO2", StringType(), True),
    StructField("O3", StringType(), True),
    StructField("Benzene", StringType(), True),
    StructField("Toluene", StringType(), True),
    StructField("Xylene", StringType(), True),
    StructField("AQI", StringType(), True),
    StructField("AQI_Bucket", StringType(), True),
])

STATIONS_SCHEMA = StructType([
    StructField("StationId", StringType(), True),
    StructField("StationName", StringType(), True),
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Status", StringType(), True),
])


def create_spark_session():
    """Create a Spark session with PostgreSQL JDBC driver configured."""
    spark = SparkSession.builder \
        .appName("AQI-to-Postgres") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
        .getOrCreate()

    return spark


def load_and_transform(spark):
    """
    Load AQI data and enrich with state mapping from stations.csv.

    This demonstrates a key PySpark skill: joining two DataFrames
    to enrich data before loading. The AQI data has city names,
    but our crop data uses states — so we join with the stations
    reference table to map city -> state.

    Transformations:
    1. Read AQI CSV with explicit schema
    2. Read stations CSV to get city -> state mapping
    3. JOIN on city (this is a DataFrame join in Spark)
    4. Cast string columns to proper numeric types
    5. Parse date string to date type
    6. Add year column for easier downstream aggregation
    7. Flag rows with no pollutant readings as invalid
    8. Add _loaded_at metadata timestamp
    """
    # ── Load AQI daily data ──
    print("Reading AQI city_day.csv with explicit schema...")
    df_aqi = spark.read \
        .option("header", "true") \
        .schema(AQI_SCHEMA) \
        .csv(AQI_CSV_PATH)

    aqi_count = df_aqi.count()
    print(f"Read {aqi_count} AQI rows")

    # ── Load stations reference for city -> state mapping ──
    print("Reading stations.csv for city -> state mapping...")
    df_stations = spark.read \
        .option("header", "true") \
        .schema(STATIONS_SCHEMA) \
        .csv(STATIONS_CSV_PATH)

    # Get distinct city -> state mapping (one row per city)
    df_city_state = df_stations \
        .select(
            trim(col("City")).alias("station_city"),
            initcap(trim(col("State"))).alias("state")
        ) \
        .dropDuplicates(["station_city"])

    print(f"Found {df_city_state.count()} unique city -> state mappings")

    # ── JOIN: Enrich AQI data with state ──
    df = df_aqi.join(
        df_city_state,
        trim(df_aqi["City"]) == df_city_state["station_city"],
        "left"
    )

    # Check join quality
    matched = df.filter(col("state").isNotNull()).count()
    unmatched = df.filter(col("state").isNull()).count()
    print(f"Join result: {matched} matched, {unmatched} unmatched")

    # ── Parse and cast columns ──
    df = df \
        .withColumn("city", trim(col("City"))) \
        .withColumn("date", to_date(col("Date"), "yyyy-MM-dd")) \
        .withColumn("year", year(to_date(col("Date"), "yyyy-MM-dd"))) \
        .withColumn("pm2_5", col("`PM2.5`").cast(DoubleType())) \
        .withColumn("pm10", col("PM10").cast(DoubleType())) \
        .withColumn("no", col("NO").cast(DoubleType())) \
        .withColumn("no2", col("NO2").cast(DoubleType())) \
        .withColumn("nox", col("NOx").cast(DoubleType())) \
        .withColumn("nh3", col("NH3").cast(DoubleType())) \
        .withColumn("co", col("CO").cast(DoubleType())) \
        .withColumn("so2", col("SO2").cast(DoubleType())) \
        .withColumn("o3", col("O3").cast(DoubleType())) \
        .withColumn("benzene", col("Benzene").cast(DoubleType())) \
        .withColumn("toluene", col("Toluene").cast(DoubleType())) \
        .withColumn("xylene", col("Xylene").cast(DoubleType())) \
        .withColumn("aqi", col("AQI").cast(DoubleType())) \
        .withColumn("aqi_bucket", trim(col("AQI_Bucket")))

    # ── Flag invalid rows (no key pollutant readings at all) ──
    df = df.withColumn(
        "is_valid",
        when(
            col("pm2_5").isNotNull()
            | col("pm10").isNotNull()
            | col("no2").isNotNull()
            | col("so2").isNotNull(),
            lit(True)
        ).otherwise(lit(False))
    )

    # ── Add metadata ──
    df = df.withColumn("_loaded_at", current_timestamp())

    # ── Select final columns (drop source columns) ──
    df = df.select(
        "city", "state", "date", "year",
        "pm2_5", "pm10", "no", "no2", "nox", "nh3",
        "co", "so2", "o3", "benzene", "toluene", "xylene",
        "aqi", "aqi_bucket", "is_valid", "_loaded_at"
    )

    # ── Quality summary ──
    valid_count = df.filter(col("is_valid")).count()
    print(f"Quality: {valid_count} valid, {aqi_count - valid_count} invalid")

    null_pm25 = df.filter(col("pm2_5").isNull()).count()
    null_aqi = df.filter(col("aqi").isNull()).count()
    print(f"  pm2_5 nulls: {null_pm25}, aqi nulls: {null_aqi}")

    df.printSchema()
    df.show(5, truncate=False)

    return df, aqi_count


def write_to_postgres(df, raw_count):
    """Write DataFrame to Postgres raw_aqi_daily table."""
    print(f"Writing {raw_count} rows to Postgres: {POSTGRES_TABLE} at {POSTGRES_HOST}:{POSTGRES_PORT}")

    df.write.format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", POSTGRES_TABLE) \
        .option("user", POSTGRES_USER) \
        .option("password", POSTGRES_PASSWORD) \
        .option("driver", POSTGRES_DRIVER) \
        .option("truncate", "true") \
        .mode("overwrite") \
        .save()

    print(f"Successfully loaded AQI data to {POSTGRES_TABLE}")


if __name__ == "__main__":
    spark = create_spark_session()
    try:
        df, raw_count = load_and_transform(spark)
        write_to_postgres(df, raw_count)
    finally:
        spark.stop()
        print("Spark session closed")
