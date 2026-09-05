"""
PySpark Loader: Crop Production Data -> BigQuery

Reads the Kaggle crop-yield CSV with explicit schema enforcement,
normalizes state names, adds metadata columns, and writes to BigQuery.

Source: https://www.kaggle.com/datasets/apoorvagondane/crop-yield-data
Grain: state x crop x year x season

Usage:
    python scripts/spark_load_crop.py
"""

import os
import kagglehub
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
from pyspark.sql.functions import (
    col, trim, initcap, current_timestamp, when, lit
)

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-11-openjdk-amd64"

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "postgres-dw")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = "crop_weather_ds"
POSTGRES_TABLE = "raw_crop_production"
POSTGRES_URL = f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = "adminpassword"
POSTGRES_DRIVER = "org.postgresql.Driver"

# Kaggle dataset dynamic download
crop_dataset_path = kagglehub.dataset_download("apoorvagondane/crop-yield-data")
CSV_PATH = os.path.join(crop_dataset_path, "Crop Yeild Data.csv")

CROP_SCHEMA = StructType([
    StructField("Crop", StringType(), True),
    StructField("Crop_Year", StringType(), True),
    StructField("Season", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Area", StringType(), True),
    StructField("Production", StringType(), True),
    StructField("Annual_Rainfall", StringType(), True),
    StructField("Fertilizer", StringType(), True),
    StructField("Pesticide", StringType(), True),
    StructField("Yield", StringType(), True),
    StructField("Avg_Temperature", StringType(), True),
    StructField("Max_Temperature", StringType(), True),
    StructField("Min_Temperature", StringType(), True),
])


def create_spark_session():
    """Create a Spark session with PostgreSQL JDBC driver configured."""
    spark = SparkSession.builder \
        .appName("CropProduction-to-Postgres") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
        .getOrCreate()
    return spark


def load_and_transform(spark):
    print("Reading crop CSV with explicit schema...")
    df = spark.read \
        .option("header", "true") \
        .schema(CROP_SCHEMA) \
        .csv(CSV_PATH)

    raw_count = df.count()
    print(f"Read {raw_count} rows with {len(df.columns)} columns")

    # Rename and cast directly using select to avoid drop name collision
    df = df.select(
        trim(col("Crop")).alias("crop"),
        col("Crop_Year").cast(IntegerType()).alias("crop_year"),
        initcap(trim(col("Season"))).alias("season"),
        initcap(trim(col("State"))).alias("state"),
        col("Area").cast(DoubleType()).alias("area"),
        col("Production").cast(DoubleType()).alias("production"),
        col("Annual_Rainfall").cast(DoubleType()).alias("annual_rainfall"),
        col("Fertilizer").cast(DoubleType()).alias("fertilizer"),
        col("Pesticide").cast(DoubleType()).alias("pesticide"),
        col("Yield").cast(DoubleType()).alias("yield"),
        col("Avg_Temperature").cast(DoubleType()).alias("avg_temperature"),
        col("Max_Temperature").cast(DoubleType()).alias("max_temperature"),
        col("Min_Temperature").cast(DoubleType()).alias("min_temperature")
    )

    # Flag invalid records
    df = df.withColumn(
        "is_valid",
        when(
            col("production").isNotNull()
            & col("yield").isNotNull()
            & col("crop_year").isNotNull()
            & col("state").isNotNull(),
            lit(True)
        ).otherwise(lit(False))
    )

    # Add metadata
    df = df.withColumn("_loaded_at", current_timestamp())

    total = df.count()
    valid = df.filter(col("is_valid")).count()
    invalid = total - valid
    print(f"Quality: {valid} valid, {invalid} invalid out of {total} total")

    return df, raw_count


def write_to_postgres(df, raw_count):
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

    print(f"Successfully loaded crop data to {POSTGRES_TABLE}")


if __name__ == "__main__":
    spark = create_spark_session()
    try:
        df, raw_count = load_and_transform(spark)
        write_to_postgres(df, raw_count)
    finally:
        spark.stop()
        print("Spark session closed")
