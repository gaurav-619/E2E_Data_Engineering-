from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from datetime import datetime
import sys

# Add your custom script path
sys.path.append('/opt/airflow/scripts')
from fetch_aqi_data import fetch_aqi_to_bq

default_args = {'start_date': datetime(2024, 1, 1)}

with DAG("direct_aqi_to_bigquery",
         default_args=default_args,
         schedule_interval="0 * * * *",
         catchup=False) as dag:

    create_table_if_not_exists = BigQueryInsertJobOperator(
        task_id="create_table_if_not_exists",
        configuration={
            "query": {
                "query": """
                    CREATE TABLE IF NOT EXISTS `dbt-crop.crop_weather_ds.live_aqi_data` (
                        State STRING,
                        Latitude FLOAT64,
                        Longitude FLOAT64,
                        Timestamp TIMESTAMP,
                        PM2_5 FLOAT64,
                        PM10 FLOAT64,
                        NO2 FLOAT64,
                        CO FLOAT64,
                        O3 FLOAT64,
                        SO2 FLOAT64
                    )
                """,
                "useLegacySql": False,
            }
        },
        gcp_conn_id="google_cloud_default",   # ✅ IMPORTANT LINE
        location="US"
    )

    fetch_and_insert = PythonOperator(
        task_id="fetch_and_insert_aqi_data",
        python_callable=fetch_aqi_to_bq
    )

    create_table_if_not_exists >> fetch_and_insert
