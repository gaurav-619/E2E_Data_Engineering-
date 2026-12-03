"""
Airflow DAGs: Live AQI Ingestion & Dataset-Triggered dbt Refresh

Separates real-time hourly AQI polling from the monthly historical batch pipeline
using Airflow Datasets (available in Airflow 2.4+).
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.bash import BashOperator

from crop_environment_pipeline import send_failure_alert

LIVE_AQI_DATASET = Dataset("postgres://postgres-dw:5432/crop_weather_ds/live_aqi_data")

DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=10),
    "sla": timedelta(minutes=20),
    "on_failure_callback": send_failure_alert,
}

with DAG(
    dag_id="live_aqi_ingestion",
    default_args=DEFAULT_ARGS,
    description="Hourly OpenWeatherMap AQI ingestion producing the live_aqi_data Dataset",
    schedule_interval="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["aqi", "live", "ingestion"],
) as ingestion_dag:
    fetch_live_aqi = BashOperator(
        task_id="fetch_live_aqi",
        bash_command="python /opt/airflow/scripts/fetch_aqi_data.py",
        outlets=[LIVE_AQI_DATASET],
    )

with DAG(
    dag_id="live_aqi_dbt_refresh",
    default_args=DEFAULT_ARGS,
    description="Dataset-triggered dbt incremental refresh for mart_live_aqi_monitor",
    schedule=[LIVE_AQI_DATASET],
    catchup=False,
    max_active_runs=1,
    tags=["aqi", "live", "dbt"],
) as refresh_dag:
    dbt_run_live_aqi = BashOperator(
        task_id="dbt_run_live_aqi",
        bash_command="cd /opt/airflow/Dbt_practice && dbt run --profiles-dir . --select stg_live_aqi mart_live_aqi_monitor",
    )

    dbt_test_live_aqi = BashOperator(
        task_id="dbt_test_live_aqi",
        bash_command="cd /opt/airflow/Dbt_practice && dbt test --profiles-dir . --select stg_live_aqi mart_live_aqi_monitor",
    )

    dbt_run_live_aqi >> dbt_test_live_aqi
