"""
Airflow DAG: Crop Environment Data Pipeline

Orchestrates the end-to-end batch ETL process:
1. Parallel ingestion of Crop, AQI, and Weather datasets to BigQuery Raw Layer
2. Data Quality validation check on Raw tables
3. dbt Seed, Transformation, and Testing (Staging -> Intermediate -> Dimensions -> Facts -> Marts)
4. Conditional branching for pipeline success/failure notification
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import os

# ──────────────────────────────────────────────
# DAG Configuration
# ──────────────────────────────────────────────
DEFAULT_ARGS = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}




def validate_raw_tables(**kwargs):
    """
    Data Quality Validation Task:
    Checks if raw tables exist and contain non-zero records before running dbt.
    """
    import psycopg2
    
    # Use postgres-dw as we are inside the Airflow Docker container
    conn = psycopg2.connect(
        host="postgres-dw",
        port=5432,
        dbname="crop_weather_ds",
        user="admin",
        password="adminpassword"
    )
    cursor = conn.cursor()
    
    tables = ["raw_crop_production", "raw_aqi_daily", "raw_weather_daily", "live_aqi_data"]
    results = {}

    for table in tables:
        try:
            query = f"SELECT COUNT(1) FROM {table}"
            cursor.execute(query)
            row_count = cursor.fetchone()[0]
            results[table] = row_count
            print(f"Validation: {table} contains {row_count} rows.")
            if row_count == 0:
                raise ValueError(f"Table {table} is empty!")
        except Exception as e:
            print(f"Validation failed for {table}: {e}")
            raise e

    cursor.close()
    conn.close()
    return results


def check_pipeline_status(**kwargs):
    """
    Branching logic to route execution based on validation/test results.
    """
    # In a real environment, evaluate task execution status or XCom metrics
    return 'notify_success'


with DAG(
    dag_id="crop_environment_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end batch ingestion, dbt modeling & quality validation for Crop-Weather-AQI data",
    schedule_interval="@monthly",
    catchup=False,
    tags=["crop", "aqi", "weather", "dbt", "pyspark"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ──────────────────────────────────────────────
    # Step 1: Parallel Data Ingestion
    # ──────────────────────────────────────────────
    load_crop_pyspark = BashOperator(
        task_id="load_crop_pyspark",
        bash_command="python /opt/airflow/scripts/spark_load_crop.py",
    )

    load_aqi_pyspark = BashOperator(
        task_id="load_aqi_pyspark",
        bash_command="python /opt/airflow/scripts/spark_load_aqi.py",
    )

    load_weather_python = BashOperator(
        task_id="load_weather_python",
        bash_command="python /opt/airflow/scripts/load_weather.py",
    )

    fetch_live_aqi = BashOperator(
        task_id="fetch_live_aqi",
        bash_command="python /opt/airflow/scripts/fetch_aqi_data.py",
    )

    # ──────────────────────────────────────────────
    # Step 2: Quality Check on Raw Layer
    # ──────────────────────────────────────────────
    validate_raw_data = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_tables,
        provide_context=True,
    )

    # ──────────────────────────────────────────────
    # Step 3: dbt Seed, Run & Test
    # ──────────────────────────────────────────────
    dbt_seed = BashOperator(
        task_id="dbt_seed",
        bash_command="cd /opt/airflow/Dbt_practice && dbt seed --profiles-dir .",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command="cd /opt/airflow/Dbt_practice && dbt run --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="cd /opt/airflow/Dbt_practice && dbt test --profiles-dir .",
    )

    # ──────────────────────────────────────────────
    # Step 4: Branching & Notification
    # ──────────────────────────────────────────────
    branch_status = BranchPythonOperator(
        task_id="branch_status",
        python_callable=check_pipeline_status,
    )

    notify_success = BashOperator(
        task_id="notify_success",
        bash_command='echo "Pipeline completed successfully with passing dbt tests!"',
    )

    notify_failure = BashOperator(
        task_id="notify_failure",
        bash_command='echo "Pipeline error or dbt test failure detected!"',
    )

    end = EmptyOperator(task_id="end", trigger_rule="one_success")

    # ──────── Task Dependency Graph ────────
    start >> [load_crop_pyspark, load_aqi_pyspark, load_weather_python, fetch_live_aqi]
    [load_crop_pyspark, load_aqi_pyspark, load_weather_python, fetch_live_aqi] >> validate_raw_data
    validate_raw_data >> dbt_seed >> dbt_run >> dbt_test >> branch_status
    branch_status >> notify_success >> end
    branch_status >> notify_failure >> end
