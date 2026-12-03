"""
Airflow DAG: Crop Environment Data Pipeline

Orchestrates the end-to-end batch ELT process:
1. Parallel ingestion of Crop, AQI, and Weather datasets to PostgreSQL Raw Layer
2. Data Quality validation check on Raw tables
3. dbt Seed, Transformation, and Testing (Staging -> Intermediate -> Dimensions -> Facts -> Marts)
4. Pipeline run metrics logging (row counts, duration, status)
5. Conditional branching for pipeline success/failure notification
"""

from datetime import datetime, timedelta
import json
import logging
import os

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator


def send_failure_alert(context):
    """
    Airflow on_failure_callback: sends a structured alert payload to a Slack/Discord
    webhook if ALERT_WEBHOOK_URL is configured, and always logs the failure details.
    """
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exception = context.get("exception", "No exception details")
    log_url = ti.log_url if ti else ""

    payload = {
        "text": (
            f":rotating_light: *Airflow Task Failed*\n"
            f"*DAG:* `{dag_id}` | *Task:* `{task_id}`\n"
            f"*Run ID:* `{run_id}`\n"
            f"*Error:* `{exception}`\n"
            f"*Logs:* {log_url}"
        )
    }

    webhook_url = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook_url:
        try:
            import requests

            resp = requests.post(webhook_url, json=payload, timeout=10)
            resp.raise_for_status()
            logging.info("Failure alert sent to webhook for %s.%s", dag_id, task_id)
        except Exception as exc:
            logging.error("Failed to send webhook alert: %s", exc)
    else:
        logging.warning("ALERT_WEBHOOK_URL not set. Alert payload: %s", json.dumps(payload))


# ──────────────────────────────────────────────
# DAG Configuration
# ──────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
    "sla": timedelta(hours=1),
    "on_failure_callback": send_failure_alert,
}


def validate_raw_tables(**kwargs):
    """
    Data Quality Validation Task:
    Checks if raw batch tables exist and contain non-zero records before running dbt.
    """
    import psycopg2

    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres-dw"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "crop_weather_ds"),
        user=os.environ.get("POSTGRES_USER", "admin"),
        password=os.environ.get("POSTGRES_PASSWORD", "adminpassword"),
    )
    cursor = conn.cursor()

    tables = ["raw_crop_production", "raw_aqi_daily", "raw_weather_daily"]
    results = {}

    try:
        for table in tables:
            cursor.execute(f"SELECT COUNT(1) FROM {table}")
            row_count = cursor.fetchone()[0]
            results[table] = row_count
            print(f"Validation: {table} contains {row_count} rows.")
            if row_count == 0:
                raise ValueError(f"Table {table} is empty!")
    finally:
        cursor.close()
        conn.close()

    return results


def record_pipeline_metrics(**kwargs):
    """
    Logs run duration, ingested row counts, and status into public.pipeline_run_metrics
    for lightweight compute/cost and reliability tracking.
    """
    import psycopg2

    ti = kwargs["ti"]
    dag_run = ti.get_dagrun()
    task_instances = dag_run.get_task_instances()

    failed_tasks = [
        t.task_id
        for t in task_instances
        if t.task_id not in ("record_pipeline_metrics", "branch_status", "notify_success", "notify_failure", "end")
        and t.state in ("failed", "upstream_failed")
    ]
    status = "FAILED" if failed_tasks else "SUCCESS"

    row_counts = ti.xcom_pull(task_ids="validate_raw_data") or {}
    start_dt = dag_run.start_date
    duration_sec = round((datetime.now(start_dt.tzinfo) - start_dt).total_seconds(), 2) if start_dt else None

    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres-dw"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "crop_weather_ds"),
        user=os.environ.get("POSTGRES_USER", "admin"),
        password=os.environ.get("POSTGRES_PASSWORD", "adminpassword"),
    )
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS public.pipeline_run_metrics (
                id SERIAL PRIMARY KEY,
                dag_id TEXT NOT NULL,
                run_id TEXT NOT NULL,
                recorded_at TIMESTAMPTZ DEFAULT NOW(),
                duration_seconds DOUBLE PRECISION,
                raw_crop_rows INTEGER,
                raw_aqi_rows INTEGER,
                raw_weather_rows INTEGER,
                status TEXT NOT NULL,
                failed_tasks TEXT
            )
            """
        )
        cursor.execute(
            """
            INSERT INTO public.pipeline_run_metrics (
                dag_id, run_id, duration_seconds,
                raw_crop_rows, raw_aqi_rows, raw_weather_rows,
                status, failed_tasks
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                dag_run.dag_id,
                dag_run.run_id,
                duration_sec,
                row_counts.get("raw_crop_production"),
                row_counts.get("raw_aqi_daily"),
                row_counts.get("raw_weather_daily"),
                status,
                ",".join(failed_tasks) if failed_tasks else None,
            ),
        )
        conn.commit()
    finally:
        cursor.close()
        conn.close()


def check_pipeline_status(**kwargs):
    """
    Branching logic that inspects upstream task states in the current DagRun
    and routes to notify_failure if any upstream task failed.
    """
    ti = kwargs["ti"]
    dag_run = ti.get_dagrun()
    excluded = {"branch_status", "notify_success", "notify_failure", "end", "record_pipeline_metrics"}

    failed = [
        t.task_id
        for t in dag_run.get_task_instances()
        if t.task_id not in excluded and t.state in ("failed", "upstream_failed")
    ]
    if failed:
        logging.error("Upstream failures detected in tasks: %s", failed)
        return "notify_failure"
    return "notify_success"


with DAG(
    dag_id="crop_environment_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end batch ingestion, dbt modeling & quality validation for Crop-Weather-AQI data",
    schedule_interval="@monthly",
    catchup=False,
    max_active_runs=1,
    tags=["crop", "aqi", "weather", "dbt", "pyspark"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ──────────────────────────────────────────────
    # Step 1: Parallel Batch Data Ingestion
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
    # Step 4: Metrics, Branching & Notification
    # ──────────────────────────────────────────────
    log_metrics = PythonOperator(
        task_id="record_pipeline_metrics",
        python_callable=record_pipeline_metrics,
        trigger_rule="all_done",
        provide_context=True,
    )

    branch_status = BranchPythonOperator(
        task_id="branch_status",
        python_callable=check_pipeline_status,
        trigger_rule="all_done",
        provide_context=True,
    )

    notify_success = BashOperator(
        task_id="notify_success",
        bash_command='echo "Pipeline completed successfully with passing dbt tests!"',
    )

    notify_failure = BashOperator(
        task_id="notify_failure",
        bash_command='echo "Pipeline error or dbt test failure detected!" && exit 1',
    )

    end = EmptyOperator(task_id="end", trigger_rule="none_failed_min_one_success")

    # ──────── Task Dependency Graph ────────
    start >> [load_crop_pyspark, load_aqi_pyspark, load_weather_python]
    [load_crop_pyspark, load_aqi_pyspark, load_weather_python] >> validate_raw_data
    validate_raw_data >> dbt_seed >> dbt_run >> dbt_test >> log_metrics >> branch_status
    branch_status >> notify_success >> end
    branch_status >> notify_failure >> end
