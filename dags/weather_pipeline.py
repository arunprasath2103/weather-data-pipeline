"""Hourly Open-Meteo delivery with a per-run MySQL check."""

from datetime import datetime, timedelta, timezone
import logging
import sys

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

log = logging.getLogger("weather.pipeline")


def run_stage(stage, **context):
    # Import only on the worker. The DAG processor needs no database connections.
    scripts = "/opt/airflow/python_scripts"
    if scripts not in sys.path:
        sys.path.insert(0, scripts)
    ti = context["ti"]
    log.info("Starting stage=%s run=%s attempt=%s", stage, ti.run_id, ti.try_number)
    try:
        if stage == "publish":
            from producer import publish
            return publish()

        receipt = ti.xcom_pull(task_ids="publish_weather")
        if not receipt:
            raise RuntimeError("Missing Kafka receipt from publish_weather")
        if stage == "consume":
            from consumer import consume
            return consume(receipt)

        from monitor import monitor
        counts = ti.xcom_pull(task_ids="consume_weather")
        if not counts:
            raise RuntimeError("Missing batch summary from consume_weather")
        return monitor(receipt, counts)
    except Exception:
        log.exception("Failed stage=%s run=%s attempt=%s", stage, ti.run_id, ti.try_number)
        raise


with DAG(
    dag_id="weather_pipeline",
    start_date=datetime(2026, 12, 13, tzinfo=timezone.utc),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(minutes=3),
    },
    tags=["weather", "kafka", "mysql"],
) as dag:
    publish_weather = PythonOperator(
        task_id="publish_weather", python_callable=run_stage, op_kwargs={"stage": "publish"},
    )
    consume_weather = PythonOperator(
        task_id="consume_weather", python_callable=run_stage, op_kwargs={"stage": "consume"},
    )
    monitor_weather = PythonOperator(
        task_id="monitor_weather", python_callable=run_stage, op_kwargs={"stage": "monitor"},
    )
    publish_weather >> consume_weather >> monitor_weather
