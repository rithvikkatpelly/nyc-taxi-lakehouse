"""Monthly pipeline: download -> bronze -> check -> silver -> check -> gold.

Each run handles one month, taken from the run's data interval. Every step replaces
its month, so runs can be retried or repeated freely.

A failed check stops the run, so gold keeps its last good version. Slack hears about
every failed run, with the checks that failed, and gets a short summary of every good one.
"""
from __future__ import annotations

import os
import shlex
import subprocess
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT = os.getenv("PROJECT_DIR", "/app")
# PySpark lives in its own virtual environment, so its packages cannot clash with Airflow's.
PYTHON = os.getenv("PIPELINE_PYTHON", "/opt/pipeline/bin/python")
MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"


AIRFLOW_URL = os.getenv("AIRFLOW_PUBLIC_URL", "http://localhost:8080")


def tell_slack(outcome: str, context) -> None:
    """Run slack_alert.py in the pipeline's environment, which can read Delta tables."""
    task = context["ti"]
    link = f"{AIRFLOW_URL}/dags/{task.dag_id}/runs/{quote(task.run_id, safe='')}"
    result = subprocess.run(
        [*shlex.split(PYTHON), "src/slack_alert.py", "--outcome", outcome, "--step", task.task_id,
         "--month", context["data_interval_start"].strftime("%Y-%m"),
         "--since", task.start_date.isoformat(), "--link", link],
        cwd=PROJECT, capture_output=True, text=True, timeout=120,
    )
    print(result.stdout, result.stderr if result.returncode else "")


def alert_failure(context) -> None:
    tell_slack("failure", context)


def alert_success(context) -> None:
    tell_slack("success", context)


def step(task_id: str, script: str, **options) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PROJECT} && {PYTHON} src/{script} --month {MONTH}",
        **options,
    )


with DAG(
    dag_id="taxi_lakehouse",
    description="Load one month of NYC taxi trips into bronze, silver and gold",
    doc_md=__doc__,
    # Airflow 3 no longer gives cron schedules a data interval by default. This
    # timetable does: the run on February 1 covers January.
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    # The project covers 2024. Without an end date, the newest run would fail until
    # TLC publishes that month, which takes about two months.
    end_date=datetime(2024, 12, 31, tzinfo=timezone.utc),
    # Past months are loaded with an explicit backfill, not just by switching the DAG on.
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=30),
        # This pool has one slot: two Spark sessions at once would not fit in memory.
        "pool": "spark",
        # Called once a step has used up its retries. The steps after it do not start, so
        # there is one alert per run. An alert task at the end of the DAG would be wrong:
        # its own success would mark the failed run as successful.
        "on_failure_callback": alert_failure,
    },
    tags=["lakehouse"],
) as dag:
    download = step("download", "download.py", pool="default_pool")
    bronze = step("bronze", "ingest_bronze.py")
    # The data does not change between attempts, so retrying a failed check is pointless.
    check_bronze = step("quality_check_bronze", "quality.py --layer bronze", retries=0)
    silver = step("silver", "transform_silver.py")
    check_silver = step("quality_check_silver", "quality.py --layer silver", retries=0)
    gold = step("gold", "build_gold.py", on_success_callback=alert_success)

    download >> bronze >> check_bronze >> silver >> check_silver >> gold
