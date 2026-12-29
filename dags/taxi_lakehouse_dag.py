"""Monthly pipeline: download -> bronze -> check -> silver -> check -> gold.

Each run handles one month, taken from the run's data interval. Every step replaces
its month, so runs can be retried or repeated freely.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT = os.getenv("PROJECT_DIR", "/app")
# PySpark lives in its own virtual environment, so its packages cannot clash with Airflow's.
PYTHON = os.getenv("PIPELINE_PYTHON", "/opt/pipeline/bin/python")
MONTH = "{{ data_interval_start.strftime('%Y-%m') }}"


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
    },
    tags=["lakehouse"],
) as dag:
    download = step("download", "download.py", pool="default_pool")
    bronze = step("bronze", "ingest_bronze.py")
    # The data does not change between attempts, so retrying a failed check is pointless.
    check_bronze = step("quality_check_bronze", "quality.py --layer bronze", retries=0)
    silver = step("silver", "transform_silver.py")
    check_silver = step("quality_check_silver", "quality.py --layer silver", retries=0)
    gold = step("gold", "build_gold.py")

    download >> bronze >> check_bronze >> silver >> check_silver >> gold
