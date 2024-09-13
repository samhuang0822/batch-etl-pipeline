"""
Ecommerce batch ETL DAG.

Graph:
  ingest_raw → transform_silver → build_analytics → data_quality_checks
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

PROJECT_ROOT = os.getenv("BATCH_PROJECT_ROOT", "/opt/batch-etl")
PYTHON = os.getenv("BATCH_PYTHON", "python")
SPARK_JOBS = f"{PROJECT_ROOT}/spark/jobs"
LOG_DIR = f"{PROJECT_ROOT}/logs"

default_args = {
    "owner": "alexlee0822",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


def spark_cmd(script: str) -> str:
    return (
        f"mkdir -p {LOG_DIR} && "
        f"cd {PROJECT_ROOT} && "
        f"RUN_ID={{{{ ts_nodash }}}} "
        f"LOG_DIR={LOG_DIR} "
        f"RAW_DIR={PROJECT_ROOT}/data/raw "
        f"BRONZE_DIR={PROJECT_ROOT}/data/bronze "
        f"SILVER_DIR={PROJECT_ROOT}/data/silver "
        f"GOLD_DIR={PROJECT_ROOT}/data/gold "
        f"DQ_REPORT_PATH={LOG_DIR}/dq_report_{{{{ ts_nodash }}}}.json "
        f"{PYTHON} {SPARK_JOBS}/{script}"
    )


with DAG(
    dag_id="ecommerce_batch_etl",
    description="End-to-end batch pipeline: raw CSV → bronze → silver → gold + DQ",
    default_args=default_args,
    start_date=datetime(2024, 6, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["pyspark", "batch", "ecommerce", "dq"],
    doc_md=(Path(__file__).with_name("ecommerce_batch_etl.md").read_text(encoding="utf-8")
            if Path(__file__).with_name("ecommerce_batch_etl.md").exists()
            else __doc__),
) as dag:
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    ingest_raw = BashOperator(
        task_id="ingest_raw",
        bash_command=spark_cmd("ingest_raw.py"),
    )
    transform_silver = BashOperator(
        task_id="transform_silver",
        bash_command=spark_cmd("transform_silver.py"),
    )
    build_analytics = BashOperator(
        task_id="build_analytics",
        bash_command=spark_cmd("build_analytics.py"),
    )
    data_quality_checks = BashOperator(
        task_id="data_quality_checks",
        bash_command=spark_cmd("run_quality_checks.py"),
    )

    start >> ingest_raw >> transform_silver >> build_analytics >> data_quality_checks >> end
