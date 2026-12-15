from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from src.extract import iter_day_pages, setup_logging
from src.load import load_day
from src.transform import transform_day


def _extract_fn(ds: str, **kwargs):
    setup_logging(REPO_ROOT / "logs" / "pipeline.log")
    list(iter_day_pages(ds, bronze_root=REPO_ROOT / "data" / "bronze"))


def _transform_fn(ds: str, **kwargs):
    setup_logging(REPO_ROOT / "logs" / "pipeline.log")
    transform_day(ds, bronze_root=REPO_ROOT / "data" / "bronze", silver_root=REPO_ROOT / "data" / "silver")


def _load_fn(ds: str, **kwargs):
    setup_logging(REPO_ROOT / "logs" / "pipeline.log")
    load_day(ds, silver_root=REPO_ROOT / "data" / "silver", db_path=REPO_ROOT / "w4_gold.duckdb")


default_args = {
    "owner": "student",
    "retries": 3,
    "retry_delay": timedelta(seconds=5),
}

with DAG(
    dag_id="week4_2026201232",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    tags=["de", "week4", "2026201232"],
) as dag:
    t_extract = PythonOperator(
        task_id="extract",
        python_callable=_extract_fn,
        op_kwargs={"ds": "{{ ds }}"},
    )
    t_transform = PythonOperator(
        task_id="transform",
        python_callable=_transform_fn,
        op_kwargs={"ds": "{{ ds }}"},
    )
    t_load = PythonOperator(
        task_id="load",
        python_callable=_load_fn,
        op_kwargs={"ds": "{{ ds }}"},
    )

    t_extract >> t_transform >> t_load
# Step 6: Daily Airflow DAG orchestration (extract >> transform >> load)
