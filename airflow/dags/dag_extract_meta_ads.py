"""
airflow/dags/dag_extract_meta_ads.py
-------------------------------------
Extraction DAG: pulls Meta Ads data from the Marketing API and
writes Parquet files to the S3 raw zone.

Schedule: 02:00 UTC daily (Meta data for the previous day is finalised ~01:00 UTC)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from ingestion.extractors.meta_ads_extractor import run as extract_meta_ads

DEFAULT_ARGS = {
    "owner": "data-team",
    "email": ["data-team@yourcompany.com"],
    "email_on_failure": True,
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="dag_extract_meta_ads",
    description="Extract Meta Ads API data to S3 raw zone",
    schedule_interval="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["extraction", "meta_ads", "daily"],
) as dag:

    extract_meta = PythonOperator(
        task_id="extract_meta_ads",
        python_callable=extract_meta_ads,
        op_kwargs={"execution_date": "{{ ds }}"},
    )

    extract_meta
