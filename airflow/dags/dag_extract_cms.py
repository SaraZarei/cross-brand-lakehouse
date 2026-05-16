"""
airflow/dags/dag_extract_cms.py
--------------------------------
Extraction DAG: pulls CMS data from the RDS PostgreSQL read replica
and uploads Parquet files to the S3 raw zone.

Schedule: 03:00 UTC daily
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from ingestion.extractors.cms_extractor import run as extract_cms

DEFAULT_ARGS = {
    "owner": "data-team",
    "email": ["data-team@yourcompany.com"],
    "email_on_failure": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="dag_extract_cms",
    description="Extract CMS PostgreSQL data to S3 raw zone",
    schedule_interval="0 3 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=True,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["extraction", "cms", "daily"],
) as dag:

    extract = PythonOperator(
        task_id="extract_cms",
        python_callable=extract_cms,
        op_kwargs={"execution_date": "{{ ds }}"},
    )

    extract
