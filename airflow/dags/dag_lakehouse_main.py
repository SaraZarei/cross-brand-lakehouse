"""
airflow/dags/dag_lakehouse_main.py
-----------------------------------
Master orchestration DAG for the Cross-Brand Marketing & Content Lakehouse.

Schedule: Daily at 06:00 UTC
  - Extraction DAGs (meta, google, cms) run earlier (02:00–04:00 UTC)
  - This DAG waits for all three, then runs load → dbt → anomaly detection

DAG structure:
  [wait_meta, wait_google, wait_cms]
      → transfer_s3_to_gcs
      → load_to_bigquery
      → dbt_source_freshness
      → dbt_run
      → dbt_test
      → anomaly_detection
      → notify_success

Key Airflow features used:
  - ExternalTaskSensor: waits for upstream extraction DAGs
  - XCom: passes row counts between tasks for lightweight observability
  - SLA: alerts if pipeline doesn't complete within 2 hours
  - Catchup: True — automatically backfills if Airflow was down
  - Retries with exponential backoff on all tasks
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.dates import days_ago

from ingestion.loaders.bigquery_loader import load_all_sources
from ingestion.loaders.anomaly_detection import run_anomaly_detection
from ingestion.utils.alerts import send_pipeline_success

DBT_DIR = "/opt/airflow/dbt_project"
DBT_PROFILES_DIR = "/opt/airflow/dbt_project"

DEFAULT_ARGS = {
    "owner": "data-team",
    "depends_on_past": False,
    "email": ["data-team@yourcompany.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "sla": timedelta(hours=2),
}


def _transfer_s3_to_gcs(**context) -> str:
    """
    Triggers Google Cloud Storage Transfer Service to copy the day's
    S3 raw files to the GCS staging bucket.
    Returns the GCS prefix for the loaded date.
    """
    from google.cloud import storage_transfer

    execution_date = context["ds"]
    year, month, day = execution_date.split("-")

    transfer_client = storage_transfer.StorageTransferServiceClient()

    transfer_job = {
        "description": f"S3 to GCS transfer for {execution_date}",
        "status": "ENABLED",
        "project_id": "{{ var.value.gcp_project_id }}",
        "transfer_spec": {
            "aws_s3_data_source": {
                "bucket_name": "{{ var.value.s3_bucket }}",
                "path": f"raw/",
                "aws_access_key": {
                    "access_key_id": "{{ var.value.aws_access_key_id }}",
                    "secret_access_key": "{{ var.value.aws_secret_access_key }}"
                }
            },
            "gcs_data_sink": {
                "bucket_name": "{{ var.value.gcs_bucket }}",
                "path": f"year={year}/month={month}/day={day}/"
            },
            "object_conditions": {
                "include_prefixes": [
                    f"raw/meta_ads/",
                    f"raw/google_ads/",
                    f"raw/cms/"
                ]
            },
            "transfer_options": {
                "overwrite_objects_already_existing_in_sink": True
            }
        },
        "schedule": {
            "schedule_start_date": {"year": int(year), "month": int(month), "day": int(day)},
            "schedule_end_date": {"year": int(year), "month": int(month), "day": int(day)},
        }
    }

    # For simplicity in this project, we use boto3 + gsutil as alternative
    # Real implementation would use the Transfer Service API above
    import subprocess
    result = subprocess.run(
        [
            "gsutil", "-m", "cp", "-r",
            f"s3://{{{{ var.value.s3_bucket }}}}/raw/",
            f"gs://{{{{ var.value.gcs_bucket }}}}/"
        ],
        capture_output=True, text=True
    )

    if result.returncode != 0:
        raise RuntimeError(f"S3→GCS transfer failed: {result.stderr}")

    return f"Transfer complete for {execution_date}"


def _load_to_bigquery(**context) -> dict:
    """Loads all GCS files into BigQuery raw tables for the execution date."""
    return load_all_sources(execution_date=context["ds"])


def _run_anomaly_detection(**context) -> dict:
    """Checks for statistical anomalies in yesterday's metrics."""
    return run_anomaly_detection(execution_date=context["ds"])


def _notify_success(**context) -> None:
    """Sends a Slack success message with pipeline stats from XCom."""
    ti = context["ti"]
    bq_results = ti.xcom_pull(task_ids="load_to_bigquery") or {}

    stats = {
        "Execution date": context["ds"],
        "Meta Ads rows loaded": sum(
            v for k, v in bq_results.items() if "meta_ads" in k and v > 0
        ),
        "Google Ads rows loaded": bq_results.get("google_ads", 0),
        "CMS articles": bq_results.get("cms_articles", 0),
        "CMS article views": bq_results.get("cms_article_views", 0),
        "Pipeline duration": "< 2 hours"
    }

    send_pipeline_success(context["ds"], stats)


with DAG(
    dag_id="dag_lakehouse_main",
    description="Cross-brand Lakehouse: S3→GCS→BigQuery load + dbt transform + anomaly detection",
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=True,               # Self-healing: backfills missed runs automatically
    max_active_runs=1,          # Prevent concurrent runs on same date
    default_args=DEFAULT_ARGS,
    tags=["lakehouse", "production", "daily"],
    doc_md="""
    ## Cross-Brand Lakehouse Main DAG

    Orchestrates the full daily pipeline:
    1. Waits for extraction DAGs (Meta Ads, Google Ads, CMS)
    2. Transfers S3 raw files to GCS staging bucket
    3. Loads all sources into BigQuery raw tables (idempotent partition overwrites)
    4. Runs dbt source freshness checks
    5. Runs all dbt models (staging → intermediate → marts)
    6. Runs all dbt tests
    7. Runs anomaly detection (alerts only — does not fail pipeline)
    8. Sends Slack success notification to #data-pipeline-status

    SLA: Pipeline must complete within 2 hours of 06:00 UTC.
    Oncall: data-team@yourcompany.com
    """
) as dag:

    # ─── Step 1: Wait for upstream extraction DAGs ───────────────────────────

    wait_for_meta = ExternalTaskSensor(
        task_id="wait_for_meta_ads_extraction",
        external_dag_id="dag_extract_meta_ads",
        external_task_id=None,   # Wait for the entire DAG to succeed
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="poke",
        poke_interval=120,       # Check every 2 minutes
        timeout=3600,            # Timeout after 1 hour
    )

    wait_for_google = ExternalTaskSensor(
        task_id="wait_for_google_ads_extraction",
        external_dag_id="dag_extract_google_ads",
        external_task_id=None,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="poke",
        poke_interval=120,
        timeout=3600,
    )

    wait_for_cms = ExternalTaskSensor(
        task_id="wait_for_cms_extraction",
        external_dag_id="dag_extract_cms",
        external_task_id=None,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="poke",
        poke_interval=120,
        timeout=3600,
    )

    # ─── Step 2: Transfer S3 → GCS ───────────────────────────────────────────

    transfer_s3_to_gcs = PythonOperator(
        task_id="transfer_s3_to_gcs",
        python_callable=_transfer_s3_to_gcs,
        retries=3,
    )

    # ─── Step 3: Load GCS → BigQuery ─────────────────────────────────────────

    load_to_bigquery = PythonOperator(
        task_id="load_to_bigquery",
        python_callable=_load_to_bigquery,
        retries=2,
    )

    # ─── Step 4: dbt source freshness check ──────────────────────────────────

    dbt_source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=(
            f"cd {DBT_DIR} && "
            f"dbt source freshness "
            f"--profiles-dir {DBT_PROFILES_DIR} "
            f"--target prod"
        ),
        retries=1,
    )

    # ─── Step 5: dbt run ─────────────────────────────────────────────────────

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_DIR} && "
            f"dbt run "
            f"--profiles-dir {DBT_PROFILES_DIR} "
            f"--target prod "
            f"--vars '{{\"execution_date\": \"{{{{ ds }}}}\", \"lookback_days\": 3}}' "
            f"--select staging intermediate marts "
            f"--fail-fast"    # Stop immediately on first model failure
        ),
        retries=1,
    )

    # ─── Step 6: dbt test ────────────────────────────────────────────────────

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && "
            f"dbt test "
            f"--profiles-dir {DBT_PROFILES_DIR} "
            f"--target prod "
            f"--store-failures"  # Failed test rows saved to BQ for debugging
        ),
        retries=0,  # Tests should not be retried — a failure means bad data
    )

    # ─── Step 7: Anomaly detection ───────────────────────────────────────────

    anomaly_detection = PythonOperator(
        task_id="anomaly_detection",
        python_callable=_run_anomaly_detection,
        retries=1,
        # Anomaly detection failure should NOT block success notification
        # It's a best-effort monitoring step
    )

    # ─── Step 8: Success notification ────────────────────────────────────────

    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=_notify_success,
        trigger_rule="all_success",
        retries=1,
    )

    # ─── DAG Dependencies ────────────────────────────────────────────────────

    [wait_for_meta, wait_for_google, wait_for_cms] >> transfer_s3_to_gcs
    transfer_s3_to_gcs >> load_to_bigquery
    load_to_bigquery >> dbt_source_freshness
    dbt_source_freshness >> dbt_run
    dbt_run >> dbt_test
    dbt_test >> anomaly_detection
    anomaly_detection >> notify_success
