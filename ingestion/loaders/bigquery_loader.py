"""
ingestion/loaders/bigquery_loader.py
-------------------------------------
Loads Parquet/JSON files from GCS into BigQuery raw tables.
Called after the S3 → GCS storage transfer completes.

Idempotency: Uses partition-level WRITE_TRUNCATE — rewrites only the target
date partition. Safe to rerun multiple times for the same date.
"""

import os
from datetime import datetime
from typing import Optional

from google.cloud import bigquery
from google.cloud.bigquery import LoadJobConfig, TimePartitioning, TimePartitioningType

from ingestion.utils.logger import get_logger
from ingestion.utils.alerts import send_slack_message

log = get_logger("bigquery_loader")

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID")
BQ_RAW_DATASET = os.getenv("BQ_RAW_DATASET", "raw")
GCS_BUCKET = os.getenv("GCS_BUCKET")

client = bigquery.Client(project=GCP_PROJECT_ID)


def load_partition(
    gcs_uri_pattern: str,
    table_id: str,
    partition_date: str,
    source_format: bigquery.SourceFormat,
    schema: Optional[list] = None,
    partition_field: str = "date_start"
) -> int:
    """
    Loads a GCS file or file pattern into a specific BigQuery date partition.
    Overwrites only the target partition (WRITE_TRUNCATE on partition decorator).

    Args:
        gcs_uri_pattern : GCS URI (e.g. gs://bucket/path/*.parquet)
        table_id        : BigQuery table ID (dataset.table)
        partition_date  : Date string YYYYMMDD for partition decorator
        source_format   : bigquery.SourceFormat.PARQUET or NEWLINE_DELIMITED_JSON
        schema          : Optional explicit schema; auto-detected if None
        partition_field : Column to partition by

    Returns:
        Number of rows loaded
    """
    destination = f"{GCP_PROJECT_ID}.{BQ_RAW_DATASET}.{table_id}${partition_date}"

    job_config = LoadJobConfig(
        source_format=source_format,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=schema,
        autodetect=(schema is None),
        time_partitioning=TimePartitioning(
            type_=TimePartitioningType.DAY,
            field=partition_field
        ),
        ignore_unknown_values=False,  # Fail on schema violations — we want to know
        max_bad_records=0             # Zero tolerance for bad records in production
    )

    log.info(f"Loading {gcs_uri_pattern} → {destination}")
    load_job = client.load_table_from_uri(
        gcs_uri_pattern,
        destination,
        job_config=job_config
    )

    try:
        load_job.result(timeout=300)  # Wait up to 5 min
    except Exception as e:
        log.error(f"BigQuery load failed for {table_id}: {e}")
        if load_job.errors:
            for err in load_job.errors:
                log.error(f"  BQ error: {err}")
        raise

    table = client.get_table(f"{GCP_PROJECT_ID}.{BQ_RAW_DATASET}.{table_id}")
    rows_loaded = table.num_rows
    log.info(f"Loaded {rows_loaded} rows into {destination}")
    return rows_loaded


def load_all_sources(execution_date: str) -> dict:
    """
    Orchestrates loading all sources for a given execution_date.
    Called by Airflow task load_to_bigquery.

    Returns:
        Dict of {source: rows_loaded} for XCom
    """
    date_nodash = execution_date.replace("-", "")
    year, month, day = execution_date.split("-")
    base_path = f"year={year}/month={month}/day={day}"

    results = {}

    # Meta Ads — JSON
    for brand in ["brand_a", "brand_b", "brand_c", "brand_d"]:
        gcs_uri = f"gs://{GCS_BUCKET}/meta_ads/brand={brand}/{base_path}/*.parquet"
        try:
            rows = load_partition(
                gcs_uri_pattern=gcs_uri,
                table_id="meta_ads_campaigns",
                partition_date=date_nodash,
                source_format=bigquery.SourceFormat.PARQUET,
                partition_field="date_start"
            )
            results[f"meta_ads_{brand}"] = rows
        except Exception as e:
            log.error(f"Failed to load meta_ads for {brand}: {e}")
            results[f"meta_ads_{brand}"] = -1
            raise

    # Google Ads — Parquet
    gcs_uri = f"gs://{GCS_BUCKET}/google_ads/{base_path}/*.parquet"
    rows = load_partition(
        gcs_uri_pattern=gcs_uri,
        table_id="google_ads_campaigns",
        partition_date=date_nodash,
        source_format=bigquery.SourceFormat.PARQUET,
        partition_field="campaign_date"
    )
    results["google_ads"] = rows

    # CMS Articles
    gcs_uri = f"gs://{GCS_BUCKET}/cms/articles/{base_path}/*.parquet"
    rows = load_partition(
        gcs_uri_pattern=gcs_uri,
        table_id="cms_articles",
        partition_date=date_nodash,
        source_format=bigquery.SourceFormat.PARQUET,
        partition_field="updated_at"
    )
    results["cms_articles"] = rows

    # CMS Article Views
    gcs_uri = f"gs://{GCS_BUCKET}/cms/article_views/{base_path}/*.parquet"
    rows = load_partition(
        gcs_uri_pattern=gcs_uri,
        table_id="cms_article_views",
        partition_date=date_nodash,
        source_format=bigquery.SourceFormat.PARQUET,
        partition_field="view_date"
    )
    results["cms_article_views"] = rows

    log.info(f"All BigQuery loads complete: {results}")
    return results
