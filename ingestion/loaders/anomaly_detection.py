"""
ingestion/loaders/anomaly_detection.py
---------------------------------------
Post-pipeline anomaly detection layer.
Compares yesterday's metrics against a 7-day rolling average.
Flags unusual deviations and sends Slack alerts.

Design principles:
  - Anomalies are ALERTS, not pipeline failures. A real campaign launch or
    viral article can cause genuine 50%+ spikes. We alert and let humans decide.
  - Weekend-aware comparison: weekend days compared only against prior weekends
    to avoid false positives (Mondays always "spike" vs weekends)
  - Configurable thresholds via dbt vars / environment variables
"""

import os
from datetime import datetime, timedelta
from typing import Optional

from google.cloud import bigquery

from ingestion.utils.alerts import send_anomaly_alert
from ingestion.utils.logger import get_logger

log = get_logger("anomaly_detection")

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID")
BQ_MARTS_DATASET = os.getenv("BQ_MARTS_DATASET", "marts")

SPEND_DEVIATION_THRESHOLD = float(os.getenv("ANOMALY_THRESHOLD_SPEND", "0.40"))
SESSION_DEVIATION_THRESHOLD = float(os.getenv("ANOMALY_THRESHOLD_SESSIONS", "0.50"))
MIN_SPEND_TO_CHECK = 10.0  # Don't alert on tiny-spend rows (< $10)
LOOKBACK_DAYS = 7


ANOMALY_QUERY = """
WITH recent_avg AS (
    SELECT
        brand_key,
        channel_group,
        AVG(spend_usd)  AS avg_spend,
        AVG(sessions)   AS avg_sessions,
        STDDEV(spend_usd)  AS stddev_spend,
        STDDEV(sessions)   AS stddev_sessions
    FROM `{project}.{dataset}.fact_daily_kpis`
    WHERE
        kpi_date BETWEEN DATE_SUB('{check_date}', INTERVAL {lookback} DAY)
                     AND DATE_SUB('{check_date}', INTERVAL 1 DAY)
        -- Weekend-aware: match day-of-week type if checking a weekend day
        AND (
            EXTRACT(DAYOFWEEK FROM kpi_date) = EXTRACT(DAYOFWEEK FROM DATE('{check_date}'))
            OR (
                EXTRACT(DAYOFWEEK FROM kpi_date) NOT IN (1, 7)
                AND EXTRACT(DAYOFWEEK FROM DATE('{check_date}')) NOT IN (1, 7)
            )
        )
    GROUP BY 1, 2
),

yesterday AS (
    SELECT
        brand_key,
        channel_group,
        spend_usd,
        sessions
    FROM `{project}.{dataset}.fact_daily_kpis`
    WHERE kpi_date = '{check_date}'
)

SELECT
    y.brand_key,
    y.channel_group,
    y.spend_usd,
    r.avg_spend,
    SAFE_DIVIDE(ABS(y.spend_usd - r.avg_spend), NULLIF(r.avg_spend, 0))
        AS spend_deviation_pct,

    y.sessions,
    r.avg_sessions,
    SAFE_DIVIDE(ABS(y.sessions - r.avg_sessions), NULLIF(r.avg_sessions, 0))
        AS sessions_deviation_pct,

    -- Direction of deviation (up or down)
    CASE WHEN y.spend_usd > r.avg_spend THEN 'up' ELSE 'down' END AS spend_direction,
    CASE WHEN y.sessions > r.avg_sessions THEN 'up' ELSE 'down' END AS sessions_direction

FROM yesterday y
JOIN recent_avg r USING (brand_key, channel_group)

WHERE (
    -- Spend anomaly: only check if average spend is material
    (
        r.avg_spend > {min_spend}
        AND SAFE_DIVIDE(ABS(y.spend_usd - r.avg_spend), NULLIF(r.avg_spend, 0))
            > {spend_threshold}
    )
    OR
    -- Session anomaly: only check if average sessions is meaningful
    (
        r.avg_sessions > 10
        AND SAFE_DIVIDE(ABS(y.sessions - r.avg_sessions), NULLIF(r.avg_sessions, 0))
            > {session_threshold}
    )
)
ORDER BY spend_deviation_pct DESC NULLS LAST
"""


def run_anomaly_detection(execution_date: Optional[str] = None) -> dict:
    """
    Runs the anomaly detection query and sends alerts for any flagged rows.

    Args:
        execution_date: Date to check (YYYY-MM-DD). Defaults to yesterday.

    Returns:
        Dict with 'anomaly_count' and 'anomalies' list
    """
    if not execution_date:
        execution_date = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")

    log.info(f"Running anomaly detection for {execution_date}")

    client = bigquery.Client(project=GCP_PROJECT_ID)

    query = ANOMALY_QUERY.format(
        project=GCP_PROJECT_ID,
        dataset=BQ_MARTS_DATASET,
        check_date=execution_date,
        lookback=LOOKBACK_DAYS,
        min_spend=MIN_SPEND_TO_CHECK,
        spend_threshold=SPEND_DEVIATION_THRESHOLD,
        session_threshold=SESSION_DEVIATION_THRESHOLD
    )

    results = client.query(query).to_dataframe()
    anomalies = results.to_dict(orient="records")

    if anomalies:
        log.warning(f"Detected {len(anomalies)} anomalies for {execution_date}")
        for a in anomalies:
            log.warning(
                f"  {a['brand_key']}/{a['channel_group']}: "
                f"spend Δ {a.get('spend_deviation_pct', 0):.0%} ({a['spend_direction']}), "
                f"sessions Δ {a.get('sessions_deviation_pct', 0):.0%} ({a['sessions_direction']})"
            )
        send_anomaly_alert(execution_date, anomalies)
    else:
        log.info(f"No anomalies detected for {execution_date} ✓")

    return {
        "execution_date": execution_date,
        "anomaly_count": len(anomalies),
        "anomalies": anomalies
    }
