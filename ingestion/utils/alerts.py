"""
ingestion/utils/alerts.py
-------------------------
Slack and email alerting for pipeline events.
Called by Airflow tasks and the anomaly detection layer.
"""

import os
import json
import smtplib
from email.mime.text import MIMEText
from typing import Optional
import requests
from ingestion.utils.logger import get_logger

log = get_logger("alerts")

SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL")
ALERT_EMAIL = os.getenv("ALERT_EMAIL", "data-team@yourcompany.com")
DATA_ALERTS_CHANNEL = "#data-alerts"
PIPELINE_STATUS_CHANNEL = "#data-pipeline-status"


def send_slack_message(
    message: str,
    channel: str = DATA_ALERTS_CHANNEL,
    level: str = "info"
) -> bool:
    """
    Posts a message to a Slack channel via incoming webhook.

    Args:
        message: Message text (supports Slack markdown)
        channel: Target Slack channel
        level: 'info' | 'warning' | 'error' — affects emoji prefix

    Returns:
        True if successful, False otherwise (never raises — alerts must not break pipelines)
    """
    if not SLACK_WEBHOOK_URL:
        log.warning("SLACK_WEBHOOK_URL not set — skipping Slack alert")
        return False

    emoji = {"info": "✅", "warning": "⚠️", "error": "🔴"}.get(level, "ℹ️")
    payload = {
        "channel": channel,
        "text": f"{emoji} {message}",
        "username": "Lakehouse Pipeline",
        "icon_emoji": ":bar_chart:"
    }

    try:
        response = requests.post(
            SLACK_WEBHOOK_URL,
            data=json.dumps(payload),
            headers={"Content-Type": "application/json"},
            timeout=10
        )
        response.raise_for_status()
        log.info(f"Slack alert sent to {channel}")
        return True
    except Exception as e:
        log.error(f"Failed to send Slack alert: {e}")
        return False


def send_pipeline_success(execution_date: str, stats: dict) -> None:
    """
    Sends a structured success notification to the pipeline status channel.

    Args:
        execution_date: Date string (YYYY-MM-DD)
        stats: Dict of pipeline stats (row counts, model counts, etc.)
    """
    lines = [f"*Lakehouse pipeline complete for {execution_date}*"]
    for key, value in stats.items():
        lines.append(f"  • {key}: {value}")

    send_slack_message(
        "\n".join(lines),
        channel=PIPELINE_STATUS_CHANNEL,
        level="info"
    )


def send_anomaly_alert(execution_date: str, anomalies: list[dict]) -> None:
    """
    Sends anomaly detection results to the data alerts channel.

    Args:
        execution_date: Date string
        anomalies: List of anomaly dicts from the detection query
    """
    lines = [f"*Data anomalies detected for {execution_date}*"]
    for a in anomalies:
        spend_pct = a.get("spend_deviation_pct", 0)
        session_pct = a.get("sessions_deviation_pct", 0)
        lines.append(
            f"  • `{a['brand_key']}` / `{a['channel_group']}` — "
            f"spend Δ {spend_pct:.0%}, sessions Δ {session_pct:.0%}"
        )
    lines.append("\n_This is informational — dashboards have been updated. Please verify._")

    send_slack_message(
        "\n".join(lines),
        channel=DATA_ALERTS_CHANNEL,
        level="warning"
    )
