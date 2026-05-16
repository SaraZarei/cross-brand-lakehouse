"""
ingestion/utils/secrets.py
--------------------------
AWS Secrets Manager wrapper.
All credentials are stored in Secrets Manager — never in env vars, code, or config files.

Secret naming convention:
  meta_ads/{brand}/access_token
  meta_ads/{brand}/account_id
  google_ads/{brand}/developer_token
  cms/rds/password
  gcp/service_account_json
"""

import json
import boto3
from functools import lru_cache
from botocore.exceptions import ClientError
from ingestion.utils.logger import get_logger

log = get_logger("secrets")


@lru_cache(maxsize=64)
def get_secret(secret_name: str, region_name: str = "eu-central-1") -> str:
    """
    Retrieves a secret string from AWS Secrets Manager.
    Results are cached in-process to avoid repeated API calls within a pipeline run.

    Args:
        secret_name: Full secret name as stored in Secrets Manager
        region_name: AWS region (default: eu-central-1)

    Returns:
        Secret value as string (JSON secrets must be parsed by the caller)

    Raises:
        ValueError: If secret is not found or access is denied
    """
    client = boto3.client("secretsmanager", region_name=region_name)

    try:
        response = client.get_secret_value(SecretId=secret_name)
        log.info(f"Retrieved secret: {secret_name}")
        return response["SecretString"]

    except ClientError as e:
        error_code = e.response["Error"]["Code"]
        if error_code == "ResourceNotFoundException":
            raise ValueError(f"Secret '{secret_name}' not found in Secrets Manager") from e
        elif error_code == "AccessDeniedException":
            raise ValueError(f"Access denied to secret '{secret_name}'") from e
        else:
            raise


def get_secret_json(secret_name: str, region_name: str = "eu-central-1") -> dict:
    """
    Retrieves a JSON secret and parses it into a dict.
    Use for secrets that store multiple values (e.g. DB credentials as JSON object).
    """
    raw = get_secret(secret_name, region_name)
    try:
        return json.loads(raw)
    except json.JSONDecodeError as e:
        raise ValueError(f"Secret '{secret_name}' is not valid JSON") from e
