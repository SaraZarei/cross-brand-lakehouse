# Secrets Schema

All secrets are stored in **AWS Secrets Manager**. This document describes the naming
convention and structure for each secret. Never store secrets in code, environment
variables, or config files.

---

## Meta Ads

| Secret Name | Type | Value |
|---|---|---|
| `meta_ads/{brand}/access_token` | String | Long-lived Meta API access token |
| `meta_ads/{brand}/account_id` | String | Meta Ad Account ID (numeric, no `act_` prefix) |

**⚠️ Expiry**: Meta long-lived tokens expire every 60 days. Set a calendar reminder
to rotate them. The Lambda function will raise a 401 error with a clear message when expired.

---

## Google Ads

| Secret Name | Type | Value |
|---|---|---|
| `google_ads/{brand}/developer_token` | String | Google Ads developer token |
| `google_ads/{brand}/client_id` | String | OAuth client ID |
| `google_ads/{brand}/client_secret` | String | OAuth client secret |
| `google_ads/{brand}/refresh_token` | String | OAuth refresh token |
| `google_ads/{brand}/customer_id` | String | Google Ads customer ID (numeric) |

---

## CMS / RDS PostgreSQL

| Secret Name | Type | Value |
|---|---|---|
| `cms/rds/credentials` | JSON | `{"host": "...", "port": 5432, "database": "...", "username": "...", "password": "..."}` |

---

## GCP

| Secret Name | Type | Value |
|---|---|---|
| `gcp/service_account_json` | JSON | Full GCP service account key JSON |

---

## Creating Secrets via AWS CLI

```bash
# Example: create Meta Ads token for brand_a
aws secretsmanager create-secret \
  --name "meta_ads/brand_a/access_token" \
  --secret-string "EAAxxxxxxxx..." \
  --region eu-central-1

# Example: create RDS credentials
aws secretsmanager create-secret \
  --name "cms/rds/credentials" \
  --secret-string '{"host":"prod-replica.xxxx.rds.amazonaws.com","port":5432,"database":"cms_prod","username":"readonly","password":"xxx"}' \
  --region eu-central-1
```

## IAM Policy Required

The Lambda execution role and Airflow EC2 instance profile must have:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "secretsmanager:GetSecretValue"
      ],
      "Resource": [
        "arn:aws:secretsmanager:eu-central-1:ACCOUNT_ID:secret:meta_ads/*",
        "arn:aws:secretsmanager:eu-central-1:ACCOUNT_ID:secret:google_ads/*",
        "arn:aws:secretsmanager:eu-central-1:ACCOUNT_ID:secret:cms/*",
        "arn:aws:secretsmanager:eu-central-1:ACCOUNT_ID:secret:gcp/*"
      ]
    }
  ]
}
```
