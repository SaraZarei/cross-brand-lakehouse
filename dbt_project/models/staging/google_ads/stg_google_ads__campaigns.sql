{{
    config(
        materialized='view',
        tags=['google_ads', 'staging']
    )
}}

/*
  stg_google_ads__campaigns
  -------------------------
  Cleans Google Ads campaign-level performance data.

  Source: raw.campaigns (Google Ads API → GCS → BigQuery load)
  Grain: One row per (date, brand, campaign)

  CRITICAL: Google Ads API reports cost in MICROS (1/1,000,000 of the account currency).
  The division by 1,000,000 happens HERE — nowhere else in the project.
  If this conversion is ever applied again downstream, spend will be 10^6x understated.
*/

WITH source AS (
    SELECT *
    FROM {{ source('raw_google_ads', 'campaigns') }}
    WHERE DATE(campaign_date) = '{{ var("execution_date") }}'
),

cleaned AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key([
            'campaign_date',
            'brand_key',
            'campaign_id'
        ]) }}                                           AS google_campaign_key,

        DATE(campaign_date)                             AS spend_date,
        LOWER(TRIM(brand_key))                          AS brand_key,

        CAST(campaign_id AS STRING)                     AS campaign_id,
        TRIM(campaign_name)                             AS campaign_name,
        LOWER(TRIM(campaign_status))                    AS campaign_status,
        LOWER(TRIM(advertising_channel_type))           AS campaign_type,

        -- Metrics
        COALESCE(SAFE_CAST(impressions AS INT64), 0)    AS impressions,
        COALESCE(SAFE_CAST(clicks AS INT64), 0)         AS clicks,

        -- MICROS → USD conversion (Google Ads stores cost as integer micros)
        COALESCE(SAFE_CAST(cost_micros AS FLOAT64), 0)
            / 1000000.0                                 AS spend_usd,

        COALESCE(SAFE_CAST(conversions AS FLOAT64), 0)  AS conversions,
        COALESCE(SAFE_CAST(
            conversions_value AS FLOAT64), 0)           AS conversions_value,

        -- Quality Score (1–10, may be NULL for new campaigns)
        SAFE_CAST(quality_score AS INT64)               AS quality_score,

        CURRENT_TIMESTAMP()                             AS _loaded_at

    FROM source
    WHERE campaign_id IS NOT NULL
)

SELECT * FROM cleaned
