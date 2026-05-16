{{
    config(
        materialized='table',
        tags=['intermediate', 'ads'],
        partition_by={'field': 'spend_date', 'data_type': 'date'},
        cluster_by=['brand_key', 'platform']
    )
}}

/*
  int_ad_spend_daily
  ------------------
  Unifies Meta Ads and Google Ads spend into a single consistent schema.
  One row per (date, brand, platform, campaign).

  Why this model exists:
  - Meta and Google use different field names, units, and granularities
  - Downstream models should not need to know which platform data came from
  - All platform-specific nuances (micros conversion, field aliases) are
    already resolved in staging; this model just unions the results

  Note on Google Ads ad_set equivalents:
  - Google Ads has Ad Groups, not Ad Sets. We use NULL for ad_set_id/name
    here so the schema is uniform. Ad group detail is available in a
    separate stg_google_ads__ad_groups model if needed.
*/

WITH meta AS (
    SELECT
        spend_date,
        brand_key,
        'meta'                          AS platform,
        campaign_id,
        campaign_name,
        ad_set_id,
        ad_set_name,
        ad_id,
        ad_name,
        SUM(impressions)                AS impressions,
        SUM(clicks)                     AS clicks,
        SUM(link_clicks)                AS link_clicks,
        SUM(reach)                      AS reach,
        SUM(spend_usd)                  AS spend_usd,
        SUM(video_views)                AS video_views,
        CAST(NULL AS INT64)             AS conversions,
        CAST(NULL AS FLOAT64)           AS conversions_value
    FROM {{ ref('stg_meta_ads__ads') }}
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
),

google AS (
    SELECT
        spend_date,
        brand_key,
        'google'                        AS platform,
        campaign_id,
        campaign_name,
        CAST(NULL AS STRING)            AS ad_set_id,
        CAST(NULL AS STRING)            AS ad_set_name,
        CAST(NULL AS STRING)            AS ad_id,
        CAST(NULL AS STRING)            AS ad_name,
        SUM(impressions)                AS impressions,
        SUM(clicks)                     AS clicks,
        CAST(NULL AS INT64)             AS link_clicks,
        CAST(NULL AS INT64)             AS reach,
        SUM(spend_usd)                  AS spend_usd,  -- already in USD from staging
        CAST(NULL AS INT64)             AS video_views,
        SUM(conversions)                AS conversions,
        SUM(conversions_value)          AS conversions_value
    FROM {{ ref('stg_google_ads__campaigns') }}
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
),

unioned AS (
    SELECT * FROM meta
    UNION ALL
    SELECT * FROM google
)

SELECT
    {{ dbt_utils.generate_surrogate_key([
        'spend_date', 'brand_key', 'platform', 'campaign_id',
        'COALESCE(ad_set_id, "null")', 'COALESCE(ad_id, "null")'
    ]) }}                               AS spend_key,
    *,
    -- Derived metrics
    {{ safe_divide('clicks', 'impressions') }}      AS ctr,
    {{ safe_divide('spend_usd', 'clicks') }}        AS cpc,
    {{ safe_divide('spend_usd', 'impressions') }}
        * 1000                                      AS cpm,
    {{ safe_divide('conversions', 'clicks') }}      AS conversion_rate,
    {{ safe_divide('conversions_value', 'spend_usd') }} AS roas

FROM unioned
