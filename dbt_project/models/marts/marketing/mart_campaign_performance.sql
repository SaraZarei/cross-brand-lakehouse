-- models/marts/marketing/mart_campaign_performance.sql
{{
    config(
        materialized='table',
        tags=['marketing', 'mart']
    )
}}

/*
  mart_campaign_performance
  -------------------------
  Campaign-level performance mart for paid media reporting.
  One row per (spend_date, brand_key, platform, campaign_id).

  Sources:
  - int_ad_spend_daily   → unified Meta + Google spend
  - dim_brand            → brand metadata for labelling

  Used by:
  - Paid media dashboards
  - Campaign budget pacing reports
  - Cross-channel ROAS comparisons
*/

WITH spend AS (
    SELECT
        spend_date,
        brand_key,
        platform,
        campaign_id,
        campaign_name,
        SUM(impressions)            AS impressions,
        SUM(clicks)                 AS clicks,
        SUM(spend_usd)              AS spend_usd,
        SUM(conversions)            AS conversions,
        SUM(conversions_value)      AS conversions_value
    FROM {{ ref('int_ad_spend_daily') }}
    GROUP BY 1, 2, 3, 4, 5
),

final AS (
    SELECT
        s.spend_date,
        s.brand_key,
        b.brand_name,
        b.brand_label,
        b.primary_market,
        s.platform                          AS channel_group,
        s.campaign_id,
        s.campaign_name,

        -- Volume metrics
        s.impressions,
        s.clicks,
        s.spend_usd,
        s.conversions,
        s.conversions_value,

        -- Derived metrics
        {{ safe_divide('s.clicks', 's.impressions') }}              AS ctr,
        {{ safe_divide('s.spend_usd', 's.clicks') }}                AS cpc,
        {{ safe_divide('s.spend_usd', 's.impressions') }} * 1000    AS cpm,
        {{ safe_divide('s.conversions_value', 's.spend_usd') }}     AS roas,
        {{ safe_divide('s.conversions', 's.clicks') }}              AS conversion_rate,

        CURRENT_TIMESTAMP()                 AS dbt_updated_at

    FROM spend s
    LEFT JOIN {{ ref('dim_brand') }} b USING (brand_key)
)

SELECT * FROM final
