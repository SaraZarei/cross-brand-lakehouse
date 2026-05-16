{{
    config(
        materialized='view',
        tags=['meta_ads', 'staging']
    )
}}

/*
  stg_meta_ads__campaigns
  -----------------------
  Campaign-level rollup aggregated from ad-level staging data.
  Used in the marketing mart for campaign performance reporting.
*/

SELECT
    {{ dbt_utils.generate_surrogate_key(['spend_date', 'brand_key', 'campaign_id']) }}
                                            AS meta_campaign_key,
    spend_date,
    brand_key,
    campaign_id,
    -- Use MAX to get campaign_name (same for all ads in campaign)
    MAX(campaign_name)                      AS campaign_name,

    SUM(impressions)                        AS impressions,
    SUM(clicks)                             AS clicks,
    SUM(link_clicks)                        AS link_clicks,
    SUM(reach)                              AS reach,
    SUM(spend_usd)                          AS spend_usd,
    SUM(video_views)                        AS video_views,

    -- Derived metrics at campaign level
    {{ safe_divide('SUM(clicks)', 'SUM(impressions)') }}        AS ctr,
    {{ safe_divide('SUM(spend_usd)', 'SUM(clicks)') }}          AS cpc,
    {{ safe_divide('SUM(spend_usd)', 'SUM(impressions)') }}
        * 1000                                                  AS cpm

FROM {{ ref('stg_meta_ads__ads') }}
GROUP BY 1, 2, 3, 4
