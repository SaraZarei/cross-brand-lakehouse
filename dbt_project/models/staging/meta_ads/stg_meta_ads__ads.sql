{{
    config(
        materialized='view',
        tags=['meta_ads', 'staging']
    )
}}

/*
  stg_meta_ads__ads
  -----------------
  Cleans and standardises ad-level Meta Ads performance data.

  Source: raw.campaigns (loaded from Meta Marketing API via Lambda + GCS)
  Grain: One row per (date, brand, campaign, ad_set, ad)

  Key transformations:
  - Casts string spend/impressions/clicks to numeric types
  - Derives brand_key from the partitioned S3 path stored in _brand column
  - Filters to the execution_date partition only
  - No business logic — pure cleaning and type alignment
*/

WITH source AS (
    SELECT *
    FROM {{ source('raw_meta_ads', 'campaigns') }}
    WHERE DATE(date_start) = '{{ var("execution_date") }}'
),

cleaned AS (
    SELECT
        -- Keys
        {{ dbt_utils.generate_surrogate_key([
            'date_start',
            'brand_key',
            'ad_id'
        ]) }}                                       AS meta_ad_key,

        -- Dates
        DATE(date_start)                            AS spend_date,
        DATE(date_stop)                             AS spend_date_stop,

        -- Brand
        LOWER(TRIM(brand_key))                      AS brand_key,

        -- Campaign hierarchy
        CAST(campaign_id AS STRING)                 AS campaign_id,
        TRIM(campaign_name)                         AS campaign_name,
        CAST(adset_id AS STRING)                    AS ad_set_id,
        TRIM(adset_name)                            AS ad_set_name,
        CAST(ad_id AS STRING)                       AS ad_id,
        TRIM(ad_name)                               AS ad_name,

        -- Metrics — cast from string (Meta API returns strings)
        SAFE_CAST(impressions AS INT64)             AS impressions,
        SAFE_CAST(clicks AS INT64)                  AS clicks,
        SAFE_CAST(reach AS INT64)                   AS reach,
        SAFE_CAST(spend AS FLOAT64)                 AS spend_usd,

        -- Meta-specific derived metrics
        SAFE_CAST(inline_link_clicks AS INT64)      AS link_clicks,
        SAFE_CAST(video_view AS INT64)              AS video_views,

        CURRENT_TIMESTAMP()                         AS _loaded_at

    FROM source
    WHERE
        -- Exclude rows with null ad_id (malformed API responses)
        ad_id IS NOT NULL
        -- Exclude rows with negative spend (Meta occasionally reports -0.01 as adjustment)
        AND SAFE_CAST(spend AS FLOAT64) >= 0
)

SELECT * FROM cleaned
