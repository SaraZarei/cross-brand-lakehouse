{{
    config(
        materialized='view',
        tags=['ga4', 'staging']
    )
}}

/*
  stg_ga4__page_views
  -------------------
  Extracts page_view events from GA4 to feed content/editorial analytics.
  Grain: One row per page_view event per brand per day.

  Used downstream by int_content_performance_daily to join page views
  to CMS article records via URL matching.
*/

{% set brands = var('brands') %}

{% for brand in brands %}

WITH raw_{{ brand }} AS (
    SELECT
        event_date,
        event_timestamp,
        user_pseudo_id,
        (
            SELECT value.int_value
            FROM UNNEST(event_params)
            WHERE key = 'ga_session_id'
            LIMIT 1
        ) AS session_id,
        (
            SELECT value.string_value
            FROM UNNEST(event_params)
            WHERE key = 'page_location'
            LIMIT 1
        ) AS page_location,
        (
            SELECT value.string_value
            FROM UNNEST(event_params)
            WHERE key = 'page_title'
            LIMIT 1
        ) AS page_title,
        (
            SELECT value.int_value
            FROM UNNEST(event_params)
            WHERE key = 'engagement_time_msec'
            LIMIT 1
        ) AS engagement_time_msec,
        device.category AS device_category,
        geo.country     AS country
    FROM {{ source('ga4_' ~ brand, 'events') }}
    WHERE _TABLE_SUFFIX = REPLACE('{{ var("execution_date") }}', '-', '')
      AND event_name = 'page_view'
)

SELECT
    {{ dbt_utils.generate_surrogate_key([
        "'" ~ brand ~ "'",
        'user_pseudo_id',
        'CAST(event_timestamp AS STRING)'
    ]) }}                                           AS page_view_key,

    PARSE_DATE('%Y%m%d', event_date)                AS session_date,
    '{{ brand }}'                                   AS brand_key,
    CAST(session_id AS STRING)                      AS session_id,
    user_pseudo_id,

    -- Clean URL: strip query strings and fragments for article matching
    REGEXP_REPLACE(
        LOWER(TRIM(page_location)),
        r'[?#].*$', ''
    )                                               AS page_url_clean,
    TRIM(page_title)                                AS page_title,

    COALESCE(engagement_time_msec, 0) / 1000.0      AS engagement_time_seconds,
    LOWER(TRIM(device_category))                    AS device_category,
    LOWER(TRIM(country))                            AS country,

    CURRENT_TIMESTAMP()                             AS _loaded_at

FROM raw_{{ brand }}

{% if not loop.last %}
UNION ALL
{% endif %}

{% endfor %}
