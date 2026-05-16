{{
    config(
        materialized='view',
        tags=['ga4', 'staging']
    )
}}

/*
  stg_ga4__sessions
  -----------------
  Extracts and cleans session-level data from the GA4 raw event export.

  Source: Native GA4 → BigQuery export (one table per day: events_YYYYMMDD)
  Grain: One row per session (user_pseudo_id + session_id) per brand per day

  Key transformations:
  - Filters to session_start events only (avoids fanout from other events)
  - Unnests event_params array to extract session_id and page_location
  - Applies normalize_utm macro for consistent channel grouping
  - Unions all four brand tables with a brand_key discriminator
  - Runs incrementally: only processes the execution_date partition

  Why view (not table)?
  This model is a thin layer over the raw source — BigQuery resolves it
  cheaply at query time. Materialising as a table would duplicate raw data
  unnecessarily. Downstream intermediate models that use this are tables.
*/

{% set brands = var('brands') %}

{% for brand in brands %}

WITH raw_{{ brand }} AS (
    SELECT
        event_date,
        event_timestamp,
        user_pseudo_id,
        -- Safely extract session_id from nested event_params array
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
        traffic_source.source         AS traffic_source,
        traffic_source.medium         AS traffic_medium,
        traffic_source.name           AS traffic_campaign,
        geo.country                   AS country,
        geo.city                      AS city,
        device.category               AS device_category,
        device.operating_system       AS operating_system
    FROM {{ source('ga4_' ~ brand, 'events') }}
    -- Wildcard table filter: process only the target date partition
    WHERE _TABLE_SUFFIX = REPLACE('{{ var("execution_date") }}', '-', '')
      AND event_name = 'session_start'
)

SELECT
    -- Surrogate key
    {{ dbt_utils.generate_surrogate_key([
        "'" ~ brand ~ "'",
        'user_pseudo_id',
        'CAST(session_id AS STRING)'
    ]) }}                                         AS session_key,

    PARSE_DATE('%Y%m%d', event_date)              AS session_date,
    '{{ brand }}'                                 AS brand_key,
    CAST(session_id AS STRING)                    AS session_id,
    user_pseudo_id,

    -- Normalize UTM parameters into a consistent channel_group
    {{ normalize_utm('traffic_source', 'traffic_medium', 'traffic_campaign') }},

    LOWER(TRIM(country))                          AS country,
    LOWER(TRIM(city))                             AS city,
    LOWER(TRIM(device_category))                  AS device_category,
    LOWER(TRIM(operating_system))                 AS operating_system,

    CURRENT_TIMESTAMP()                           AS _loaded_at

FROM raw_{{ brand }}
WHERE session_id IS NOT NULL  -- Exclude malformed events missing session context

{% if not loop.last %}
UNION ALL
{% endif %}

{% endfor %}
