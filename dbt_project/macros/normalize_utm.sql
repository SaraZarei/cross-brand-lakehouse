-- macros/normalize_utm.sql
{% macro normalize_utm(source_col, medium_col, campaign_col) %}
/*
  normalize_utm
  -------------
  Standardises UTM source + medium into a consistent channel_group label
  and preserves the raw values for debugging.

  Called in: stg_ga4__sessions, stg_meta_ads__ads, stg_google_ads__campaigns

  If channel definitions change, update this macro only — all staging models
  will reflect the new logic on the next dbt build.

  Args:
    source_col   : column name containing utm_source (e.g. 'traffic_source')
    medium_col   : column name containing utm_medium (e.g. 'traffic_medium')
    campaign_col : column name containing utm_campaign
*/
    LOWER(TRIM({{ source_col }}))           AS utm_source_raw,
    LOWER(TRIM({{ medium_col }}))           AS utm_medium_raw,
    LOWER(TRIM({{ campaign_col }}))         AS utm_campaign_raw,

    CASE
        -- Meta / Instagram paid social
        WHEN LOWER(TRIM({{ source_col }})) IN (
            'facebook', 'fb', 'instagram', 'ig', 'meta',
            'facebook.com', 'instagram.com'
        )
        THEN 'meta'

        -- Google paid search / display
        WHEN LOWER(TRIM({{ source_col }})) IN (
            'google', 'google_ads', 'googleads', 'google adwords', 'adwords'
        )
        OR  LOWER(TRIM({{ medium_col }})) IN ('cpc', 'ppc', 'paidsearch', 'paid_search')
        THEN 'google'

        -- Organic search
        WHEN LOWER(TRIM({{ medium_col }})) IN ('organic', 'seo', 'organic_search')
        THEN 'organic_search'

        -- Email marketing
        WHEN LOWER(TRIM({{ medium_col }})) = 'email'
        OR  LOWER(TRIM({{ source_col }})) IN ('newsletter', 'mailchimp', 'sendinblue')
        THEN 'email'

        -- Direct / typed-in / no referrer
        WHEN LOWER(TRIM({{ source_col }})) IN ('(direct)', 'direct')
        OR  {{ source_col }} IS NULL
        OR  (
            ({{ source_col }} = '' OR {{ source_col }} IS NULL)
            AND ({{ medium_col }} = '' OR {{ medium_col }} IS NULL)
        )
        THEN 'direct'

        -- Catch-all
        ELSE 'other'
    END AS channel_group
{% endmacro %}
