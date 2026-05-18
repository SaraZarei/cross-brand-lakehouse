-- models/marts/marketing/mart_channel_performance.sql
{{
    config(
        materialized='table',
        tags=['marketing', 'mart']
    )
}}

/*
  mart_channel_performance
  ------------------------
  Daily channel-level performance rollup across all brands.
  One row per (kpi_date, brand_key, channel_group).

  Combines paid media metrics from int_ad_spend_daily with
  session metrics from fact_daily_kpis — giving a full-funnel
  view from impression → session → conversion per channel per day.

  Used by:
  - Channel mix dashboards
  - Weekly marketing performance reports
  - Budget allocation analysis
*/

WITH fact AS (
    SELECT
        kpi_date,
        brand_key,
        channel_group,
        sessions,
        users,
        impressions,
        clicks,
        spend_usd,
        conversions,
        conversions_value,
        ctr,
        cpc,
        cpm,
        roas,
        cost_per_session
    FROM {{ ref('fact_daily_kpis') }}
),

final AS (
    SELECT
        f.kpi_date,
        f.brand_key,
        b.brand_name,
        b.brand_label,
        b.primary_market,
        f.channel_group,
        ch.channel_label,
        ch.is_paid,
        ch.channel_type,

        -- Traffic metrics
        f.sessions,
        f.users,

        -- Paid metrics (0 for organic/direct/email)
        f.impressions,
        f.clicks,
        f.spend_usd,
        f.conversions,
        f.conversions_value,

        -- Efficiency metrics
        f.ctr,
        f.cpc,
        f.cpm,
        f.roas,
        f.cost_per_session,

        CURRENT_TIMESTAMP()     AS dbt_updated_at

    FROM fact f
    LEFT JOIN {{ ref('dim_brand') }} b   USING (brand_key)
    LEFT JOIN {{ ref('dim_channel') }} ch USING (channel_group)
)

SELECT * FROM final
