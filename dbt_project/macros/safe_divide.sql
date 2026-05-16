-- macros/safe_divide.sql
{% macro safe_divide(numerator, denominator) %}
/*
  safe_divide
  -----------
  Divides two expressions, returning NULL instead of raising a
  divide-by-zero error when the denominator is 0 or NULL.

  Uses BigQuery's native SAFE_DIVIDE with an added NULLIF guard
  for explicit zero handling.

  Usage:
    {{ safe_divide('spend_usd', 'clicks') }}      → cpc
    {{ safe_divide('clicks', 'impressions') }}     → ctr
    {{ safe_divide('conversions', 'sessions') }}   → conversion_rate

  Returns NULL (not 0) when denominator = 0 — this is intentional.
  Returning 0 for a CPC when there are no clicks would be misleading.
  NULL signals "not applicable" rather than "zero cost per click."
*/
    SAFE_DIVIDE(
        CAST({{ numerator }} AS FLOAT64),
        NULLIF(CAST({{ denominator }} AS FLOAT64), 0)
    )
{% endmacro %}
