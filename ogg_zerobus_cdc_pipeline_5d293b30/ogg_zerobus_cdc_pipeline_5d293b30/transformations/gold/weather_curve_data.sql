-- ═══════════════════════════════════════════════════════════════
-- GOLD: Production-ready weather curve data
-- ═══════════════════════════════════════════════════════════════

CREATE OR REFRESH MATERIALIZED VIEW gold_weather_curve_data (
  CONSTRAINT complete_record EXPECT (curve_id IS NOT NULL AND value IS NOT NULL)
)
COMMENT "Production-ready weather curve data for downstream consumers"
TBLPROPERTIES ("quality" = "gold")
AS SELECT
  curve_id,
  asset_class,
  curve_date,
  tenor,
  value,
  currency,
  CASE
    WHEN curve_id LIKE '%TEMP%' THEN 'Temperature'
    WHEN curve_id LIKE '%WIND%' THEN 'Wind Speed'
    WHEN curve_id LIKE '%PRECIP%' THEN 'Precipitation'
    ELSE 'Other'
  END AS measurement_type,
  CASE
    WHEN curve_id LIKE '%LON%' THEN 'London'
    WHEN curve_id LIKE '%NYC%' THEN 'New York'
    WHEN curve_id LIKE '%UK%' THEN 'United Kingdom'
    ELSE 'Global'
  END AS location,
  last_updated_at,
  current_timestamp() AS _gold_processed_at,
  'ogg_zerobus_cdc' AS _source_pipeline
FROM silver_weather_curve_raw;
