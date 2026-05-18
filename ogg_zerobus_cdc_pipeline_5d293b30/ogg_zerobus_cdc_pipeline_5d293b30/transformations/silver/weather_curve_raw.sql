-- ═══════════════════════════════════════════════════════════════
-- SILVER: Weather curves filtered from OGG CDC stream
-- ═══════════════════════════════════════════════════════════════

CREATE OR REFRESH STREAMING TABLE silver_weather_curve_raw (
  CONSTRAINT valid_curve_id EXPECT (curve_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_value EXPECT (value IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT "Validated weather curve data from OGG CDC via Zerobus"
TBLPROPERTIES ("quality" = "silver")
AS SELECT
  after['curve_id'] AS curve_id,
  after['asset_class'] AS asset_class,
  CAST(after['curve_date'] AS DATE) AS curve_date,
  after['tenor'] AS tenor,
  CAST(after['value'] AS DOUBLE) AS value,
  after['currency'] AS currency,
  after['source_system'] AS source_system,
  op_ts AS last_updated_at,
  current_timestamp() AS _processed_at
FROM STREAM(bronze_ogg_curve_data_raw)
WHERE after['asset_class'] = 'Weather'
  AND op_type IN ('I', 'U');
