-- ═══════════════════════════════════════════════════════════════
-- GOLD: Production-ready agriculture curve data
-- ═══════════════════════════════════════════════════════════════

CREATE OR REFRESH MATERIALIZED VIEW gold_agri_curve_data (
  CONSTRAINT complete_record EXPECT (curve_id IS NOT NULL AND value IS NOT NULL AND curve_date IS NOT NULL)
)
COMMENT "Production-ready agriculture curve data for downstream consumers"
TBLPROPERTIES ("quality" = "gold")
AS SELECT
  curve_id,
  asset_class,
  curve_date,
  tenor,
  value,
  currency,
  CASE 
    WHEN currency = 'USD' THEN 'North America'
    WHEN currency = 'EUR' THEN 'Europe'
    WHEN currency = 'GBP' THEN 'United Kingdom'
    ELSE 'Other'
  END AS region,
  CASE
    WHEN curve_id LIKE '%WHEAT%' THEN 'Wheat'
    WHEN curve_id LIKE '%CORN%' THEN 'Corn'
    WHEN curve_id LIKE '%SOY%' THEN 'Soybean'
    ELSE 'Other'
  END AS commodity_type,
  last_updated_at,
  current_timestamp() AS _gold_processed_at,
  'ogg_zerobus_cdc' AS _source_pipeline
FROM silver_agriculture_curve_raw;
