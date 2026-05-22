-- ═══════════════════════════════════════════════════════════════
-- BRONZE: OGG_DW_CURVE_DATA_DUM2 — append-only CDC landing
-- Source: <source_oracle_db>.OGG_DW_CURVE_DATA_DUM2
-- Delivery: Oracle GoldenGate → Zerobus Ingest SDK → UC Delta
-- ═══════════════════════════════════════════════════════════════
-- Mirror of the OGG_DW_CURVE_DUM2 bronze pattern. One streaming table per
-- source OGG table keeps schema typing exact and avoids merging unrelated
-- streams. PK in the silver layer downstream is CURVE_ID + FORECAST_DATE +
-- VALUE_DATE; PK-change updates arrive as a D(old) + I(new) pair.

CREATE OR REFRESH STREAMING TABLE bronze_ogg_dw_curve_data_dum2
COMMENT "Append-only CDC landing for OGG_DW_CURVE_DATA_DUM2 via Zerobus"
TBLPROPERTIES (
  "quality"          = "bronze",
  "source"           = "oracle_goldengate",
  "ingestion"        = "zerobus_ingest",
  "ogg.source_table" = "<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2"
)
AS SELECT
  op_type,
  op_ts,
  current_ts,
  pos,
  before,
  after,
  current_timestamp() AS _pipeline_ingested_at
FROM STREAM(zerobus_demo.bronze.ogg_dw_curve_data_dum2);
