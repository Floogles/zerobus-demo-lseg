-- ═══════════════════════════════════════════════════════════════
-- BRONZE: OGG_DW_CURVE_DUM2 — append-only CDC landing
-- Source: <source_oracle_db>.OGG_DW_CURVE_DUM2
-- Delivery: Oracle GoldenGate → Zerobus Ingest SDK → UC Delta
-- ═══════════════════════════════════════════════════════════════
-- The Zerobus-managed table (zerobus_demo.bronze.ogg_dw_curve_dum2) is the
-- physical landing zone. This streaming table is the pipeline-managed view
-- of it: appends an ingestion timestamp and gives downstream stages a
-- stable SDP-tracked entry point. No filtering, no dedup — append-only.

CREATE OR REFRESH STREAMING TABLE bronze_ogg_dw_curve_dum2
COMMENT "Append-only CDC landing for OGG_DW_CURVE_DUM2 via Zerobus"
TBLPROPERTIES (
  "quality"          = "bronze",
  "source"           = "oracle_goldengate",
  "ingestion"        = "zerobus_ingest",
  "ogg.source_table" = "<source_oracle_db>.OGG_DW_CURVE_DUM2"
)
AS SELECT
  op_type,
  op_ts,
  current_ts,
  pos,
  before,
  after,
  current_timestamp() AS _pipeline_ingested_at
FROM STREAM(zerobus_demo.bronze.ogg_dw_curve_dum2);
