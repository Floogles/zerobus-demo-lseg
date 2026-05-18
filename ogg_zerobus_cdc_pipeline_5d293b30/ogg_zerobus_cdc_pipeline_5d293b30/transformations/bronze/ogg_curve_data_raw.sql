-- ═══════════════════════════════════════════════════════════════
-- BRONZE: Raw CDC events from Oracle GoldenGate via Zerobus Ingest
-- ═══════════════════════════════════════════════════════════════
-- Zerobus Ingest writes directly to a UC Delta table via gRPC/HTTP.
-- This streaming table reads from that Zerobus-managed landing table.

CREATE OR REFRESH STREAMING TABLE bronze_ogg_curve_data_raw
COMMENT "Raw CDC events from Oracle GoldenGate delivered by Zerobus Ingest SDK"
TBLPROPERTIES (
  "quality" = "bronze",
  "source" = "oracle_goldengate",
  "ingestion" = "zerobus_ingest"
)
AS SELECT
  *,
  current_timestamp() AS _pipeline_ingested_at
FROM STREAM(zerobus_demo.bronze.ogg_curve_data_raw);
