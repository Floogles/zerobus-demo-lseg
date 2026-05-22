-- ═══════════════════════════════════════════════════════════════
-- BRONZE: OGG_DW_CURVE_DUM2 — Autoloader Avro CDC landing
-- Source dir: /Volumes/zerobus_demo/landing/ogg_avro/<source_oracle_db>.OGG_DW_CURVE_DUM2_AVRO/
-- Delivery:   Oracle GoldenGate Avro handler → ADLS (UC Volume in demo) → Autoloader → UC Delta
-- ═══════════════════════════════════════════════════════════════
-- Parallel to bronze_ogg_dw_curve_dum2 (Zerobus path). Same op_type / before /
-- after semantics — only the wire is different. Append-only: each Avro record
-- becomes one bronze row. File metadata is captured for end-to-end lag
-- analysis vs the Zerobus path.

CREATE OR REFRESH STREAMING TABLE bronze_ogg_dw_curve_dum2_files
COMMENT "Append-only Avro CDC landing for OGG_DW_CURVE_DUM2 via Autoloader"
TBLPROPERTIES (
  "quality"          = "bronze",
  "source"           = "oracle_goldengate",
  "ingestion"        = "autoloader_avro",
  "ogg.source_table" = "<source_oracle_db>.OGG_DW_CURVE_DUM2"
)
AS SELECT
  op_type,
  op_ts,
  current_ts,
  pos,
  before,
  after,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _file_arrived_at,
  current_timestamp()              AS _pipeline_ingested_at
FROM STREAM read_files(
  '/Volumes/zerobus_demo/landing/ogg_avro/<source_oracle_db>.OGG_DW_CURVE_DUM2_AVRO/',
  format               => 'avro',
  includeExistingFiles => 'true'
);
