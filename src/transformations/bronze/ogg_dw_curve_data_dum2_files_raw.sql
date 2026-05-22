-- ═══════════════════════════════════════════════════════════════
-- BRONZE: OGG_DW_CURVE_DATA_DUM2 — Autoloader Avro CDC landing
-- Source dir: /Volumes/zerobus_demo/landing/ogg_avro/<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2_AVRO/
-- ═══════════════════════════════════════════════════════════════
-- Mirror of the dum2 Autoloader bronze. Same Avro schema, same append-only
-- behaviour, same file metadata capture. Together with the Zerobus tables
-- this gives us a like-for-like comparison: identical mock events go through
-- both pipes and we can diff bronze contents and observed end-to-end lag.

CREATE OR REFRESH STREAMING TABLE bronze_ogg_dw_curve_data_dum2_files
COMMENT "Append-only Avro CDC landing for OGG_DW_CURVE_DATA_DUM2 via Autoloader"
TBLPROPERTIES (
  "quality"          = "bronze",
  "source"           = "oracle_goldengate",
  "ingestion"        = "autoloader_avro",
  "ogg.source_table" = "<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2"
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
  '/Volumes/zerobus_demo/landing/ogg_avro/<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2_AVRO/',
  format               => 'avro',
  includeExistingFiles => 'true'
);
