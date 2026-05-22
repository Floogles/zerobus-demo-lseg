# OGG → Bronze (Append-Only): Setup Guide

**Pipeline:** [OGG Zerobus CDC Pipeline](https://e2-demo-field-eng.cloud.databricks.com/pipelines/0d96299b-a255-4b60-aea4-40e8f4f1eb62) (workspace `e2-demo-field-eng`)
**Goal:** stream Oracle GoldenGate CDC events into Unity Catalog Delta with **one append-only bronze landing table per source table**. Two implementations are built side-by-side so they can be compared honestly:

- **Option A — Zerobus** (gRPC direct-to-Delta)
- **Option B — Autoloader on Avro files** (OGG writes Avro to ADLS, Databricks reads)

Both flow into the same SDP pipeline; bronze tables are named with a suffix so they coexist.

---

## 1. Why split ingestion from transformation

A MERGE-based pipeline does ingestion + CDC apply in one step, which contributes to latency and couples the two concerns. Both options below split them the same way:

1. **Ingestion (this guide):** OGG → bronze. Append-only. Every I/U/D event lands as a row. No upsert, no dedup, no filtering. The table grows monotonically. Replay-friendly.
2. **Transformation (separate, downstream):** SDP / DLT pipeline reads the bronze stream and applies the CDC (`APPLY CHANGES INTO` keyed on `CURVE_ID + FORECAST_DATE + VALUE_DATE`) to produce silver.

The only thing that changes between Option A and Option B is **how rows arrive in bronze**. The schema, the op_type semantics, and everything downstream are identical.

---

## 2. Side-by-side comparison

| Dimension | A — Zerobus (gRPC) | B — Autoloader Avro |
|---|---|---|
| **OGG-side effort** | Write a Java handler using the Zerobus SDK | Configure OGG's existing Avro handler (no code) |
| **Wire** | gRPC, persistent connection | Avro files on ADLS |
| **End-to-end latency (typical)** | sub-second | seconds (bounded by OGG file-roll interval + Autoloader poll) |
| **Latency floor** | ~hundreds of ms | ~5 s with file-notification mode, ~30 s with directory listing |
| **Workspace prerequisites** | Zerobus enabled; SP + OAuth secret; UC grants | UC external location for ADLS path (only) |
| **Failure mode** | Stream disconnect — handler retries, re-acks | File partially written — Autoloader skips until next poll |
| **Replay** | OGG re-reads trail, re-sends from position | Re-process files from a date / use `cloudFiles.includeExistingFiles` |
| **Backpressure** | Native (ack-based) | Implicit (files just accumulate in ADLS) |
| **What you operate** | A new Java daemon next to OGG | Nothing new on OGG; one Databricks pipeline |
| **Cost shape** | Per-record (gRPC); no intermediate storage | Per-file write to ADLS + bronze compute |
| **Schema evolution** | Manual (TableProperties + UC ALTER) | Native via Avro schema in file |
| **Best for** | Sub-second SLA, willingness to operate the handler | Lower-ops fallback, "good enough" latency at lower complexity |

**Recommendation:** treat **A as the strategic target** when sub-second latency is required, and **B as the lower-ops fallback / on-ramp**. They share so much of the design that the work isn't wasted either way.

---

## 3. Architecture (both paths)

```
┌──────────────────────┐   ┌────────────────────────────┐   ┌──────────────────────────────────────────────┐
│ Oracle (source DB)   │   │ OGG handler                │   │ Databricks (UC, append-only bronze)          │
│                      │   │                            │   │                                              │
│ OGG_DW_CURVE_DUM2 ───┼──▶│ A: Zerobus SDK    (gRPC) ──┼──▶│ bronze_ogg_dw_curve_dum2          (Option A) │
│ OGG_DW_CURVE_DATA  ──┼─┐ │                            │ ┌▶│ bronze_ogg_dw_curve_data_dum2     (Option A) │
│ _DUM2                │ │ │ B: Avro handler  (files) ──┼─┘ │                                              │
│                      │ └─┼─▶ ADLS/UCVol .../*.avro ──▶│   │ bronze_ogg_dw_curve_dum2_files    (Option B) │
└──────────────────────┘   └────────────────────────────┘   │ bronze_ogg_dw_curve_data_dum2_files          │
                                                            └──────────────────────────────────────────────┘
                                                                              │
                                                                              ▼
                                                                ┌─────────────────────────┐
                                                                │ SDP/DLT silver pipeline │
                                                                │ APPLY CHANGES INTO ...  │
                                                                └─────────────────────────┘
```

One Zerobus stream per source table; one Avro directory per source table. Same principle on both sides — typed columns at the destination, no de-multiplexing in Databricks.

---

## 4. Bronze schema (identical for both paths)

Both options write the same shape to their bronze tables:

```sql
CREATE TABLE zerobus_demo.bronze.<table_name> (
  op_type    STRING    COMMENT 'I = Insert, U = Update, D = Delete',
  op_ts      TIMESTAMP COMMENT 'Oracle redo log timestamp (primary ordering key)',
  current_ts TIMESTAMP COMMENT 'Zerobus / handler delivery timestamp',
  pos        STRING    COMMENT 'OGG log position / SCN (secondary ordering key)',
  before     STRUCT<
    CHANGED_DATE:        STRING,
    CURVE_ID:            BIGINT,
    FORECAST_DATE:       STRING,
    LOCAL_FORECAST_DATE: STRING,
    LOCAL_VALUE_DATE:    STRING,
    VALUE:               BIGINT,
    VALUE_DATE:          STRING
  >,
  after      STRUCT< ...same as before... >
);
```

Option B's SDP table additionally adds `_source_file`, `_file_arrived_at` (file modification time) and `_pipeline_ingested_at` for latency analysis — those are pure metadata and don't affect downstream silver logic.

### op_type rules

| `op_type` | `before` | `after` | Notes |
|---|---|---|---|
| `I` (Insert) | `NULL` | populated | Straight insert. |
| `D` (Delete) | populated | `NULL` | Straight delete. |
| `U` (Update, PK unchanged) | populated | populated | Same PK in both, one or more non-key columns differ. |
| `U` (Update, PK changed) | — | — | **Modelled as `D`(old PK) + `I`(new PK).** Two events. |

### Fields dropped from the original OGG JSON shape

- `table` — implicit from the bronze table / directory it lands in. Per-stream-per-source-table makes it redundant; eliminates needless bytes on the wire.

---

## 5. Files in this pipeline

```
ogg_zerobus_cdc_pipeline_5d293b30/
├── explorations/
│   ├── zerobus_ogg_producer        ← Option A producer (Python, Zerobus SDK)
│   └── autoloader_ogg_producer     ← Option B producer (Python, fastavro)
├── transformations/
│   ├── bronze/
│   │   ├── ogg_dw_curve_dum2_raw.sql              ← Option A bronze (Zerobus)
│   │   ├── ogg_dw_curve_data_dum2_raw.sql         ← Option A bronze (Zerobus)
│   │   ├── ogg_dw_curve_dum2_files_raw.sql        ← Option B bronze (Autoloader)
│   │   └── ogg_dw_curve_data_dum2_files_raw.sql   ← Option B bronze (Autoloader)
│   ├── silver/                                    (to be added — APPLY CHANGES INTO)
│   └── gold/                                      (TBD)
└── Zerobus demo/
    └── 05_Zerobus_OGG_Producer                    (stub notebook)
```

The two producer notebooks emit **identical mock events** so bronze contents can be diffed row-for-row between Option A and Option B.

---

## 6. Option A — Zerobus setup

### 6.1 One-time prerequisites

**Workspace enablement.** Zerobus must be enabled on the workspace. On `e2-demo-field-eng` it already is — confirmed by the working `SERVER_ENDPOINT` autodiscovery.

**Service Principal + OAuth secret.** Zerobus authenticates as an SP, not a user.

1. Account console → Service Principals → Add. Name it something descriptive (e.g. `sp-zerobus-ogg-prod`).
2. Generate an OAuth client secret. **Copy `client_id` and `client_secret` immediately** — the secret is shown once.
3. Add the SP to the workspace (no admin role needed).

**Store the secret.**
```bash
databricks secrets create-scope --scope zerobus_ogg_demo

databricks secrets put-secret \
  --scope zerobus_ogg_demo \
  --key zerobus_ogg_demo \
  --string-value '{"ZEROBUS_CLIENT_ID":"<client-id>","ZEROBUS_OAUTH_SECRET":"<client-secret>"}'
```

**UC grants** (run as catalog owner / metastore admin):
```sql
GRANT USE CATALOG ON CATALOG zerobus_demo                       TO `<sp-application-id>`;
GRANT USE SCHEMA  ON SCHEMA  zerobus_demo.bronze                TO `<sp-application-id>`;
GRANT SELECT, MODIFY ON TABLE zerobus_demo.bronze.ogg_dw_curve_dum2      TO `<sp-application-id>`;
GRANT SELECT, MODIFY ON TABLE zerobus_demo.bronze.ogg_dw_curve_data_dum2 TO `<sp-application-id>`;
```

### 6.2 Producer walkthrough — `explorations/zerobus_ogg_producer`

1. **Configuration** — autodiscovers Zerobus endpoint and workspace URL.
2. **Credentials** — reads `CLIENT_ID` / `CLIENT_SECRET` from the secret scope.
3. **Create bronze tables** — idempotent `CREATE TABLE IF NOT EXISTS` for each source.
4. **Open streams** — one `sdk.create_stream(...)` per table, each with its own `OGGAckCallback`.
5. **Mock events** — covers all four op_type scenarios (I, U-no-PK-change, D + I PK-change pair, D).
6. **Send + wait for acks** — `ingest_record_offset()` per record, `wait_for_offset()` per stream, then `close()`.
7. **Verify** — polls bronze for visibility, displays rows.

The end of the notebook has a commented Java sketch showing how the production GoldenGate handler would call the same SDK.

### 6.3 Production migration (Option A)

Replace the mock-events cell with the OGG Java handler:

```java
Map<String, ZerobusStream> streams = new HashMap<>();
for (String tbl : List.of("ogg_dw_curve_dum2", "ogg_dw_curve_data_dum2")) {
  streams.put(tbl, sdk.createStream(
    clientId, clientSecret,
    new TableProperties(tbl),
    StreamConfigurationOptions.builder()
      .recordType(RecordType.JSON)
      .ackCallback(new OGGAckCallback(tbl))
      .build()));
}

public void onOperation(OGGOperation op) {
  String shortName = mapTableName(op.getSourceTable());
  Map<String,Object> record = Map.of(
    "op_type",    op.getOpType(),
    "op_ts",      op.getOpTimestamp(),
    "current_ts", Instant.now().toString(),
    "pos",        op.getLogPosition(),
    "before",     op.hasBefore() ? op.getBeforeImage() : null,
    "after",      op.hasAfter()  ? op.getAfterImage()  : null
  );
  long offset = streams.get(shortName).ingestRecordOffset(record);
  streams.get(shortName).waitForOffset(offset);   // before checkpointing OGG trail
}
```

---

## 7. Option B — Autoloader on Avro setup

### 7.1 One-time prerequisites

**UC storage credential + external location** for the ADLS path that OGG writes to. One-time, by a metastore admin:

```sql
CREATE STORAGE CREDENTIAL cred_ogg_source
  WITH AZURE_MANAGED_IDENTITY (
    ACCESS_CONNECTOR_ID = '<azure-resource-id-of-the-databricks-access-connector>'
  );

CREATE EXTERNAL LOCATION ext_ogg_source
  URL 'abfss://<container>@<storage-account>.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_ogg_source);

GRANT READ FILES ON EXTERNAL LOCATION ext_ogg_source TO `<pipeline-runner>`;
```

For the demo on `e2-demo-field-eng` a UC **volume** is used instead — same path style, same governance, no Azure work:

```sql
CREATE SCHEMA IF NOT EXISTS zerobus_demo.landing;
CREATE VOLUME IF NOT EXISTS zerobus_demo.landing.ogg_avro;
```

That's the **only** workspace prerequisite for Option B. No SP, no OAuth, no Zerobus enablement.

### 7.2 Reconfigure OGG to emit Avro

Source-side change — switch the OGG handler from JSON to Avro. Pseudo-config:

```properties
# ogg/dirprm/avro_handler.props
gg.handler.avro.type=filewriter
gg.handler.avro.format=avro_row
gg.handler.avro.format.metaColumnsTemplate=${optype},${timestamp},${currenttimestamp},${position}
gg.handler.avro.fileRollInterval=5s
gg.handler.avro.maxFileSize=10mb
gg.handler.avro.pathMappingTemplate=abfss://<container>@<storage-account>.dfs.core.windows.net/avrocdc/${tableName}/
gg.handler.avro.fileNameMappingTemplate=${tableName}_${currentTimestamp}_${seq}.avro
gg.handler.avro.format.compressionCodec=snappy
```

Key points:
- **Per-table directory** (`pathMappingTemplate` includes `${tableName}`) — same as the existing JSON layout.
- **5s file-roll** — sets the latency floor; tune to taste.
- **snappy** — best size/perf trade-off.
- **No Java handler code.** Pure properties.

The bronze SDP tables don't care about anything except that the per-record fields match the STRUCT shape. The metadata column template above is the bit to confirm on the source side.

### 7.3 Producer walkthrough — `explorations/autoloader_ogg_producer`

The notebook is a stand-in for "OGG writes Avro to ADLS" — it does the same thing in Python so the end-to-end behaviour can be demoed without touching real OGG.

1. **UC volume setup** — creates `zerobus_demo.landing.ogg_avro` and per-table subdirectories.
2. **Avro schema** — declares the OGG event record with nullable `before`/`after` unions; matches the Zerobus producer record-for-record.
3. **Mock events** — same content as the Zerobus producer for direct comparison.
4. **Write** — `fastavro.writer(..., codec="snappy")` to one file per batch per table. Reports serialise vs write timing.
5. **Round-trip verify** — reads the file back via `fastavro.reader` to confirm decodability.
6. **Poll bronze** — measures end-to-end lag from file write → bronze visibility.

### 7.4 Bronze SDP tables

`transformations/bronze/ogg_dw_curve_dum2_files_raw.sql` (and its `data_dum2` sibling) is the entire ingestion side on Databricks — just two streaming tables:

```sql
CREATE OR REFRESH STREAMING TABLE bronze_ogg_dw_curve_dum2_files
AS SELECT
  op_type, op_ts, current_ts, pos, before, after,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _file_arrived_at,
  current_timestamp()              AS _pipeline_ingested_at
FROM STREAM read_files(
  '/Volumes/zerobus_demo/landing/ogg_avro/<source_oracle_db>.OGG_DW_CURVE_DUM2_AVRO/',
  format               => 'avro',
  includeExistingFiles => 'true'
);
```

In production swap the `/Volumes/...` path for `abfss://...` and that's it.

### 7.5 Latency tuning (Option B)

| Lever | Default | Production option |
|---|---|---|
| File-roll interval (OGG side) | 5–30 s typical | Lower for tighter SLA; trade-off is more, smaller files. |
| Autoloader discovery mode | Directory listing (poll every few s) | `cloudFiles.useNotifications = true` + Event Grid → sub-second discovery |
| Pipeline trigger | Continuous (this pipeline) | Already optimal |
| File size | Up to `maxFileSize` | Aim for 4–16 MB per file for read perf |

`cloudFiles.useNotifications` is the single biggest lever. Worth a follow-up if Option B turns into the chosen path.

---

## 8. Side-by-side run plan (proving the comparison)

With both producers and both bronze branches deployed, the demoable comparison is:

1. **Reset:** truncate all four bronze tables (or pick a `SELECT COUNT(*)` baseline).
2. **Fire Option A:** run `zerobus_ogg_producer`. Note the per-record latency reported by the notebook + the bronze-visibility poll time.
3. **Fire Option B:** run `autoloader_ogg_producer`. Note its serialise/write time + the bronze-visibility poll time (which includes file-roll + Autoloader pickup).
4. **Diff bronze:**
   ```sql
   SELECT op_type, pos, before, after FROM bronze_ogg_dw_curve_dum2
   EXCEPT
   SELECT op_type, pos, before, after FROM bronze_ogg_dw_curve_dum2_files;
   ```
   Should be empty — content is identical, only the wire differs.
5. **Report:**
   - Option A end-to-end p50 / p95 latency
   - Option B end-to-end p50 / p95 latency (note that this is dominated by file-roll, not parse speed)
   - Operational cost: one Java daemon (A) vs zero new processes (B)

---

## 9. Open questions to nail down

1. **Are CURVE_DUM2 and CURVE_DATA_DUM2 really identical in schema?** Assumed yes based on the schema dump on file. If CURVE_DUM2 has fewer columns, the STRUCT in §4 needs adjustment.
2. **Is `pos` monotonic per source table across OGG extract restarts?** Silver `APPLY CHANGES INTO` will use `(op_ts, pos)` as the SEQUENCE BY. If `pos` resets across extracts a different tiebreaker is needed.
3. **Backfill plan.** First go-live — initial-load via an OGG extract, or re-process existing JSON via Option B's Avro path?
4. **Failover.** Where does the OGG extract checkpoint resume from? The handler (Zerobus SDK or Avro handler) must not ack the trail position until durability is confirmed.
5. **Option B only:** is changing the OGG handler from JSON to Avro acceptable on the source side? If not, Option B can run against JSON files instead — same design, ~30% throughput/storage cost penalty.

---

## 10. Quick reference

| Thing | Value |
|---|---|
| Workspace | `e2-demo-field-eng` (ID `1444828305810485`) |
| Catalog | `zerobus_demo` |
| Bronze schema | `zerobus_demo.bronze` |
| Landing schema (Option B) | `zerobus_demo.landing` (volume `ogg_avro`) |
| Bronze tables (Option A — Zerobus) | `bronze_ogg_dw_curve_dum2`, `bronze_ogg_dw_curve_data_dum2` |
| Bronze tables (Option B — Autoloader) | `bronze_ogg_dw_curve_dum2_files`, `bronze_ogg_dw_curve_data_dum2_files` |
| Pipeline | `OGG Zerobus CDC Pipeline` (ID `0d96299b-a255-4b60-aea4-40e8f4f1eb62`) |
| Zerobus secret scope | `zerobus_ogg_demo` (key `zerobus_ogg_demo`) |
| Zerobus SDK | `databricks-zerobus-ingest-sdk` |
| Avro library (demo producer) | `fastavro` |
| Zerobus server endpoint | `<workspace-id>.zerobus.<region>.<cloud-domain>` |
