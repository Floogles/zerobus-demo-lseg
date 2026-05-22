# Databricks notebook source
# MAGIC %md
# MAGIC # Oracle GoldenGate CDC → Zerobus Ingest → Delta Lake (Bronze)
# MAGIC
# MAGIC This notebook uses the **Zerobus Ingest SDK** (`databricks-zerobus-ingest-sdk`)
# MAGIC to stream OGG-format CDC events directly into Unity Catalog Delta tables.
# MAGIC
# MAGIC **Architecture:**
# MAGIC ```
# MAGIC Oracle DB (GoldenGate)  →  Zerobus Ingest SDK (gRPC)  →  UC Delta Tables (Bronze, append-only)
# MAGIC ```
# MAGIC
# MAGIC **One stream per source table** — mirrors GoldenGate's per-table trail/directory layout.
# MAGIC Bronze tables are an **append-only landing zone**: every I/U/D event is captured
# MAGIC exactly as OGG emits it. Silver applies the changes downstream (separate pipeline).
# MAGIC
# MAGIC **Source tables modelled in this example:**
# MAGIC - `<source_oracle_db>.OGG_DW_CURVE_DUM2`
# MAGIC - `<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2`
# MAGIC
# MAGIC Both share the same wire schema (CHANGED_DATE, CURVE_ID, FORECAST_DATE,
# MAGIC LOCAL_FORECAST_DATE, LOCAL_VALUE_DATE, VALUE, VALUE_DATE). Logical PK is
# MAGIC `CURVE_ID + FORECAST_DATE + VALUE_DATE`.

# COMMAND ----------

# MAGIC %pip install --quiet databricks-zerobus-ingest-sdk

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Configuration
# MAGIC
# MAGIC Auto-detect workspace region and Zerobus endpoint.

# COMMAND ----------

import os
from databricks.sdk import WorkspaceClient

DATABRICKS_REGION_OVERRIDE = ""

_CLOUD_DOMAIN = {
    "AWS": "cloud.databricks.com",
    "AZURE": "azuredatabricks.net",
    "GCP": "gcp.databricks.com",
}

# Clear metadata-service auth if present
if (os.environ.get("DATABRICKS_AUTH_TYPE") or "").strip().lower() == "metadata-service":
    os.environ.pop("DATABRICKS_AUTH_TYPE", None)
    os.environ.pop("DATABRICKS_METADATA_SERVICE_URL", None)

_w = WorkspaceClient()
_meta = _w.metastores.summary()
_region = DATABRICKS_REGION_OVERRIDE or _meta.region
_cloud = str(_meta.cloud or "AWS").upper()
_domain = _CLOUD_DOMAIN.get(_cloud, "cloud.databricks.com")
_workspace_id = _w.get_workspace_id()

DATABRICKS_WORKSPACE_URL = f"https://{spark.conf.get('spark.databricks.workspaceUrl')}"
SERVER_ENDPOINT = f"{_workspace_id}.zerobus.{_region}.{_domain}"

print(f"Workspace URL:    {DATABRICKS_WORKSPACE_URL}")
print(f"Zerobus Endpoint: {SERVER_ENDPOINT}")
print(f"Region:           {_region}")
print(f"Cloud:            {_cloud}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Service Principal OAuth Credentials
# MAGIC
# MAGIC Zerobus authenticates as a Service Principal. Store the OAuth secret in a
# MAGIC Databricks secret scope; the SP needs `USE CATALOG`, `USE SCHEMA`,
# MAGIC `SELECT`, `MODIFY` on each bronze table.

# COMMAND ----------

import json

SP_SECRET_SCOPE = "zerobus_ogg_demo"
SP_SECRET_KEY = "zerobus_ogg_demo"
OAUTH_JSON_FIELD = "ZEROBUS_OAUTH_SECRET"

try:
    _secret_json = json.loads(dbutils.secrets.get(scope=SP_SECRET_SCOPE, key=SP_SECRET_KEY))
    CLIENT_ID = _secret_json.get("ZEROBUS_CLIENT_ID", "")
    CLIENT_SECRET = _secret_json.get(OAUTH_JSON_FIELD, "")
    print(f"✓ Loaded credentials from secret scope: {SP_SECRET_SCOPE}")
except Exception as e:
    print(f"⚠ Secret scope not found ({e}). Set CLIENT_ID/CLIENT_SECRET manually.")
    CLIENT_ID = ""
    CLIENT_SECRET = ""

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Create Bronze Landing Tables (one per source OGG table)
# MAGIC
# MAGIC Zerobus writes to UC **managed** Delta tables. We create one bronze table
# MAGIC per Oracle source table, with the **typed** Oracle column schema embedded
# MAGIC inside `before` / `after` structs.
# MAGIC
# MAGIC **op_type semantics:**
# MAGIC - `I` (insert): only `after` populated, `before` is NULL
# MAGIC - `D` (delete): only `before` populated, `after` is NULL
# MAGIC - `U` (update): both `before` and `after` populated
# MAGIC   - PK unchanged → single U event with old/new values
# MAGIC   - PK changed   → modelled as D(old) + I(new) (OGG emits two events)

# COMMAND ----------

CATALOG = "zerobus_demo"
SCHEMA = "bronze"

# Map: short bronze table name → source Oracle table (full name kept as a property).
# Replace `<source_oracle_db>` with your Oracle PDB / container DB qualifier.
SOURCE_TABLES = {
    "ogg_dw_curve_dum2":      "<source_oracle_db>.OGG_DW_CURVE_DUM2",
    "ogg_dw_curve_data_dum2": "<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2",
}

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# Shared OGG curve schema.
# CURVE_ID is Oracle LONG; date-like columns are STRING (OGG emits them as text).
_CURVE_STRUCT = """STRUCT<
  CHANGED_DATE:        STRING,
  CURVE_ID:            BIGINT,
  FORECAST_DATE:       STRING,
  LOCAL_FORECAST_DATE: STRING,
  LOCAL_VALUE_DATE:    STRING,
  VALUE:               BIGINT,
  VALUE_DATE:          STRING
>"""

for short_name, source_fqn in SOURCE_TABLES.items():
    fq_table = f"{CATALOG}.{SCHEMA}.{short_name}"
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {fq_table} (
      op_type    STRING    COMMENT 'CDC operation: I=Insert, U=Update, D=Delete',
      op_ts      TIMESTAMP COMMENT 'Oracle redo log timestamp (source-of-truth ordering)',
      current_ts TIMESTAMP COMMENT 'Zerobus delivery timestamp',
      pos        STRING    COMMENT 'OGG log position / SCN — secondary ordering key',
      `before`   {_CURVE_STRUCT} COMMENT 'Pre-image (populated for U and D)',
      `after`    {_CURVE_STRUCT} COMMENT 'Post-image (populated for I and U)'
    )
    COMMENT 'Append-only OGG CDC landing for {source_fqn} via Zerobus'
    TBLPROPERTIES (
      'delta.enableChangeDataFeed' = 'true',
      'ogg.source_table'           = '{source_fqn}'
    )
    """)
    print(f"✓ Bronze table ready: {fq_table}  ← {source_fqn}")

print()
print("── Required SP grants (run as workspace/UC admin once): ──")
print(f"  GRANT USE CATALOG ON CATALOG {CATALOG} TO `<service_principal_id>`;")
print(f"  GRANT USE SCHEMA  ON SCHEMA  {CATALOG}.{SCHEMA} TO `<service_principal_id>`;")
for short_name in SOURCE_TABLES:
    print(f"  GRANT SELECT, MODIFY ON TABLE {CATALOG}.{SCHEMA}.{short_name} TO `<service_principal_id>`;")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Open one Zerobus stream per bronze table
# MAGIC
# MAGIC Each stream is independent — different ack callback, different backpressure.
# MAGIC The real GoldenGate handler would open the same set of streams on startup
# MAGIC and route each trail record to the appropriate one based on the source
# MAGIC table name.

# COMMAND ----------

import json
import time
import logging
from datetime import datetime

try:
    from zerobus.sdk.aio import ZerobusSdkAsync
except ImportError:
    from zerobus.sdk.aio import ZerobusSdk as ZerobusSdkAsync

from zerobus.sdk.shared import (
    AckCallback,
    RecordType,
    StreamConfigurationOptions,
    TableProperties,
)

logging.basicConfig(level=logging.INFO)


class OGGAckCallback(AckCallback):
    """Track Zerobus acknowledgments per stream."""

    def __init__(self, label: str):
        self.label = label
        self.ack_count = 0
        self.error_count = 0
        self.last_ack_offset = -1

    def on_ack(self, offset: int) -> None:
        self.ack_count += 1
        self.last_ack_offset = offset

    def on_error(self, offset: int, error_message: str) -> None:
        self.error_count += 1
        print(f"[Zerobus ERROR][{self.label}] offset {offset}: {error_message}")


sdk = ZerobusSdkAsync(SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL)

streams = {}
callbacks = {}

for short_name in SOURCE_TABLES:
    callbacks[short_name] = OGGAckCallback(short_name)
    streams[short_name] = await sdk.create_stream(
        CLIENT_ID,
        CLIENT_SECRET,
        TableProperties(short_name),
        StreamConfigurationOptions(
            record_type=RecordType.JSON,
            ack_callback=callbacks[short_name],
        ),
    )
    print(f"✓ Stream opened: {short_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Mock CDC events (one batch per source table)
# MAGIC
# MAGIC Each list models the four op_type scenarios:
# MAGIC  1. **I** — straight insert (only `after`)
# MAGIC  2. **U, PK unchanged** — `before` and `after` share the PK, one column differs
# MAGIC  3. **U, PK changed** — emitted as `D` (old PK) + `I` (new PK)
# MAGIC  4. **D** — straight delete (only `before`)
# MAGIC
# MAGIC In production the GoldenGate Java handler builds these dicts directly from
# MAGIC the OGG trail record and calls `stream.ingest_record_offset(record)` — see
# MAGIC the commented stub at the bottom of this notebook.

# COMMAND ----------

def _row(curve_id, forecast_date, value_date, value, *, changed_date="2026-05-21T00:00:00",
         local_forecast_date=None, local_value_date=None):
    return {
        "CHANGED_DATE":        changed_date,
        "CURVE_ID":            curve_id,
        "FORECAST_DATE":       forecast_date,
        "LOCAL_FORECAST_DATE": local_forecast_date or forecast_date,
        "LOCAL_VALUE_DATE":    local_value_date or value_date,
        "VALUE":               value,
        "VALUE_DATE":          value_date,
    }


# Events for OGG_DW_CURVE_DUM2 (header / lighter curve metadata table in this mock)
curve_dum2_events = [
    # 1. Insert
    {"op_type": "I", "op_ts": "2026-05-21T09:00:00.123Z",
     "current_ts": "2026-05-21T09:00:00.450Z", "pos": "00000000000000001001",
     "before": None,
     "after": _row(1001, "2026-06-01", "2026-06-01", 1500)},

    # 2. Update — PK unchanged, VALUE changes
    {"op_type": "U", "op_ts": "2026-05-21T09:00:02.456Z",
     "current_ts": "2026-05-21T09:00:02.780Z", "pos": "00000000000000001002",
     "before": _row(1001, "2026-06-01", "2026-06-01", 1500),
     "after":  _row(1001, "2026-06-01", "2026-06-01", 1525)},

    # 3a. Update with PK change — DELETE of old PK ...
    {"op_type": "D", "op_ts": "2026-05-21T09:00:04.111Z",
     "current_ts": "2026-05-21T09:00:04.330Z", "pos": "00000000000000001003",
     "before": _row(1001, "2026-06-01", "2026-06-01", 1525),
     "after":  None},

    # 3b. ... INSERT of new PK
    {"op_type": "I", "op_ts": "2026-05-21T09:00:04.112Z",
     "current_ts": "2026-05-21T09:00:04.331Z", "pos": "00000000000000001004",
     "before": None,
     "after":  _row(1001, "2026-07-01", "2026-07-01", 1525)},

    # 4. Delete
    {"op_type": "D", "op_ts": "2026-05-21T09:00:06.222Z",
     "current_ts": "2026-05-21T09:00:06.440Z", "pos": "00000000000000001005",
     "before": _row(1001, "2026-07-01", "2026-07-01", 1525),
     "after":  None},
]

# Events for OGG_DW_CURVE_DATA_DUM2 (richer per-curve fact rows)
curve_data_dum2_events = [
    {"op_type": "I", "op_ts": "2026-05-21T09:00:00.501Z",
     "current_ts": "2026-05-21T09:00:00.820Z", "pos": "00000000000000002001",
     "before": None,
     "after": _row(2001, "2026-06-01", "2026-06-01", 7820)},

    {"op_type": "I", "op_ts": "2026-05-21T09:00:00.602Z",
     "current_ts": "2026-05-21T09:00:00.910Z", "pos": "00000000000000002002",
     "before": None,
     "after": _row(2001, "2026-06-01", "2026-06-02", 7831)},

    {"op_type": "U", "op_ts": "2026-05-21T09:00:03.700Z",
     "current_ts": "2026-05-21T09:00:03.999Z", "pos": "00000000000000002003",
     "before": _row(2001, "2026-06-01", "2026-06-02", 7831),
     "after":  _row(2001, "2026-06-01", "2026-06-02", 7845)},

    {"op_type": "D", "op_ts": "2026-05-21T09:00:05.800Z",
     "current_ts": "2026-05-21T09:00:06.020Z", "pos": "00000000000000002004",
     "before": _row(2001, "2026-06-01", "2026-06-01", 7820),
     "after":  None},
]

EVENTS = {
    "ogg_dw_curve_dum2":      curve_dum2_events,
    "ogg_dw_curve_data_dum2": curve_data_dum2_events,
}

for tbl, evs in EVENTS.items():
    print(f"{tbl}: {len(evs)} events")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Ingest each batch through its stream

# COMMAND ----------

t0 = time.perf_counter()
last_offsets = {}

for short_name, events in EVENTS.items():
    stream = streams[short_name]
    offsets = []
    for ev in events:
        # JSON RecordType: nested dicts map directly into the STRUCT columns.
        # Pass before/after as-is (or None) — the SDK serialises them.
        record = {
            "op_type":    ev["op_type"],
            "op_ts":      ev["op_ts"],
            "current_ts": ev["current_ts"],
            "pos":        ev["pos"],
            "before":     ev["before"],
            "after":      ev["after"],
        }
        offsets.append(await stream.ingest_record_offset(record))
    last_offsets[short_name] = offsets[-1]
    print(f"  {short_name}: {len(events)} records sent, last offset={offsets[-1]}")

t_send = time.perf_counter() - t0

# Wait for the last ack on every stream, then close
t_ack0 = time.perf_counter()
for short_name, last_offset in last_offsets.items():
    await streams[short_name].wait_for_offset(last_offset)
t_ack = time.perf_counter() - t_ack0

for short_name, stream in streams.items():
    await stream.close()

total_records = sum(len(v) for v in EVENTS.values())
total_ms = (t_send + t_ack) * 1000

print(f"\n╔══════════════════════════════════════════════════════╗")
print(f"║   Zerobus Ingest Complete                            ║")
print(f"╠══════════════════════════════════════════════════════╣")
print(f"║  Streams:        {len(streams):<3}                                  ║")
print(f"║  Records sent:   {total_records:<3}                                  ║")
print(f"║  Send time:      {t_send * 1000:>7.1f} ms                       ║")
print(f"║  Ack wait:       {t_ack * 1000:>7.1f} ms                       ║")
print(f"║  Total e2e:      {total_ms:>7.1f} ms                       ║")
for short_name, cb in callbacks.items():
    print(f"║  {short_name:<28} acks={cb.ack_count:<2} errors={cb.error_count:<2} ║")
print(f"╚══════════════════════════════════════════════════════╝")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7: Verify rows landed in Unity Catalog

# COMMAND ----------

import time as _time

for short_name in SOURCE_TABLES:
    fq = f"{CATALOG}.{SCHEMA}.{short_name}"
    target = len(EVENTS[short_name])
    _poll_t0 = _time.perf_counter()
    visible = 0
    while _time.perf_counter() - _poll_t0 < 30.0:
        visible = spark.sql(f"SELECT COUNT(*) AS c FROM {fq}").collect()[0]["c"]
        if visible >= target:
            break
        _time.sleep(0.2)
    elapsed_ms = (_time.perf_counter() - _poll_t0) * 1000
    print(f"✓ {fq}: {visible} rows visible after {elapsed_ms:.0f} ms (target {target})")

display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.ogg_dw_curve_dum2 ORDER BY pos"))
display(spark.sql(f"SELECT * FROM {CATALOG}.{SCHEMA}.ogg_dw_curve_data_dum2 ORDER BY pos"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reference: GoldenGate Java handler call site
# MAGIC
# MAGIC The Python pattern above is identical to what the GoldenGate handler does
# MAGIC in production — open one stream per source table at startup, route each
# MAGIC trail record to the correct stream, and wait for acks before checkpointing
# MAGIC the OGG trail position. Sketch:
# MAGIC
# MAGIC ```java
# MAGIC // Handler startup: one stream per Oracle source table
# MAGIC Map<String, ZerobusStream> streams = new HashMap<>();
# MAGIC for (String tbl : List.of("ogg_dw_curve_dum2", "ogg_dw_curve_data_dum2")) {
# MAGIC     streams.put(tbl, sdk.createStream(
# MAGIC         clientId, clientSecret,
# MAGIC         new TableProperties(tbl),
# MAGIC         StreamConfigurationOptions.builder()
# MAGIC             .recordType(RecordType.JSON)
# MAGIC             .ackCallback(new OGGAckCallback(tbl))
# MAGIC             .build()
# MAGIC     ));
# MAGIC }
# MAGIC
# MAGIC // Per trail record (called by OGG for each I/U/D):
# MAGIC public void onOperation(OGGOperation op) {
# MAGIC     String shortName = mapTableName(op.getSourceTable());   // -> "ogg_dw_curve_dum2"
# MAGIC     Map<String,Object> record = Map.of(
# MAGIC         "op_type",    op.getOpType(),       // "I" / "U" / "D"
# MAGIC         "op_ts",      op.getOpTimestamp(),
# MAGIC         "current_ts", Instant.now().toString(),
# MAGIC         "pos",        op.getLogPosition(),
# MAGIC         "before",     op.hasBefore() ? op.getBeforeImage() : null,
# MAGIC         "after",      op.hasAfter()  ? op.getAfterImage()  : null
# MAGIC     );
# MAGIC     long offset = streams.get(shortName).ingestRecordOffset(record);
# MAGIC     // Optionally: streams.get(shortName).waitForOffset(offset) before checkpointing OGG.
# MAGIC }
# MAGIC ```
# MAGIC
# MAGIC ### On reducing payload size by dropping fields
# MAGIC
# MAGIC With one-stream-per-source-table:
# MAGIC - `table` field: **safe to drop** — the bronze table itself identifies the source.
# MAGIC   That's why it's no longer in the schema above.
# MAGIC - `current_ts`: **keep** — useful for end-to-end latency monitoring (compare
# MAGIC   against `op_ts`) and for late-arrival debugging. Tiny (~24 bytes).
# MAGIC - `pos`: **keep** — secondary ordering key when two events share `op_ts`,
# MAGIC   and lets us replay OGG from a specific point.
# MAGIC - `op_ts`, `op_type`, `before`, `after`: required for any CDC apply.
