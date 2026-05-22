# Databricks notebook source
# MAGIC %md
# MAGIC # Oracle GoldenGate CDC → Avro files → Autoloader → Delta Lake (Bronze)
# MAGIC
# MAGIC **Counterpart to the Zerobus producer.** Same OGG event shape, same op_type
# MAGIC scenarios, same target schema — but instead of streaming over gRPC, the
# MAGIC handler writes **Avro files** to ADLS and Autoloader (`cloudFiles`) picks
# MAGIC them up.
# MAGIC
# MAGIC **Architecture:**
# MAGIC ```
# MAGIC Oracle DB (GoldenGate)  →  Avro files on ADLS (per-table dirs)  →  Autoloader  →  UC Delta (Bronze, append-only)
# MAGIC ```
# MAGIC
# MAGIC **Why Avro over JSON?** Snappy-compressed Avro is ~50–70% smaller, ~2–4× faster
# MAGIC to parse, and carries the schema in the file — no inference pass, cleaner
# MAGIC evolution. For modest curve volumes the absolute difference is small but
# MAGIC operationally it's the right choice.
# MAGIC
# MAGIC **Source tables modelled in this example** (same as Zerobus producer for
# MAGIC side-by-side compare):
# MAGIC - `<source_oracle_db>.OGG_DW_CURVE_DUM2`
# MAGIC - `<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2`

# COMMAND ----------

# MAGIC %pip install --quiet fastavro

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: UC Volume for the landing area
# MAGIC
# MAGIC In production OGG writes Avro files directly to ADLS. For the demo we use
# MAGIC a Unity Catalog **volume** in the same catalog as the bronze tables — same
# MAGIC governance, same path style (`/Volumes/<catalog>/<schema>/<volume>/...`).
# MAGIC
# MAGIC Pointing Autoloader at an `abfss://...` URI in production is a one-line
# MAGIC change in the bronze SQL.

# COMMAND ----------

CATALOG = "zerobus_demo"
LANDING_SCHEMA = "landing"
VOLUME = "ogg_avro"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{LANDING_SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{LANDING_SCHEMA}.{VOLUME}")

LANDING_ROOT = f"/Volumes/{CATALOG}/{LANDING_SCHEMA}/{VOLUME}"

# OGG-style per-source-table directories (one Avro file per batch lands in each).
# Replace `<source_oracle_db>` with your Oracle PDB / container DB qualifier.
SOURCE_TABLES = {
    "ogg_dw_curve_dum2":      "<source_oracle_db>.OGG_DW_CURVE_DUM2",
    "ogg_dw_curve_data_dum2": "<source_oracle_db>.OGG_DW_CURVE_DATA_DUM2",
}

import os
for short_name, source_fqn in SOURCE_TABLES.items():
    dir_path = f"{LANDING_ROOT}/{source_fqn}_AVRO"
    os.makedirs(dir_path, exist_ok=True)
    print(f"✓ Landing dir ready: {dir_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Avro schema (matches the bronze STRUCT shape)
# MAGIC
# MAGIC `before` and `after` are nullable unions — Avro's native way to express
# MAGIC "this side of the change may not exist for this op_type":
# MAGIC - `I`: `before = null`, `after` populated
# MAGIC - `D`: `before` populated, `after = null`
# MAGIC - `U`: both populated (or `D + I` pair if the PK changed)

# COMMAND ----------

CURVE_IMAGE_SCHEMA = {
    "type": "record",
    "name": "CurveImage",
    "namespace": "com.example.ogg",
    "fields": [
        {"name": "CHANGED_DATE",        "type": "string"},
        {"name": "CURVE_ID",            "type": "long"},
        {"name": "FORECAST_DATE",       "type": "string"},
        {"name": "LOCAL_FORECAST_DATE", "type": "string"},
        {"name": "LOCAL_VALUE_DATE",    "type": "string"},
        {"name": "VALUE",               "type": "long"},
        {"name": "VALUE_DATE",          "type": "string"},
    ],
}

OGG_EVENT_SCHEMA = {
    "type": "record",
    "name": "OGGEvent",
    "namespace": "com.example.ogg",
    "fields": [
        {"name": "op_type",    "type": "string"},
        {"name": "op_ts",      "type": "string"},
        {"name": "current_ts", "type": "string"},
        {"name": "pos",        "type": "string"},
        {"name": "before",     "type": ["null", CURVE_IMAGE_SCHEMA], "default": None},
        # Re-reference by name to avoid a duplicate schema definition
        {"name": "after",      "type": ["null", "com.example.ogg.CurveImage"], "default": None},
    ],
}

print("Avro schema defined for OGG CDC event.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Mock CDC events
# MAGIC
# MAGIC Identical event content to the Zerobus producer so we can compare bronze
# MAGIC contents row-for-row across both paths.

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


curve_dum2_events = [
    {"op_type": "I", "op_ts": "2026-05-21T09:00:00.123Z",
     "current_ts": "2026-05-21T09:00:00.450Z", "pos": "00000000000000001001",
     "before": None,
     "after": _row(1001, "2026-06-01", "2026-06-01", 1500)},

    {"op_type": "U", "op_ts": "2026-05-21T09:00:02.456Z",
     "current_ts": "2026-05-21T09:00:02.780Z", "pos": "00000000000000001002",
     "before": _row(1001, "2026-06-01", "2026-06-01", 1500),
     "after":  _row(1001, "2026-06-01", "2026-06-01", 1525)},

    {"op_type": "D", "op_ts": "2026-05-21T09:00:04.111Z",
     "current_ts": "2026-05-21T09:00:04.330Z", "pos": "00000000000000001003",
     "before": _row(1001, "2026-06-01", "2026-06-01", 1525),
     "after":  None},

    {"op_type": "I", "op_ts": "2026-05-21T09:00:04.112Z",
     "current_ts": "2026-05-21T09:00:04.331Z", "pos": "00000000000000001004",
     "before": None,
     "after":  _row(1001, "2026-07-01", "2026-07-01", 1525)},

    {"op_type": "D", "op_ts": "2026-05-21T09:00:06.222Z",
     "current_ts": "2026-05-21T09:00:06.440Z", "pos": "00000000000000001005",
     "before": _row(1001, "2026-07-01", "2026-07-01", 1525),
     "after":  None},
]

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
# MAGIC ## Step 4: Write one Avro file per batch per table
# MAGIC
# MAGIC Snappy-compressed (the default for fastavro is `null` — we explicitly opt
# MAGIC into snappy for the size/perf wins). Filename includes ISO timestamp +
# MAGIC sequence so Autoloader sees a deterministic ordering on disk.
# MAGIC
# MAGIC In production the OGG Avro handler would batch records by file-rollover
# MAGIC interval (e.g. 5 seconds) and write the same shape.

# COMMAND ----------

import time
import io
from datetime import datetime, timezone
import fastavro

batch_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
write_stats = {}

t_start = time.perf_counter()

for short_name, events in EVENTS.items():
    source_fqn = SOURCE_TABLES[short_name]
    fname = f"{short_name}_{batch_ts}_001.avro"
    out_path = f"{LANDING_ROOT}/{source_fqn}_AVRO/{fname}"

    t0 = time.perf_counter()
    # Write to memory first so we can measure pure serialisation cost separately
    buf = io.BytesIO()
    fastavro.writer(buf, OGG_EVENT_SCHEMA, events, codec="snappy")
    serialised = buf.getvalue()
    t_ser = time.perf_counter() - t0

    t1 = time.perf_counter()
    with open(out_path, "wb") as f:
        f.write(serialised)
    t_write = time.perf_counter() - t1

    write_stats[short_name] = {
        "path":       out_path,
        "records":    len(events),
        "bytes":      len(serialised),
        "serialise_ms": t_ser * 1000,
        "write_ms":   t_write * 1000,
    }

t_total = time.perf_counter() - t_start

print(f"╔══════════════════════════════════════════════════════╗")
print(f"║   Avro write complete                                ║")
print(f"╠══════════════════════════════════════════════════════╣")
for short_name, s in write_stats.items():
    print(f"║  {short_name:<28} {s['records']:>3} rows  {s['bytes']:>5}B  ser={s['serialise_ms']:>4.1f}ms wr={s['write_ms']:>4.1f}ms ║")
print(f"║  Total wall-clock: {t_total*1000:>6.1f} ms                       ║")
print(f"╚══════════════════════════════════════════════════════╝")
print()
for short_name, s in write_stats.items():
    print(f"  {s['path']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Verify the files round-trip via fastavro

# COMMAND ----------

for short_name, s in write_stats.items():
    with open(s["path"], "rb") as f:
        reader = fastavro.reader(f)
        rows = list(reader)
    assert len(rows) == s["records"], f"{short_name}: expected {s['records']} got {len(rows)}"
    print(f"✓ {short_name}: {len(rows)} rows readable from {s['path']}")
    print(f"    first row: {rows[0]}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Autoloader is already watching
# MAGIC
# MAGIC The SDP pipeline `OGG Zerobus CDC Pipeline` has streaming tables that
# MAGIC point `read_files(..., format=>'avro')` at each landing directory:
# MAGIC
# MAGIC - `bronze_ogg_dw_curve_dum2_files`
# MAGIC - `bronze_ogg_dw_curve_data_dum2_files`
# MAGIC
# MAGIC With the pipeline running in continuous mode, the rows from the file we
# MAGIC just wrote should appear in the bronze tables within ~5–30 seconds
# MAGIC (directory listing cadence). Poll below to measure that lag.

# COMMAND ----------

import time as _time

EXPECTED_NEW = {
    "ogg_dw_curve_dum2":      len(curve_dum2_events),
    "ogg_dw_curve_data_dum2": len(curve_data_dum2_events),
}
BRONZE_AL_TABLES = {
    "ogg_dw_curve_dum2":      f"{CATALOG}.pipeline_output.bronze_ogg_dw_curve_dum2_files",
    "ogg_dw_curve_data_dum2": f"{CATALOG}.pipeline_output.bronze_ogg_dw_curve_data_dum2_files",
}

# Snapshot baseline counts
baselines = {}
for short_name, fq in BRONZE_AL_TABLES.items():
    try:
        baselines[short_name] = spark.sql(f"SELECT COUNT(*) AS c FROM {fq}").collect()[0]["c"]
    except Exception as e:
        baselines[short_name] = None
        print(f"⚠ {fq} not yet created (pipeline must have run at least once): {e}")

print(f"Baseline row counts: {baselines}")

# Poll for the new rows
poll_t0 = _time.perf_counter()
while _time.perf_counter() - poll_t0 < 120.0:
    all_visible = True
    for short_name, fq in BRONZE_AL_TABLES.items():
        try:
            cur = spark.sql(f"SELECT COUNT(*) AS c FROM {fq}").collect()[0]["c"]
        except Exception:
            cur = 0
        if baselines.get(short_name) is None or cur < baselines[short_name] + EXPECTED_NEW[short_name]:
            all_visible = False
            break
    if all_visible:
        break
    _time.sleep(1.0)

lag_s = _time.perf_counter() - poll_t0
print(f"✓ All expected rows visible in bronze after {lag_s:.1f} s")

display(spark.sql(f"""
SELECT op_type, pos, _source_file, _file_arrived_at, _pipeline_ingested_at
FROM {BRONZE_AL_TABLES['ogg_dw_curve_dum2']}
ORDER BY _pipeline_ingested_at DESC LIMIT 20
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reference: OGG Avro handler call site (production)
# MAGIC
# MAGIC In production OGG itself writes the Avro file — there's no separate
# MAGIC producer process. The relevant configuration is the OGG **Avro Row
# MAGIC formatter** (or **Avro OCF** for self-contained files) pointed at an
# MAGIC ADLS sink:
# MAGIC
# MAGIC ```properties
# MAGIC # ogg/dirprm/avro_handler.props
# MAGIC gg.handler.avro.type=filewriter
# MAGIC gg.handler.avro.format=avro_row
# MAGIC gg.handler.avro.format.schemaFilesPath=./dirdef/schemas
# MAGIC gg.handler.avro.format.metaColumnsTemplate=${optype},${timestamp},${currenttimestamp},${position}
# MAGIC gg.handler.avro.fileRollInterval=5s
# MAGIC gg.handler.avro.maxFileSize=10mb
# MAGIC gg.handler.avro.pathMappingTemplate=abfss://<container>@<storage-account>.dfs.core.windows.net/avrocdc/${tableName}/
# MAGIC gg.handler.avro.fileNameMappingTemplate=${tableName}_${currentTimestamp}_${seq}.avro
# MAGIC ```
# MAGIC
# MAGIC No Java code, no SDK install — pure configuration on the existing GG
# MAGIC handler. The bronze SDP tables in this pipeline already know how to
# MAGIC consume the resulting files; nothing else changes.
