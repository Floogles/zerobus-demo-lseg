# Databricks notebook source
# MAGIC %md
# MAGIC # Oracle GoldenGate CDC → Zerobus Ingest → Delta Lake
# MAGIC 
# MAGIC This notebook uses the **real Zerobus Ingest SDK** (`databricks-zerobus-ingest-sdk`)
# MAGIC to stream OGG-format CDC events directly into a Unity Catalog Delta table.
# MAGIC 
# MAGIC **Architecture:**
# MAGIC ```
# MAGIC Oracle DB (GoldenGate)  →  Zerobus Ingest SDK (gRPC)  →  UC Delta Table (Bronze)  →  SDP Pipeline
# MAGIC ```
# MAGIC
# MAGIC **Prerequisites:**
# MAGIC - Service Principal with MODIFY + SELECT on target table
# MAGIC - Zerobus endpoint enabled on workspace
# MAGIC - `databricks-zerobus-ingest-sdk` installed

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
# MAGIC Retrieve OAuth credentials from Databricks secret scope.
# MAGIC Configure your SP_NAME and secret scope below.

# COMMAND ----------

import json

# ─── Configure your Service Principal credentials ───
# Option A: From Databricks secret scope (recommended for production)
SP_SECRET_SCOPE = "zerobus_ogg_demo"
SP_SECRET_KEY = "zerobus_ogg_demo"
OAUTH_JSON_FIELD = "ZEROBUS_OAUTH_SECRET"

try:
    _secret_json = json.loads(dbutils.secrets.get(scope=SP_SECRET_SCOPE, key=SP_SECRET_KEY))
    CLIENT_ID = _secret_json.get("ZEROBUS_CLIENT_ID", "")
    CLIENT_SECRET = _secret_json.get(OAUTH_JSON_FIELD, "")
    print(f"✓ Loaded credentials from secret scope: {SP_SECRET_SCOPE}")
except Exception as e:
    # Option B: Direct configuration (for demo/dev only)
    print(f"⚠ Secret scope not found ({e}). Set CLIENT_ID/CLIENT_SECRET manually.")
    CLIENT_ID = ""      # Set your SP application (client) ID
    CLIENT_SECRET = ""  # Set your SP OAuth secret

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Create Target Table (Zerobus Landing)
# MAGIC 
# MAGIC Zerobus requires a UC **managed** Delta table. This is the bronze landing table
# MAGIC that receives raw OGG CDC events.
# MAGIC 
# MAGIC **Note:** Ensure the Service Principal has USE CATALOG, USE SCHEMA, SELECT, MODIFY
# MAGIC on this table before running the Zerobus ingest.

# COMMAND ----------

CATALOG = "zerobus_demo"
SCHEMA = "bronze"
TABLE = "ogg_curve_data_raw"
TABLE_NAME = f"{CATALOG}.{SCHEMA}.{TABLE}"

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")

# OGG CDC event schema - matches Oracle GoldenGate output format
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
  `table`      STRING    COMMENT 'Source Oracle table name',
  op_type      STRING    COMMENT 'CDC operation: I=Insert, U=Update, D=Delete',
  op_ts        TIMESTAMP COMMENT 'Oracle redo log timestamp',
  current_ts   TIMESTAMP COMMENT 'Zerobus delivery timestamp',
  pos          STRING    COMMENT 'Log sequence number for ordering',
  `before`     MAP<STRING, STRING> COMMENT 'Previous column values (U/D operations)',
  `after`      MAP<STRING, STRING> COMMENT 'New column values (I/U operations)'
)
COMMENT 'OGG CDC events from Oracle via Zerobus Ingest - landing table'
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
""")

print(f"✓ Target table ready: {TABLE_NAME}")
print()
print("── Required SP grants (run as admin): ──")
print(f"  GRANT USE CATALOG ON CATALOG {CATALOG} TO `<service_principal_id>`;")
print(f"  GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `<service_principal_id>`;")
print(f"  GRANT SELECT, MODIFY ON TABLE {TABLE_NAME} TO `<service_principal_id>`;")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Zerobus Ingest — Async gRPC Stream (Real SDK)
# MAGIC 
# MAGIC Uses `ZerobusSdkAsync` from `zerobus.sdk.aio` to open a gRPC stream
# MAGIC and ingest OGG CDC events with sub-second latency.

# COMMAND ----------

import json
import time
import logging
from datetime import datetime, timedelta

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
    """Track Zerobus acknowledgments for OGG CDC events."""

    def __init__(self):
        self.ack_count = 0
        self.error_count = 0
        self.last_ack_offset = -1

    def on_ack(self, offset: int) -> None:
        self.ack_count += 1
        self.last_ack_offset = offset

    def on_error(self, offset: int, error_message: str) -> None:
        self.error_count += 1
        print(f"[Zerobus ERROR] offset {offset}: {error_message}")


# ─── OGG CDC events (in production these come from GoldenGate handler) ───
ogg_cdc_events = [
    {"table": "OGG_curve_data", "op_type": "I",
     "op_ts": "2024-11-15T09:00:00.000Z", "current_ts": "2024-11-15T09:00:00.450Z",
     "pos": "000001", "before": None,
     "after": {"curve_id": "AGR_WHEAT_2024Q1", "asset_class": "Agriculture",
               "curve_date": "2024-11-15", "tenor": "1M", "value": "245.50",
               "currency": "USD", "source_system": "ORACLE_MKTDATA"}},
    {"table": "OGG_curve_data", "op_type": "I",
     "op_ts": "2024-11-15T09:00:01.000Z", "current_ts": "2024-11-15T09:00:01.450Z",
     "pos": "000002", "before": None,
     "after": {"curve_id": "AGR_CORN_2024Q1", "asset_class": "Agriculture",
               "curve_date": "2024-11-15", "tenor": "3M", "value": "482.75",
               "currency": "USD", "source_system": "ORACLE_MKTDATA"}},
    {"table": "OGG_curve_data", "op_type": "I",
     "op_ts": "2024-11-15T09:00:02.000Z", "current_ts": "2024-11-15T09:00:02.450Z",
     "pos": "000003", "before": None,
     "after": {"curve_id": "WTH_TEMP_LON_2024", "asset_class": "Weather",
               "curve_date": "2024-11-15", "tenor": "SPOT", "value": "8.2",
               "currency": "GBP", "source_system": "ORACLE_MKTDATA"}},
    {"table": "OGG_curve_data", "op_type": "I",
     "op_ts": "2024-11-15T09:00:03.000Z", "current_ts": "2024-11-15T09:00:03.450Z",
     "pos": "000004", "before": None,
     "after": {"curve_id": "PWR_BASELOAD_UK_Q1", "asset_class": "Power",
               "curve_date": "2024-11-15", "tenor": "6M", "value": "78.90",
               "currency": "GBP", "source_system": "ORACLE_MKTDATA"}},
    {"table": "OGG_curve_data", "op_type": "U",
     "op_ts": "2024-11-15T09:00:05.000Z", "current_ts": "2024-11-15T09:00:05.450Z",
     "pos": "000005",
     "before": {"curve_id": "AGR_WHEAT_2024Q1", "value": "245.50"},
     "after": {"curve_id": "AGR_WHEAT_2024Q1", "asset_class": "Agriculture",
               "value": "246.10", "curve_date": "2024-11-15"}},
    {"table": "OGG_curve_data_fc", "op_type": "I",
     "op_ts": "2024-11-15T09:00:06.000Z", "current_ts": "2024-11-15T09:00:06.450Z",
     "pos": "000006", "before": None,
     "after": {"curve_id": "AGR_WHEAT_FWD_2025", "asset_class": "Agriculture",
               "curve_date": "2024-11-15", "tenor": "12M", "value": "258.30",
               "currency": "USD", "curve_type": "FORWARD"}},
    {"table": "OGG_cruve_data_pw", "op_type": "I",
     "op_ts": "2024-11-15T09:00:07.000Z", "current_ts": "2024-11-15T09:00:07.450Z",
     "pos": "000007", "before": None,
     "after": {"curve_id": "WTH_WIND_SPEED_UK", "asset_class": "Weather",
               "curve_date": "2024-11-15", "tenor": "SPOT", "value": "12.5",
               "currency": "GBP", "measurement_unit": "m/s"}},
    {"table": "OGG_curve_data", "op_type": "I",
     "op_ts": "2024-11-15T09:00:08.000Z", "current_ts": "2024-11-15T09:00:08.450Z",
     "pos": "000009", "before": None,
     "after": {"curve_id": "AGR_SOY_2024Q1", "asset_class": "Agriculture",
               "curve_date": "2024-11-15", "tenor": "6M", "value": "1125.00",
               "currency": "USD", "source_system": "ORACLE_MKTDATA"}},
    {"table": "OGG_curve_data", "op_type": "D",
     "op_ts": "2024-11-15T09:00:10.000Z", "current_ts": "2024-11-15T09:00:10.450Z",
     "pos": "000008",
     "before": {"curve_id": "PWR_BASELOAD_UK_Q1", "value": "78.90"},
     "after": None},
]

print(f"Prepared {len(ogg_cdc_events)} OGG CDC events for Zerobus ingestion")
print(f"Target table: {TABLE_NAME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Stream Events via Zerobus gRPC
# MAGIC 
# MAGIC Open an async gRPC stream and ingest each OGG CDC event with ack tracking.

# COMMAND ----------

# ─── Open Zerobus gRPC stream and ingest OGG CDC events ───
ack_callback = OGGAckCallback()

table_properties = TableProperties(TABLE)
options = StreamConfigurationOptions(
    record_type=RecordType.JSON,
    ack_callback=ack_callback,
)

sdk = ZerobusSdkAsync(SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL)
stream = await sdk.create_stream(CLIENT_ID, CLIENT_SECRET, table_properties, options)

print(f"✓ Zerobus gRPC stream opened to {SERVER_ENDPOINT}")
print(f"  Table: {TABLE_NAME}")
print(f"  Format: JSON (RecordType.JSON)")

# ─── Ingest events (single-record for latency measurement) ───
t0 = time.perf_counter()
offsets = []

for event in ogg_cdc_events:
    # Convert nested dicts to JSON strings for MAP<STRING,STRING> columns
    record = {
        "table": event["table"],
        "op_type": event["op_type"],
        "op_ts": event["op_ts"],
        "current_ts": event["current_ts"],
        "pos": event["pos"],
        "before": json.dumps(event["before"]) if event["before"] else None,
        "after": json.dumps(event["after"]) if event["after"] else None,
    }
    offset = await stream.ingest_record_offset(record)
    offsets.append(offset)

t_send = time.perf_counter() - t0

# Wait for all acks
t_ack0 = time.perf_counter()
await stream.wait_for_offset(offsets[-1])
t_ack = time.perf_counter() - t_ack0

await stream.close()

total_ms = (t_send + t_ack) * 1000
per_record_ms = total_ms / len(ogg_cdc_events)

print(f"\n╔══════════════════════════════════════════════════════╗")
print(f"║   Zerobus Ingest Complete                            ║")
print(f"╠══════════════════════════════════════════════════════╣")
print(f"║  Records sent:      {len(ogg_cdc_events)}                              ║")
print(f"║  Send time:         {t_send * 1000:.1f} ms                        ║")
print(f"║  Ack wait:          {t_ack * 1000:.1f} ms                        ║")
print(f"║  Total (end-to-end):{total_ms:.1f} ms                       ║")
print(f"║  Per-record:        {per_record_ms:.1f} ms/record                 ║")
print(f"║  Acks received:     {ack_callback.ack_count}                              ║")
print(f"║  Errors:            {ack_callback.error_count}                               ║")
print(f"╚══════════════════════════════════════════════════════╝")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6: Verify Data in Unity Catalog
# MAGIC 
# MAGIC Poll the table until ingested rows are visible (typically < 2 seconds).

# COMMAND ----------

# ─── Verify data landed in UC Delta table ───
import time as _time
_poll_t0 = _time.perf_counter()
_target_count = len(ogg_cdc_events)
_visible = 0

while _time.perf_counter() - _poll_t0 < 30.0:
    _visible = spark.sql(f"SELECT COUNT(*) AS c FROM {TABLE_NAME}").collect()[0]["c"]
    if _visible >= _target_count:
        break
    _time.sleep(0.2)

_visibility_ms = (_time.perf_counter() - _poll_t0) * 1000

print(f"✓ Data visible in UC after {_visibility_ms:.0f} ms")
print(f"  Rows in table: {_visible}")
print(f"  Expected:      {_target_count}")

display(spark.sql(f"SELECT * FROM {TABLE_NAME} ORDER BY pos LIMIT 20"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Alternative: HTTP REST Ingest
# MAGIC 
# MAGIC For non-Python producers (e.g., Java GoldenGate handler):
# MAGIC ```python
# MAGIC # Get scoped OAuth token
# MAGIC token_resp = requests.post(
# MAGIC     f"{DATABRICKS_WORKSPACE_URL}/oidc/v1/token",
# MAGIC     auth=HTTPBasicAuth(CLIENT_ID, CLIENT_SECRET),
# MAGIC     data={
# MAGIC         "grant_type": "client_credentials",
# MAGIC         "scope": "all-apis",
# MAGIC         "resource": f"api://databricks/workspaces/{workspace_id}/zerobusDirectWriteApi",
# MAGIC         "authorization_details": json.dumps([...])  # UC privileges
# MAGIC     }
# MAGIC )
# MAGIC token = token_resp.json()["access_token"]
# MAGIC 
# MAGIC # POST to Zerobus REST endpoint
# MAGIC headers = {
# MAGIC     "Authorization": f"Bearer {token}",
# MAGIC     "unity-catalog-endpoint": DATABRICKS_WORKSPACE_URL,
# MAGIC     "x-databricks-zerobus-table-name": TABLE_NAME,
# MAGIC }
# MAGIC requests.post(
# MAGIC     f"https://{SERVER_ENDPOINT}/api/1.0/ingest-batch?table_name={TABLE_NAME}",
# MAGIC     headers=headers, json=records
# MAGIC )
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Production Architecture
# MAGIC 
# MAGIC ```
# MAGIC ┌────────────────────┐     ┌─────────────────────────┐     ┌──────────────────────────┐
# MAGIC │ Oracle GoldenGate  │     │  Zerobus Ingest SDK     │     │  Databricks Lakehouse    │
# MAGIC │                    │     │  (gRPC async stream)    │     │                          │
# MAGIC │ Extract → Trail    │────▶│  create_stream()        │────▶│  UC Delta: bronze.ogg_*  │
# MAGIC │ files → Handler    │     │  ingest_record_offset() │     │         │                │
# MAGIC │                    │     │  wait_for_offset()      │     │         ▼                │
# MAGIC │  ~450ms latency    │     │  ack_callback           │     │  SDP Pipeline:           │
# MAGIC │                    │     │                         │     │   silver → gold          │
# MAGIC └────────────────────┘     └─────────────────────────┘     └──────────────────────────┘
# MAGIC ```
# MAGIC 
# MAGIC **No Kafka/Event Hubs/Kinesis** — Zerobus writes directly to Delta via gRPC.
