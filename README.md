# ogg-zerobus-bronze

Append-only CDC landing for Oracle GoldenGate into Databricks Unity Catalog, with **two parallel implementations** built side-by-side so they can be compared honestly:

- **Option A — Zerobus** (gRPC direct-to-Delta, sub-second latency)
- **Option B — Autoloader on Avro files** (OGG writes Avro to ADLS, Databricks reads — lower-ops fallback)

Both flow into the same SDP pipeline; bronze tables are named with a suffix so they coexist and emit identical rows.

## Layout

```
.
├── README.md                                    you are here
├── databricks.yml                               Databricks Asset Bundle — `databricks bundle deploy`
├── docs/
│   └── setup-guide.md                           full setup + side-by-side comparison + open questions
└── src/
    ├── explorations/
    │   ├── zerobus_ogg_producer.py              Option A producer (Zerobus Ingest SDK)
    │   └── autoloader_ogg_producer.py           Option B producer (fastavro → UC volume)
    └── transformations/
        └── bronze/
            ├── ogg_dw_curve_dum2_raw.sql              Option A bronze (Zerobus)
            ├── ogg_dw_curve_data_dum2_raw.sql         Option A bronze (Zerobus)
            ├── ogg_dw_curve_dum2_files_raw.sql        Option B bronze (Autoloader)
            └── ogg_dw_curve_data_dum2_files_raw.sql   Option B bronze (Autoloader)
```

## Quick start

```bash
# Authenticate to your target workspace
databricks auth login --profile dev

# Deploy the bundle (creates/updates the pipeline)
databricks bundle deploy --target dev --profile dev

# Run the pipeline (continuous mode — kicks off and stays running)
databricks bundle run ogg_zerobus_cdc --target dev --profile dev

# Then run either producer notebook to generate mock CDC events:
#   src/explorations/zerobus_ogg_producer.py       (Option A — Zerobus)
#   src/explorations/autoloader_ogg_producer.py    (Option B — Autoloader Avro)
```

The producers emit **identical mock events**, so once both have run you can diff the bronze tables row-for-row:

```sql
SELECT op_type, pos, before, after FROM bronze_ogg_dw_curve_dum2
EXCEPT
SELECT op_type, pos, before, after FROM bronze_ogg_dw_curve_dum2_files;
-- expected: empty
```

## What you'll need before deploying

### For Option A (Zerobus)
- Zerobus enabled on the target workspace (Databricks-managed)
- A Service Principal + OAuth secret stored in a Databricks secret scope (default scope name: `zerobus_ogg_demo`)
- UC grants: `USE CATALOG`, `USE SCHEMA`, `SELECT`, `MODIFY` for the SP on each bronze table

### For Option B (Autoloader Avro)
- A Unity Catalog **external location** pointing at the ADLS path OGG writes to (production), or the included UC volume `zerobus_demo.landing.ogg_avro` (demo — created automatically by the producer notebook)
- On the source side: OGG handler reconfigured to emit Avro to per-table directories (pure properties file, no Java code — see `docs/setup-guide.md` §7.2)

Full step-by-step in `docs/setup-guide.md`.

## Customising for your environment

Placeholders to replace before going to production:

| Placeholder | Where | What to set |
|---|---|---|
| `<source_oracle_db>` | producer notebooks, bronze SQL | Your Oracle PDB / container DB qualifier (e.g. `PROD_DB.SCHEMA`) |
| `<container>` / `<storage-account>` | OGG Avro handler config in §7.2 | Your ADLS storage account + container |
| `<sp-application-id>` | SP grants in §6.1 | Your Zerobus Service Principal's application ID |
| `zerobus_demo` catalog | `databricks.yml`, all SQL files | Your target UC catalog name |
| Workspace host | `databricks.yml` `targets:` | Your deployment workspace URL |

The SQL files use the catalog implicitly via the pipeline's `catalog:` setting, so changing `databricks.yml` is enough for most catalog-level changes; the producer notebooks define `CATALOG = "zerobus_demo"` at the top — edit that for your environment.

## Open questions

Five questions are tracked in `docs/setup-guide.md` §9 — schema confirmation, `pos` monotonicity, backfill plan, failover semantics, and whether OGG can switch to Avro output. Close these off with the source-system team before pushing to production.
