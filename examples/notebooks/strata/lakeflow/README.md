# Strata: Lakeflow job and pipeline

A [Lakeflow job](https://docs.databricks.com/aws/en/jobs/) built as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/). It prepares the data for the Strata workshop and checks the workspace first.

> The staged wheel (`gbx_wheel`) must be the `+env6` wheel, for example `geobrix-0.6.1+env6-py3-none-any.whl`. The job tasks run on Serverless environment 6.

## What is in the bundle

The job `strata_lf_job` holds one task for now.

1. **verify** checks each workspace feature Strata uses and prints one table. It writes the same rows to `<catalog>.<schema>.verify_report`. It creates the schema and the Volume when they are missing.

| Check | What it looks at |
|---|---|
| `rt` | A SQL warehouse of type `REALTIME` (Lakehouse//RT) |
| `file` | A scratch table with a `FILE EXTERNAL` column and one with `FILE MANAGED`, then a drop |
| `lakebase` | The Lakebase project named in `lakebase_project` |
| `zerobus` | The Zerobus endpoint host resolves |
| `genie` | The Genie spaces list answers, and holds `genie_space_id` when it is set |
| `mcp` | The managed SQL MCP server answers `initialize` |
| `freshness` | The latest `refreshed_at` of the `assets` table, once it exists |

A check is `ok`, `missing` or `unknown`. The task exits 0 unless you pass `--strict` and a check is `missing`.

## Deploy and run

1. Stage the env6 wheel on a Unity Catalog Volume and set `gbx_wheel`.
2. Copy `databricks.override.yml.example` to `databricks.override.yml` (git-ignored). Fill in your CLI profile and warehouse ids.
3. Validate, deploy and run the check:

```bash
bash scripts/commands/gbx-test-sdp.sh --bundle examples/notebooks/strata/lakeflow --profile <profile> --only verify --no-table-check
```

The target `dev` is the default. The target `run` is the workspace the demo runs from: set its profile and ids in the override file.

## Variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog` | `geospatial_docs` | Unity Catalog catalog |
| `schema` | `strata` | Schema for every table |
| `volume` | `data` | Volume for raw files and tile archives |
| `warehouse_id` | empty | SQL warehouse; empty runs the check's SQL on the task |
| `rt_warehouse_id` | empty | The Lakehouse//RT warehouse |
| `lakebase_project` | `strata` | Lakebase project |
| `genie_space_id` | empty | Genie space over the Strata tables |
| `region` | empty | Cloud region for the Zerobus endpoint; empty uses the metastore region |
| `zerobus_endpoint` | empty | Full Zerobus host; empty builds it from the workspace id and the region |
| `gbx_wheel` | the staged env6 wheel | The GeoBrix wheel the tasks install |

## Tests

```bash
cd examples/notebooks/strata/lakeflow && python -m pytest tests -q
```
