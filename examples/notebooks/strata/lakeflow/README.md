# Strata: Lakeflow job and pipeline

A [Lakeflow job](https://docs.databricks.com/aws/en/jobs/) built as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/). It prepares the data for the Strata workshop and checks the workspace first.

> The staged wheel (`gbx_wheel`) must be the `+env6` wheel, for example `geobrix-0.6.1+env6-py3-none-any.whl`. The job tasks run on Serverless environment 6.

## What is in the bundle

The job `strata_lf_job` holds two tasks for now.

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

2. **land** stages every source on the Volume under `raw/<source>/`, each in the format and CRS its publisher serves. It writes `<catalog>.<schema>.inventory`, one row per source with its path, format, bytes, sha256 and a status.

| Source | Format | What |
|---|---|---|
| `wbd_pecos` | FileGDB | USGS watershed boundaries, region 13 (holds the Pecos HUC 1306 and 1307) |
| `padus_nm` | FileGDB | PAD-US 4.1 protected and federal land, New Mexico |
| `wells_tx` | GeoJSON | Texas Railroad Commission well locations (about 70k in the basin), layer CRS kept |
| `wells_nm` | Shapefile | New Mexico OCD wells, the published shapefile |
| `pipelines` | GeoJSON | Natural gas interstate and intrastate pipelines, layer CRS kept |
| `overture_roads` | GeoParquet | Overture Maps `transportation/segment` for the basin, as published |
| `naip` | GeoTIFF | NAIP imagery over the pad-scale area, the two latest vintages |
| `dem` | GeoTIFF | 3DEP seamless elevation, 10 m, for the basin |
| `nlcd` | GeoTIFF (zip) | Annual NLCD land cover for the conterminous US, staged whole |
| `usgs_water` | JSON | The last 14 days of USGS gauge and groundwater values, one file per site |

Each source is fetched into a scratch folder under `raw/.tmp`, checked as a whole, and swapped in as one folder. The old folder is set aside first and removed only after the swap has worked. A source that fails to fetch keeps its last good copy and is marked `stale` in the inventory; one with no copy yet is `missing`. The last good copy is what the Volume holds, so a run that finds the inventory empty rebuilds it from the files. A valid copy younger than `max_age_days` is kept, not fetched again (`fresh`, with a note that says `kept`), unless `land_force` is `true`. The task exits 0 unless a source is `missing` or the inventory cannot be written. Set `land_sources` (for example `dem,naip`) to stage only some sources. The USGS Water Data API takes an optional key in the `USGS_API_KEY` environment variable.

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
| `land_sources` | empty | Comma list of sources the land task stages; empty stages all |
| `max_age_days` | `7` | A valid copy younger than this is kept, not fetched again |
| `land_force` | `false` | `true` fetches every source the land task runs, whatever its copy's age |
| `gbx_wheel` | the staged env6 wheel | The GeoBrix wheel the tasks install |

## Tests

```bash
cd examples/notebooks/strata/lakeflow && python -m pytest tests -q
```
