# Strata: Lakeflow job and pipeline

A [Lakeflow job](https://docs.databricks.com/aws/en/jobs/) built as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/). It prepares the data for the Strata workshop and checks the workspace first.

> The staged wheel (`gbx_wheel`) must be the `+env6` wheel, for example `geobrix-0.6.1+env6-py3-none-any.whl`. The job tasks run on Serverless environment 6.

## What is in the bundle

The job `strata_lf_job` holds five tasks: `verify`, then `land`, `bronze`, `pipeline` and `tiles` in that order.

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

3. **bronze** runs the pipeline `strata_lf_bronze`: one `declare_ingest` for each vector file (and for each layer of the watershed file), so each table keeps `_source_path`, `_source_hash` and the versions of its file, and sets aside what cannot be read in `<table>_bad_records`. That table is created when the first bad record is found, so a clean run has none.

| Table | Source | Reader |
|---|---|---|
| `bronze_wbd_hu4`, `bronze_wbd_hu8`, `bronze_wbd_hu12` | `wbd_pecos`, one layer each | `file_gdb_gbx` |
| `bronze_padus_nm` | `padus_nm`, the fee layer | `file_gdb_gbx` |
| `bronze_wells_tx` | `wells_tx` | `geojson_gbx` |
| `bronze_wells_nm` | `wells_nm` | `shapefile_gbx` |
| `bronze_pipelines` | `pipelines` | `geojson_gbx` |

Each table has `_file_events`, `_file_versions` and `_current` beside it (the rows of the latest file version, which silver reads). Bronze is a pipeline of its own because `declare_ingest` writes its rows table from a batch sink, which a dataset in the same update cannot wait for.

4. **pipeline** runs `strata_lf_pipeline` after bronze. It reads each bronze `_current` view and builds:

| Table | What |
|---|---|
| `bronze_overture_roads` and `_bad_records` | The Overture GeoParquet read with `gbx_geoparquet_read`, with the lineage columns of the other bronze tables. Spark reads this file's geometry as BINARY, because the file is GeoParquet and not Parquet with the geometry type. |
| `assets` | The registry: one row for each vector source with its format, source CRS, rows, vertex p50, p95 and max, parts, invalid rows, fixes, bounding box, version and path, with table and column comments |
| `silver_watersheds`, `silver_federal_land`, `silver_pipelines`, `silver_roads` | GEOMETRY(4326): `st_transform` from the source CRS, then `st_makevalid` |
| `wells` | Texas and New Mexico wells in one schema (the field mapping is in `transformations/_prep.py`) |

The BLM surface of New Mexico is dissolved with `st_union_agg` into one multipolygon, `blm_surface_nm`, the largest geometry in `silver_federal_land`. The registry counts vertices and parts of each asset as it enters silver, in its source CRS. Invalid rows are counted in the source before any repair or dissolve, so the BLM features the dissolve repaired show. A feature with no geometry is left out of silver and counted in `fixes`.

5. **tiles** runs `tiles/tiles_task.py` after the pipeline. It writes Delta tables, and each step can run alone (`--var tiles_steps=lod,monster`). `tiles_layers` limits the `lod` step to some layers; the `tiles` step always rebuilds the whole tileset and refuses `tiles_layers`.

| Step | Output |
|---|---|
| `lod` | `lod_watersheds`, `lod_federal_land`, `lod_pipelines`, `lod_roads`: each geometry in four bands (z5-7 `st_simplify` at 0.01 degrees, z8-10 at 0.001, z11-13 at 0.0001, z14 and up the original), repaired with `st_makevalid` where the simplified shape is not valid. Roads have no band 0 (they start at z9). `lod_watersheds` holds in each band only the HU level that draws from it. Wells are points and have no bands. The step prints, for each band, the geometries repaired and those reduced to nothing |
| `monster` | `monster_parts`: each geometry of more than 50,000 vertices (the BLM surface; the step looks at every layer of lines and polygons) cut by `gbx_st_subdivide` into parts of at most 256 vertices. `monster_chips`: the H3 cells of resolution 8 that cover each part, from `h3_tessellateaswkb`, with a chip in each border cell |
| `tiles` | The tile table `tiles_mvt` (tileset `vector_basin`, gzipped MVT, key `tile_id`) from `gbx_st_asmvt_pyramid` and `gbx_tiles_write`, and `tile_stats`: the seconds, tile rows and bytes of each pyramid job. A rerun replaces the tileset in one Delta commit, so a failed run leaves the old tiles |
| `publish` | `<volume>/tiles/vector_basin.pmtiles` from `gbx_tiles_to_pmtiles`, with a check of its header |

The tileset `vector_basin` has five layers: `watersheds`, `federal_land`, `pipelines`, `roads` and `wells`. `federal_land` carries the tile property `hero` (1 for the BLM surface, which the map draws in gold). Choices that shape the tiles:

- **The watershed levels draw in their own zooms:** HU4 at z5-7, HU8 at z8-10 and HU12 at z11-15. The three levels are nested, so drawn together they would lie on top of each other.
- **The wells are thinned at the low zooms:** one in 16 at z5-7, one in 8 at z8, one in 2 at z9 and all of them from z10, chosen by a hash of the well id, so a well drawn at a low zoom is drawn at every higher one. With all 213,057 wells the largest tile was 2.4 MB at z5.
- **A monster polygon is cut along the z7 grid before its pyramid.** A pyramid clips the whole geometry once for each tile in its box, which is about 26 minutes for the BLM surface at z14 and z15. Each piece reaches a tile buffer past its cell and keeps only the tiles of its own cell, so no outline shows at the cut.
- **The tiles are gzipped,** in the table and in the archive: the largest tile is 165 KB (500 KB before) and the archive 86 MB (110 MB before).
- **There is one tile table for each tile type,** because a GeoBrix tile table holds one type. The vector tiles are in `tiles_mvt`, the only tile table this task writes. Raster tilesets get a table of their own for each type. The serving step adds a view `tiles` over the per-type tables, with a `tile_type` column; until it exists the map reads the tiles from the PMTiles archive on the Volume.
- **These tables are written by the task, not by the pipeline,** so the pipeline update stays short and each step can run again alone.

The transformations call the product `st_*` functions through `transformations/_geo.py`. The host tests pass shapely stand-ins for them; the dev run checks the product functions.

## Deploy and run

1. Stage the env6 wheel on a Unity Catalog Volume and set `gbx_wheel`.
2. Copy `databricks.override.yml.example` to `databricks.override.yml` (git-ignored). Fill in your CLI profile and warehouse ids.
3. Validate, deploy and run the check:

```bash
bash scripts/commands/gbx-test-sdp.sh --bundle examples/notebooks/strata/lakeflow --profile <profile> --only verify --no-table-check
```

Run the two pipelines on their own with `--only bronze` and `--only pipeline` (`--pipeline-only` takes a bundle with one pipeline). Pass `--allow-empty geospatial_docs.strata.bronze_overture_roads_bad_records` when the roads file has no bad segment, so the table check accepts the empty table.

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
