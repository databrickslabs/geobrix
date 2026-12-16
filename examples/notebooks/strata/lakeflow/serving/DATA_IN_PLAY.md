# Data in play: what counts, and why

The app's "Data in play" figures (the top-bar chip and its hover) are read from `scale_summary`, which the `scale_stats` task
(`scale_stats.py`) builds from one row per measured object in `scale_stats`. This note says what each number counts.

## Two kinds of number

**Storage: every object counts.** `bytes`, `files` and `objects` are physical storage. A bronze table, a serving copy, a
PMTiles archive and a COG all take space, so all of them are in the bytes. The summary splits the bytes by where they live:
`bytes_delta` (Delta tables), `bytes_volume` (Volume files: raw sources, COGs and tile archives) and `bytes_lakebase` (the Postgres tables synced
from Delta, with their indexes: `pg_total_relation_size`, read-only). The task cannot always reach Postgres (no project, a stopped compute); a table whose size
is not read is in `bytes_unknown` and its `note` says why.

**Data: each dataset counts once.** `rows`, `tiles` and `pixels` say how much data there is, so a dataset held in two places is one dataset.
It counts at the layer the demo serves it from.

| Number | Counted in | Not counted in |
|---|---|---|
| `rows` | the silver and gold tables, telemetry: records | bronze tables, serving copies, `lod_*` bands, `telemetry_raw`, intermediates, tile tables (their rows are tiles), Lakebase copies, pipeline event logs |
| `tiles` | the Delta tile tables (`tiles_*`, `scale_tiles_*`) | PMTiles archives of those tilesets, Lakebase copies of the tile tables |
| `pixels` | each raster file once, on the Volume | a FILE table (it names files the Volume already counts), a render of another raster, a warped sidecar of a mosaic, a COG copy of a raster another object counts |

What a row left out still holds is shown, not hidden: `uncounted_rows`, `uncounted_tiles` and `uncounted_pixels` in `scale_summary`.

## The columns of `scale_stats`

Each measured object says how it was counted:

- `counts_rows`, `counts_tiles`, `counts_pixels`: 1 when the object's rows, tiles or pixels are in the totals, 0 when they are held in another object.
- `copy_pixels`: pixels in the object's raster files that are held again and not counted.
- `copy_of`: the dataset the object copies or refines (its silver table, its Delta tile table, the table a Lakebase table syncs). Empty when the object is a dataset itself, or only feeds one (the Railroad Commission's operator and permit tables join into `wells`).
- `rule`: the name of the rule that decided, from `COUNT_RULES` in `scale_stats.py`: `lakebase_sync`, `tile_archive`, `bronze`, `raw_landing`, `serving_copy`, `lod_band`, `pipeline_log`, or `dataset` (counts as itself).
- `storage`: `delta`, `volume` or `lakebase`.

## The rules

1. **`lakebase_sync`.** A Lakebase table synced from Delta holds the rows of its Delta table again. Nothing of it counts (its bytes do).
2. **`tile_archive`.** A PMTiles archive holds the tiles of a tileset that a Delta tile table holds as rows. The table counts; the archive is its copy. The task reads each tile table's tilesets (and the year of a time-keyed one) to know which. An archive of a tileset no tile table holds is the only copy and counts.
3. **`tile_table`.** A tile table's rows are tiles: they count as `tiles`, and not as `rows` (a row is a record of a dataset).
4. **`intermediate`.** A step's pieces, staging or scratch table: a name that ends `_pieces`, `_scratch`, `_stage`, `_staging`, `_render` or `_tmp`, and the complex polygons' `complex_parts` and `complex_chips` (the silver features cut up for the screening). Storage, not data; `copy_of` is the result the pieces make (`change_pieces` makes `change_polygons`).
5. **`bronze`.** A bronze table is the landed form of a silver table. Its rows are counted once, in the silver or gold table the demo serves (`BRONZE_TO_SILVER`). The bronze bytes and files still count.
6. **`raw_landing`.** `telemetry_raw` is where the readings land; `telemetry` holds the same rows unpacked. Counted once, in `telemetry`.
7. **`serving_copy`.** `wells_h3`, `wells_slope`, `wells_proximity`, `wells_wkb`, `federal_land_wkb` and `aoi_watersheds_wkb` hold the rows of the silver or gold table they serve, with a column added or changed (`SERVING_COPIES`).
8. **`lod_band`.** `lod_<x>` is the geometry of `silver_<x>` again, simplified in bands for the tile builders.
9. **`pipeline_log`.** A pipeline's event log is bookkeeping, not data.
10. **`render`.** A raster rendered from another raster (`RENDERS`: a hillshade or colour relief of a DEM, an RGB or false-colour picture of imagery, a colour overlay of a slope) holds no pixels of its own. Its bytes count, its pixels are `copy_pixels`, and `copy_of` names the raster it is made from. A computed layer (a slope, an NDVI, a change) is data and is not a render.
11. **`raster_copies`.** A folder of rasters some of which are copies (a render, a warped sidecar, a COG copy of a raw file): those pixels are `copy_pixels`, the rest count, and `copy_of` lists what the copies are of.

Rasters: a raw folder that holds `.tif` files is a raster, whatever its name. A mosaic VRT is never counted (it holds the pixels of its files). Inside a mosaic folder each member file counts once across all its VRTs; a member in a
`_warped` folder (a reprojected sidecar) and a member with the same file name and pixels as a raster another object counted earlier (a COG copy of a raw file; the raw
folders are measured first) are copies. Two files of one object with the same name are two rasters.

## When a new copy appears

A new kind of copy is a new rule in `COUNT_RULES` with a test in `tests/test_scale_stats.py`. Until then the task prints, on every run,
`SUSPECT COPIES: ...` for counted tables that hold exactly the same number of rows (10,000 or more), which is how a copy shows itself. The test
`test_a_copy_no_rule_knows_is_reported_and_the_last_run_has_none` keeps the last run's object list (`tests/fixtures/scale_stats_objects.json`) clean.
