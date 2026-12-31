# Strata: Lakeflow job and pipeline

A [Lakeflow job](https://docs.databricks.com/aws/en/jobs/) built as a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/). It prepares the data for the Strata showcase and checks the workspace first.

> The staged wheel (`gbx_wheel`) must be the `+env6` wheel, for example `geobrix-0.6.1+env6-py3-none-any.whl`. The job tasks run on Serverless environment 6.

## What is in the bundle

The job `strata_lf_job` holds eight tasks: `verify`, then `land`, `bronze`, `pipeline` and `tiles` in that order, and `raster_tiles` and `replay_fixture`, which follow `land`, and `telemetry_setup`, which has no predecessor. The telemetry pipeline `strata_lf_telemetry` and the job `strata_lf_telemetry_grant` are separate resources (item 7).

1. **verify** checks each workspace feature Strata uses and prints one table. It writes the same rows to `<catalog>.<schema>.verify_report`. It creates the schema and the Volume when they are missing.

| Check | What it looks at |
|---|---|
| `rt` | A SQL warehouse of type `REALTIME`, Lakehouse//RT (Public Preview) |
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
| `padus_nm` | FileGDB | PAD-US 4.1 protected and federal land, New Mexico (the ScienceBase state download; rebuilt as the same FileGDB from the USGS PAD-US service when the download is not served) |
| `padus_tx` | GeoJSON | PAD-US 4.1 federal land of Texas over the basin window (5 features), from the USGS PAD-US service, in WGS 84 |
| `nmslo_trust` | Shapefile (zip) | New Mexico State Land Office state trust lands by PLSS subdivision, statewide (327,145 polygons), EPSG:26913 |
| `glo_psf` | GeoJSON | Texas General Land Office Permanent School Fund tracts (5,685 in the basin window), layer CRS kept |
| `ul_sections` | GeoJSON | University Lands (UT System) Permanent University Fund sections (410 in the basin window), layer CRS kept |
| `wells_tx` | GeoJSON | Texas Railroad Commission well locations (about 70k in the basin), layer CRS kept |
| `wells_nm` | Shapefile | New Mexico OCD wells, the published shapefile |
| `pipelines` | GeoJSON | Natural gas interstate and intrastate pipelines, layer CRS kept |
| `overture_roads` | GeoParquet | Overture Maps `transportation/segment` for the basin, as published |
| `naip` | GeoTIFF | NAIP imagery over the pad-scale area, the two latest vintages |
| `dem` | GeoTIFF | 3DEP seamless elevation, 10 m, for the basin |
| `nlcd` | GeoTIFF (zip) | Annual NLCD land cover for the conterminous US, staged whole |
| `rrc_wellbore` | CSV | Texas Railroad Commission "Wellbore Query Data": the API, the operator number and the operator name of each wellbore record (about 500 MB, no header row) |
| `rrc_p5` | Text | The Commission's P-5 organization file (`orf850.txt.gz`, fixed-width text): each operator number and its name as filed |
| `rrc_permits` | Text | The Commission's "Drilling Permit Master and Trailer" (`daf802.txt.gz`, about 175 MB, fixed-width text): each W-1 application with its operator, and each permit with its API |
| `usgs_water` | JSON | The last 14 days of USGS gauge and groundwater values, one file per site |

The public and trust land sources, as checked on 2026-12-13. None of the three states a licence: each publisher offers the data for public download with a disclaimer (no warranty, not a record of title or a boundary), and says nothing of reuse. Strata uses them as public data, shows the publisher's name, and does not present them as survey or title.

| Source | Endpoint | Terms | Attribution |
|---|---|---|---|
| `padus_nm` (BLM and other federal land, New Mexico) | USGS ScienceBase, PAD-US 4.1 state download; the USGS service `edits.nationalmap.gov/arcgis/rest/services/PAD-US/PAD_US_4_1/MapServer/0` when it is not served | Public domain (USGS) | USGS Protected Areas Database of the United States |
| `padus_tx` (federal land, Texas) | the same USGS service, `State_Nm = 'TX' AND Mang_Type = 'FED'` | Public domain (USGS) | USGS Protected Areas Database of the United States |
| `nmslo_trust` | `mapservice.nmstatelands.org/GISDataDownloads/ZipFiles/slo_STLStatusCombined.zip` | "Provided as is"; not an official record of title; downloading accepts these terms | New Mexico State Land Office |
| `glo_psf` | ArcGIS FeatureServer `Permanent_School_Fund_Lands`, layer 0, `services1.arcgis.com/YWG34dhJxrbxQWdF` (22,309 tracts statewide; 2,000 records a page) | Public item; disclaimer only (no warranty, not for navigation, scale 1:500,000 or coarser) | Texas General Land Office |
| `ul_sections` | ArcGIS FeatureServer `UL_Section`, layer 46, `services3.arcgis.com/8jYUORGmDUL39WkJ` (3,226 sections statewide; 2,000 records a page) | Public item; disclaimer only (no warranty) | University Lands, The University of Texas System |

The Texas GLO layer holds every tract the State has an interest in, by `LandType`. Only the tracts whose surface the State owns are public land (types 01 to 05 submerged land, 04, 12 to 14 and 17 to 20); the tracts sold with the minerals kept (07 Relinquishment Act, 08 free royalty, 15 and 16 surface sold, 28 hard minerals) are mineral estate under private surface. Silver keeps 07, 15, 16 and 28 as their own class, `TX PSF minerals (surface sold)` (4,861 tracts in the basin window), apart from the 240 tracts of surface the State owns; 08 is a royalty only and is left out. `public_land_pct` counts surface only.

Each source is fetched into a scratch folder under `raw/.tmp`, checked as a whole, and swapped in as one folder. The old folder is set aside first and removed only after the swap has worked. A source that fails to fetch keeps its last good copy and is marked `stale` in the inventory; one with no copy yet is `missing`. The last good copy is what the Volume holds, so a run that finds the inventory empty rebuilds it from the files. A valid copy younger than `max_age_days` is kept, not fetched again (`fresh`, with a note that says `kept`), unless `land_force` is `true`. The task exits 0 unless a source is `missing` or the inventory cannot be written. Set `land_sources` (for example `dem,naip`) to stage only some sources. The USGS Water Data API takes an optional key in the `USGS_API_KEY` environment variable.

3. **bronze** runs the pipeline `strata_lf_bronze`: one `declare_ingest` for each vector file (and for each layer of the watershed file), so each table keeps `_source_path`, `_source_hash` and the versions of its file, and sets aside what cannot be read in `<table>_bad_records`. That table is created when the first bad record is found, so a clean run has none.

| Table | Source | Reader |
|---|---|---|
| `bronze_wbd_hu4`, `bronze_wbd_hu8`, `bronze_wbd_hu12` | `wbd_pecos`, one layer each | `file_gdb_gbx` |
| `bronze_padus_nm` | `padus_nm`, the fee layer | `file_gdb_gbx` |
| `bronze_wells_tx` | `wells_tx` | `geojson_gbx` |
| `bronze_wells_nm` | `wells_nm` | `shapefile_gbx` |
| `bronze_pipelines` | `pipelines` | `geojson_gbx` |
| `bronze_nmslo_trust` | `nmslo_trust` | `shapefile_gbx` |
| `bronze_glo_psf`, `bronze_ul_sections`, `bronze_padus_tx` | `glo_psf`, `ul_sections`, `padus_tx` | `geojson_gbx` |

Each table has `_file_events`, `_file_versions` and `_current` beside it (the rows of the latest file version, which silver reads). Bronze is a pipeline of its own because `declare_ingest` writes its rows table from a batch sink, which a dataset in the same update cannot wait for.

4. **pipeline** runs `strata_lf_pipeline` after bronze. It reads each bronze `_current` view and builds:

| Table | What |
|---|---|
| `bronze_overture_roads` and `_bad_records` | The Overture GeoParquet read with `gbx_geoparquet_read`, with the lineage columns of the other bronze tables. Spark reads this file's geometry as BINARY, because the file is GeoParquet and not Parquet with the geometry type. |
| `bronze_rrc_wellbore`, `bronze_rrc_operators`, `bronze_rrc_permits` | The three Texas operator files read as text (`declare_ingest` has no text reader), with the lineage columns of the inventory row. The well layer has no operator; silver joins the wellbore operator to each well by API number and names it from the P-5 file (`transformations/_operators.py` says which record wins). A well the wellbore file gives no operator (a permitted or cancelled location) takes the operator of its drilling application, found by its API in the permit file or by the application number in the wellbore file. A Texas well with no API number (a location drawn from the Commission's hardcopy maps) keeps a NULL operator, and the registry row of `wells_tx` counts the NULLs. |
| `assets` | The registry: one row for each vector source with its format, source CRS, rows, vertex p50, p95 and max, parts, invalid rows, fixes, bounding box, version and path, with table and column comments |
| `silver_watersheds`, `silver_federal_land`, `silver_pipelines`, `silver_roads` | GEOMETRY(4326): `st_transform` from the source CRS, then `st_makevalid` |
| `silver_public_land` | GEOMETRY(4326): public and trust land in one table, with `owner_class` (`BLM`, `Other federal`, `NM State Trust`, `TX PSF (GLO)`, `TX PSF minerals (surface sold)`, `University Lands`), `owner_name`, `name`, `state`, `source` and `acres`. The New Mexico federal rows are those of `silver_federal_land`, so the BLM polygon is the same one; the Texas federal rows come from `bronze_padus_tx` (`silver_federal_land` stays New Mexico only). New Mexico State Trust is the trust surface in the basin window, dissolved by township, range and beneficiary; the Texas rows are the GLO tracts the State owns the surface of and the University Lands sections, with acres measured on the ground. `silver_federal_land` stays as it was: `federal_land_pct`, the complex polygon and the Lakebase federal table read it |
| `wells` | Texas and New Mexico wells in one schema (the field mapping is in `transformations/_prep.py`) |

The BLM surface of New Mexico is dissolved with `st_union_agg` into one multipolygon, `blm_surface_nm`, the largest geometry in `silver_federal_land`. The registry counts vertices and parts of each asset as it enters silver, in its source CRS. Invalid rows are counted in the source before any repair or dissolve, so the BLM features the dissolve repaired show. A feature with no geometry is left out of silver and counted in `fixes`.

5. **tiles** runs `tiles/tiles_task.py` after the pipeline. It writes Delta tables, and each step can run alone (`--var tiles_steps=lod,complex`). `tiles_layers` limits the `lod` step to some layers; the `tiles` step always rebuilds the whole tileset and refuses `tiles_layers`.

| Step | Output |
|---|---|
| `lod` | `lod_watersheds`, `lod_public_land`, `lod_pipelines`, `lod_roads`: each geometry in four bands (z5-7, z8-10, z11-13 and z14 and up the original). A band is simplified with `gbx_st_simplifypreservetopology` (every ring is kept, so a small hole or island stays) at half a screen pixel at the top zoom of its run: 360 / (512 * 2^z) degrees a pixel, times cos(32 deg) for the basin's latitude, which is 0.0023 degrees for band 0 (z7), 0.00029 for band 1 (z10) and 0.000036 for band 2 (z13). A geometry that is not valid after the simplify is repaired with `st_makevalid`. Roads have no band 0 (they start at z9). `lod_watersheds` holds in each band only the HU level that draws from it. Wells are points and have no bands. The step prints, for each band, the geometries repaired and those reduced to nothing, and the Hausdorff distance of the band to the original in pixels at the band's top zoom; it fails when a band is more than 1 pixel away |
| `complex` | `complex_parts`: each geometry of more than 50,000 vertices (the BLM surface; the step looks at every layer of lines and polygons) cut by `gbx_st_subdivide` into parts of at most 256 vertices. `complex_chips`: the H3 cells of resolution 8 that cover each part, from `h3_tessellateaswkb`, with a chip in each border cell |
| `tiles` | The tilesets `naip` (lossy WebP, z12-17) and `hillshade` (lossy grey WebP, z8-14), both in `tiles_webp`, and `slope` (RGBA PNG with alpha, z8-14, in `tiles_png`), from `gbx_rst_xyzpyramid` and `gbx_tiles_write`. The task lists any tile of the raster's outline that is missing, and fails when more than 0.1% of a zoom is |
| `publish` | `<volume>/tiles/vector_basin.pmtiles` from `gbx_tiles_to_pmtiles`, with a check of its header and a check that a sample of its tiles (64 by tile id hash and the largest of each zoom) has the same bytes as the tile table; the task fails if one differs |

The tileset `vector_basin` has six layers: `watersheds`, `public_land`, `pipelines`, `roads`, `wells_density` and `wells`. `public_land` carries `name`, `owner_class`, `owner_name` and `acres`, and the tile property `hero` (1 for the BLM surface, which the map draws in gold). Choices that shape the tiles:

- **The watershed levels draw in their own zooms:** HU4 at z5-7, HU8 at z8-10 and HU12 at z11-15. The three levels are nested, so drawn together they would lie on top of each other.
- **A well carries `status`, `operator`, `spud_year` (a number; the Texas wells have none), `state` and `well_id`, the id only from z12:** the id is different for each well and does not compress; in the densest z9 tile (14,000 wells, with one in two drawn) it would be 340 KB of a 545 KB tile, and the other four properties are 33 KB.
- **Wells are counted below z10 and drawn from z10:** no layer is sampled, so what the map draws at a zoom is all of a layer or a count of all of it. `wells_density` has a hexagon (an H3 cell, resolution 5 at z5-6, 6 at z7, 7 at z8 and 8 at z9-10) for each cell that holds a well, with `n` (every well of the cell) and `d` (wells per square km, the same measure at every resolution); `wells` has a dot for each well from z10. Both are in the z10 tiles, so the map fades the hexagons out as the dots come in. With all 213,057 wells as dots the largest tile was 2.4 MB at z5. The zooms at which a layer changes what it draws are `SWITCHES` in `tiles/_vector.py`, and a test holds the legend of the app to them.
- **A complex polygon is cut along the z7 grid before its pyramid.** A pyramid clips the whole geometry once for each tile in its box, which is about 26 minutes for the BLM surface at z14 and z15. Each piece reaches a tile buffer past its cell and keeps only the tiles of its own cell, so no outline shows at the cut.
- **The tiles are gzipped,** in the table and in the archive: the largest tile is about 220 KB (500 KB uncompressed) and the archive 86 MB (110 MB before).
- **There is one tile table for each tile type,** because a GeoBrix tile table holds one type. The vector tiles are in `tiles_mvt`, the only tile table this task writes. Raster tilesets get a table of their own for each type. The serving step adds a view `tiles` over the per-type tables and the scale tier's `scale_tiles_*` tables, with a `tile_type` column (one builder, `publish_tiles_view` in `tiles/_raster.py`, which every tile task calls; the timelapse is one tileset `naip_lease_a` keyed by the DATE `vintage`, and the view names each year `naip_lease_a_<year>`; `apps/strata/config/tile_catalog.json` lists every tileset and its table, and a test keeps the two equal); until it exists the map reads the tiles from the PMTiles archive on the Volume.
- **These tables are written by the task, not by the pipeline,** so the pipeline update stays short and each step can run again alone.

6. **raster_tiles** runs `tiles/raster_task.py` after `land`, with `transformations/raster.py` and `tiles/_raster.py`. A FILE column is written by a session function a pipeline cannot run, so the rasters are a job task, as in the raster-genie bundle. Each step can run alone (`--var raster_steps=tiles,publish`); `raster_tilesets` limits `tiles` and `publish` to some tilesets.

| Step | Output |
|---|---|
| `derive` | COGs under `<volume>/cogs/` (512-pixel blocks, overviews): `dem_10m` (the nine 3DEP tiles joined and warped to UTM 13N, EPSG:26913), `slope_pct_10m` and `hillshade_10m` (`gbx_rst_slope` with `'percent'` and `gbx_rst_hillshade` on overlapping 1024-pixel tiles of the DEM, written with `gtiff_gbx` and joined by a VRT), `slope_overlay_10m` (`gbx_rst_color_relief` on the tiles of the slope COG with a colour table: coral from a grade of 10, clear below, NoData clear), `nlcd_basin_5070` (the basin window of the CONUS land cover) `naip_<year>_rgb` (the latest NAIP flight over the pad window as RGB, black as NoData) and `naip_<year>_rgb_escarpment` (the same over the escarpment window, Lease B and the 10 km ring of its pad plus about 1 km, so the 3D terrain step has imagery to the edge of the ring; from the newest flight in `raw/naip_change/escarpment/`). A COG that is on the Volume is kept; `raster_force=true` makes them again. A NAIP file outside a year folder (`raw/naip/<year>/`) is refused |
| `rasters` | `rasters`: one row for each NAIP file of every vintage, the DEM, the slope and the NLCD window, with `file` as a FILE EXTERNAL column from `gbx_file_write` |
| `tiles` | The tilesets `naip` (lossy WebP, z12-17, in `tiles_webp`; one tileset over two windows, the pad window and the escarpment lease (Lease B, on the Pecos River breaks), so the 3D terrain of Lease B drapes imagery; the two windows share no z12 web tile), `hillshade` and `slope` (PNG, z8-14, in `tiles_png`) from `gbx_rst_xyzpyramid` and `gbx_tiles_write` |
| `publish` | `<volume>/tiles/naip.pmtiles`, `hillshade.pmtiles` and `slope.pmtiles`, and the view `tiles` over `tiles_mvt`, `tiles_png` and `tiles_webp`, with a `tile_type` column |
| `serving` | The function `aoi_raster_stats(aoi_wkt)`, its latency (the first call and three warm ones, printed) and the table `aoi_raster_stats_preset(aoi_name, metric, value, unit)` for the two preset areas `hero` and `escarpment`, all run on the SQL warehouse (`warehouse_id`): see "A platform restriction" below. The GeoBrix UC functions it calls are installed first in a schema of their own, `<schema>_gbx` (set `gbx_uc_schema` to use another schema that has them): a job session that registers the same names with the Strata schema current cannot replace persistent functions there |
| `check` | Fails the task unless the slope and hillshade COGs agree with `gbx_rst_slope` and `gbx_rst_hillshade` run whole on one window (means within 1%), and the preset statistics agree with the slope COG read with numpy (within 1%, or one pixel). It runs after `serving` |

**relief_tiles** and **lrm_tiles** (after `raster_tiles`) and **rs_tiles** (after `land`) run `tiles/relief_task.py` with `tiles/_relief.py`: shaded relief and remote-sensing views of the leases. GeoBrix does all the pixel work; `tiles/_relief_oracle.py` is the numpy the `check` step compares with. Each tileset is WebP in `tiles_webp`, has `<volume>/tiles/<tileset>.pmtiles`, and one row in `raster_layers` with its GeoBrix call (`gbx_call`, also in the archive's metadata and the table comment).

| Tileset | Task | Zooms | What |
|---|---|---|---|
| `relief` | `relief_tiles` | 8-16 | The 3DEP 1 m DEM over the escarpment window (`dem1m` step: `raw/dem1m_escarpment/`): `gbx_rst_hillshade(dem, 315, 35, 1, NULL, NULL, 'multidirectional')` (the scale from the UTM CRS: metres over metres) times `gbx_rst_color_relief(dem, <hypsometric table>)`, band by band with `gbx_rst_mapalgebra` |
| `relief_basin` | `relief_tiles` | 8-12 | The same on the 10 m basin DEM |
| `relief_naip` | `relief_tiles` | 10-16 | The escarpment NAIP picture on the 1 m DEM grid (`gbx_rst_align_to`) times the same hillshade |
| `cir_2012`, `cir_2024` | `rs_tiles` | 10-16 | NAIP bands 4, 1, 2 as red, green and blue (`gbx_rst_mapalgebra` with a linear stretch from the 2nd to the 98th percentile of `gbx_rst_histogram`, `gbx_rst_frombands`), over Lease A and Lease B and 1 km around each, at 1 m |
| `ndvi_2012`, `ndvi_2024` | `rs_tiles` | 10-16 | `gbx_rst_ndvi(tile, 1, 4)` through a colour ramp (`gbx_rst_color_relief`), over the same windows |
| `lrm`, `lrm_naip` | `lrm_tiles` | 14-17 | Lease A's local relief: the 3DEP 1 m DEM (`raw/dem1m_lease_a/`, both states' tiles on the TX/NM line) less its 30 m average (`grid_warp`, average), taken back to 1 m with `gbx_rst_resample_to_res` (bilinear) and subtracted with `gbx_rst_mapalgebra`, through a ramp in metres (`gbx_rst_color_relief`; the stops are the archive metadata's `legend`) times the multidirectional hillshade; `lrm_naip` multiplies NAIP 2024 by that colour (its pale middle, within 0.1 m, leaves the photo as it is). Each tile is clipped to its own part of the grid (`gbx_rst_clip`) so tiles join with no seam |

`relief_steps` picks the steps (`dem1m`, `derive`, `tiles`, `publish`, `check`), `relief_layers` the tilesets of `relief_tiles`, `relief_force=true` makes the COGs under `<volume>/cogs/relief/` again. `check` fails the task unless GeoBrix's hillshade of a 600 m square of Lease B is within one grey level of the oracle's multidirectional hillshade on 99% of its pixels (and the single-sun hillshade is not), the relief COG is the oracle's colour times its shade within 3 levels, each CIR band follows its NAIP band (4, 1, 2) best and with r over 0.9 (an RGB picture fails the same test), the NDVI over each lease lies in [-1, 1] with its mean within 0.01 of the oracle's and the ramp's colours, and every tile of every zoom that meets a lease is there and opaque inside it.

**tile_meta** (after `emit_tiles`) runs `tiles/meta_task.py`: it sets the metadata of every tileset of every tile table in the schema with a tileset column (found by its `gbx.tiles.*` properties: `tiles_webp`, `tiles_png`, `tiles_mvt`, `tiles_terrain` and the scale tier's `scale_tiles_*`) from the tileset's published archive, with `gbx_tiles_set_metadata`, and renders and writes no tile. A time-keyed table's tileset takes its newest slice's archive; a tileset with no archive keeps its own keys, or, alone in its table, takes the keys its only writer set. Each tileset keeps its own name, description, attribution, GeoBrix calls and legend (`gbx.tiles.ts.<tileset>.<key>`). The task fails before any change when a tileset has no archive, and after it unless each tileset reads its own keys.

Choices that shape the rasters:

- **Slope is a percent grade,** rise over run times 100, so a 15% slope climbs 15 m in 100 m. GeoBrix computes it: a DEM over the 64 MiB a Serverless task decodes is cut by `gbx_rst_tooverlappingtiles` into 1024-pixel tiles that overlap by 11 pixels (a 3x3 kernel needs 1), `gbx_rst_slope(tile, 'percent', 1.0, 1.0)` and `gbx_rst_hillshade` run on each, and a VRT joins them. The edge pixels of a tile are NoData and the VRT skips NoData, so the neighbouring tile fills the overlap and only the outer edge of the DEM is NoData. `tests/terrain_oracle.py` is a numpy form of the same method and of the overlay, used only by the tests (equal to 0.005 percentage points, the same area of a grade of 10 or more). One comparison is used everywhere (`>=`): a grade of 10 itself is steep, in the SQL, the colour table, the oracle and the check. The 3DEP merge stays in rasterio, because it is a bilinear warp of nine files onto one fixed UTM grid: `gbx_rst_transformcrs` takes the nearest pixel, and no GeoBrix function warps a set of files to a target grid.
- **Both NAIP vintages are in `rasters`, and only the latest is tiled.** A web tile maps a fourth band to transparency, so the tiles are made from an RGB picture with its own alpha band, not from the four-band files.
- **The NLCD file has no authority code.** Its CRS is an Albers equal-area on the WGS 84 datum named `AEA WGS84`. GeoBrix reads it as WKT (`authority_srid_of` gives no SRID), so the window is warped to EPSG:5070 (NAD 83, the same Albers parameters) with nearest-neighbour at 30 m, and `rasters.source_crs` and `note` record it.
- **A pyramid is split by tile.** The renderer decodes the window of a virtual tile, and a Serverless task allows 64 MiB: a whole raster over that is refused with a Fix that names the windows (before the 0.6.1 wheel it gave no rows). So the basin is rendered from windows: one job for each tile of z11 (z15 for NAIP) reads its window and renders the zooms from there up, keeping only the tiles inside its parent, and one job reads the whole raster from an overview for the zooms above. The sharding also runs the 222 jobs in parallel.
- **The hillshade is WebP, not PNG,** to keep the archive small: grey, lossy, 345 MB as PNG. The slope overlay stays PNG because its alpha must be exact.
- **`aoi_raster_stats` is a UC SQL function** (`serving/sql/aoi_raster_stats.sql`) with `slope_gt_10pct_acres`, `disturbed_acres` (NLCD classes 21 to 24 plus barren class 31, as a proxy for a cleared pad), `mean_slope_pct` and three elevation metrics. It reads a window of each raster with `gbx_rst_fromfile`, at a coarser resolution when the AOI is large, and returns 0 for an AOI the rasters do not cover. It is for drawn areas and takes 15 to 30 s on a warehouse (a UC Python function starts a sandbox). **`aoi_raster_stats_preset`** holds the same metrics for the two preset areas (`HERO_AOI_WKT`, flat, and `ESCARPMENT_AOI_WKT`, at the foot of the Delaware Mountains, about a quarter of it over a 10% grade), computed once. It is a plain managed table with no FILE column, so Lakehouse//RT (Public Preview) and an app read it with a `SELECT`. Lakehouse//RT (Public Preview) cannot run the function itself: RT refuses a table with a FILE column, and a Python UDF that reads a Volume.
- **A platform restriction: the UC functions are created and called on a SQL warehouse, not in the job.** Unity Catalog refuses to create a function that reads a FILE column from a Spark Connect job session (Serverless environment 6), with `[FILE_ACCESS_IN_CATALOG_OBJECT.READ] File access in the view or function `<catalog>`.`<schema>`.`gbx__fromfile_window` is limited to reading BLOBs. Its definition uses `cast` to read a FILE that is not known to be a BLOB. SQLSTATE: 0A000`. It also refuses to call one from that session. The task takes the statements of a dry run (`gbx.uc.install(..., dry_run=True)`) and runs them on the warehouse. On Databricks SQL 2026.49 and later a warehouse also refuses the create and the call of `gbx_rst_fromfile`: the install skips it with one `SKIPPED` line. `aoi_raster_stats`, `raster_values_at_points`, `screen_aoi` and `wells_on_slope` read through `gbx_rst_fromfile`: where it is not in the schema or the warehouse refuses it, the raster, serving, check and Genie steps skip them with one `SKIPPED` line each. They need a SQL warehouse pinned to Databricks SQL 2026.48: see [Known limitations in 0.6.1](https://databrickslabs.github.io/geobrix/docs/release-notes/0-6-1/changes#pin-warehouse) for how to pin one. For the run workspace: pass a `warehouse_id`.

7. **Telemetry** is the live gauge feed. The app sends recorded USGS readings through Zerobus into a Delta table; a small pipeline turns them into a silver table with a GEOMETRY and a table of the latest reading of each gauge.

| Piece | What it does |
|---|---|
| `telemetry_setup` (task) | `ingest/raw_table.py` creates `telemetry_raw(gauge_id STRING, ts TIMESTAMP, payload VARIANT, ingested_at TIMESTAMP)`, the Zerobus target. It is not a dataset of the pipeline, because Zerobus writes into it directly. Run it before the first update of the pipeline |
| `replay_fixture` (task) | `replay/build_replay.py` reads `raw/usgs_water/` and writes `<volume>/replay/usgs_<date>.jsonl`: one JSON line `{gauge_id, ts, lon, lat, parameter, unit, value, site_name}` for each reading, sorted by `ts`. Each site gives one parameter (discharge, else gage height, and so on: the first that has a reading in the window), the last `replay_hours` hours, one reading in each `replay_step_minutes`. The app replays this file |
| `strata_lf_telemetry` (pipeline) | `transformations/telemetry.py`. The streaming table `telemetry` reads `telemetry_raw` and has `value`, `unit`, `parameter` and `site_name` from the VARIANT payload (`payload:value::double`), and `geom` as `GEOMETRY(4326)` from `payload:lon` and `payload:lat`. `telemetry_rejects` holds the rows whose payload has a wrong field. `gauges_latest(gauge_id, ts, value, trend, geom)` is a materialized view of the newest reading of each gauge. The pipeline needs no wheel |
| `strata_lf_telemetry_grant` (job) | Run once after the app is deployed: it grants the app's service principal `MODIFY` and `SELECT` on `telemetry_raw` and `SELECT` on `gauges_latest`. The application id is asked of the app (`app_name`), so it is not in the bundle. It fails, naming the table, when `gauges_latest` does not exist yet |

- **`ts` is the time the producer sent the reading;** `source_ts` is the time the gauge recorded it, from `payload:source_ts`. A reading without `source_ts` counts from `ts`.
- **`ingested_at` is nullable and the producer sends it** (the send time). Zerobus refuses a table with a column default, so the table cannot stamp it. `telemetry.ingested_at` is the sent value, and the time the Delta file of the row landed (`_metadata.file_modification_time`, to the second) when it is null.
- **A wrong payload field does not stop the stream.** A `value`, `lon` or `lat` that is text, nested or not finite, a `lon` outside -180 to 180, a `lat` outside -90 to 90, a `source_ts` that is no time, or a null `gauge_id` sends the row to `telemetry_rejects` (with `reason` naming the fields and the raw payload) and leaves it out of `telemetry`. A field that is missing, or JSON null, is not wrong: it is null in the silver row (no `geom` without both `lon` and `lat`).
- **`trend` is rising, falling or flat over 24 hours.** It is the sign of the least-squares slope of value on the gauge time. The slope counts as flat when it is under 1 percent of the 24 hour mean in a day. A gauge with fewer than two readings has no trend (null). For a gauge of the replay file (the newest `replay/usgs_<date>.jsonl`, the file the app sends) the trend is taken from the file's own 24 hours, so it is the same whatever part of the file has been replayed, and the screening and Genie answers that count falling gauges do not move between runs; the newest reading and its position stay live. A gauge that is not in the file is judged over the 24 hours up to its newest row.
- **Resetting the demo:** `DELETE FROM telemetry_raw` does not stop the stream (the pipeline reads with `skipChangeCommits`). `telemetry` keeps its old rows until a full refresh of that table. A table that is dropped and made again also needs that full refresh, because the stream followed the old table. A full refresh of the pipeline leaves `telemetry_raw` as it is. A table made earlier with a column default must be dropped and made again: `CREATE TABLE IF NOT EXISTS` does not change it.
- **The app's live dots read `telemetry_raw` directly** and join `gauges_latest` for the trend, so the query fails, and the dots go dark, while `gauges_latest` does not exist. Run one pipeline update before the telemetry act.

Runbook, in this order:

1. **Set up.** `bash scripts/commands/gbx-test-sdp.sh --bundle examples/notebooks/strata/lakeflow --profile <profile> --only verify,land,telemetry_setup,replay_fixture --no-table-check` (the land task keeps a young copy of each source, so it is quick on a second run). This makes `telemetry_raw` and `<volume>/replay/usgs_<date>.jsonl`.
2. **One telemetry update.** `databricks bundle run strata_lf_telemetry --profile <profile>` (about 90 seconds on Serverless, most of it start-up). It makes `telemetry`, `telemetry_rejects` and `gauges_latest`, so the app's query has all its tables.
3. **Deploy the app** (`gbx:app:deploy`, see `examples/apps/strata`).
4. **Grant.** `databricks bundle run strata_lf_telemetry_grant --profile <profile>`. It fails, naming the table, if step 2 did not run. The deployer must own `telemetry_raw` and `gauges_latest` (or hold `MANAGE`); the two `USE` grants are skipped with a note when it cannot make them.
5. **The telemetry act.** Start the replay in the app. The dots light as each row lands (about 5 seconds). The newest reading follows the next update of the pipeline; the trend of a replayed gauge is the replay file's.

For the live act, run the pipeline continuously, so `telemetry` follows a few seconds after Zerobus (7 to 13 seconds in a measured run) and `gauges_latest` within a minute or two. Both targets keep `telemetry_continuous` at `false`, because a continuous Serverless pipeline bills until it is stopped:

```bash
# 15 to 30 minutes before the act: deploy as continuous. A continuous pipeline starts at deploy.
databricks bundle deploy -t run --var telemetry_continuous=true --profile <profile>
# a pipeline that was stopped starts again with the run; "An active update already exists" means the deploy has started it
databricks bundle run strata_lf_telemetry -t run --var telemetry_continuous=true --profile <profile>
# afterwards: stop it, and check that its state is IDLE
databricks pipelines stop <pipeline id> --profile <profile>
```

A job task cannot start an update of a continuous pipeline, so the pipeline is not a task of `strata_lf_job`. A later `bundle deploy` without the variable sets the pipeline back to triggered and does not start it (checked: state `IDLE`, not continuous). The app's dots do not need the pipeline (only the trend and the history do), so a stopped pipeline does not break the act.

8. **serving** runs `serving/serving_task.py` after `tiles` and `raster_tiles`. It needs `gauges_latest`, so run one telemetry update first. The same functions are served by three engines. Each step can run alone (`--var serving_steps=comments,check`).

| Engine | What it serves | How the app calls it |
|---|---|---|
| DBSQL | `screen_aoi(aoi_wkt, aoi_name)`, `wells_on_slope(aoi_wkt, min_slope_pct)` and `steep_wells_by_watershed(min_slope_pct)`: joins, tessellation and a raster read | `SELECT metric, value, unit, detail FROM <catalog>.<schema>.screen_aoi(:aoi_wkt)` |
| Lakehouse//RT (Public Preview) | The lookups: `assets_near(lon, lat, radius_m)`, `latest_readings(aoi_wkt)`, `tile(tileset, z, x, y)`, and the `tiles` view by `tile_id` | `SELECT * FROM <catalog>.<schema>.assets_near(:lon, :lat, :radius_m)` |
| Lakebase | WKB copies of the wells, the federal land and the HUC-12 watersheds (synced tables `wells_sync`, `federal_land_sync`, `aoi_watersheds_sync`) and the native tables `saved_aoi` and `annotation` | `ST_Intersects(ST_SetSRID(ST_GeomFromWKB(w.wkb), 4326), a.geom)` |

- **`serving/sql/*.sql` are the function bodies.** Each is one `CREATE OR REPLACE FUNCTION` with double-brace names that `serving/_gold.py` fills: the tables, and the product spatial functions. A host test fills the same file with shapely stand-ins and compares every number with an oracle computed in Python from the same rows (`tests/test_screening.py`); the `check` step does the same on the workspace. The file `screen_aoi.sql` has the join rules in its header.
- **`screen_aoi` joins the complex polygon through its H3 cells.** The area is tessellated to resolution 8, the cells are joined to `complex_chips` on the cell id, and only a cell that is an edge cell of both gets an `st_intersection`. The rest of the federal land is intersected directly. The metrics are `wells_total`, `wells_tx`, `wells_nm`, `wells_<status>` (with the Texas and New Mexico split in `detail`), `pipeline_km`, `federal_land_pct`, `roads_km`, `watersheds_hu12`, `gauges_in_watersheds`, `gauges_falling` and the six raster metrics. An area that is outside the data, has no area, or is not valid WKT gives 0 for each: it never raises. A bowtie is repaired with `st_makevalid`.
- **The raster metrics of a preset come from a table.** `aoi_name` `hero` or `escarpment` reads `aoi_raster_stats_preset`, so the call returns in about 2 s. With no name, the exact polygon of a preset (`st_equals`) is read as that preset too. Any other area calls `aoi_raster_stats` (about 15 s warm, 30 to 55 s cold). The function's argument is NULL for a preset, so the raster function returns at once. A name always wins over the polygon: pass the name only with that preset's own polygon.
- **The raster read is sized from the box of the area, in powers of two of the pixel size.** The read window is the box of the area, so a bowtie or a long diagonal needs the box's pixel size. A request between two overviews of a COG is served from the finer one, so the size is rounded up to the next power of two of the raster's own. An area of a few thousand square kilometres therefore reads at an overview and answers, and never trips the read cap.
- **`wells_on_slope` and `steep_wells_by_watershed` are the tables behind the agent question** ("wells on slopes over 10% inside watersheds whose gauges are falling"). `wells_on_slope` samples the slope raster at every well in an area in one call (`gbx_rst_samplepoints`) and gives the HUC-12 watershed and the number of falling gauges in it. `steep_wells_by_watershed` takes no area: it is the basin-wide form, one row for each watershed with a falling gauge and how many of its wells are on a steep slope. It reads the table `wells_slope` (the slope at each well at the raster's own 10 m, made once by the `wells_slope` step with one `gbx_rst_samplepoints` call for the wells of each 0.1 degree cell), because one slope window for each watershed does not fit the memory of a small warehouse. The `check` step compares `wells_slope` with `gbx_rst_sample` of each well at full resolution, and with what `wells_on_slope` reads, well for well. Over a wide area `wells_on_slope` reads an overview, so there its slopes can differ from `wells_slope`. `wells_on_slope` sizes the window it reads with the same expression as `aoi_raster_stats` (`read_res_sql` in `transformations/raster.py`), so a wide or sparse area never trips the read cap.
- **`assets_near` and `tile` run on RT:** H3 cells first (`wells_h3`, clustered by cell, resolution 9), then `st_distancesphere`; the tile id is the PMTiles Hilbert id worked out in plain SQL (equal to `gbx_tile_id` at every zoom, tested), so no Python function is called. Lakehouse//RT (Public Preview) can read the `tiles` view (a `UNION ALL` of the three tile tables), so the app looks tiles up on the view by `tile_id` and needs no per-table fallback.
- **Lakebase carries WKB and rebuilds the geometry in Postgres.** A synced table cannot hold GEOMETRY, and a generated column is dropped when the table is synced again, so each synced table has a view (`wells_geo`, `federal_land_geo`, `aoi_watersheds_geo`) and an expression GiST index on `ST_SetSRID(ST_GeomFromWKB(wkb), 4326)`, which is the expression the app queries. `saved_aoi.geom` is `geometry(Geometry, 4326)`: a polygon or a multipolygon. A re-sync swaps the Postgres table, so it can drop the view or the expression index on `wells_sync`: the serving run (the `lakebase` step) creates them again each time, and the `check` step fails, naming the missing one, if either is gone.
- **The project and its catalog are made when missing.** The `lakebase` step creates the Lakebase project (`lakebase_project`) and the Unity Catalog catalog over its database (`lakebase_catalog`, default `<schema>_lb`), or reuses them, and prints which. Some workspaces tag new catalogs for removal; a redeploy recreates the Lakebase catalog.
- **Comments and tags.** Every table and column the functions and the agent use has a comment, and each table has the tag `strata_asset_class` (`vector`, `raster`, `telemetry` or `semi_structured`; Unity Catalog does not allow a dot in a tag key).
- **`measure`** runs each engine 5 times, warm, and keeps the medians in `<schema>.engine_latency`.

9. **genie** runs `genie/genie_task.py` after `serving`: it creates or updates the Genie space (`genie/_space.py`: the tables, the functions, the instructions, which name each lease and say that a question with no lease is about the basin, six example queries, and the two GeoBrix raster functions `gbx_rst_fromfile` and `gbx_rst_samplepoints` of the GeoBrix schema for a raster value at points, with the rules for calling them: once for each covering file, never for each row; the instructions also say to call `aoi_raster_stats` once for each area, to prefilter a distance join, and to measure the distance of a patch from its centroid), asks it the agent question for Lease A: basin floor (the hero area), Lease B: Pecos breaks and the whole basin, and keeps what it wrote and answered in `<schema>.genie_answers`. It prints the space id: set `genie_space_id` to it for the app.

Runbook for the gold layer, after the telemetry runbook above and the app deploy:

1. `bash scripts/commands/gbx-test-sdp.sh --bundle examples/notebooks/strata/lakeflow --profile <profile> --job strata_lf_job --only serving,genie --no-table-check` (`serving_steps=measure` adds the latency run).
2. Deploy the app with `lakebase_branch`, `lakebase_database` and `genie_space_id` in the override.
3. **Grant:** `databricks bundle run strata_lf_serving_grant --profile <profile>`. It looks for everything it grants first (the Unity Catalog tables and functions, then the Postgres role, tables and views) and fails, naming what is missing, before it grants any of it. Steps that only read (`check`, `measure`, the grant job) never make a Lakebase project: a project name that does not exist is an error naming `lakebase_project`. It grants `SELECT` and `EXECUTE` in Unity Catalog (the two GeoBrix functions the Genie space attaches by name, and the GeoBrix schema's helpers), then the Postgres privileges, and checks each. The people who ask the Genie space (`genie_users`, a comma list of emails or a group) get `USE SCHEMA` and `EXECUTE` on the GeoBrix schema; their reads of the Strata tables are the catalog's own grants. The Postgres role of the app exists after the app is deployed with its `postgres` resource.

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

### A workspace from nothing: the run target

The `run` target brings the whole demo up on an empty workspace with one deploy and one job run. [`../PRESENTER.md`](../PRESENTER.md) is the runbook around it.

```bash
# once per wheel: stage the env6 wheel on a Volume of the workspace, and point gbx_wheel at it in the override
bash scripts/commands/gbx-data-stage-wheel.sh --env 6 --dest /Volumes/<catalog>/geobrix/sample-data/<folder> --profile <profile>
# once per change of the app's drawer sources: they are built from the repo, and are not committed
pnpm --dir examples/apps/strata install && pnpm --dir examples/apps/strata extract
cd examples/notebooks/strata/lakeflow
databricks bundle deploy -t run
databricks bundle run strata_lf_setup -t run
```

| Made by | What |
|---|---|
| the deploy | The SQL warehouse `strata-sql` (serverless, 2X-Small, auto-stop 10 minutes), the jobs and pipelines, and a copy of the app's source (`sync.paths` takes `examples/apps/strata` along) |
| `strata_lf_setup` | `objects`: the schema and the Volume. `uc_deps` (with `gbx_uc_deps: volume`, the run target's): the wheels the GeoBrix UC functions install from, staged beside the env wheel, for a SQL warehouse sandbox that cannot reach PyPI. `telemetry_setup` and `telemetry_first`: `telemetry_raw` and an empty `gauges_latest`, which the gold functions read. `data`: all of `strata_lf_job` (land, both pipelines, tiles, rasters, terrain, change, serving with the Lakebase project and catalog, Genie, scale_stats). `seed`: the replay file's readings in `telemetry_raw` at the times they were recorded, so the gauges have their trends (the app's dots read the last hour and stay dark). `telemetry` and `genie_ask`: the gauges and the agent's answers again. `app`: the app, created or updated from `examples/apps/strata/databricks.yml` with the ids the run made, deployed and running. `serving_grant` and `telemetry_grant`: the grant jobs. `preshow`: the pre-show check |

Every step is idempotent, so a second run reuses what is there; a Lakebase catalog that a workspace cleanup removed is made again by the same run. A step the run cannot do is named, with its Fix, by the pre-show check:

- **No new catalog.** The run target keeps the Lakebase synced tables in the schema `strata_lb` of the run catalog (`lakebase_catalog: geospatial_catalog`, `lakebase_schema: strata_lb`), and every Postgres object (`saved_aoi`, `annotation`, the geometry views and indexes, the app's grants) in the Postgres schema of the same name. So the presenter needs `CREATE SCHEMA` on that catalog, not `CREATE CATALOG` on the metastore. The dev target keeps a Lakebase catalog (`<schema>_lb`) and `public`; that form needs `CREATE CATALOG` once.
- **The wheel.** A job's environment installs the wheel from a Volume before the job's first task runs, so the wheel is staged first, from the presenter's machine.
- **The recordings.** A recording made on another workspace is copied to `<volume>/recordings/<name>`. A job runs inside one workspace and cannot read another's Volume.
- **The Railroad Commission's bulk files on a fresh workspace (a known limitation).** `rrc_wellbore`, `rrc_p5` and `rrc_permits` are published only on `mft.rrc.texas.gov`; the Commission has no second endpoint for them (its GIS map server carries well locations, not operators or permits). That host refuses some cloud address ranges: from a Serverless task on one workspace the TCP connection opened and the host closed the TLS handshake (`SSLEOFError: UNEXPECTED_EOF_WHILE_READING`), while the same links answered 200 from a laptop and from another workspace. So on a workspace whose `land:rrc_*` pre-show rows read `unreachable at tls`, the three files are a prerequisite, staged once by hand from any machine that reaches the host:

```bash
# on a machine that reaches mft.rrc.texas.gov: the three files land in raw/<source>/ of a workspace that has them, or download them
# from the Commission's page (https://www.rrc.texas.gov/resource-center/research/data-sets-available-for-download/)
for f in rrc_wellbore/OG_WELLBORE_EWA_Report_<date>.csv rrc_p5/orf850.txt.gz rrc_permits/daf802.txt.gz; do
  databricks fs mkdir dbfs:/Volumes/<catalog>/strata/data/raw/$(dirname $f) -p <run profile>
  databricks fs cp ./$f dbfs:/Volumes/<catalog>/strata/data/raw/$f -p <run profile>
done
```

  Then run the setup again. The Volume is the record, so the land task adopts a valid copy it finds there; when the copy is older than `max_age_days` it tries the publisher again, and a fetch that fails keeps the copy as `stale` without failing the run. The pre-show check has one `land:<source>` row per source: reachable (and by which endpoint), or the stage that failed with one line of evidence (`dns`, `tcp`, `tls` or `http`) and what the Volume holds. A publisher that is down (ScienceBase on 2026-12-13: TLS open, no answer within 20 s) gets the same treatment unless the source has a second endpoint.
- **Lakehouse//RT (Public Preview).** Where the workspace offers the `REALTIME` warehouse type, add the warehouse to the run target of the override (its id is then known at deploy, as the SQL warehouse's is):

```yaml
targets:
  run:
    resources:
      sql_warehouses:
        strata_rt: {name: strata-rt, warehouse_type: REALTIME, enable_serverless_compute: true, cluster_size: Small, auto_stop_mins: 10}
    variables:
      rt_warehouse_id: ${resources.sql_warehouses.strata_rt.id}
      rt_recording: none
```

Where it does not, set `rt_recording` to a recording made where RT runs. The app then answers the RT calls (the lookup burst, the RT tiles, an RT screening read) from that recording, and every other step stays live. An RT tile the recording lacks is read from the Volume and marked as a fallback.

Two more jobs, both without the wheel so they start in seconds:

- `strata_lf_preshow`: one line per dependency (the SQL warehouse, which it starts and waits for, RT or its recording, Lakebase, Zerobus, the app, the grants of its service principal, the Genie space, the tile archives, the recordings, the gauges, the age of the data), `GREEN`, `AMBER` or `RED`, a `Fix:` line under each red. A source whose publisher cannot be reached is `AMBER` when the Volume holds a valid copy (the row names the copy's age) and `RED` only when it holds none. After the warehouses and Lakebase read their tiles, the same tiles are read through the app's own tile route with the fallback off (`app_dbsql`, `app_rt`, `app_lakebase`), so the app's engines are warm too, and the app's caches are then emptied. It fails while anything is red. Managed MCP is listed as `INFO`: the talk does not use it. Then the Genie space is asked for questions to recommend on four map steps (`genie_recommends <step>`). Each suggestion is asked once, and up to three that return rows are kept: not a clarification, not a repeat of a validated question, at most 500 rows, not a zero. The result is written to `<volume>/genie/recommends.json`, which the app reads. The rows are `GREEN` or `AMBER`, never `RED`. `preshow_steps` runs `checks` or `genie_recommends` alone.
- `strata_lf_reset`: back to the opening state. It deletes the readings the app sent (`telemetry_raw` rows with `ingested_at`; the seeded history stays), every saved area and annotation in Lakebase, and stops the app's replay so the next start sends the file from its first line.

**What a cleanup can remove, and how it comes back.** Everything lives under the run catalog's `strata` schema (tables, the `data` Volume, the `strata_gbx` functions) and the Lakebase project `strata`, whose synced tables are in the schema `strata_lb` of the same catalog (a Lakebase catalog `strata_lb` in the dev form). A cleanup that drops the Lakebase schema or catalog, the app or the warehouse is undone by `databricks bundle deploy -t run` and a run of `strata_lf_setup`. The land task keeps a valid copy of each source, so a second setup run skips the downloads.

## Variables

| Variable | Default | Meaning |
|---|---|---|
| `catalog` | `geospatial_docs` | Unity Catalog catalog |
| `schema` | `strata` | Schema for every table |
| `volume` | `data` | Volume for raw files and tile archives |
| `warehouse_id` | empty | SQL warehouse; empty runs the check's SQL on the task |
| `rt_warehouse_id` | empty | The Lakehouse//RT (Public Preview) warehouse |
| `lakebase_project` | `strata` | Lakebase project; the serving task makes it when it is missing |
| `lakebase_branch` | empty | Lakebase branch (`projects/<project>/branches/<branch>`); empty is the project's default branch |
| `lakebase_database` | empty | Lakebase database (`.../databases/<database>`); empty is the branch's first |
| `lakebase_catalog` | empty | Unity Catalog catalog over the Lakebase database; empty is `<schema>_lb`. With `lakebase_schema`, a standard catalog that holds the synced tables |
| `lakebase_schema` | empty | A schema of `lakebase_catalog` for the synced tables and every Postgres object; empty is a Lakebase catalog and `public`. The run target sets `strata_lb` |
| `serving_steps` | empty | Steps of `serving` (`gold`, `functions`, `comments`, `rt`, `lakebase`, `check`, `measure`); empty runs all but `measure` |
| `genie_steps` | empty | Steps of `genie` (`seed`, `ask`); empty runs both |
| `preshow_steps` | empty | Steps of the pre-show (`checks`, `genie_recommends`); empty runs both, in that order |
| `genie_space_id` | empty | Genie space over the Strata tables |
| `genie_users` | empty | Users or groups that ask the Genie space (comma list): the grant job gives them `EXECUTE` on the GeoBrix functions the space attaches |
| `region` | empty | Cloud region for the Zerobus endpoint; empty uses the metastore region |
| `zerobus_endpoint` | empty | Full Zerobus host; empty builds it from the workspace id and the region |
| `land_sources` | empty | Comma list of sources the land task stages; empty stages all |
| `max_age_days` | `7` | A valid copy younger than this is kept, not fetched again |
| `land_force` | `false` | `true` fetches every source the land task runs, whatever its copy's age |
| `raster_steps` | empty | Steps of `raster_tiles` (`derive`, `rasters`, `tiles`, `publish`, `serving`, `check`); empty runs every step |
| `raster_tilesets` | empty | Tilesets of `raster_tiles` (`naip`, `hillshade`, `slope`); empty takes all |
| `raster_force` | `false` | `true` makes the raster COGs again, whatever is on the Volume |
| `telemetry_continuous` | `false` | `true` runs the telemetry pipeline continuously; otherwise it runs an update when you start one |
| `replay_hours` | `24` | Hours of readings, back from the newest, that the replay file holds |
| `replay_step_minutes` | `30` | The replay file keeps one reading of a gauge in this many minutes |
| `app_name` | `strata` | The Databricks App whose service principal the grant job grants |
| `gbx_uc_schema` | empty | The `catalog.schema` that already has the GeoBrix UC functions; empty installs them in `<schema>_gbx` |
| `gbx_wheel` | the staged env6 wheel | The GeoBrix wheel the tasks install |
| `terrain_steps` | empty | Steps of `terrain_tiles` (`terrain`, `terrain_publish`, `terrain_check`, `viewshed`, `contours`, `products`, `view`); empty runs `terrain`, `viewshed`, `contours`, `products` and `view` |
| `change_steps` | empty | Steps of `change` (`derive`, `polygons`, `tiles`, `publish`, `check`); empty runs all |
| `emit_secret_scope` | empty | The secret of an Earthdata Login token for the methane layer: `<catalog>.<schema>` of a Unity Catalog secret, or a secret scope. Empty skips the EMIT tasks with a message and a Fix |
| `emit_secret_key` | empty | The name of that secret. Set both in a git-ignored override, on the workspace that holds the secret |
| `emit_near_km` | `1` | A well or pad within this many km of a plume outline is near it |
| `emit_steps` | empty | Steps of `emit_tiles` (`derive`, `near`, `tiles`, `publish`, `check`); empty runs all |
| `emit_force` | `false` | `true` makes the `emit_tiles` COGs again, whatever is on the Volume |
| `relief_steps` | empty | Steps of `relief_tiles` and `rs_tiles` (`dem1m`, `derive`, `tiles`, `publish`, `check`); empty runs all |
| `relief_force` | `false` | `true` makes the relief and remote-sensing COGs again, whatever is on the Volume |
| `relief_layers` | `relief,relief_basin,relief_naip` | Tilesets of `relief_tiles` |
| `scale_steps` | empty | Steps of `scale_stats` (`stats`, `runs`); empty runs both |
| `scale` | `hero` | The data tier: `hero`, `core` or `core_all` (held). See Scale tiers |
| `scale_force` | `false` | `true` makes a scale part fetch every file again, whatever is on the Volume |
| `app_source_path` | empty | The workspace folder the setup job deploys the app from; the run target sets it to the bundle's copy of the app |
| `rt_recording` | `none` | A recording that answers the app's Lakehouse//RT (Public Preview) calls on a workspace without RT; `none` (the default; never empty, an app takes no env var without a value) runs RT live |
| `show_recordings` | empty | Comma list of the recordings the pre-show check looks for in `<volume>/recordings` |
| `private_content` | `0` | `1` serves the app's optional private content file; only a git-ignored override sets it |
| `usgs_api_key_secret` | `strata/usgs-api-key` | The secret (scope/key) with the USGS Water Data API key of the land task's `usgs_water` source and the telemetry backfill (1,000 requests an hour). Empty or missing: anonymous, at the shared limit |

## Methane (EMIT)

NASA EMIT L2B plume complexes over the basin (`EMITL2BCH4PLM`: for each complex a 60 m COG of the enhancement in ppm m and a GeoJSON outline with
JPL's rate estimate; about 155 complexes and 5 MB). The CMR search needs no login; the download needs an Earthdata Login token, which is read at run time
from the secret the two variables name (never written to a file or a log). Without it the layer is skipped and the rest of the run is unchanged:

- `land_emit` stages `raw/emit/` (the one source `land` leaves to its own task; it also installs `earthaccess`). With no secret it prints why, with a Fix, and succeeds.
- the pipeline's `bronze_emit_plumes` and `silver_emit_plumes` hold the outlines as GEOMETRY(4326); they are empty tables when nothing was landed.
- `emit_tiles` makes `emit_plumes` (a row for each plume with the wells and pads within `emit_near_km`) and `emit_plume_assets` (the pairs), the tilesets
  `emit_ch4` (PNG, ppm m) and `emit_plumes` (MVT), and their PMTiles. The pre-show check has an `emit` row: info without a secret, red when a named secret, the plumes or the archives are missing.

## Scale tiers

**Scale tiers.** The bundle defaults to `scale: hero`: one lease-sized window (about 4 GB of imagery, a few dollars, about 30 minutes). Set `scale: core` for Loving and Ward counties: NAIP 2012 and 2024 (59 GB), 3DEP 1 m terrain (19 GB), Overture buildings and roads for Texas and New Mexico, all Texas and New Mexico wells and pipelines, and the federal and state leases. On Serverless it takes about 4 to 6 hours and costs about $70 to $140 in compute (list price, $0.45 per DBU) plus about $3 a month for the roughly 130 GB on a Volume. Set `scale: core_all` for every NAIP vintage from 2012 to 2024 over the same counties: about 380 GB, 8 to 12 hours, about $35 to $110 for the data, tiles and terrain plus about $50 to $90 per pair of vintages for change detection (two pairs by default), and about $9 a month. The seven-county footprint is 4.3 TB of NAIP and is not offered.

The tier is landed by its own job, `strata_lf_scale`, which carries the tag `strata_scale=a` so its bill can be read from `system.billing.usage` by tag. At the default `hero` every task of it prints that it adds nothing, so a run of it on a fresh deploy costs nothing. `core_all` is held: its task refuses it.

| Task | What it does | Parts |
|---|---|---|
| `scale_manifest` | Builds `scale_manifest` once: the county polygons (Census TIGERweb), the NAIP files over them with each file's content length, the 3DEP 1 m tiles over them. The parts read the table and list nothing on the Volume. | 1 |
| `scale_naip_p1` to `p4` | `NaipDownloader.download(whole=True, items=, part=)`: the whole COGs, 16 files at once, to `raw/scale/naip/<year>/`. Each file is checked locally and written whole to the Volume, with a manifest. | 4, about 15 GB each |
| `scale_dem_p1`, `p2` | `DemDownloader.download_1m(items=, part=)`: the 1 m tiles from the public `prd-tnm` bucket to `raw/scale/dem1m/`. | 2, about 9 GB each |
| `scale_vectors_p1` to `p13` | 1 Overture (six types, Texas and New Mexico); 2 and 5-8 the Texas wells and 3 and 9-12 the RRC pipelines (layer 13), each in five longitude bands (the RRC server pages about 1,000 features in 2 s, so one part per layer timed out at 50 min); 4 the BLM and GLO leases and the RRC survey abstracts; 13 the RRC pipelines of layer 14, the New Mexico wells and the EIA pipelines; to `raw/scale/vectors/`. | 13 |
| `scale_rasters` | The FILE table `scale_rasters` and one `mint_vrt` mosaic for each NAIP vintage and for the DEM, in `cogs/scale/`, each at the pixel size most of its files have (the few 0.3 m New Mexico quarter quads on the state line are resampled to the 0.6 m of Texas). | 1 |
| `scale_aoi` | The seven footprint counties in `scale_aoi` (Census TIGERweb, `land/scale_aoi.py`); it needs no input of the tier and runs at once. The landed vector files are read by the pipeline, below. | 1 |
| `scale_sdp_bronze`, `scale_sdp_silver` | One update of each pipeline at the tier (`strata.scale` = `core`, `transformations/_scale.py`). Bronze reads every landed file in its published format: the Texas wells (five band files), the New Mexico wells, the RRC and EIA pipelines, the BLM and GLO leases and the RRC survey abstracts with `declare_ingest` and `geojson_gbx` (`bronze_scale_*`, each with `_file_versions`, `_current` and `_bad_records`); the six Overture GeoParquet files (building, segment, place, infrastructure, connector, water) with `gbx_geoparquet_read` (`bronze_scale_overture_<type>`, and its `_bad_records`); the NAIP and 3DEP files as a listing (`bronze_scale_naip`, `bronze_scale_dem1m`, Auto Loader, no pixel read). Silver cleans and types each one as GEOMETRY(4326) (`st_transform`, `st_makevalid`) with the columns the screening bins by, and expectations: `silver_scale_wells` (in the schema of `wells`, a band-edge well once), `silver_scale_pipelines`, `silver_scale_leases`, `silver_scale_surveys`, `silver_scale_buildings`, `silver_scale_roads`, `silver_scale_places`, `silver_scale_infrastructure`, `silver_scale_connectors`, `silver_scale_water`, `silver_scale_rasters` (one row per NAIP and 3DEP file: footprint, CRS, pixel size, path; a pipeline cannot write a FILE column, so the FILE references stay in `scale_rasters`), and the registry `assets_scale`. | 2 pipeline updates |
| `scale_telemetry_backfill` | The instantaneous-value history of every USGS gauge in the seven counties, as far back as the Water Data API serves it (one series per gauge, the one the replay sends), landed as gzipped JSON lines in `raw/scale/usgs_iv/` and appended to `telemetry_raw` up to the replay file's first reading (`ingest/usgs_backfill.py`). The next update of `strata_lf_telemetry` reads it through the same streaming tables as the live readings. `--dry-run` prints the gauges, requests, rows and bytes first. The API's hourly limit allows a part about 150 requests: a part fetches for at most 40 minutes, appends what landed, ends green and prints `BACKFILL k of N windows landed; n remain; rerun scale_telemetry_backfill` (also in `raw/scale/usgs_iv/_backfill_state.json`); it fails only when it lands nothing. | 1 per hour until complete |
| `scale_screening` | Every lease-sized cell (0.04 degrees, about 3.8 by 4.4 km) of the seven-county footprint screened in one statement on the SQL warehouse (`serving/scale_screening.sql`): `scale_screening` (one row per cell), `scale_screening_aoi` (AOI-S, the footprint, each county), `scale_screening_run` (K areas, G bytes of input tables, S seconds) and the function `scale_screened(aoi, n)`. Read back on Lakehouse//RT (Public Preview) and synced to Lakebase. | 1 |
| `scale_change_p1` to `p12` | The change task's GeoBrix chain over AOI-S (`tiles/scale_change.py`): the 2024 mosaic cut in shards of 16 by 16 tiles (9.8 km), each shard with its own thresholds, the changed blocks' polygons in `scale_change_pieces`. | 12, about 5 shards each |
| `scale_change_polygons` | The product over every part: dissolved per shard, the seams dissolved across shards, opened, filtered, the nearest well: `scale_change_polygons` and `scale_change_summary` (acres and new pads inside AOI-S). | 1 |
| `scale_timelapse_land`, `scale_timelapse_pictures_p1` to `p4`, `scale_timelapse_tiles` | Every NAIP vintage over Lease A's window (2012-2024; New Mexico's flight of the year or the year before fills its side) for the app's timelapse (`tiles/scale_timelapse.py`): cut to the window, one RGB picture COG a Texas vintage (GeoBrix band select), WebP tiles z12-16 in `scale_tiles_timelapse` (tileset `naip_lease_a`, time column `vintage`, a DATE) and the tile series `tiles/naip_lease_a/` (one `<year>.pmtiles` for each vintage and `series.json`, in one export). | 6 |
| `scale_naip_coarse`, `scale_naip_pyramid_p1` to `p8`, `scale_naip_publish` | NAIP 2024 over AOI-S to its native 0.6 m (`tiles/scale_naip_tiles.py`): z8-11 from a coarse 38 m picture, z12-18 from the mosaic's overviews with GeoBrix band select, `scale_tiles_naip` (tileset `naip_aoi_s`) and `tiles/naip_aoi_s.pmtiles`. | 10 |
| `scale_stats` | `scale_stats`, `scale_summary` and `bigger_runs`, measured. | 1 |

Run order: `scale_manifest`, then the NAIP and DEM parts together with the vector parts and `scale_aoi`, then `scale_rasters` (after the NAIP and DEM), the two pipeline updates (after every landing part) and `scale_screening` (after the silver update), the telemetry backfill on its own, then the change parts and `scale_change_polygons`, then `scale_stats`. `databricks bundle run strata_lf_scale --var scale=core` runs the job in that order (tasks that do not depend on each other run at the same time). A part that fails is run again alone with the same flags (`--only scale_naip_p3`): it fetches what is missing or fails its check and keeps the rest. The 1 m terrain and the basin tile pyramids are not yet run over the tier. The pipelines read the tier from the bundle variable: deploy with `--var scale=core` whenever the scale tables are built, because a deploy at `hero` takes the scale datasets out of the pipelines on their next update.

`scale_stats` (also a task of the main job, after `genie`) measures every table, Volume folder and tile archive the demo uses and writes three tables with plain columns, so Lakehouse//RT (Public Preview) reads them:

- `scale_stats`: one row for each object, with `act`, `asset_class`, `object`, `kind` (table, volume, archive), `bytes`, `rows`, `files`, `pixels`, `tiles`, how it was measured, how it was counted and when. Bytes of a Delta table are from `DESCRIBE DETAIL`, rows from `count(*)` (Delta answers it from its file statistics). `DESCRIBE DETAIL` refuses a materialized view, so its bytes are those of the Delta table that holds its rows (its pipeline's backing table at the same location; `source` says `backing_table`).
- `scale_summary`: the totals for each act and asset class, each act, and the demo. Bytes and files are every object's (physical storage, split into `bytes_delta`, `bytes_volume` and `bytes_lakebase`); rows, tiles and pixels count each dataset once, not bronze, a serving copy, an intermediate, a render, a Lakebase sync or a PMTiles archive of a tile table. Each object's row says how it was counted (`counts_rows`, `counts_tiles`, `counts_pixels`, `copy_of`, `rule`); `serving/DATA_IN_PLAY.md` has the rules.
- `bigger_runs`: the longest successful run of each task, with the data it read, its seconds, and its DBUs and cost where `system.billing.usage` can be read. A run's bill is attached only when it ran that one task.

## Tests

```bash
cd examples/notebooks/strata/lakeflow && python -m pytest tests -q
```
