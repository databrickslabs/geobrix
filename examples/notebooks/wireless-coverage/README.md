# Wireless Coverage — LiDAR Surface Foundations

A notebook series that builds the **elevation and surface data foundation** for
wireless-coverage analysis directly from a USGS 3DEP **LiDAR point cloud** — data first,
analytics later. The surfaces produced (CHM, DSM, bare-earth DTM) are the inputs later parts
consume for antenna siting and line-of-sight analysis.

> The notebooks install `geobrix[vizx]` (the env6 wheel) on Serverless environment 6, from the v0.6.0 release.
> The [Lakeflow pipeline](lakeflow/README.md) is the scheduled version of this flow.

![Wireless Coverage series — config_nb → 01 → 02a/02b → 03a → 03b → 04](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/diagrams/wireless-coverage/wireless-coverage-overview.png)

The LiDAR notebooks (Parts 1, 2a, 3a, 3b, and 4) work over **all of San Francisco**
(`SF_AOI = (-122.55, 37.70, -122.35, 37.85)`), reading the staged 3DEP LiDAR (`.laz` EPT
nodes) with the GeoBrix **`lidar_gbx`** reader and binning returns into 1 m rasters **per
spatial tile** with the bounded `rx.bin_points_tiled` (a single 1 m raster over SF is
~460 M pixels; the bounded binner keeps peak memory ∝ the raster grid, not the point count,
so full-density `DECIMATE=1` never OOMs). Part 2b covers the same SF area but starts from a
DSM raster rather than a point cloud. Binned surfaces are persisted to **permanent tables**
you own (a `CATALOG.SCHEMA` you set) and read back downstream.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 9 Python helpers.
- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 3 functions, 2 Python helpers.
- [Install GeoBrix, run it on Databricks and choose a level](https://databrickslabs.github.io/geobrix/docs/installation): 4 Python helpers.
- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 3 functions.
- [British National Grid (BNG): cells, k-rings, polyfill and tessellation](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions): 2 Python helpers.
- [Read and write raster file formats: GeoTIFF, COG, NetCDF, EXIF and LiDAR](https://databrickslabs.github.io/geobrix/docs/readers/overview): 2 formats.
- [Convert rasters to vectors and vectors to rasters (rasterize, polygonize, contour)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 2 functions.
- [Spectral indices and terrain analysis from rasters (NDVI, slope, hillshade, viewshed)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 2 functions.
- [Geometry validity, cleaning and coverage checks](https://databrickslabs.github.io/geobrix/docs/api/geometry-validity): 1 function.
- [Quadbin, custom grids and H3 helpers beside the built-in H3](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions): 1 function.
- [Rasters onto grids: H3, BNG, Quadbin and custom grid cells](https://databrickslabs.github.io/geobrix/docs/api/grid-raster-tessellation): 1 function.

### Functions called

13 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_h3_cellfill_array`, `gbx_rst_chm`, `gbx_rst_clip`, `gbx_rst_dtmfromgeoms_agg`, `gbx_rst_filter`, `gbx_rst_fromcontent`, `gbx_rst_fromfile`, `gbx_rst_h3_rastertogridmax`, `gbx_rst_isoband`, `gbx_rst_srid`, `gbx_rst_transform`, `gbx_rst_viewshed`, `gbx_st_makevalid`

Python helpers: `gridx.helpers.h3_los_visible`, `gridx.helpers.h3_viewshed_towers`, `rasterx.helpers.bin_points_tiled`, `rasterx.helpers.rst_viewshed_towers`, `sample.lidar.LidarDownloader`, `sample.lidar.aoi_lonlat_to_3857`, `sample.lidar.lonlat_to_3857`, `sample.overture.OvertureClient`, `vizx._basemap._basemap_add_kwargs`, `vizx._basemap._resolve_basemap_source`, `vizx.cells_as_gdf`, `vizx.plot_point_cloud`, `vizx.plot_raster`, `vizx.plot_static`, `vizx.raster_layer`, `vizx.show_flythrough`, `vizx.vector_layer`.

### Formats

[`gtiff_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geotiff), [`lidar_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/lidar)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog, Lakeflow Declarative Pipelines, Databricks Asset Bundles

### How to run

1. Import the notebooks into a Databricks workspace.
2. Set the catalog and schema in `config_nb`.
3. Run the notebooks in the order 01, 02a or 02b, 03a, 03b and 04.
4. To run it as a pipeline, deploy the Lakeflow bundle in `lakeflow/`.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Executed output — full San Francisco

The series runs end to end over the whole San Francisco AOI (`DEMO=False`); the committed notebooks ship
the smaller Golden Gate Park demo (`DEMO=True`). A few renders from the executed notebooks — the full-SF
surfaces first, then the Golden Gate Park detail where the per-pixel and siting views are legible.

First, the surface stack over all of San Francisco — bare earth (DEM) beside the full surface (DSM), so buildings and canopy read as the difference between them:

![Full San Francisco — DEM (bare earth) vs DSM (surface: buildings + canopy) elevation bands at H3 resolution 10, side by side (Part 3a)](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/screenshots/wireless-coverage/wc-full-dem-vs-dsm.png)

Zooming into one neighborhood, Part 3a cross-checks that the H3 grid faithfully summarizes the underlying 1 m pixels — a hex reads as the color of the pixels beneath it:

![Golden Gate Park detail — the 1 m-pixel CHM raster beneath the H3-gridded maximum canopy height, same window and colormap (Part 3a)](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/screenshots/wireless-coverage/wc-full-chm-pixel-vs-h3.png)

Finally — zooming to the Golden Gate Park demo, where the ranked sites are legible — Part 4 scores each candidate by how many res-12 cells it can see, so the best sites rise to the top:

![Top-10 tower sites by coverage over Golden Gate Park — each site's res-12 H3 line-of-sight viewshed and 2.5 km buffer (Part 4)](https://raw.githubusercontent.com/databrickslabs/geobrix/main/resources/images/screenshots/wireless-coverage/wc-top10-tower-viewsheds.png)

## Chain

| Notebook | Input | Output | Purpose |
|---|---|---|---|
| `config_nb` | — | functions, config | Shared imports, parameters, helpers (`_tbl`, `_persist`, `with_join_parent`, viz). `%run`-imported by every other notebook; not run on its own. |
| `01_pure_lidar_chm` | Staged `.laz` EPT nodes | `wc_surface_{dsm,dtm,chm}` (demo) | Shortest path: classify LiDAR returns → bin ground (`min`) = DTM; bin all (`max`) = DSM; `rst_chm` = CHM. Keeps only the CHM. |
| `02a_surfaces_dsm_dtm_chm` | Staged `.laz` EPT nodes | `wc_surface_{dsm,dtm,chm}` permanent tables + `OUT_DIR` GeoTIFFs | Main arc. Promotes a TIN bare-earth DTM (`rst_dtmfromgeoms_agg`) as the production terrain — gap-free from ground-classified returns. Writes the canonical surface tables Parts 3 and 4 consume. |
| `02b_surfaces_from_dsm` | DSM raster (no point cloud) | `wc_surface_{dsm,dtm,chm}` permanent tables | DSM-raster alternative. Approximates bare earth via morphological opening (`rst_filter` min→max). Lands the same canonical surface tables as Part 2a so Parts 3 and 4 work unchanged. |
| `03a_h3_gridding` | `wc_surface_{dsm,dtm,chm}` | `wc_h3_{dem,dsm,chm}_res10` + `parent_cellid` join key | H3 gridding. `rst_isoband` → `h3_try_coverash3` → elevation-tier grids; `gbx_rst_h3_rastertogridmax` → max-canopy; `h3_cellfill_array` (k=1, IDW) fills gaps. Adds a res-9 `parent_cellid` join key to every output table. |
| `03b_raster_pixel_surfaces` | `wc_surface_dsm`, Part 3a H3 grids | `wc_rpx_{raster_viewshed,h3_viewshed,h3_coverage,comparison}_demo` | Raster-pixel counterpoint. Visualizes 1 m-pixel DSM vs H3 cells over Golden Gate Park; then independently regenerates a candidate tower lattice and runs both `rst_viewshed_towers` (1 m raster) and `h3_los_visible` (res-12 H3) — two engines, same towers, head-to-head. |
| `04_tower_viewsheds` | `wc_surface_{dsm,dtm,chm}`, `wc_h3_{dem,dsm,chm}` | `wc_h3_{quickpass,candidate_sites,coverage,coverage_top10,site_viewshed_res12}` | Naive H3 tower siting. Res-9 centroid lattice → quick-pass rule-out (res-10, 30% threshold) → `h3_los_visible` exact viewshed (res-12, 2.5 km) → two-factor scoring (mast height, viewshed cells) → per-site viewshed. |

## Data

- **Point cloud** — staged 3DEP LiDAR `.laz` (EPT nodes) under
  `/Volumes/geospatial_docs/wireless_coverage/data/lidar/sf/laz/`. The `lidar_gbx` reader
  recurses subfolders; each `.laz` becomes one Spark partition of points
  (`x, y, z, classification, return_number, …`, EPSG:3857).
- **Surface products (Part 2a / 2b output)** — DSM / DTM / CHM GeoTIFF tiles written to
  `/Volumes/geospatial_docs/geobrix/sample-data/geobrix-examples/sf/lidar-surfaces` via
  the `gtiff_gbx` writer.

## Runtime

All notebooks run on Serverless — `geobrix[vizx]` (the env6 wheel), pure
Python/PySpark bindings with no JAR — targeting **Databricks Serverless
environment 6** (`laspy`/`lazrs` for the LiDAR reader ship with the env wheel).
`DECIMATE=1` keeps **every** return (~91 M in the demo, ~830 M over SF); raise
`DECIMATE` (e.g. 10) for a fast coarse pass while iterating. `DEMO=False`, the default, runs the
full San Francisco AOI (about 24,400 nodes, ~4.9 GB, ~830 M returns). `DEMO=True` limits the heavy
cells to a Golden Gate Park sub-AOI and downloads only that window's LiDAR (about 2,700 EPT
nodes, ~91 M returns). See [Surfaces and levels](https://databrickslabs.github.io/geobrix/docs/api/execution-tiers).

## Related

- **Production pipeline (Lakeflow SDP)** — [`./lakeflow`](./lakeflow/README.md) is the
  production counterpart to this notebook series: the same San Francisco AOI and USGS 3DEP
  LiDAR sources, packaged as a [Lakeflow Declarative Pipeline](https://docs.databricks.com/aws/en/dlt/)
  plus a tower-siting job in a [Databricks Asset Bundle](https://docs.databricks.com/aws/en/dev-tools/bundles/)
  (`land → pipeline → siting → validate`), running the medallion bronze → silver → gold on
  Serverless. See its [README](./lakeflow/README.md) for deploy and run steps.
- **DEM extra** — [`../h3-rasterize`](../h3-rasterize) takes the complementary path: a
  ready-made **10 m seamless DEM** over the Bay Area through the full raster→H3 pipeline
  (`rst_clip` → `rst_isoband` → product H3 → `rst_h3_rasterize_agg` → `rst_frombands_agg`).
  No LiDAR required.
