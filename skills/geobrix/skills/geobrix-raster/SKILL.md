---
name: geobrix-raster
description: Use for raster work with GeoBrix gbx_rst_* functions on Databricks, which has no built-in raster support. Covers raster tiles and virtual tiles, large rasters, COG and overviews, clip, resample, reproject, mosaic and map algebra, NDVI and other spectral indices, terrain (slope, hillshade, viewshed), raster statistics and zonal statistics, rasterize, polygonize and contour, rasters onto H3 or BNG grid cells, GeoSAM segmentation, and GDAL or rasterio on tiles. Also for satellite imagery, GeoTIFF or COG, DEM or elevation, land cover and nighttime lights.
---

# GeoBrix raster functions

Rasters become a `tile` column. Every `gbx_rst_*` function takes a tile and returns a tile, a value or rows. Install and
`register` are in the `geobrix` skill. Grid cells themselves are in `geobrix-grids`; file formats are in `geobrix-formats`.

## Before you start

- Use GeoBrix when the work is distributed: many scenes, a scene too big for one node, or a Spark or Unity Catalog
  pipeline. One small raster that fits on one node needs no GeoBrix: plain rasterio on the driver is fine.
- If GeoBrix is not installed, say so and ask before you switch to another library. Never swap libraries silently.
- List the files before you read them: their count and sizes decide whether to retile. NetCDF, GRIB and HDF hold many
  variables and times per file, so size them by subdataset, not by bytes (see `geobrix-formats`).
- Check the CRS first with `rst_srid`. If it is 0, ask the user for the EPSG code instead of guessing one.
- On Serverless, spread the work with `repartition(N, column)`: `repartition(N)` alone does not fan out there.

## Workflow

1. Register once: `gbx.register(spark)`.
2. Read tiles: `spark.read.format("raster_gbx").load("/Volumes/<catalog>/<schema>/<volume>/dir")`. The column is `tile`.
   `gtiff_gbx` and `cog_gbx` are the named readers for GeoTIFF and COG.
3. Call functions from SQL (`gbx_rst_clip(tile, ...)`) or Python (`from databricks.labs.gbx.rasterx import functions as rx`,
   then `rx.rst_clip("tile", ...)`).
4. Keep results as tiles, reduce them to values, or write them with a `*_gbx` writer. To keep tiles, write the DataFrame to
   a Delta table (`df.write.saveAsTable(...)`): a virtual tile stores its path and window, not its pixels.

Pick the function in `resources/functions.md`: it lists every raster function with its summary, Python call and release.
Copy a working call from `resources/recipes.md`.

## Which functions for which task

| Task | Start with |
|---|---|
| Read metadata, bounds, size, CRS, bands | `rst_metadata`, `rst_boundingbox`, `rst_width`, `rst_numbands`, `rst_srid` |
| Read a file, or a window of one, into a tile (also from a FILE column) | `rst_fromfile` |
| Make a tile from bytes held in a column | `rst_fromcontent` |
| Cloud Optimized GeoTIFF, overviews | `rst_cog_convert`, `rst_buildoverviews` |
| Clip, reproject, resample, filter | `rst_clip`, `rst_transformcrs`, `rst_resample`, `rst_filter` |
| Merge or combine many tiles | `rst_merge`, `rst_merge_agg`, `rst_combineavg` |
| Split a big tile | `rst_retile`, `rst_maketiles`, `rst_tooverlappingtiles` |
| Map algebra, indices | `rst_mapalgebra`, `rst_ndvi`, `rst_index` |
| Terrain from a DEM | `rst_slope`, `rst_aspect`, `rst_hillshade`, `rst_viewshed` |
| Statistics, zonal statistics | `rst_summary`, `rst_stats_partial`, `rst_sample` |
| Vector to raster, raster to vector | `rst_rasterize`, `rst_polygonize`, `rst_contour`, `rst_dtmfromgeoms` |
| Raster to grid cells | `rst_h3_rastertogrid*`, `rst_bng_rastertogrid*`, `rst_custom_rastertogrid*` |
| Anything GDAL does | `rst_gdal` (an allowlisted GDAL step on a tile) |

## Rules that bite

- A tile is a struct (`cellid`, `raster`, `path`, `window`, `crs`, `metadata`...). It is materialized when `raster` holds
  bytes, and virtual when `raster` is NULL and `path` plus `window` point at the pixels. Virtual tiles read lazily.
- For rasters too big for memory, prepare COGs (tiled, with overviews) and read windows as virtual tiles. The `raster_gbx`
  reader also splits a large file on a decoded-memory budget. A VRT mosaic (`mint_vrt`) opens a window of many tiles.
- Serverless gives about 1 GB per task. A raster over 64 MiB opens lazily on Serverless (256 MiB on classic).
- Band indexes are 1-based: `rst_ndvi(tile, red_idx, nir_idx)`.
- Geometry arguments (`rst_clip`) take WKT, EWKT, WKB, EWKB or a native `GEOMETRY` or `GEOGRAPHY` in the session, in both modes. In native mode a raster CRS with no EPSG or ESRI code is refused by `rst_boundingbox`, `rst_contour`, `rst_isoband` and `rst_polygonize`, with a Fix to register with `geometry="wkb"`. Unity Catalog differs: see `geobrix-uc`.
- Generators (`rst_retile`, `rst_tooverlappingtiles`, `rst_h3_rastertogrid*`) are table functions: call them as `FROM t, LATERAL f(...)`.
- Aggregates (`*_agg`) take a group of tiles: `GROUP BY` first.
- UC refuses a tile over 64 MiB decoded. Keep big COGs in a `FILE` column and read a window with `rst_fromfile`. On Unity Catalog, `gbx_rst_fromfile` needs a SQL warehouse pinned to Databricks SQL 2026.48 (see `geobrix-uc`, or https://databrickslabs.github.io/geobrix/docs/release-notes/0-6-1/changes#pin-warehouse). In a notebook or job, `rst_fromfile` works on any version.
- `gbx_rst_*` names are GeoBrix names. Mosaic's `rst_clip` (no prefix) is a different, retired function.

## Geo AI and GDAL

- `databricks.labs.gbx.models.segment_raster` runs GeoSAM over a raster and returns georeferenced polygons. It is a Python
  API with no SQL form; it needs a GPU. Orthomosaics from drone photos use structure from motion on Serverless GPU.
- Use `rst_gdal` for one GDAL step on a tile. Use the GDAL command line for work before or after Spark.
- `rasterio` works across the cluster beside GeoBrix: map the same call over a DataFrame of tiles.

## Read more

- [Raster functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions) and [tile structure](https://databrickslabs.github.io/geobrix/docs/api/tile-structure)
- [Large rasters](https://databrickslabs.github.io/geobrix/docs/api/large-rasters), [virtual tiles](https://databrickslabs.github.io/geobrix/docs/api/virtual-tiles) and [VRT mosaics](https://databrickslabs.github.io/geobrix/docs/api/vrt-mosaic)
- [Raster sampling and zonal statistics](https://databrickslabs.github.io/geobrix/docs/api/raster-sampling)
- [Grid raster tessellation](https://databrickslabs.github.io/geobrix/docs/api/grid-raster-tessellation) and [Geospatial models](https://databrickslabs.github.io/geobrix/docs/models/overview)
- [Serverless and memory](https://databrickslabs.github.io/geobrix/docs/serverless-and-memory)

Files of this skill: `resources/functions.md`, `resources/recipes.md`, `resources/pitfalls.md`.
