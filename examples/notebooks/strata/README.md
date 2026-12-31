# Strata: a spatial showcase on Databricks

A showcase of geospatial work on the Databricks platform, end to end, on one region of the Permian Basin. It uses [GeoBrix](https://databrickslabs.github.io/geobrix/) where the product stops. The [Strata app](../../apps/strata/README.md) presents it: an explainer and a live demo in one Databricks App.

The example is a Lakeflow bundle. It prepares the data once, serves it from the engine that fits each question, and checks that the workspace has every feature it needs.

> **Runs on Serverless.** The job tasks run on Serverless environment 6 with the GeoBrix env6 wheel and no JAR.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 9 functions.
- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 7 Python helpers.
- [Vector tiles, PMTiles and tile tables](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions): 2 functions, 5 Python helpers.
- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 5 functions, 1 Python helper.
- [Raster statistics, sampling and zonal statistics](https://databrickslabs.github.io/geobrix/docs/api/raster-sampling): 5 functions.
- [Spectral indices and terrain analysis from rasters (NDVI, slope, hillshade, viewshed)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 5 functions.
- [GeoBrix on SQL warehouses and Genie: Unity Catalog functions and raster in Genie](https://databrickslabs.github.io/geobrix/docs/api/uc-functions): 4 Python helpers.
- [Read and write raster file formats: GeoTIFF, COG, NetCDF, EXIF and LiDAR](https://databrickslabs.github.io/geobrix/docs/readers): 3 formats.
- [Convert rasters to vectors and vectors to rasters (rasterize, polygonize, contour)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 3 functions.
- [Raster web tiles and terrain tiles (Terrain-RGB and Terrarium)](https://databrickslabs.github.io/geobrix/docs/writers/terrain-tiles): 3 functions.
- [Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON](https://databrickslabs.github.io/geobrix/docs/readers/vector): 3 formats.
- [Advanced raster work: run GDAL, rasterio and your own code on tiles](https://databrickslabs.github.io/geobrix/docs/advanced): 1 function.
- [Geometry validity, cleaning and coverage checks](https://databrickslabs.github.io/geobrix/docs/api/geometry-validity): 1 function.
- [GeoParquet, Databricks spatial types and Delta, Iceberg and Parquet tables](https://databrickslabs.github.io/geobrix/docs/readers/geoparquet): 1 Python helper.
- [Surfaces, subdividing large geometries and legacy geometry migration](https://databrickslabs.github.io/geobrix/docs/api/subdivide-geometries): 1 function.

### Functions called

35 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_align_to`, `gbx_rst_avg`, `gbx_rst_band`, `gbx_rst_boundingbox`, `gbx_rst_clip`, `gbx_rst_cog_convert`, `gbx_rst_color_relief`, `gbx_rst_contour`, `gbx_rst_frombands`, `gbx_rst_fromfile`, `gbx_rst_gdal`, `gbx_rst_hillshade`, `gbx_rst_histogram`, `gbx_rst_initnodata`, `gbx_rst_isoband`, `gbx_rst_mapalgebra`, `gbx_rst_ndvi`, `gbx_rst_pixelheight`, `gbx_rst_pixelwidth`, `gbx_rst_polygonize`, `gbx_rst_resample_to_res`, `gbx_rst_sample`, `gbx_rst_samplepoints`, `gbx_rst_slope`, `gbx_rst_stats_partial`, `gbx_rst_terraindecode`, `gbx_rst_terrainpyramid`, `gbx_rst_threshold`, `gbx_rst_tooverlappingtiles`, `gbx_rst_viewshed`, `gbx_rst_xyzpyramid`, `gbx_st_asmvt_pyramid`, `gbx_st_simplifypreservetopology`, `gbx_st_subdivide`, `gbx_tile_id`

Python helpers: `genie.agent.ask`, `genie.space.apply_space`, `genie.space.build_serialized_space`, `geoparquet.gbx_geoparquet_read`, `pmtiles.pmtiles_info`, `rasterx.helpers.tile_chain`, `sample.ArcGisFeatureDownloader`, `sample.DemDownloader`, `sample.EmitDownloader`, `sample.NaipDownloader`, `sample.OvertureClient`, `sample.fetch_files`, `sample.raster_valid`, `tiles.functions.gbx_tiles_set_metadata`, `tiles.functions.gbx_tiles_tilejson`, `tiles.functions.gbx_tiles_to_pmtiles`, `tiles.functions.gbx_tiles_write`, `uc.install`.

### Formats

[`cog_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/cog), [`file_gdb_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/filegdb), [`geojson_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geojson), [`gtiff_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geotiff), [`raster_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/raster), [`shapefile_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/shapefile)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog, Lakeflow Declarative Pipelines, Databricks Asset Bundles, Databricks Apps, Lakebase, Genie

### How to run

1. Stage the GeoBrix env6 wheel on a Unity Catalog Volume.
2. Copy `lakeflow/databricks.override.yml.example` to `lakeflow/databricks.override.yml` and fill in your values.
3. Deploy the Lakeflow bundle in `lakeflow/` with the `run` target, then run its `strata_lf_setup` job.
4. Run `strata_lf_preshow` and open the app.
<!-- END GENERATED what-this-shows -->

## What is here

- [`lakeflow/`](lakeflow/README.md) holds the bundle: the job that lands and prepares every source, the pipelines, the tile and serving tasks, the Genie space and the pre-show check.
- [`PRESENTER.md`](PRESENTER.md) is the runbook for the person giving the talk.
- [`examples/apps/strata`](../../apps/strata/README.md) is the app that presents it.

See [`lakeflow/README.md`](lakeflow/README.md) to deploy and run it, and the [Strata App page](https://databrickslabs.github.io/geobrix/docs/examples/strata-app) of the docs to present it.

The NAIP timelapse over Lease A is one tile series. The job writes every flight into the tile table `scale_tiles_timelapse`, keyed by the DATE `vintage`. One call to `gbx_tiles_to_pmtiles(..., time="all")` then exports `tiles/naip_lease_a/<year>.pmtiles` and `series.json`. The vintages are two years apart, so the writer infers the period `P2Y`, and the tokens are the years. The flights the page draws follow the root. The tile catalog of the app still names each year for the SQL engines, so a new vintage also needs a catalog row.
