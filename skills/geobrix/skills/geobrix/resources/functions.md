<!-- Generated; do not edit. -->

# Functions of `geobrix`

GeoBrix 0.6.x. 1 SQL function in 3 capability guides. Call a function from SQL by its `gbx_` name. The Python column is `<package>.functions.<name>`: import it as `from databricks.labs.gbx.<package> import functions`.

## Install GeoBrix, run it on Databricks and choose a level

Install the environment wheels and optional JAR, call register once, and pick the level each function runs at. Covers Serverless and memory limits, versions, sample data bundles and the GDAL driver list.

Read more: [Installation](https://databrickslabs.github.io/geobrix/docs/installation), [Databricks Container Service](https://databrickslabs.github.io/geobrix/docs/installation/dcs), [Quick Start](https://databrickslabs.github.io/geobrix/docs/quick-start), [Overview](https://databrickslabs.github.io/geobrix/docs/sample-data/overview).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_drivers` | List the GDAL drivers this runtime can run, one row per driver, with what each reads, writes and needs. | `drivers.functions.drivers` | 0.6.0 | [api/general-functions](https://databrickslabs.github.io/geobrix/docs/api/general-functions#drivers) |

Python packages: `databricks.labs.gbx.drivers`.

## Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders

Search STAC catalogs and download imagery and elevation data, or pull NASA Earthdata products. The sample downloaders fetch open datasets for the examples: Overture buildings, NAIP, 3DEP elevation, LiDAR, Sentinel-5P, EMIT, HLS, WorldPop, gridded weather, NOAA HRRR hourly analyses as a Zarr cube, EIA pipeline lines, AIS ship positions, NOAA GEFS forecast messages, University Lands wells and any ArcGIS feature layer. The sample data bundles are in the get-started guide.

Read more: [STAC Client](https://databrickslabs.github.io/geobrix/docs/api/stac), [HRRR Downloader](https://databrickslabs.github.io/geobrix/docs/sample-data/hrrr-zarr-downloader), [EIA Pipelines Downloader](https://databrickslabs.github.io/geobrix/docs/sample-data/eia-pipelines-downloader), [AIS Downloader](https://databrickslabs.github.io/geobrix/docs/sample-data/ais-downloader).

This guide has no SQL function.

Python packages: `databricks.labs.gbx.stac`, `databricks.labs.gbx.earthdata`, `databricks.labs.gbx.sample`.

## Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds

Plot rasters, tiles, COGs, vectors and grid cells on interactive maps in a notebook. Stack layers, view PMTiles and explore point clouds in 3D.

Read more: [VizX](https://databrickslabs.github.io/geobrix/docs/api/vizx), [Raster](https://databrickslabs.github.io/geobrix/docs/api/vizx-raster), [Vector](https://databrickslabs.github.io/geobrix/docs/api/vizx-vector), [Multi-Layer Compositor](https://databrickslabs.github.io/geobrix/docs/api/vizx-layers).

This guide has no SQL function.

Python packages: `databricks.labs.gbx.vizx`.
