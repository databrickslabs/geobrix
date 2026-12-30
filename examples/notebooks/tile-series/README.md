# Tile series

Example notebooks for **tile series**: map-tile pyramids that differ by time. A series has one PMTiles archive for each step and one `series.json` that lists the steps. A web map reads the root and loads the step the reader picks. See [Tile series](https://databrickslabs.github.io/geobrix/docs/writers/tile-series) in the docs.

| Notebook | What it shows |
|---|---|
| [`01_raster_frames_era5`](01_raster_frames_era5.ipynb) | Hurricane Ida in ERA5 pressure. It writes 144 hourly steps to one tile table and exports a PMTiles series. A map shows the series with a time slider, a legend and the data credit. A one-hour append keeps it current. |

`config_nb` holds the install, the Unity Catalog location and the function registration. Every notebook runs it with `%run ./config_nb`. You do not run it on its own.

![The pressure low of Hurricane Ida over the Gulf of Mexico, with the legend and the ERA5 credit](../../../resources/images/tile-series/era5-ida-landfall.png)

> **No JAR needed.** The notebook runs on the env wheel alone: `geobrix[zarr,vizx]` from the env6 wheel on **Serverless environment 6**. See [Installation](https://databrickslabs.github.io/geobrix/docs/installation).

> **Data: ERA5 from the Copernicus Climate Change Service (CC-BY-4.0).** `ArcoEra5Downloader` copies a cut of the public ARCO-ERA5 store to a Volume as Zarr. The store is the Google Cloud bucket `gcp-public-data-arco-era5`, read anonymously. The default cut is hourly, 2021-08-26 to 2021-08-31, over 100 W to 75 W and 15 N to 35 N. The notebook needs no login and no sample data.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Vector tiles, PMTiles and tile tables](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions): 1 function, 2 Python helpers.
- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 2 Python helpers.
- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 1 Python helper.
- [Raster web tiles and terrain tiles (Terrain-RGB and Terrarium)](https://databrickslabs.github.io/geobrix/docs/writers/terrain-tiles): 1 function.
- [Spectral indices and terrain analysis from rasters (NDVI, slope, hillshade, viewshed)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 1 function.
- [Zarr data cubes: read, write, version and maintain Zarr stores](https://databrickslabs.github.io/geobrix/docs/readers/zarr): 1 format.

### Functions called

3 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_color_relief`, `gbx_rst_xyzpyramid`, `gbx_tiles_time_token`

Python helpers: `sample.ArcoEra5Downloader`, `tiles.functions.gbx_tiles_to_pmtiles`, `tiles.functions.gbx_tiles_write`, `vizx.plot_interactive`, `vizx.pmtiles_series_layer`.

### Formats

[`zarr_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/zarr)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog

### How to run

1. Import the notebooks into a Databricks workspace.
2. Set `catalog_name` and `schema_name` in `config_nb`. The Volume `data` must exist in that schema.
3. Run all cells of the notebook from top to bottom.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Sizes

`SIZE` in the notebook sets how many steps it stages. Replace the right-hand side of the `SIZE` line, for example `SIZE = "month"`. The box is the same for every size.

| `SIZE` | Steps |
|---|---|
| `default` | 144 hourly steps, 2021-08-26 to 2021-08-31 |
| `month` | 744 hourly steps, 2021-08 |
| `year` | 8,760 hourly steps, 2021 |
| `globe` | 144 hourly steps over the whole globe |

## What it writes

Names below are for `default`. Another size adds `_<size>` to the table name and to the series folder.

- A tile table `<catalog>.<schema>.era5_ida_msl` with one z0 to z3 pyramid for each hour. The data has a cell every 0.25 degrees, so z3 is the finest zoom it supports.
- A PMTiles series `<Volume>/tile-series/era5_ida/msl/`: `series.json` and one `{token}.pmtiles` archive for each step, such as `20210829T16Z.pmtiles`.
- The staged ERA5 cut as Zarr, under `<Volume>/tile-series/arco/`.
