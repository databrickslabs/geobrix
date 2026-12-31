# Tile series

Example notebooks for **tile series**: map-tile pyramids that differ by time. A series has one PMTiles archive for each step and one `series.json` that lists the steps. A web map reads the root and loads the step the reader picks. See [Tile series](https://databrickslabs.github.io/geobrix/docs/writers/tile-series) in the docs.

| Notebook | What it shows |
|---|---|
| [`01_raster_frames_era5`](01_raster_frames_era5.ipynb) | Hurricane Ida in ERA5 pressure. It writes 144 hourly steps to one tile table and exports a PMTiles series. A map shows the series with a time slider, a legend and the data credit. A one-hour append keeps it current. |
| [`02_taxi_h3_hourly`](02_taxi_h3_hourly.ipynb) | New York taxi pickups of 2015, counted in each H3 cell for each hour. It writes 744 hourly steps, or 8,760 for the year, to one tile table as vector tiles and exports a PMTiles series. A map shows one day with a time slider. A SQL warehouse names the steps. |

`config_nb` holds the install, the Unity Catalog location and the function registration. Each notebook runs it with `%run ./config_nb`. You do not run it on its own.

![The pressure low of Hurricane Ida over the Gulf of Mexico, with the legend and the ERA5 credit](../../../resources/images/tile-series/era5-ida-landfall.png)

![New York taxi pickups per H3 cell at 08:00 on 2015-01-26, the morning of a blizzard](../../../resources/images/tile-series/taxi-h3-0800.png)

> **No JAR needed.** The notebook runs on the env wheel alone: `geobrix[zarr,vizx]` from the env6 wheel on **Serverless environment 6**. See [Installation](https://databrickslabs.github.io/geobrix/docs/installation).

> **Data, notebook 02: the New York City yellow taxi trips of 2015.** The files are in `/databricks-datasets/nyctaxi/tripdata/yellow` in every workspace, one gzip CSV for each month. Each trip has a pickup time, in New York local time, and a pickup longitude and latitude. The notebook needs no login and no sample data. The trip records come from the New York City Taxi and Limousine Commission.

> **Data, notebook 01: ERA5 from the Copernicus Climate Change Service (CC-BY-4.0).** `ArcoEra5Downloader` copies a cut of the public ARCO-ERA5 store to a Volume as Zarr. The store is the Google Cloud bucket `gcp-public-data-arco-era5`, read anonymously. The default cut is hourly, 2021-08-26 to 2021-08-31, over 100 W to 75 W and 15 N to 35 N. The notebook needs no login and no sample data.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Vector tiles, PMTiles and tile tables](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions): 2 functions, 2 Python helpers.
- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 2 Python helpers.
- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 1 Python helper.
- [Raster web tiles and terrain tiles (Terrain-RGB and Terrarium)](https://databrickslabs.github.io/geobrix/docs/writers/terrain-tiles): 1 function.
- [Spectral indices and terrain analysis from rasters (NDVI, slope, hillshade, viewshed)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 1 function.
- [GeoBrix on SQL warehouses and Genie: Unity Catalog functions and raster in Genie](https://databrickslabs.github.io/geobrix/docs/api/uc-functions): 1 Python helper.
- [Zarr data cubes: read, write, version and maintain Zarr stores](https://databrickslabs.github.io/geobrix/docs/readers/zarr): 1 format.

### Functions called

4 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_color_relief`, `gbx_rst_xyzpyramid`, `gbx_st_asmvt_pyramid`, `gbx_tiles_time_token`

Python helpers: `sample.ArcoEra5Downloader`, `tiles.functions.gbx_tiles_to_pmtiles`, `tiles.functions.gbx_tiles_write`, `uc.install`, `vizx.plot_interactive`, `vizx.pmtiles_series_layer`.

### Formats

[`zarr_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/zarr)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog

### How to run

1. Import the notebooks into a Databricks workspace.
2. Set `catalog_name` and `schema_name` in `config_nb`. The Volume `data` must exist in that schema.
3. Run all cells of a notebook from top to bottom.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Sizes

`SIZE` in a notebook sets how many steps it handles. Replace the right-hand side of the `SIZE` line, for example `SIZE = "year"`.

### Notebook 01

The box is the same for every size.

| `SIZE` | Steps |
|---|---|
| `default` | 144 hourly steps, 2021-08-26 to 2021-08-31 |
| `month` | 744 hourly steps, 2021-08 |
| `year` | 8,760 hourly steps, 2021 |
| `globe` | 144 hourly steps over the whole globe |

### Notebook 02

| `SIZE` | Steps |
|---|---|
| `default` | 744 hourly steps, 2015-01 |
| `year` | 8,760 hourly steps, 2015 |

On Serverless environment 6, notebook 02 takes about 10 minutes at `default` and about 19 minutes at `year`. At `year` the counts take 2.5 minutes, the pyramids take 9 minutes to write, and the export of 8,760 archives takes 2.5 minutes after the pyramids, and 4 minutes from a pool that has not grown.

## What it writes

Names are for `default`. Another size adds `_<size>` to the table names and to the series folder.

### Notebook 01

- A tile table `<catalog>.<schema>.era5_ida_msl` with one z0 to z3 pyramid for each hour. The data has a cell every 0.25 degrees, so z3 is the finest zoom it supports.
- A PMTiles series `<Volume>/tile-series/era5_ida/msl/`: `series.json` and one `{token}.pmtiles` archive for each step, such as `20210829T16Z.pmtiles`.
- The staged ERA5 cut as Zarr, under `<Volume>/tile-series/arco/`.

### Notebook 02

- A counts table `<catalog>.<schema>.taxi_h3_counts` with the pickups for each H3 cell and hour.
- A tile table `<catalog>.<schema>.taxi_h3_tiles` with one MVT pyramid, z9 to z13, for each hour.
- A PMTiles series `<Volume>/tile-series/taxi_h3/pickups/`: `series.json` and one archive for each step, such as `20150126T08.pmtiles`. The steps are local New York hours, so the tokens carry no `Z`.
- A Unity Catalog function `<catalog>.geobrix_uc.gbx_tiles_time_token`, if the schema does not have it yet. Notebook 02 uses it on a SQL warehouse.
