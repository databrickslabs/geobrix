# Tile series

Example notebooks for **tile series**: map-tile pyramids that differ by time, written as one PMTiles archive for each step and one `series.json` that lists the steps. A web map reads the root and loads the step the reader picks. See [Tile series](https://databrickslabs.github.io/geobrix/docs/writers/tile-series) in the docs.

| Notebook | What it shows |
|---|---|
| [`01_raster_frames_era5`](01_raster_frames_era5.ipynb) | Hurricane Ida in ARCO-ERA5 mean sea level pressure: 144 hourly steps over the Gulf of Mexico, cut into z0 to z3 PNG pyramids, written to one tile table, exported as a PMTiles series in one call, shown on a map with a time slider, then kept current with a one-hour append and a three-day window. |

`config_nb` holds the install, the Unity Catalog location and the function registration. Every notebook runs it with `%run ./config_nb`. You do not run it on its own.

![The pressure low of Hurricane Ida over the Gulf of Mexico](../../../resources/images/tile-series/era5-ida-landfall.png)

> **No JAR needed.** The notebook runs on the env wheel alone: `geobrix[zarr,vizx]` from the env6 wheel on **Serverless environment 6**, or on a classic **Databricks Runtime 19** cluster. See [Installation](https://databrickslabs.github.io/geobrix/docs/installation).

> **Data: ERA5 from the Copernicus Climate Change Service (CC-BY-4.0).** `ArcoEra5Downloader` copies a time and area cut of the public ARCO-ERA5 store (Google Cloud bucket `gcp-public-data-arco-era5`, read anonymously) to a Volume as Zarr. The default cut is 2021-08-26 to 2021-08-31, hourly, over 100 W to 75 W and 15 N to 35 N. The notebook needs no login and no sample data.

## How to run

1. Import the notebooks into a Databricks workspace.
2. In `config_nb`, set `catalog_name` and `schema_name` to a schema you can write to. It needs a Volume named `data`.
3. Run all cells of `01_raster_frames_era5` from top to bottom.

`SIZE` in the notebook sets how many steps it stages. The box is the same for every size.

| `SIZE` | Steps |
|---|---|
| `default` | 144 hourly steps, 2021-08-26 to 2021-08-31 |
| `month` | 744 hourly steps, 2021-08 |
| `year` | 8,760 hourly steps, 2021 |
| `globe` | 144 hourly steps over the whole globe |

## What it writes

- A tile table `<catalog>.<schema>.era5_ida_msl` with one z0 to z3 pyramid for each hour. The data has a cell every 0.25 degrees, so z3 is the finest zoom it supports.
- A PMTiles series `<Volume>/tile-series/era5_ida/msl/`: `series.json` and one `{token}.pmtiles` archive for each step, such as `20210829T16Z.pmtiles`.
- The staged ERA5 cut as Zarr, under `<Volume>/tile-series/arco/`.
