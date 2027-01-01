# Data cubes

![Data cubes: stage a cube, register and tag it, sample it at assets, keep the samples as tables, and map the cube](../../../resources/images/diagrams/data-cubes/data-cubes-overview.png)

Example notebooks that use **Zarr as the lens on a data cube**: a weather grid with a time axis. Each notebook stages a real cube and reads it at real places. It keeps the result as a table a SQL warehouse can query, and maps the cube. See [Data cubes](https://databrickslabs.github.io/geobrix/docs/data-cubes) in the docs.

| Notebook | What it shows |
|---|---|
| [`01_energy_assets_hrrr`](01_energy_assets_hrrr.ipynb) | University Lands wells and pipelines in Winter Storm Uri. It stages 192 hourly NOAA HRRR analyses over a box on the Permian Basin as one Zarr cube. It registers and tags the cube. It then samples the cube for every hour at 28,753 University Lands wells with the bilinear method, and along 1,475 pipeline segments. It reads one archive hour in place and checks it against the cube at every well. Two warehouse recipes run in SQL on the two tables. A native pyramid and a web map pyramid of the cube are each drawn on a map. |

`config_nb` holds the install, the Unity Catalog location and the function registration. It also holds the helpers that keep a step when its input is the same and build it again when it changed. Each notebook runs it with `%run ./config_nb`. You do not run it on its own.

> **No JAR needed.** The notebooks run on the env wheel alone: `geobrix[zarr,vizx]` from the env6 wheel on **Serverless environment 6**. See [Installation](https://databrickslabs.github.io/geobrix/docs/installation).

> **Data, notebook 01: NOAA HRRR, EIA pipelines and University Lands well records.**
> - **Weather.** `HrrrZarrDownloader` copies a box and a range of hours of the `hrrrzarr` archive. It is a University of Utah copy of the NOAA High-Resolution Rapid Refresh, listed in the AWS Registry of Open Data. NOAA states that the data "are open to the public and can be used as desired". NOAA asks for attribution and does not allow any claim of endorsement. The cube is cut to a box, so it is modified data and is not NOAA's original. The bucket is read anonymously.
> - **Pipelines.** `EiaPipelinesDownloader` reads the crude oil and natural gas pipeline layers of the U.S. Energy Information Administration. Each layer states "None (public use)" and gives no warranty. The layers date from January 2020.
> - **Wells.** `WellsDownloader` reads the `WellSHL` feature service, a public ArcGIS Online layer. It is owned by University Lands, the land manager of the University of Texas System. The service states no licence, no copyright and no description, so credit University Lands and check its terms before you redistribute the data. It lists 28,840 wells on University Lands acreage in West Texas. It is not the Texas Railroad Commission's data, and not every well of the Permian Basin or of Texas.
>
> The notebooks need no login and no sample data.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Zarr data cubes: read, write, version and maintain Zarr stores](https://databrickslabs.github.io/geobrix/docs/readers/zarr): 5 Python helpers.
- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 4 Python helpers.
- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 2 Python helpers.
- [Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON](https://databrickslabs.github.io/geobrix/docs/readers/vector): 1 format.

### Functions called

Python helpers: `sample.EiaPipelinesDownloader`, `sample.HrrrZarrDownloader`, `sample.HrrrZarrDownloader.hour_path`, `sample.WellsDownloader`, `vizx.plot_interactive`, `vizx.zarr_cube_layer`, `zarr.gbx_zarr_pyramid`, `zarr.gbx_zarr_register`, `zarr.gbx_zarr_sample`, `zarr.gbx_zarr_sample_lines`, `zarr.gbx_zarr_tag`.

### Formats

[`geojson_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geojson)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog, SQL warehouses

### How to run

1. Import the notebooks into a Databricks workspace.
2. Set `catalog_name` and `schema_name` in `config_nb`. The notebook creates the schema and a Volume named `data` if they are missing.
3. Run all cells of a notebook from top to bottom.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Sizes

`SIZE` in a notebook sets how much of the storm it handles. Replace the right-hand side of the `SIZE` line, for example `SIZE = "ladder1"`.

### Notebook 01

| `SIZE` | Box | Hours |
|---|---|---|
| `default` | a box on the Permian Basin, 104.5 W to 100.5 W and 30.5 N to 33.5 N | 192, 2021-02-13 to 2021-02-20 |
| `ladder1` | all of Texas, 106.7 W to 93.5 W and 25.8 N to 36.6 N | 192, the same week |
| `ladder2` | all of Texas | 672, the whole of 2021-02 |

Only `default` has been run and timed. The other two sizes use the same code, and their times and sizes are not measured. The University Lands layer holds 28,840 wells, all in West Texas, so a bigger box grows the cube and the pipeline segments, not the wells.

## What it writes

Names are for `default`. Another size adds `_<size>` to the table names and to the folder.

### Notebook 01

- A cube `<Volume>/data-cubes/uri/cubes/hrrr_uri.zarr`: `TMP`, `UGRD` and `VGRD` for each hour, as `time`, `y` and `x`, in the HRRR Lambert projection.
- A registered table `<catalog>.<schema>.uri_hrrr_cube`, tagged `uri`.
- A wells table `<catalog>.<schema>.uri_well_hours` with one row for each well and hour: `t2m`, `u10`, `v10` and `cube_version`. It is clustered by `well_id` and `time`.
- A pipeline table `<catalog>.<schema>.uri_pipeline_cells` with one row for each cell a pipeline segment passes through and each hour. `length_m` is the length inside the cell. It is clustered by `line_id` and `time`.
- One archive hour copied to `<Volume>/data-cubes/uri/hour/` and registered as `<catalog>.<schema>.uri_hrrr_<hour>`.
- Two pyramids under `<Volume>/data-cubes/uri/pyramids/`: `native.zarr` and `webmercatorquad.zarr`.
