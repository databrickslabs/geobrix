# Data cubes

![Data cubes: stage a cube, register and tag it, sample it at assets, keep the samples as tables, and map the cube](../../../resources/images/diagrams/data-cubes/data-cubes-overview.png)

Example notebooks that use **Zarr as the lens on a data cube**: a weather grid with a time axis. Each notebook stages a real cube and reads it at real places. It keeps the result as a table a SQL warehouse can query, and maps the cube. See [Data cubes](https://databrickslabs.github.io/geobrix/docs/data-cubes) in the docs.

| Notebook | What it shows |
|---|---|
| [`01_energy_assets_hrrr`](01_energy_assets_hrrr.ipynb) | University Lands wells and EIA pipelines in Winter Storm Uri. It stages 192 hourly NOAA HRRR analyses over a box on the Permian Basin as one Zarr cube. It registers and tags the cube. It then samples the cube for every hour at 28,753 University Lands wells with the bilinear method, and along 1,475 pipeline segments. It reads one archive hour in place and checks it against the cube at every well. Two warehouse recipes run in SQL on the two tables. A native pyramid and a web map pyramid of the cube are each drawn on a map. |
| [`02_crop_fields_gridmet`](02_crop_fields_gridmet.ipynb) | Corn fields against a season of daily weather. It takes the 2024 corn fields of Story County, Iowa, from the USDA Crop Sequence Boundaries. It reads gridMET daily maximum temperature and vapour pressure deficit for 2024 from NetCDF and writes them as one managed Zarr store over Iowa. It computes the mean, the maximum and the coverage of each field for every day from April to October. A SQL recipe counts the heat-stress days of each field. It builds a native pyramid of the season's temperature, and draws July on a map. |
| [`03_shipping_ais_era5`](03_shipping_ais_era5.ipynb) | Cargo ships and tankers in Hurricane Helene. It copies five days of AIS ship positions over the Gulf of Mexico, 508,043 positions of 1,270 ships. It copies hourly ERA5 wind and wave height for the same box and days as one Zarr cube, then registers and tags it. It reads the cube at each position and its own time, linear in time and bilinear in space. A SQL query counts the ships over each wave height from 2 m to 6 m: 10 ships met seas over 4 m, and none over 5 m. The highest was 4.91 m. |
| [`04_forecast_gefs`](04_forecast_gefs.ipynb) | The NOAA GEFS ensemble forecast of Hurricane Helene as one cube, by run, lead and member. It fetches only the three GRIB messages it needs from each file, as byte ranges: 4.8% of the whole files. It reads the GRIB files with `raster_gbx` and writes one managed Zarr store with CF forecast axes. It draws a pyramid with a slider for each axis, and reads every run that forecasts one valid hour. It samples seven Gulf ports and keeps the latest run for each valid hour in SQL. Last, it appends the next run to the store and the pyramid. |

`config_nb` holds the install, the Unity Catalog location and the function registration. It also holds the helpers that keep a step when its input is the same and build it again when it changed. Each notebook runs it with `%run ./config_nb`. You do not run it on its own.

> **No JAR needed.** The notebooks run on the env wheel alone: `geobrix[zarr,vizx]` from the env6 wheel on **Serverless environment 6**. See [Installation](https://databrickslabs.github.io/geobrix/docs/installation).

> **Data, notebook 01: NOAA HRRR, EIA pipelines and University Lands well records.**
> - **Weather.** `HrrrZarrDownloader` copies a box and a range of hours of the `hrrrzarr` archive. It is a University of Utah copy of the NOAA High-Resolution Rapid Refresh, listed in the AWS Registry of Open Data. NOAA states that the data "are open to the public and can be used as desired". NOAA asks for attribution and does not allow any claim of endorsement. The cube is cut to a box, so it is modified data and is not NOAA's original. The bucket is read anonymously.
> - **Pipelines.** `EiaPipelinesDownloader` reads the crude oil and natural gas pipeline layers of the U.S. Energy Information Administration. Each layer states "None (public use)" and gives no warranty. The layers date from January 2020.
> - **Wells.** `WellsDownloader` reads the `WellSHL` feature service, a public ArcGIS Online layer. It is owned by University Lands, the land manager of the University of Texas System. The service states no licence, no copyright and no description, so credit University Lands and check its terms before you redistribute the data. It lists 28,840 wells on University Lands acreage in West Texas. It is not the Texas Railroad Commission's data, and not every well of the Permian Basin or of Texas.
>
> **Data, notebook 02: USDA NASS Crop Sequence Boundaries and gridMET.**
> - **Fields.** `CsbDownloader` copies the national Crop Sequence Boundaries zip, 2018-2025 revision 23, and clips it to Iowa. The USDA National Agricultural Statistics Service developed the boundaries with the USDA Economic Research Service. Its [metadata](https://www.nass.usda.gov/research-and-science/crop-sequence-boundaries/metadata-crop-sequence-boundaries-2025) states that they "are provided to the public as is and are considered public domain and free to redistribute". NASS "does not warrant any conclusions drawn from these data". The boundaries are fields estimated from the Cropland Data Layer, not ownership lines.
> - **Weather.** `GridmetDownloader` copies one NetCDF file a variable and year from the Climatology Lab's gridMET. Its page states: "To the extent possible under law, John Abatzoglou has waived all copyright and related or neighboring rights to gridMET." It carries the CC0 mark. Cite Abatzoglou, J. T. (2013), Int. J. Climatol., 33: 121-131.
>
> **Data, notebook 03: AIS from MarineCadastre.gov and ERA5 through ARCO-ERA5.**
> - **Ship positions.** `AisDownloader` copies the daily AIS files that NOAA and the Bureau of Ocean Energy Management publish on MarineCadastre.gov. All five days come from one host, `noaaocm.blob.core.windows.net`. The [NOAA InPort record](https://www.fisheries.noaa.gov/inport/item/73064) gives Access Constraints "None" and Use Constraints "For coastal and ocean planning". It states no licence text. The reports come from the US Coast Guard's receivers on land and are cut to the US Exclusive Economic Zone. The files are cut and thinned, so they are modified data.
> - **Weather.** `ArcoEra5Downloader` copies a box and a range of hours of Google's ARCO-ERA5, a Zarr copy of ERA5. ECMWF produces ERA5 for the Copernicus Climate Change Service. The [Climate Data Store](https://cds.climate.copernicus.eu/datasets/reanalysis-era5-single-levels) gives its licence as CC BY 4.0, DOI 10.24381/cds.adbb2d47. The notice for the modified data reads: "Contains modified Copernicus Climate Change Service information [2024]. Neither the European Commission nor ECMWF is responsible for any use that may be made of the Copernicus information or data it contains." The ARCO-ERA5 README says wave variables are missing, but the store holds the wave height this notebook reads.
>
> **Data, notebook 04: NOAA GEFS and the USDOT Major Ports.**
> - **Forecast.** NOAA's National Centers for Environmental Prediction (NCEP) produce GEFS. `GefsDownloader` reads its 0.5 degree files on the public `noaa-gefs-pds` bucket, in NOAA's Open Data Dissemination program. The [AWS Registry of Open Data](https://registry.opendata.aws/noaa-gefs/) states: "NOAA data disseminated through NODD are open to the public and can be used as desired." NOAA requests attribution, and does not allow any claim of endorsement or affiliation. Modified data may not be called original, unaltered NOAA data. The files hold three messages of each original, and the store is cut to a box. So both are modified data. The registry asks for this citation: "NOAA Global Ensemble Forecast System (GEFS) was accessed on `DATE` from https://registry.opendata.aws/noaa-gefs."
> - **Ports.** The seven port coordinates are from the Major Ports layer of the National Transportation Atlas Database. The USDOT Bureau of Transportation Statistics publishes it. The layer states no terms, so credit the Bureau of Transportation Statistics.
>
> The notebooks need no login and no sample data.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 11 Python helpers.
- [Zarr data cubes: read, write, version and maintain Zarr stores](https://databrickslabs.github.io/geobrix/docs/readers/zarr): 8 Python helpers.
- [Read and write raster file formats: GeoTIFF, COG, NetCDF, EXIF and LiDAR](https://databrickslabs.github.io/geobrix/docs/readers): 2 formats.
- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 2 Python helpers.
- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 1 function.
- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 1 function.
- [Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON](https://databrickslabs.github.io/geobrix/docs/readers/vector): 1 format.

### Functions called

2 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_rst_bandmetadata`, `gbx_rst_separatebands`

Python helpers: `sample.AisDownloader`, `sample.AisDownloader.file_name`, `sample.ArcoEra5Downloader`, `sample.CsbDownloader`, `sample.EiaPipelinesDownloader`, `sample.GefsDownloader`, `sample.GefsDownloader.file_name`, `sample.GridmetDownloader`, `sample.HrrrZarrDownloader`, `sample.HrrrZarrDownloader.hour_path`, `sample.WellsDownloader`, `vizx.plot_interactive`, `vizx.zarr_cube_layer`, `zarr.gbx_zarr_pyramid`, `zarr.gbx_zarr_read`, `zarr.gbx_zarr_register`, `zarr.gbx_zarr_sample`, `zarr.gbx_zarr_sample_lines`, `zarr.gbx_zarr_tag`, `zarr.gbx_zarr_write`, `zarr.gbx_zarr_zonal_stats`.

### Formats

[`geojson_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geojson), [`netcdf_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/netcdf), [`raster_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/raster)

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

`SIZE` in a notebook sets how much it handles. Replace the right-hand side of the `SIZE` line, for example `SIZE = "ladder1"`.

### Notebook 01

| `SIZE` | Box | Hours |
|---|---|---|
| `default` | a box on the Permian Basin, 104.5 W to 100.5 W and 30.5 N to 33.5 N | 192, 2021-02-13 to 2021-02-20 |
| `ladder1` | all of Texas, 106.7 W to 93.5 W and 25.8 N to 36.6 N | 192, the same week |
| `ladder2` | all of Texas | 672, the whole of 2021-02 |

Only `default` has been run and timed. The other two sizes use the same code, and their times and sizes are not measured. The University Lands layer holds 28,840 wells, all in West Texas, so a bigger box grows the cube and the pipeline segments, not the wells.

### Notebook 02

| `SIZE` | Fields | Seasons |
|---|---|---|
| `default` | the corn fields of Story County, Iowa | 2024 |
| `ladder1` | the corn fields of all of Iowa | 2024 |
| `ladder2` | the corn fields of all of Iowa | 2020 to 2024, the corn of each season |

Only `default` has been run and timed on Serverless. The cube always covers all of Iowa, so `ladder1` grows the fields and not the cube. `ladder2` copies a gridMET file for each variable and year. At `ladder2` a field counts once for each season it grew corn, so the counts are of field-seasons, not of fields. The pyramid it builds covers the last season only.

### Notebook 03

| `SIZE` | Box | Days |
|---|---|---|
| `default` | the Gulf of Mexico, 98 W to 80 W and 18 N to 31 N | 2024-09-24 to 2024-09-28 |
| `ladder1` | the US coasts, 128 W to 64 W and 17 N to 50 N | the same days |

Only `default` has been run and timed on Serverless. `ladder1` was run once on a local Spark: 1,111,059 positions of 2,719 ships, on a grid of 133 x 257 cells. The box does not take in Alaska or Hawaii.

### Notebook 04

| `SIZE` | Members | Files a run |
|---|---|---|
| `default` | `gec00` and `gep01` to `gep05`, 6 members | 126 |
| `ladder1` | `gec00` and `gep01` to `gep30`, all 31 members | 651 |

The runs, the leads and the box are the same at both sizes. Only `default` has been run and timed on Serverless. `ladder1` was run once on a local Spark, from an empty Volume: 5,859 tiles of the three runs and 9,114 port rows, with every check passed. Its viewer draws the first six members, since the full product is 1,302 frames.

## What it writes

Names are for `default`. Another size adds `_<size>` to the table names and to the folder.

### Notebook 01

- A cube `<Volume>/data-cubes/uri/cubes/hrrr_uri.zarr`: `TMP`, `UGRD` and `VGRD` for each hour, as `time`, `y` and `x`, in the HRRR Lambert projection.
- A registered table `<catalog>.<schema>.uri_hrrr_cube`, tagged `uri`.
- A wells table `<catalog>.<schema>.uri_well_hours` with one row for each well and hour: `t2m`, `u10`, `v10` and `cube_version`. It is clustered by `well_id` and `time`.
- A pipeline table `<catalog>.<schema>.uri_pipeline_cells` with one row for each cell a pipeline segment passes through and each hour. `length_m` is the length inside the cell. It is clustered by `line_id` and `time`.
- One archive hour copied to `<Volume>/data-cubes/uri/hour/` and registered as `<catalog>.<schema>.uri_hrrr_<hour>`.
- Two pyramids under `<Volume>/data-cubes/uri/pyramids/`: `native.zarr` and `webmercatorquad.zarr`.

### Notebook 02

The clip is shared by the sizes. The gridMET files and the cube are named by their seasons. So `ladder1` uses `gridmet_2024` too, and `ladder2` writes `gridmet_2020_2024`.

- The Iowa clip of the Crop Sequence Boundaries at `<Volume>/data-cubes/crops/csb_19/csb_19.gpkg`, in EPSG:5070.
- A fields table `<catalog>.<schema>.crop_fields_corn` with one row for each corn field and season: `field_id`, `season`, `county`, `acres` and the polygon `geom`. It is clustered by `season` and `field_id`.
- The gridMET NetCDF files at `<Volume>/data-cubes/crops/netcdf/gridmet_2024/`.
- A managed Zarr store `<catalog>.<schema>.gridmet_2024`, with `tmmx` and `vpd` for each day over Iowa, tagged `crops`. Its files are under `<Volume>/data-cubes/crops/cubes/`.
- A field-day table `<catalog>.<schema>.crop_field_days` with one row for each field and day from April to October. It holds `cells`, the mean, maximum and coverage of `tmmx` and `vpd`, and `cube_version`. It is clustered by `field_id` and `day`.
- A native pyramid of `tmmx` for the season at `<Volume>/data-cubes/crops/pyramids/tmmx_native.zarr`.

### Notebook 03

- The AIS positions of each day at `<Volume>/data-cubes/helene/ais/<day>/`, one Parquet file a day.
- A cube `<Volume>/data-cubes/helene/cubes/helene_era5.zarr`: `u10`, `v10` and `swh` for each hour, as `time`, `latitude` and `longitude`.
- A registered table `<catalog>.<schema>.helene_era5_cube`, tagged `helene`.
- A position table `<catalog>.<schema>.ais_exposure` with one row for each position. It keeps the AIS columns, such as `MMSI`, `BaseDateTime`, `LAT`, `LON` and `SOG`. It adds `u10`, `v10`, `swh`, `wind_speed` and `cube_version`. It is clustered by `MMSI` and `BaseDateTime`.
- A ship-hour table `<catalog>.<schema>.ais_vessel_hours` with one row for each ship and hour. It holds the highest wave height and wind, the mean speed over ground and the position. It is clustered by `MMSI` and `hour`.

### Notebook 04

- The GRIB files of each run at `<Volume>/data-cubes/gefs-helene/gefs/<run>/`, one file for each member and lead, with a stamp beside each.
- A tiles table `<catalog>.<schema>.gefs_grib_tiles` with one row for each variable of each file, cut to the box.
- A managed Zarr store `<catalog>.<schema>.gefs_helene`: `prmsl`, `u10` and `v10`, as `init_time`, `lead_time`, `member`, `latitude` and `longitude`. The first version is tagged `two-runs`, and the latest holds three runs. Its files are under `<Volume>/data-cubes/gefs-helene/cubes/`.
- A WebMercatorQuad pyramid of `prmsl` at `<Volume>/data-cubes/gefs-helene/pyramids/prmsl_webmercator.zarr`.
- A port table `<catalog>.<schema>.gefs_port_members` with one row for each port, run, lead and member. It is clustered by `asset_id` and `valid_time`.
- An ensemble table `<catalog>.<schema>.gefs_port_ensemble` with the members folded into one row for each port, run and valid hour. It is clustered the same way.
