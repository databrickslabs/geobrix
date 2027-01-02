<!-- Generated; do not edit. -->

# Functions of `geobrix-formats`

GeoBrix 0.6.x. This skill has no SQL function of its own. The sections below list the docs pages, readers and writers, and Python packages of its capability guides.

## Zarr data cubes: read, write, version and maintain Zarr stores

Read and write Zarr arrays as tables, register stores in Unity Catalog and write them transactionally. Covers versions, time travel, tags, retention, optimize and performance limits. Build GeoZarr web map pyramids with gbx_zarr_pyramid and list them in a catalog table. Sample a cube at points, tracks, lines and zones with gbx_zarr_sample, gbx_zarr_sample_lines and gbx_zarr_zonal_stats.

Read more: [Zarr Reader](https://databrickslabs.github.io/geobrix/docs/readers/zarr), [Data Cubes](https://databrickslabs.github.io/geobrix/docs/data-cubes), [Zarr Writer](https://databrickslabs.github.io/geobrix/docs/writers/zarr), [Zarr Function Reference](https://databrickslabs.github.io/geobrix/docs/api/zarr-functions).

This guide has no SQL function.

Readers and writers (`spark.read.format(name)`, `df.write.format(name)`):

| Format | Kind | Since | Docs |
|---|---|---|---|
| `zarr_gbx` | reader | 0.6.0 | [readers/zarr](https://databrickslabs.github.io/geobrix/docs/readers/zarr) |

Python packages: `databricks.labs.gbx.zarr`.

## Read and write raster file formats: GeoTIFF, COG, NetCDF, EXIF and LiDAR

Read and write GeoTIFF, Cloud Optimized GeoTIFF, NetCDF and any GDAL raster as Spark tables. Also reads file listings, EXIF image metadata and LiDAR point clouds.

Read more: [Readers Overview](https://databrickslabs.github.io/geobrix/docs/readers), [Writers Overview](https://databrickslabs.github.io/geobrix/docs/writers/overview), [Readers & Writers](https://databrickslabs.github.io/geobrix/docs/readers-writers), [Choosing a Format](https://databrickslabs.github.io/geobrix/docs/choosing-a-format).

This guide has no SQL function.

Readers and writers (`spark.read.format(name)`, `df.write.format(name)`):

| Format | Kind | Since | Docs |
|---|---|---|---|
| `cog_gbx` | reader and writer | 0.5.0 | [readers/cog](https://databrickslabs.github.io/geobrix/docs/readers/cog) |
| `exif_gbx` | reader | 0.5.2 | [readers/exif](https://databrickslabs.github.io/geobrix/docs/readers/exif) |
| `file_gbx` | reader | 0.5.0 | [readers/file](https://databrickslabs.github.io/geobrix/docs/readers/file) |
| `gtiff_gbx` | reader and writer | 0.4.0 | [readers/geotiff](https://databrickslabs.github.io/geobrix/docs/readers/geotiff) |
| `lidar_gbx` | reader and writer | 0.5.2 | [readers/lidar](https://databrickslabs.github.io/geobrix/docs/readers/lidar) |
| `netcdf_gbx` | reader and writer | 0.4.1 | [readers/netcdf](https://databrickslabs.github.io/geobrix/docs/readers/netcdf) |
| `raster_gbx` | reader and writer | 0.4.0 | [readers/raster](https://databrickslabs.github.io/geobrix/docs/readers/raster) |

## Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON

Read and write Shapefile, GeoPackage, File Geodatabase, GeoJSON and GeoJSON Lines as Spark tables. The generic vector reader opens any OGR-supported format.

Read more: [Vector Reader](https://databrickslabs.github.io/geobrix/docs/readers/vector), [Vector Writer](https://databrickslabs.github.io/geobrix/docs/writers/vector), [Shapefile Reader](https://databrickslabs.github.io/geobrix/docs/readers/shapefile), [Shapefile Writer](https://databrickslabs.github.io/geobrix/docs/writers/shapefile).

This guide has no SQL function.

Readers and writers (`spark.read.format(name)`, `df.write.format(name)`):

| Format | Kind | Since | Docs |
|---|---|---|---|
| `file_gdb_gbx` | reader and writer | 0.4.0 | [readers/filegdb](https://databrickslabs.github.io/geobrix/docs/readers/filegdb) |
| `geojson_gbx` | reader and writer | 0.4.0 | [readers/geojson](https://databrickslabs.github.io/geobrix/docs/readers/geojson) |
| `geojsonl_gbx` | reader and writer | 0.4.0 | [writers/geojsonl](https://databrickslabs.github.io/geobrix/docs/writers/geojsonl) |
| `gpkg_gbx` | reader and writer | 0.4.0 | [readers/geopackage](https://databrickslabs.github.io/geobrix/docs/readers/geopackage) |
| `shapefile_gbx` | reader and writer | 0.4.0 | [readers/shapefile](https://databrickslabs.github.io/geobrix/docs/readers/shapefile) |
| `vector_gbx` | reader and writer | 0.4.0 | [readers/vector](https://databrickslabs.github.io/geobrix/docs/readers/vector) |

## GeoParquet, Databricks spatial types and Delta, Iceberg and Parquet tables

Read, write and check GeoParquet files, and store geometry in Parquet, Delta and Iceberg tables. Explains how the Databricks spatial types map to Parquet.

Read more: [GeoParquet Reader](https://databrickslabs.github.io/geobrix/docs/readers/geoparquet), [GeoParquet Writer](https://databrickslabs.github.io/geobrix/docs/writers/geoparquet), [GeoParquet Function Reference](https://databrickslabs.github.io/geobrix/docs/api/geoparquet-functions), [Big Data Formats](https://databrickslabs.github.io/geobrix/docs/formats/overview).

This guide has no SQL function.

Python packages: `databricks.labs.gbx.geoparquet`.
