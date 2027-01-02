---
name: geobrix-formats
description: Use to read and write geospatial files as Spark tables with the GeoBrix *_gbx data sources. Covers raster formats (GeoTIFF, COG, NetCDF, HDF5, GRIB2, EXIF image metadata, LiDAR LAS and LAZ), vector formats (Shapefile, GeoPackage, File GDB, GeoJSON, GeoJSON Lines, any OGR format), GeoParquet and Delta or Iceberg tables with geometry, and Zarr data cubes (gbx_zarr_read, gbx_zarr_write, versions, time travel, GeoZarr pyramids with gbx_zarr_pyramid, and gbx_zarr_sample, gbx_zarr_sample_lines and gbx_zarr_zonal_stats at assets). Also how to choose a format.
---

# GeoBrix file formats

Each format has a reader and a writer with the same name: `spark.read.format("<name>_gbx")` and `df.write.format("<name>_gbx")`.
They are pure Python, need no JAR and run on every compute. `gbx.register(spark)` registers them (see `geobrix`).

## Workflow

1. Register once: `gbx.register(spark)`. `from databricks.labs.gbx.manager import register_sources` then
   `register_sources(spark, only=["gtiff_gbx"])` registers readers and writers only.
2. Pick the reader from the table. Pass a Volume path: `.load("/Volumes/<catalog>/<schema>/<volume>/dir")`.
3. Use the table: raster readers give a `tile` column (see `geobrix-raster`); vector readers give the attributes plus
   `geom_0`, `geom_0_srid` and `geom_0_srid_proj`.
4. Write with the same format name. `.mode("overwrite")` and a path; the writer options are on the writer page.

| Data | Format names |
|---|---|
| Raster | `gtiff_gbx`, `cog_gbx`, `netcdf_gbx`, and the generic `raster_gbx` (any rasterio-readable file, incl. HDF5, GRIB2) |
| Files, images, point clouds | `file_gbx` (a file listing), `exif_gbx` (EXIF metadata), `lidar_gbx` (LAS and LAZ) |
| Vector | `shapefile_gbx`, `geojson_gbx`, `geojsonl_gbx`, `gpkg_gbx`, `file_gdb_gbx`, and the generic `vector_gbx` (any OGR format) |
| Tiles | `pmtiles_gbx` (see `geobrix-tiles`) |
| Arrays | `zarr_gbx` and `gbx_zarr_read`, `gbx_zarr_write` in `databricks.labs.gbx.zarr`. Cubes add `gbx_zarr_pyramid` (a GeoZarr pyramid and its catalog table), `gbx_zarr_sample`, `gbx_zarr_sample_lines` and `gbx_zarr_zonal_stats` (read a cube at points, lines and zones) |
| Parquet | `gbx_geoparquet_read`, `gbx_geoparquet_write` in `databricks.labs.gbx.geoparquet` |

Ask the environment what it can read and write: `SELECT driver, description FROM gbx_drivers('vector') WHERE write AND allowed`.

## Choosing a format

- Start with GeoTIFF; use COG when files sit in cloud storage and are read in pieces.
- Use Zarr for cubes with a time dimension that many jobs slice or write back to. Read NetCDF, HDF5 and GRIB2 where the
  provider publishes them. Move them to Zarr or Delta when you need to write back at scale.
- Keep vector data in Delta tables with `GEOMETRY` or `GEOGRAPHY` columns and use the built-in `ST_*` functions. Use
  GeoPackage, Shapefile, GeoJSON and File GDB to exchange data with other tools.

## Rules that bite

- Vector reads run one Spark task per source file, and Serverless gives each task about 1 GB. For a large file pass
  `.option("bbox", "xmin,ymin,xmax,ymax")` and `.option("where", "population > 100000")` so the reader parses only matches.
- GeoPackage and File GDB are staged to worker-local disk before they open. A directory read many times belongs in a FILE-column
  table (see `geobrix-raster`, `geobrix-uc`).
- Raster readers split large files on a decoded-memory budget. `sizeInMB` pins that per-tile budget in MiB and `filterRegex` filters a
  directory listing.
- The Zarr `[zarr]` extra exists on the env6 wheel only. Install it for transactional stores.
- A pyramid is built with `gbx_zarr_pyramid`, in Web Mercator by default. Use `chunks="web"` on a write for a web map layout.
  Keep the pyramid on a Volume to append to it, and append from one driver at a time. The `sum` method follows the
  cube's per-chunk warp, so its edge cells can differ from a whole-raster `gdalwarp`.
- GeoParquet functions are Python only (no SQL binding). They raise `GeoParquetError` with a `Fix:` sentence. A CRS written
  as PROJJSON needs `gbx_geoparquet_read`; Databricks alone refuses it.
- The old Scala `gdal` and `ogr` readers are gone in 0.6: use the `*_gbx` names above.

## Read more

- [Choosing a format](https://databrickslabs.github.io/geobrix/docs/choosing-a-format) and [readers and writers](https://databrickslabs.github.io/geobrix/docs/readers-writers)
- [Readers overview](https://databrickslabs.github.io/geobrix/docs/readers/overview) and [writers overview](https://databrickslabs.github.io/geobrix/docs/writers/overview)
- [Vector reader](https://databrickslabs.github.io/geobrix/docs/readers/vector) and [raster reader](https://databrickslabs.github.io/geobrix/docs/readers/raster)
- [GeoParquet functions](https://databrickslabs.github.io/geobrix/docs/api/geoparquet-functions) and [Zarr stores](https://databrickslabs.github.io/geobrix/docs/api/zarr-stores)
- [Data cubes](https://databrickslabs.github.io/geobrix/docs/data-cubes), [Zarr pyramids and GeoZarr](https://databrickslabs.github.io/geobrix/docs/api/zarr-pyramids) and [sampling a cube at assets](https://databrickslabs.github.io/geobrix/docs/api/zarr-sampling)
- [Serverless and memory](https://databrickslabs.github.io/geobrix/docs/serverless-and-memory)

Files of this skill: `resources/functions.md` (readers and writers with their docs pages), `resources/recipes.md`, `resources/pitfalls.md`.
