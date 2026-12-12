# strata: a geospatial workshop on the Databricks platform

A workshop example that shows how far the Databricks platform takes you on geospatial work, and uses [GeoBrix](https://databrickslabs.github.io/geobrix/) where the product stops. It is a work in progress: only the workspace check exists so far.

The example is a Lakeflow bundle. It prepares the data once, serves it from the engine that fits each question, and checks that the workspace has every feature it needs.

> **Runs on Serverless.** The job tasks run on Serverless environment 6 with the GeoBrix env6 wheel and no JAR.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 6 Python helpers.
- [Read and write vector file formats: Shapefile, GeoPackage, File GDB and GeoJSON](https://databrickslabs.github.io/geobrix/docs/readers/vector): 3 formats.
- [GeoParquet, Databricks spatial types and Delta, Iceberg and Parquet tables](https://databrickslabs.github.io/geobrix/docs/readers/geoparquet): 1 Python helper.

### Functions called

No GeoBrix function is called in the code of this example.

Python helpers: `geoparquet.gbx_geoparquet_read`, `sample.ArcGisFeatureDownloader`, `sample.DemDownloader`, `sample.NaipDownloader`, `sample.OvertureClient`, `sample.fetch_files`, `sample.raster_valid`.

### Formats

[`file_gdb_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/filegdb), [`geojson_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/geojson), [`shapefile_gbx`](https://databrickslabs.github.io/geobrix/docs/readers/shapefile)

### Compute and products

- Compute: Serverless environment 6, with no JAR.
- Products: Unity Catalog, Lakeflow Declarative Pipelines, Databricks Asset Bundles, Genie

### How to run

1. Stage the GeoBrix env6 wheel on a Unity Catalog Volume.
2. Copy `lakeflow/databricks.override.yml.example` to `lakeflow/databricks.override.yml` and fill in your values.
3. Deploy the Lakeflow bundle in `lakeflow/` and run its `verify` task to check the workspace.
<!-- END GENERATED what-this-shows -->

## What is here

- [`lakeflow/`](lakeflow/README.md) holds the bundle. Its `verify` task checks the workspace features (a Lakehouse//RT warehouse, FILE columns, Lakebase, Zerobus, Genie and the managed MCP server) and writes a report table.

See [`lakeflow/README.md`](lakeflow/README.md) to deploy and run it.

---
