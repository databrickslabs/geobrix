---
name: geobrix-lakeflow
description: Use to ingest geospatial files into tables with Lakeflow. Covers Lakeflow Spark Declarative Pipelines (SDP) source files and the pipeline environment, the GeoBrix Lakeflow Connect connector, Auto Loader ingestion with declare_ingest (scd2, replace, append, quarantine of bad records), read_paths for notebooks and jobs, the CURRENT and PREVIEW pipeline channels with the matching env wheel, and streaming ingestion of Shapefile, GeoJSON, LiDAR or raster folders on a Volume.
---

# GeoBrix in Lakeflow pipelines

New files land in a Volume folder. GeoBrix turns the folder into a table that keeps up with it: each update reads only new
or changed files, and every row carries `_source_path` and `_source_mtime`. All routes run at the Python level, with no JAR,
on Serverless and classic pipelines. Install and `register` are in the `geobrix` skill.

## Choose a route

| Route | Use it when |
|---|---|
| Lakeflow connector (`geobrix`) | An admin governs the folder with a Unity Catalog connection and appending new files is enough. Append-only. |
| Auto Loader ingestion (`declare_ingest`) | Files get overwritten, you need history (`scd2`) or quarantine, or folders are very large. |
| `read_paths` | A notebook or job where you own the flow. Give it a file listing or a stream. |
| Your own pipeline | Bronze: an Auto Loader `binaryFile` inventory. Silver: `read_paths` over it with a `*_gbx` reader. |

## Workflow

1. Match the wheel to the pipeline channel's runtime. `CURRENT` runs DBR 18, so use `+env5`. `PREVIEW` runs DBR 19, so use `+env6`.
   Channels move to newer runtimes: check the runtime when you create or update a pipeline.
2. Add one dependency line to the pipeline environment, with no spaces around `@`. Use the wheel of the channel and add no extra
   unless the pipeline needs it:
   `geobrix@file:///Volumes/<catalog>/<schema>/<volume>/<dir>/geobrix-<version>+env5-py3-none-any.whl` (`CURRENT`) or `+env6` (`PREVIEW`)
3. In each dataset function call `gbx.register(spark)` at the top. Do not register at module import.
4. Declare the ingest in a pipeline source file:
   `declare_ingest("main.geo.boroughs", "/Volumes/main/geo/landing/boroughs", "geojson_gbx", on_change="scd2", on_error="quarantine")`
   (`from databricks.labs.gbx.ds.changes import declare_ingest`). Or read a listing:
   `read_paths(files_df, "geojson_gbx")` (`from databricks.labs.gbx.ds.paths import read_paths`).
5. Deploy as code with a Databricks Asset Bundle. The production examples ship one each.

`resources/recipes.md` has the working calls. `resources/functions.md` lists the guide's pages and packages.

## Rules that bite

- A pipeline runs each dataset function as its own flow: a `gbx_*` name or `*_gbx` reader resolves only in the flow that
  registered it. The Python API registers on first use in each flow.
- The wrong env wheel refuses to import and names the file to install. A DBR 19 runtime takes `+env6` on either channel.
- A materialized view that calls GeoBrix Python functions is recomputed in full at each update. A streaming table over Auto Loader
  processes only the new files. Refresh selectively with `databricks bundle run <pipeline> --refresh <table>,<table>`.
- `on_change` has three modes: `scd2` (every version, the default), `replace` (latest content) and `append`.
  `on_error="quarantine"` (the `declare_ingest` default) writes unreadable data to `<table>_bad_records`; `"fail"` stops the
  update. `read_paths` defaults to `"fail"`; `"skip"` skips with a warning.
- The connector fails the update on an unreadable file, reads an overwritten file again and appends it twice, and takes its schema
  from the first file: stage one file before you create the table. A mixed-kind folder needs the `format` table option.
- Paths are `/Volumes/...` paths. An `s3://` or `abfss://` URI or a `/vsis3/` path fails with an error that names it: create an
  external Volume over the location.
- On Serverless, parallelism comes from `repartition(N, column)`. Set `num_partitions` on `read_paths` or `declare_ingest`;
  without it a large raster is read by one task.
- Built-in `st_*` functions arrive with runtime releases: a pipeline channel can lack one a notebook has. Use the `gbx_st_*`
  counterpart where it is missing.
- `spark.catalog.tableExists` is not allowed inside a pipeline sink.

## Read more

- [Ingestion overview](https://databrickslabs.github.io/geobrix/docs/ingestion/overview) and [Lakeflow SDP](https://databrickslabs.github.io/geobrix/docs/ingestion/lakeflow-sdp)
- [Auto Loader ingestion](https://databrickslabs.github.io/geobrix/docs/ingestion/auto-loader) and [read_paths](https://databrickslabs.github.io/geobrix/docs/ingestion/read-paths)
- [Lakeflow connector](https://databrickslabs.github.io/geobrix/docs/ingestion/lakeflow-connector)
- [Installation](https://databrickslabs.github.io/geobrix/docs/installation) (Serverless jobs and pipelines)

Files of this skill: `resources/functions.md`, `resources/recipes.md`, `resources/pitfalls.md`.
