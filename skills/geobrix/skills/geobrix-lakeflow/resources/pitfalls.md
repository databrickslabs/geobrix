# Pitfalls: geobrix-lakeflow

- Registering at module import. Register at the top of each dataset function.
- Installing the wheel of the wrong runtime. `CURRENT` is DBR 18 (`+env5`), `PREVIEW` is DBR 19 (`+env6`).
- A space around `@` in a dependency line.
- Using the connector for overwritten files. It appends them again; use `declare_ingest` with `scd2` or `replace`.
- Creating a connector table before any file exists. The schema comes from the first file.
- Pointing a reader at `s3://` or `abfss://`. Create an external Volume and use its `/Volumes` path.
- Expecting a materialized view over GeoBrix Python functions to be incremental. It recomputes in full.
- Leaving `num_partitions` unset on Serverless for a large raster. One task reads it.
- Using `spark.catalog.tableExists` in a sink.
