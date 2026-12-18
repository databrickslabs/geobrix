# Pitfalls: geobrix-formats

- Reading a big vector file without `bbox` or `where`. One task reads the whole file and Serverless gives it about 1 GB.
- Expecting random access on Volumes. GeoPackage and File GDB are staged to local disk first; a repeated read belongs in a table.
- Using the old Scala `gdal` or `ogr` readers. They are gone; use the `*_gbx` formats.
- Skipping `register`. The formats exist only after `gbx.register(spark)` (or `register_sources`).
- Installing the `zarr` extra on the env5 wheel. It exists on env6 only.
- Looking for SQL for GeoParquet. The functions are Python only and raise `GeoParquetError` with a `Fix:` sentence.
- Choosing NetCDF for a cube you write back to. Use Zarr for that.
