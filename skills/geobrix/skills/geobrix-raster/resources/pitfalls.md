# Pitfalls: geobrix-raster

- Loading a multi-gigabyte raster whole. Prepare a COG and read windows (virtual tiles) instead.
- Treating a tile as bytes. It is a struct: use `tile.raster` for bytes (NULL on a virtual tile) and the tile functions otherwise.
- Zero-based band indexes. `rst_ndvi(tile, red_idx, nir_idx)` counts from 1.
- Passing WKB `BINARY` to `rst_clip` on Unity Catalog, where the cutline is a `GEOMETRY`: follow `geobrix-uc`. In the session `rst_clip` takes WKT, WKB or a `GEOMETRY`.
- Calling a generator (`rst_retile`, `rst_h3_rastertogrid*`) in a select list. Use `FROM t, LATERAL f(...)`.
- Calling an `_agg` function without a `GROUP BY`.
- Putting a tile over 64 MiB decoded in a Unity Catalog table. Keep the COG in a FILE column and read a window.
- Using Mosaic's unprefixed `rst_*` names. GeoBrix SQL names start with `gbx_rst_`.
- Expecting GeoSAM in SQL. It is the Python API `segment_raster`, and it needs a GPU.
