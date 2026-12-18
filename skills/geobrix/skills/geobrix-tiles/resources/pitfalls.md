# Pitfalls: geobrix-tiles

- Writing PMTiles from a frame with extra or reordered columns. The writer takes exactly `z`, `x`, `y`, `bytes`.
- Forgetting that `gbx_st_asmvt_pyramid` returns `mvt_bytes`. Rename it to `bytes` before the writer.
- Passing projected geometry to `gbx_st_asmvt_pyramid`. Its input must be EPSG:4326 longitude and latitude.
- Passing map-coordinate geometry to `gbx_st_asmvt`. It wants tile-local coordinates (0 to the extent).
- Mixing the argument order. `gbx_pmtiles_agg` is `(bytes, z, x, y)`; the writer frame is `(z, x, y, bytes)`.
- Using `gbx_pmtiles_agg` for a huge pyramid. It holds about 100 MiB of payload; use the writer.
- Assuming `y` counts from the south. XYZ counts from the north-west corner.
- Decoding a terrain tile as colour. Pick `terrain-rgb` or `terrarium` to match the client and decode with `gbx_rst_terraindecode`.
- Looking for SQL for `gbx_tiles_write` and its siblings. They are Python functions only.
