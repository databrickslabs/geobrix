---
name: geobrix-tiles
description: Use to build web map tiles with GeoBrix. Covers Mapbox vector tiles (MVT, gbx_st_asmvt and gbx_st_asmvt_pyramid), PMTiles archives (the pmtiles_gbx writer and reader, gbx_pmtiles_agg, TileJSON), tile tables and tile ids (gbx_tiles_write, gbx_tile_id), XYZ raster web tiles and pyramids (gbx_rst_xyzpyramid), and terrain tiles from a DEM in Terrain-RGB or Terrarium encoding (gbx_rst_terrainpyramid, gbx_rst_terraindecode).
---

# GeoBrix tiles

A tile pyramid is rows of `(z, x, y, bytes)`: the zoom, the column and row of the XYZ grid, and an encoded image or MVT.
Build the rows, then write them to PMTiles or a tile table. Install and `register` are in the `geobrix` skill.

## Workflow

1. Register once: `gbx.register(spark)`.
2. Build tile rows:
   - Vector: `gbx_st_asmvt_pyramid(geom, attrs, min_z, max_z, layer_name)` takes geometry in EPSG:4326 longitude and latitude
     (it projects per tile itself) and returns `z`, `x`, `y`, `mvt_bytes` for each web tile
     a feature touches. A pyramid of more than 1,000,000 tiles raises. `gbx_st_asmvt(geom, attrs, layer_name)` folds a group
     of features into one tile layer: group by `z, x, y`, with geometry already in tile-local coordinates (0 to the extent).
   - Raster: `gbx_rst_xyzpyramid(tile, min_z, max_z, format, size)` for every web tile; `gbx_rst_tilexyz` for one.
   - Terrain: `gbx_rst_terrainpyramid(tile, min_z, max_z, encoding)` from a DEM; `gbx_rst_terraindecode` reads heights back.
   - COG folder: `spark.read.format("pmtiles_gbx").option("source", "raster")` cuts a folder of COGs into an XYZ pyramid.
3. Write: rename `mvt_bytes` to `bytes`, then `df.select("z", "x", "y", "bytes").write.format("pmtiles_gbx")` (sharded by default; `shardZoom=0` gives one file),
   or `gbx_pmtiles_agg` for a pyramid that fits one Spark cell, or a tile table with `gbx_tiles_write`.
4. Read back: `spark.read.format("pmtiles_gbx").option("source", "archive")`; look up ids with `gbx_tile_id` and `gbx_tile_zxy`.

`resources/functions.md` lists every tile function. `resources/recipes.md` has working calls.

## Rules that bite

- The `pmtiles_gbx` writer needs exactly the columns `z`, `x`, `y`, `bytes`, in that order. Extra, missing or reordered columns
  raise an error. `y` counts from the north-west origin (XYZ), not the TMS origin.
- `gbx_pmtiles_agg` takes `(bytes, z, x, y)` (bytes first) and returns one `BINARY` archive. It holds about 100 MiB of tile
  payload by default and cannot pass the 2 GiB Spark cell limit. Use the writer for larger pyramids.
- Terrain tiles carry heights in the colour bytes: a pixel is a number, not a colour. Choose `terrain-rgb` (the default) or
  `terrarium` to match the map client. Terrain functions need the 0.6.1 release or later.
- The `gbx_tiles_*` functions (`gbx_tiles_write`, `gbx_tiles_tilejson`, `gbx_tiles_set_metadata`, `gbx_tiles_to_pmtiles`, `gbx_tiles_from_pmtiles`) are
  Python only, with no SQL binding. `gbx_tile_id` and `gbx_tile_zxy` work in SQL and Python.
- The writers run at the Python level on every compute, Serverless included. No JAR is needed.
- Generators (`gbx_st_asmvt_pyramid`, `gbx_rst_xyzpyramid`, `gbx_rst_terrainpyramid`) are table functions: call them as
  `FROM t, LATERAL f(...)`.
- On Unity Catalog, `gbx_st_asmvt` has no aggregate form: collect features and call `gbx_st_asmvt_array` (see `geobrix-uc`).
- To view a result in a notebook use VizX `plot_pmtiles` (see `geobrix`).

## Read more

- [PMTiles writer](https://databrickslabs.github.io/geobrix/docs/writers/pmtiles) and [reader](https://databrickslabs.github.io/geobrix/docs/readers/pmtiles)
- [Tile tables](https://databrickslabs.github.io/geobrix/docs/writers/tile-tables) and [terrain tiles](https://databrickslabs.github.io/geobrix/docs/writers/terrain-tiles)
- [PMTiles functions](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions) and [tiles functions](https://databrickslabs.github.io/geobrix/docs/api/tiles-functions)
- [VectorX functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions) (the MVT encoders)

Files of this skill: `resources/functions.md`, `resources/recipes.md`, `resources/pitfalls.md`.
