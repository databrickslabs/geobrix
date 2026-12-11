---
name: geobrix-grids
description: Use for discrete global grids with GeoBrix gbx_bng_*, gbx_quadbin_*, gbx_custom_* and gbx_h3_* functions. Covers the British National Grid (BNG, OSGB, EPSG:27700) cells, resolutions, k-rings and k-loops, polyfill, tessellate, cell union and gap fill, Quadbin cells, custom grids you define, and the H3 helpers that the built-in h3_* functions lack (cell fill, geometry k-ring, cell bounding box).
---

# GeoBrix grids

Grid functions turn points and geometries into cell ids and walk or combine cells. BNG is the main grid. Quadbin and custom
grids use the same shape of API. Install and `register` are in the `geobrix` skill. Rasters onto grids is in `geobrix-raster`.

## Workflow

1. Register once: `gbx.register(spark)`.
2. Index: `gbx_bng_pointascell(geom, resolution)`, `gbx_quadbin_pointascell(longitude, latitude, resolution)`,
   `gbx_custom_pointascell(point, grid, resolution)`.
3. Cover a geometry: `*_polyfill` (cells whose centre is inside), `*_tessellate` (one chip per cell: `cellid`, `core`, `chip`).
4. Walk: `*_kring`, `*_kloop`, `*_geomkring`, `*_geomkloop`. The `*explode` forms return one row per cell.
5. Combine: `*_cellunion`, `*_cellintersection` and their `_agg` forms; `*_cellfill` fills NULL cells from neighbours.

`resources/functions.md` lists every grid function. `resources/recipes.md` has working calls.

## Which grid

| Need | Use |
|---|---|
| British National Grid, UK data | `gbx_bng_*` |
| Global web-map cells indexed by longitude and latitude | `gbx_quadbin_*` |
| Your own origin, bounds and cell sizes | `gbx_custom_grid(...)`, then `gbx_custom_*` |
| H3 hexagons | The built-in `h3_*` functions first. GeoBrix adds `gbx_h3_cellfill`, `gbx_h3_geomkring`, `gbx_h3_geomkloop`, `gbx_h3_cell_bbox` |

## Rules that bite

- BNG resolution is an integer from 1 to 6 (1 = 100 km, 2 = 10 km, 3 = 1 km, 4 = 100 m, 5 = 10 m, 6 = 1 m; a negative value is
  the quadrant form) or a string such as `'1km'`. A value in metres (`1000`) is not a resolution.
- `gbx_bng_pointascell` takes BNG eastings and northings (EPSG:27700), not WGS84 longitude and latitude. Transform first,
  or use `gbx_bng_eastnorthasbng(easting, northing, resolution)`. BNG sample data must lie in Great Britain.
- `gbx_bng_cellarea` returns square kilometres. A BNG cell id is a string such as `'TQ3080'`; Quadbin and H3 ids are `BIGINT`.
- `*explode` functions return one row per cell. They are table functions: call them as
  `FROM t, LATERAL gbx_bng_kringexplode(cellid, 1)`. The select-list form exists only where the JAR is loaded.
- `gbx_quadbin_polyfill` covers the bounding box of the geometry, not its shape. Use `gbx_quadbin_tessellate` for the shape.
- `gbx_custom_grid(...)` raises on bounds or sizes that are not valid. Pass the grid struct it returns to the other functions.
- When both a built-in `h3_*` and a GeoBrix function fit, prefer the built-in. A name without `gbx_` is not GeoBrix.
- Geometry arguments take WKB or WKT in the session, and a `GEOMETRY` too in native mode (`geometry="native"`). On dedicated compute with the JAR, the BNG and custom-grid functions that take a geometry run at a JVM form in native mode. It takes every form (a `GEOMETRY`, a `GEOGRAPHY`, WKB, EWKB, WKT, EWKT), and `explode(gbx_bng_polyfill(g, 3))` works on it. Unity Catalog takes `GEOMETRY(ANY)` in the SRID of the grid (BNG 27700,
  Quadbin and H3 4326): see `geobrix-uc`.

## Read more

- [GridX functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions)
- [Grid raster tessellation](https://databrickslabs.github.io/geobrix/docs/api/grid-raster-tessellation)
- [Databricks spatial types and functions](https://databrickslabs.github.io/geobrix/docs/databricks-spatial) (the built-in H3)
- [Versions and names](https://databrickslabs.github.io/geobrix/docs/versions)

Files of this skill: `resources/functions.md`, `resources/recipes.md`, `resources/pitfalls.md`.
