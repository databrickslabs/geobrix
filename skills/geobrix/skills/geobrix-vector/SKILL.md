---
name: geobrix-vector
description: Use for vector geometry work with GeoBrix gbx_st_* functions, beside the built-in ST functions. Covers explaining and repairing invalid geometry (gbx_st_makevalid), snap, simplify, node and reduce precision, polygon coverage checks for gaps and overlaps, CRS and custom CRS (SRID, EPSG, WKT, PROJ4, transform), antimeridian wrap and split, subdividing huge polygons, TIN triangulation and elevation interpolation, and migrating legacy Mosaic geometry to WKB.
---

# GeoBrix vector functions

`gbx_st_*` functions add to the built-in `st_*` functions. They do not replace them: when a built-in does the job, use it.
Install and `register` are in the `geobrix` skill. Vector tiles (`gbx_st_asmvt`) are in `geobrix-tiles`; vector files are in
`geobrix-formats`.

## Workflow

1. Register once: `gbx.register(spark)`. Python: `from databricks.labs.gbx.vectorx import functions as vx`.
2. Gate the work: run the built-in `ST_IsValid` as a cheap boolean first, then pass only flagged rows to
   `gbx_st_explainvalidity` (a JSON diagnosis with a code and the coordinate) or `gbx_st_makevalid` (a repair).
3. Clean: `gbx_st_snap`, `gbx_st_simplifypreservetopology`, `gbx_st_node`, `gbx_st_reduceprecision`, `gbx_st_removerepeatedpoints`.
4. Check a set of polygons: `gbx_st_coverageisvalid` and `gbx_st_coverageinvalidedges` (aggregates, one group per district).
5. Reproject: `gbx_st_transformcrs(geom, target_crs, source_crs)`. Stamp without moving: `gbx_st_setcrs`. Read: `gbx_st_crs`.
6. Antimeridian: `gbx_st_wrapx`, `gbx_st_shiftlongitude` (to 0..360) and `gbx_st_split` (cut by a blade geometry).
7. Subdivide a huge polygon so joins and fills stay small: `FROM t, LATERAL gbx_st_subdivide(geom, 256) s`.
8. Surfaces: `gbx_st_triangulate` (one row per triangle) and `gbx_st_interpolateelevationbbox` or `gbx_st_interpolateelevationgeom`
   (one row per grid cell).
9. Migrate legacy Mosaic geometry structs: `gbx_st_legacyaswkb(geom_legacy)`.

`resources/functions.md` lists every vector function. `resources/recipes.md` has working calls.

## Rules that bite

- Geometry arguments take WKB, EWKB, WKT or EWKT in the session, and a `GEOMETRY` or `GEOGRAPHY` at the Python level. In
  the default mode a geometry result is `BINARY` (WKB or EWKB), also for a WKT input; only `gbx_st_crs` returns `STRING`.
  Wrap a result in `st_geomfromwkb` to get a `GEOMETRY`, or register with `geometry="native"` to get `GEOMETRY(ANY)`.
- A CRS is an authority code (`EPSG:4326`, `ESRI:...`), an integer string treated as an EPSG or ESRI SRID, a WKT definition
  (the lossless form for a custom projection with no authority code), or a PROJ4 string. Prefer the WKT form for a custom CRS.
- `gbx_st_setcrs` only relabels; `gbx_st_transformcrs` moves the coordinates. Do not mix them up.
- Datum-grid shifts may need PROJ grids. Serverless usually cannot reach the PROJ network: stage the grid files on a Volume and
  call `gbx.register_proj_grids`.
- `gbx_st_subdivide`, `gbx_st_triangulate` and the interpolators are generators: call them as `FROM t, LATERAL f(...)`.
  `max_vertices` below 5 is refused. Repair a geometry with `gbx_st_makevalid` before you subdivide it.
- Unity Catalog functions take `GEOMETRY(ANY)` (cast a `GEOMETRY(<srid>)` column), except `gbx_st_subdivide`, which takes
  `st_asewkb(geom)`. The coverage aggregates have `_array` forms over `collect_list(st_asewkb(geom))`. See `geobrix-uc`.
- A name without `gbx_` is a built-in, not GeoBrix. Prefer the built-in when both fit.

## Read more

- [VectorX functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions)
- [Geometry validity](https://databrickslabs.github.io/geobrix/docs/api/geometry-validity), [cleaning](https://databrickslabs.github.io/geobrix/docs/api/geometry-cleaning) and [coverage](https://databrickslabs.github.io/geobrix/docs/api/coverage-validity)
- [Coordinate reference systems](https://databrickslabs.github.io/geobrix/docs/api/coordinate-reference-systems) and [antimeridian](https://databrickslabs.github.io/geobrix/docs/api/antimeridian)
- [Subdividing geometries](https://databrickslabs.github.io/geobrix/docs/api/subdivide-geometries)
- [Databricks spatial types and functions](https://databrickslabs.github.io/geobrix/docs/databricks-spatial)

Files of this skill: `resources/functions.md`, `resources/recipes.md`, `resources/pitfalls.md`.
