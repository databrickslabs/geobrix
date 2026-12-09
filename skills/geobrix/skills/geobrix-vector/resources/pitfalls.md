# Pitfalls: geobrix-vector

- Running `gbx_st_makevalid` on every row. Gate on the built-in `ST_IsValid` first.
- Using `gbx_st_setcrs` to reproject. It only relabels; `gbx_st_transformcrs` moves coordinates.
- Describing a custom projection with a made-up EPSG code. Pass its WKT definition.
- Expecting datum-grid shifts on Serverless without grids. Stage the PROJ grid files and call `gbx.register_proj_grids`.
- Subdividing before repairing. Make the geometry valid first; `max_vertices` below 5 is refused.
- Calling a generator (`gbx_st_subdivide`, `gbx_st_triangulate`) in a select list. Use `FROM t, LATERAL f(...)`.
- Passing the wrong type to a Unity Catalog function. Most take `GEOMETRY(ANY)` (cast a `GEOMETRY(<srid>)` column); only `gbx_st_subdivide` takes `BINARY` (`st_asewkb(geom)`).
- Using `gbx_st_shiftlongitude` for wrapping around any origin. It maps [-180, 180] to [0, 360]; `gbx_st_wrapx` takes an origin.
