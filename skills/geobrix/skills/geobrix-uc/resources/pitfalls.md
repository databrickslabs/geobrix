# Pitfalls: geobrix-uc

- Passing a `GEOMETRY(<srid>)` column to a UC function. The parameter is `GEOMETRY(ANY)`: use `CAST(geom AS GEOMETRY(ANY))`. A WKB `BINARY` is not a geometry: use `st_geomfromwkb(wkb, srid)`.
- Passing a geometry in the wrong SRID to a grid function. BNG takes 27700, Quadbin and H3 take 4326. Use `st_transform`.
- Passing a `GEOMETRY` to `gbx_st_subdivide`. It takes `BINARY`: use `st_asewkb(geom)`.
- Expecting every function in UC. It holds a slice; check the availability page before you plan a query.
- Installing from a notebook that is not on Serverless env 6 or DBR 19.
- A folder with more than one wheel, a wheel of another environment, or an older version. The install refuses it.
- Forgetting to install again after a wheel update. Run `gbx.register(spark, target="uc", ...)` to check the schema.
- Calling an aggregate that UC has no form for. Use the `_array` function over `collect_list(...)`.
- Putting a tile over 64 MiB in a table. Use a FILE column and `gbx_rst_fromfile`.
- Running on a classic SQL warehouse or a Databricks Container Service cluster. Neither runs UC functions.
- Giving Genie standard mode a function with a STRUCT, MAP, BINARY or GEOMETRY parameter. It empties the answers; use STRING, INT, DOUBLE. Agent mode composes `gbx_rst_*` chains with tile and geometry inputs, so use it for raster work.
