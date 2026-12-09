# Pitfalls: geobrix-uc

- Passing a `GEOMETRY` column to a UC function or a `LATERAL` call. UC takes `BINARY`: use `st_asewkb(geom)`.
- Expecting every function in UC. It holds a slice; check the availability page before you plan a query.
- Installing from a notebook that is not on Serverless env 6 or DBR 19.
- A folder with more than one wheel, a wheel of another environment, or an older version. The install refuses it.
- Forgetting to install again after a wheel update. Run `gbx.register(spark, target="uc", ...)` to check the schema.
- Calling an aggregate that UC has no form for. Use the `_array` function over `collect_list(...)`.
- Putting a tile over 64 MiB in a table. Use a FILE column and `gbx_rst_fromfile`.
- Running on a classic SQL warehouse or a Databricks Container Service cluster. Neither runs UC functions.
- Giving Genie a function with a STRUCT, MAP, BINARY or GEOMETRY parameter. It empties the answers; use STRING, INT, DOUBLE.
