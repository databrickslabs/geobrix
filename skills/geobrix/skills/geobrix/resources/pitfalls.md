# Pitfalls: geobrix

- Wrong env wheel. `+env6` is for Serverless env 6, DBR 19 and pipelines on `PREVIEW`; `+env5` is for Serverless env 5, DBR 17.3,
  DBR 18 and pipelines on `CURRENT`. The other wheel refuses to import and names the file to install.
- Unquoted or mis-shaped `%pip` line. Quote the requirement, put the extra after the name (`"geobrix[vizx] @ file:///..."`), never
  after the path. The error is "Expected package name at the start of dependency specifier".
- Same-version reinstall on Serverless can be a silent no-op. Use `--force-reinstall --no-deps` on the wheel first, then install it again.
- Looking for the wheel on PyPI or the JAR on Maven. Both are assets of the GitHub releases of `databrickslabs/geobrix`.
- Mixing name sets. `gbx_` is GeoBrix, `st_` and `h3_` are Databricks built-ins, unprefixed `grid_*` and `rst_*` are the retired
  Mosaic names. Prefer a built-in when it does the job.
- Assuming a function exists in your install. Each function page has a "Since" badge; check `gbx.__version__`.
- SQL binds arguments by position. An extra argument is dropped silently instead of raising.
- Expecting the JAR on Serverless or standard access mode. They run Spark Connect with no JVM; the Python level runs everything.
- Expecting a `GEOMETRY` result from a session function. In the default mode most return WKB or EWKB `BINARY`: wrap it with the built-in `st_geomfromwkb`, or register with `geometry="native"` to get `GEOMETRY(ANY)`.
- Passing WKB, WKT or a `GEOGRAPHY` to a function with a faster default in native mode (`st_crs`, `st_setcrs`, `st_makevalid`, the BNG and custom-grid functions, `st_transformcrs`). Spark refuses it at analysis with `DATATYPE_MISMATCH`: convert first with `st_geomfromwkb` or `st_geomfromtext`, or force the Python level with `register_family(..., level="L3", geometry="native")`.
- Collecting a big DataFrame for a VizX map. Pass `max_rows` and plot on the driver only.
