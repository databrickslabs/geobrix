---
name: geobrix
description: Use for GeoBrix setup and orientation on Databricks. Covers installing the env wheel (env5 or env6), gbx.register(spark), versions and the name rules (gbx_ vs built-in st_ and h3_ vs DBLabs Mosaic), choosing a level, Serverless and memory limits, STAC and NASA Earthdata imagery sources, the sample downloaders, and VizX notebook maps, and when no specialist geobrix skill fits. A raster, grid, tile, file-format, vector, Unity Catalog or Lakeflow task goes to its own skill.
---

# GeoBrix: start here

GeoBrix is a Databricks Labs library of SQL functions (all start with `gbx_`) and `*_gbx` readers and writers for
raster, grid and vector work. It adds to the built-in `st_*` and `h3_*` functions. These skills describe GeoBrix 0.6.x.

## Pick the skill

| The task is about | Load |
|---|---|
| Rasters: tiles, clip, NDVI, terrain, zonal statistics, rasters onto grids, GeoSAM | `geobrix-raster` |
| BNG, Quadbin, custom grids, H3 helpers | `geobrix-grids` |
| Vector tiles, PMTiles, XYZ and terrain tiles | `geobrix-tiles` |
| Reading or writing GeoTIFF, COG, Shapefile, GeoPackage, File GDB, GeoParquet, Zarr | `geobrix-formats` |
| Geometry validity, CRS, antimeridian, subdivide, TIN, legacy migration | `geobrix-vector` |
| SQL warehouses, dashboards, Genie, Unity Catalog functions | `geobrix-uc` |
| Lakeflow pipelines, Auto Loader, the GeoBrix connector | `geobrix-lakeflow` |

## Install and register

1. Pick the env wheel by runtime. `+env6`: Serverless environment 6 (recommended), DBR 19, pipelines on `PREVIEW`.
   `+env5`: Serverless environment 5, DBR 17.3, DBR 18, pipelines on `CURRENT`. The other wheel refuses to import.
2. Download the wheel from the GitHub releases of `databrickslabs/geobrix`. It is not on PyPI or Maven. Stage it on a Volume.
3. Install it in quotes, then restart Python:
   `%pip install "geobrix @ file:///Volumes/<catalog>/<schema>/<volume>/geobrix/geobrix-<version>+env6-py3-none-any.whl"`
   An extra goes after the name: `"geobrix[vizx] @ file:///..."`. Extras: `stac`, `vizx`, `zarr` (env6), `databricks`.
4. Register once per session: `from databricks.labs import gbx; gbx.register(spark)`.
   It registers every `gbx_*` function and every `*_gbx` reader and writer. `register(spark, only=["rst_clip"])` limits it.
5. Check: `gbx.__version__`. A function newer than the install is not there; each docs page shows a "Since" badge.

## Surfaces and levels

- A surface is what you call: session SQL (`gbx_*`), the Python API, Unity Catalog SQL (`<catalog>.<schema>.gbx_*`), Scala.
- A level is what runs it. You never pick one: `register` chooses the Python level, or the JVM level where it is faster.
- The JAR is optional and loads on dedicated compute only. Serverless and standard access mode run without it.
- Every function runs at the Python level from the env wheel. Your code is the same with or without the JAR.

## Names

| Set | Example | Rule |
|---|---|---|
| GeoBrix | `gbx_rst_clip`, `gbx_bng_cellarea` | SQL has the `gbx_` prefix. Python drops it: `rasterx.functions.rst_clip`. |
| Databricks built-in | `st_intersects`, `h3_longlatash3` | No prefix. Prefer the built-in when both fit. |
| DBLabs Mosaic | `grid_tessellateexplode`, `rst_clip` | Retired predecessor, no prefix. |

A name without `gbx_` is not a GeoBrix SQL function. There are no aliases: one canonical name per function.
0.6.x is current; 0.5.2 is the last 0.5 release and takes hotfixes only.

## Limits that bite

- Serverless gives each task about 1 GB. Raster tiles over 64 MiB open lazily on Serverless (256 MiB on classic).
  Vector files are read one task per file: use `bbox` and `where` options on large files.
- SQL binds arguments by position. An extra argument is dropped silently, so check the arity in `resources/functions.md`.
- Serverless runs Spark Connect: code you add must not use `sparkContext`, `.rdd`, `_jvm` or `spark.conf.set`.
- Unity Catalog functions take `GEOMETRY(ANY)` and fix the SRID per grid, with a few `BINARY` inputs: see `geobrix-uc`.

## Imagery and sample data

- `from databricks.labs.gbx.stac import StacClient` (needs the `stac` extra) searches a STAC catalog and downloads assets
  across the cluster. The default catalog is Planetary Computer.
- `databricks.labs.gbx.sample` has downloaders: `OvertureClient`, `NaipDownloader`, `DemDownloader`, `EmitDownloader`, `ArcGisFeatureDownloader` (any ArcGIS FeatureServer or MapServer layer) and more.
  EMIT and other Earthdata products need `%pip install "earthaccess>=0.11,<1" "botocore<1.44.0"` as a separate step.
- Sample data bundles for the examples: https://databrickslabs.github.io/geobrix/docs/sample-data/overview

## Maps in a notebook (VizX)

`geobrix[vizx]` adds `databricks.labs.gbx.vizx`: `plot_raster`, `plot_static`, `plot_interactive`, `as_gdf`, `cells_as_gdf`,
`plot_pmtiles`, `plot_cog` and `plot_point_cloud`. They run on the driver: cap collected rows with `max_rows`.

## Read more

- [Installation](https://databrickslabs.github.io/geobrix/docs/installation) and [Versions and names](https://databrickslabs.github.io/geobrix/docs/versions)
- [Surfaces and levels](https://databrickslabs.github.io/geobrix/docs/api/execution-tiers) and [Serverless and memory](https://databrickslabs.github.io/geobrix/docs/serverless-and-memory)
- [VizX](https://databrickslabs.github.io/geobrix/docs/api/vizx) and [STAC client](https://databrickslabs.github.io/geobrix/docs/api/stac)
- Machine-readable index: https://databrickslabs.github.io/geobrix/llms.txt

Files of this skill: `resources/functions.md` (the `gbx_drivers` function), `resources/recipes.md` (register, read, check),
`resources/pitfalls.md`.
