---
name: geobrix-uc
description: Use to run GeoBrix from Unity Catalog SQL warehouses, dashboards and Genie. Covers installing gbx_* as Unity Catalog functions with gbx.uc.install, calling catalog.schema.gbx_* from a SQL warehouse, rasters in FILE columns and gbx_rst_fromfile windows, Unity Catalog procedures (gbx_mosaic_by_key, gbx_polygons_to_bng), the geometry rules (GEOMETRY(ANY) casts and fixed grid SRIDs, BINARY only where stated), and the Genie helpers that build a Genie space for raster questions.
---

# GeoBrix on Unity Catalog, SQL warehouses and Genie

Unity Catalog (UC) functions give governed SQL for warehouses, dashboards, Genie and agent tools. They use the same `gbx_`
names, called with a three-level name: `<catalog>.<schema>.gbx_*`. UC carries a slice of GeoBrix, not the whole set: session
SQL and the Python API keep every function, aggregate and generator.

## Workflow

1. Stage one env6 wheel of the same version in a Volume folder (for example `/Volumes/main/geobrix/artifacts/env6`). The folder holds exactly one env6 wheel, of the version that runs the install.
2. Install from an env6 notebook or job (Serverless env 6 or DBR 19), as a schema owner:
   `gbx.uc.install("main", "geobrix", "/Volumes/main/geobrix/artifacts/env6")`. Add `procedures=True` for the procedures,
   `only=[...]` for a subset, `deps="per-function"` or `deps="volume"` for other package lists.
3. Check: `gbx.register(spark, target="uc", catalog="main", schema="geobrix")` raises when a function is missing or older.
   It registers no session function and prints a `SET PATH` statement.
4. Call: `SELECT main.geobrix.gbx_bng_pointascell(...)`. Rasters come from a table with a `FILE` column (below).
5. For Genie, build the space with `databricks.labs.gbx.genie` (`build_serialized_space`, `apply_space`, `ask`) or a generated
   surface: `databricks.labs.gbx.uc.genie_surface.genie_surface(spark, source=..., schema=..., uc_schema=...)`.

`resources/functions.md` lists the docs pages and Python packages of this skill; the availability page lists which
functions UC has. `resources/recipes.md` has working calls.

## Rules that bite

- Geometry arguments are `GEOMETRY(ANY)`. A `GEOMETRY(<srid>)` column needs `CAST(geom AS GEOMETRY(ANY))`. A WKB `BINARY` is not
  a geometry: build it with `st_geomfromwkb(wkb, srid)`.
- Each grid fixes the SRID it accepts: BNG 27700, Quadbin and H3 4326, a custom grid the SRID of the grid. Another SRID is
  refused with a `Fix:` that names `st_transform`.
- `BINARY` input only where the function says so: `gbx_st_subdivide` takes `st_asewkb(geom)` (UC refuses a `LATERAL` call over a
  `GEOMETRY` column), `gbx_rst_fromcontent` takes content bytes and `gbx_rst_terraindecode` takes tile bytes.
- Results: `gbx_st_makevalid`, `gbx_st_wrapx` and the cleaners return a `GEOMETRY` that keeps its SRID. `gbx_bng_aswkb` and
  `gbx_bng_centroid` return `BINARY` (EWKB, SRID 27700).
- Aggregates have `_array` forms: `GROUP BY` the key. The coverage forms take `collect_list(st_asewkb(geom))`.
  `gbx_st_asmvt_array` takes `collect_list(struct(st_asbinary(geom) AS geom, to_json(attrs) AS attrs))`, geometry in tile
  coordinates. `gbx_rst_dtmfromgeoms` takes `collect_list(CAST(geom AS GEOMETRY(ANY)))`.
- Rasters: write a table with a `FILE` column once (COGs with 512-pixel blocks and overviews, `gbx_file_write` with
  `file_mode="external"`), then read a window with `gbx_rst_fromfile`. `file_mode="external"` needs Serverless env 6.
  UC refuses a tile over 64 MiB decoded, and has no function that reads a raw file.
- Databricks SQL 2026.49 and later refuse the UC `gbx_rst_fromfile` (`FILE_ACCESS_IN_CATALOG_OBJECT`), and `gbx.uc.install`
  skips it with a warning there. It needs a SQL warehouse pinned to Databricks SQL 2026.48 (the warehouse UI cannot pin; use
  the CLI or API: https://databrickslabs.github.io/geobrix/docs/release-notes/0-6-1/changes#pin-warehouse). In a notebook or job, `rst_fromfile` works on any version.
- UC functions run on Serverless and pro SQL warehouses, Serverless env 6 notebooks and jobs, and DBR 19 dedicated and standard
  clusters. They do not run on classic SQL warehouses or Databricks Container Service images.
- A three-level name always runs the UC function. An unqualified `gbx_` name runs the session function when one exists. On a
  warehouse use `USE` or `SET PATH` and keep `system.session` in the path.
- A creator needs `USE CATALOG`, `USE SCHEMA`, `CREATE FUNCTION` and `READ VOLUME`. A caller needs `EXECUTE`.
  A procedure also needs `SELECT` and `MODIFY` on its tables.
- Install again after you update the wheel: each function's COMMENT says which `geobrix <version>` made it.
- In Genie standard mode, an attached function takes only STRING, INT or DOUBLE parameters. A STRUCT, MAP, BINARY or GEOMETRY
  parameter empties its answers: pass an area as a WKT string (EPSG:4326).
- In Genie agent mode, the agent composes `gbx_rst_*` chains with tile and geometry inputs. Use it for raster work.

## Read more

- [Unity Catalog functions](https://databrickslabs.github.io/geobrix/docs/api/uc-functions) and [availability by surface](https://databrickslabs.github.io/geobrix/docs/api/availability)
- [Raster in Genie and SQL warehouses](https://databrickslabs.github.io/geobrix/docs/api/raster-in-genie) and [Genie helpers](https://databrickslabs.github.io/geobrix/docs/api/genie)
- [Unity Catalog SQL examples](https://databrickslabs.github.io/geobrix/docs/examples/uc-functions)
- [Installation](https://databrickslabs.github.io/geobrix/docs/installation) (install 3, offline installs)

Files of this skill: `resources/functions.md`, `resources/recipes.md`, `resources/pitfalls.md`.
