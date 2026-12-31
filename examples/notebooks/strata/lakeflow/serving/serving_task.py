"""Strata's gold layer and its three serving engines: the `serving` task of the strata_lf job, and the grant step that follows the app.

Steps (`--steps`, default all but `measure`; `gauge_stats` follows `wells_slope` and is listed under it):

1. `gold`       the tables the engines read: `wells_h3` (the wells clustered by H3 cell, for `assets_near`) and the WKB copies that
                feed the Lakebase synced tables. On a SQL warehouse.
2. `wells_slope` `wells_slope`: the ground slope at each well, sampled from the slope raster with GeoBrix `gbx_rst_samplepoints`, one
                call for the wells of each 0.1 degree cell, at the raster's own 10 m.
                The ground does not change, so the basin-wide function reads this table and not the raster.
   `gauge_stats` `gauge_ground_stats`: slope, height and disturbed ground within 2 km of each stream gauge, one row for each gauge and metric. The
                `aoi_raster_stats` body runs on the task's own session (the rasters are read from their paths, never through a Unity Catalog function),
                so the table keeps working where a function that reads a FILE is refused. Skipped with a line where there are no gauge readings.
3. `functions`  the GeoBrix functions `gbx_rst_sample` and `gbx_rst_samplepoints` in the GeoBrix schema, and the gold functions `screen_aoi`, `wells_on_slope`,
                `assets_near`, `latest_readings` and `tile` in the Strata schema. On a SQL warehouse: a job session cannot create
                a function that reads a FILE column.
4. `comments`   a comment on every table and column the functions and the agent use, and the `strata_asset_class` tag.
5. `rt`         what Lakehouse//RT can read and run: the tiles view by key and the three lookup functions. Skipped with a line
                when there is no RT warehouse.
6. `lakebase`   the project and its Unity Catalog catalog (made when missing, reused when there), the synced tables, and in
                Postgres the geometry views, the expression indexes, `saved_aoi` and `annotation`.
7. `check`      the functions against an oracle on the workspace: an area outside the data, a bowtie, an area across the state line,
                the nearest wells against a brute-force distance, a tile against the view, PostGIS against the SQL count.
8. `measure`    5 warm runs of each: `screen_aoi` on DBSQL, the three lookups on RT and the PostGIS count on Lakebase.
9. `grants`     after the app is deployed (its service principal exists): Unity Catalog grants and Postgres grants. It fails, naming
                what is missing. Run it with `--steps grants --grant-app <app>` (the `strata_lf_serving_grant` job).

    python serving/serving_task.py --catalog <c> --schema <s> --warehouse-id <id> --rt-warehouse-id <id> --gbx-wheel <volume path>
"""

import argparse
import os
import statistics
import sys
import time
from pathlib import Path

STEPS = ("gold", "wells_slope", "gauge_stats", "functions", "comments", "rt", "lakebase", "check", "measure", "grants")
DEFAULT_STEPS = ("gold", "wells_slope", "gauge_stats", "functions", "comments", "rt", "lakebase", "check")


def say(msg):
    print(msg, flush=True)


def _add_bundle_dirs():
    """Put the bundle folder and its `serving` and `transformations` folders on sys.path (a job task may have no `__file__`)."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "serving" / "_gold.py").is_file():
            for d in (spot, spot / "serving", spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("serving/_gold.py not found. Fix: deploy the bundle with its sync paths.")


# --- running statements -------------------------------------------------------------------------------------------------


class Engine:
    """One SQL warehouse (a classic one or Lakehouse//RT), run through the Statement Execution API.

    A classic warehouse is polled; an RT warehouse answers in one call, as Arrow in `result.attachment`. `run` returns the rows as
    dicts and the milliseconds the call took.
    """

    def __init__(self, client, warehouse_id, realtime=False):
        self.w, self.warehouse_id, self.realtime = client, warehouse_id, realtime

    def run(self, statement, params=None, limit_s=900):
        body = {"statement": statement, "warehouse_id": self.warehouse_id, "disposition": "INLINE"}
        if self.realtime:
            body.update({"format": "ARROW_STREAM", "wait_timeout": "30s", "on_wait_timeout": "CANCEL"})
        else:
            body.update({"format": "JSON_ARRAY", "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"})
        if params:
            body["parameters"] = params
        t0 = time.perf_counter()
        r = self.w.api_client.do("POST", "/api/2.0/sql/statements", body=body)
        sid = r.get("statement_id")
        while r["status"]["state"] in ("PENDING", "RUNNING"):
            if time.perf_counter() - t0 > limit_s:
                self.w.api_client.do("POST", f"/api/2.0/sql/statements/{sid}/cancel")
                raise RuntimeError(f"statement still running after {limit_s}s on {self.warehouse_id}: {statement[:80]}")
            time.sleep(0.25)
            r = self.w.api_client.do("GET", f"/api/2.0/sql/statements/{sid}")
        ms = (time.perf_counter() - t0) * 1000
        if r["status"]["state"] != "SUCCEEDED":
            err = (r["status"].get("error") or {}).get("message", r["status"]["state"])
            raise RuntimeError(f"statement failed on {self.warehouse_id}: {err}. Statement: {statement[:200]}")
        return _rows(r), ms


def _rows(response):
    result = response.get("result") or {}
    if result.get("attachment"):
        import base64

        import pyarrow.ipc as ipc

        return ipc.open_stream(base64.b64decode(result["attachment"])).read_all().to_pylist()
    columns = [c["name"] for c in (response.get("manifest") or {}).get("schema", {}).get("columns", [])]
    return [dict(zip(columns, row)) for row in result.get("data_array") or []]


def not_found(exc):
    """Whether an SDK error is a 404: checked by name so that this module imports without the SDK (a host test has none)."""
    return type(exc).__name__ in ("NotFound", "ResourceDoesNotExist")


# --- 1. gold tables -----------------------------------------------------------------------------------------------------


def gold(sql, S, c):
    for table, statement in S.table_ddl(c):
        t0 = time.time()
        # wells_proximity measures every well against every pipeline and road: about 10 minutes on a small warehouse
        sql.run(statement, limit_s=2400)
        n = sql.run(f"SELECT count(*) AS n FROM {S.schema_fq(c)}.{table}")[0][0]["n"]
        say(f"GOLD {S.schema_fq(c)}.{table}: {n} rows ({time.time() - t0:.0f}s)")


# --- 2. wells_slope ---------------------------------------------------------------------------------------------------------


def well_slope_frame(wells, path, cell_deg=0.1, partitions=64):
    """`(well_id, slope_pct)` for a frame of wells with `well_id`, `lon` and `lat` (EPSG:4326), sampled with GeoBrix.

    The wells are grouped by cell of `cell_deg` degrees (0.1 is about 10 km) and each group is one call of
    `gbx_rst_samplepoints` on a virtual tile of the slope raster: the file is opened once per task and only the blocks that
    hold a well are read, at the raster's own 10 m. A well outside the raster, or on its NoData, has a NULL slope (the NoData
    value of the file decides, whatever its sign); a well with no finite coordinates too. The `check` step compares this with
    `gbx_rst_sample` of each well, one call per well.
    """
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    tile = wells.sparkSession.range(1).select(rx.rst_fromfile(F.lit(path)).alias("tile"))
    # WKT text, longitude first: the point is in EPSG:4326 (named by the crs argument)
    text = F.concat(F.lit("POINT("), F.col("lon").cast("string"), F.lit(" "), F.col("lat").cast("string"), F.lit(")"))
    # a well with no finite coordinates (NaN, infinite, NULL) is a NULL point: its slope is NULL and its cell still samples
    geom = F.when(F.col("lon").between(-180.0, 180.0) & F.col("lat").between(-90.0, 90.0), text)
    keyed = wells.select("well_id", geom.alias("geom"), F.floor(F.col("lon") / cell_deg).alias("cx"), F.floor(F.col("lat") / cell_deg).alias("cy"))
    # the cells spread over `partitions` tasks by cell (a small table of arrays would otherwise sit in one task); each task
    # opens the file once
    grouped = (
        keyed.groupBy("cx", "cy").agg(F.collect_list(F.struct("well_id", "geom")).alias("w")).repartition(partitions, "cx", "cy").crossJoin(tile)
    )
    sampled = grouped.select(F.col("w.well_id").alias("ids"), rx.rst_samplepoints("tile", F.col("w.geom"), F.lit("EPSG:4326")).alias("vals"))
    # a NULL result (the tile did not open) keeps its cell's wells, each with a NULL slope: arrays_zip of a NULL array is NULL,
    # and inline of NULL gives no rows
    nulls = F.array_repeat(F.lit(None).cast("array<double>"), F.size("ids"))
    sampled = sampled.select("ids", F.coalesce(F.col("vals"), nulls).alias("vals"))
    # one row per well by construction: each cell gives size(ids) rows (arrays_zip pads the shorter array with NULLs),
    # and every well is in one cell (a NULL coordinate is a NULL cell key, still a group)
    return sampled.select(F.inline(F.arrays_zip("ids", "vals"))).select(
        F.col("ids").alias("well_id"), F.col("vals").getItem(0).cast("double").alias("slope_pct")
    )


def wells_slope(sql, spark, S, c):
    """Make `wells_slope`. Raises when no well has a slope: the slope raster is missing or the wells are outside it."""
    from pyspark.sql import functions as F

    s = S.schema_fq(c)
    rows, _ = sql.run(f"SELECT path FROM {s}.rasters WHERE kind = 'slope' ORDER BY res_m, name LIMIT 1")
    if not rows:
        raise SystemExit(f"{s}.rasters has no slope raster. Fix: run the raster_tiles task first.")
    path = rows[0]["path"]
    from databricks.labs import gbx

    gbx.register(spark)
    t0 = time.time()
    wells = spark.table(f"{s}.wells").where("geom IS NOT NULL").select("well_id", F.expr("st_x(geom)").alias("lon"), F.expr("st_y(geom)").alias("lat"))
    table = f"{s}.{S.WELLS_SLOPE}"
    well_slope_frame(wells, path).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    n, with_slope = spark.sql(f"SELECT count(*), count(slope_pct) FROM {table}").first()
    say(f"TERRAIN {table}: {n} wells, {with_slope} with a slope ({time.time() - t0:.0f}s), from {path}")
    if with_slope == 0:
        raise RuntimeError(f"no well has a slope in {table}. Fix: check that the slope raster {path} covers the wells.")


# --- 2b. gauge_stats -------------------------------------------------------------------------------------------------------


def gauge_stats_rows(spark, gauges, rasters_view, radius_m=None, workers=4):
    """`[(gauge_id, metric, value, unit)]` for `gauges` (`(gauge_id, lon, lat)`): the `aoi_raster_stats` metrics of the circle of `radius_m` around each.

    It runs the one SQL body the Unity Catalog function is made from (`raster.aoi_raster_stats`) on this session, over `rasters_view` (columns
    `kind`, `file` as a path, `footprint`, `res_m`), so no Unity Catalog function reads a FILE. The gauges run `workers` at a time: each is a
    read of a few windows, mostly waiting on the files.
    """
    from concurrent.futures import ThreadPoolExecutor

    import raster as R

    radius = R.GAUGE_RADIUS_M if radius_m is None else radius_m

    def one(g):
        gauge_id, lon, lat = g
        rows = R.aoi_raster_stats(spark, R.gauge_circle_wkt(lon, lat, radius), rasters_view).collect()
        return [(gauge_id, r.metric, float(r.value), r.unit) for r in rows]

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        return [row for rows in pool.map(one, gauges) for row in rows]


def gauge_ground_stats(sql, spark, S, c, workers=4):
    """Make `gauge_ground_stats`. Skips with a line when the schema has no gauge readings (the telemetry replay has not run) or no rasters."""
    from pyspark.sql import functions as F

    import raster as R

    s = S.schema_fq(c)
    table = f"{s}.{R.GAUGE_STATS_TABLE}"
    cat, sch = s.split(".")
    have, _ = sql.run(f"SELECT table_name AS n FROM {cat}.information_schema.tables WHERE table_schema = '{sch}' AND table_name IN ('gauges_latest', 'rasters')")
    if {r["n"] for r in have} != {"gauges_latest", "rasters"}:
        say(f"GAUGE-STATS skipped: {s} has no gauges_latest or no rasters yet (the telemetry replay and the raster_tiles task make them), so there is no {R.GAUGE_STATS_TABLE}")
        return
    from databricks.labs import gbx

    gbx.register(spark)
    gauges = [(r.gauge_id, r.lon, r.lat) for r in spark.table(f"{s}.gauges_latest").where("geom IS NOT NULL").select("gauge_id", F.expr("st_x(geom)").alias("lon"), F.expr("st_y(geom)").alias("lat")).collect()]
    if not gauges:
        say(f"GAUGE-STATS skipped: {s}.gauges_latest has no gauge with a position")
        return
    view = "strata_gauge_rasters"
    spark.table(f"{s}.rasters").select("kind", F.col("path").alias("file"), "res_m", "footprint").createOrReplaceTempView(view)
    t0 = time.time()
    rows = gauge_stats_rows(spark, gauges, view, workers=workers)
    spark.createDataFrame(rows, "gauge_id string, metric string, value double, unit string").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    spark.sql(f"COMMENT ON TABLE {table} IS '{R.GAUGE_STATS_COMMENT.replace(chr(39), chr(39) * 2)}'")
    for col, text in R.GAUGE_STATS_COLUMNS.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{text}'")
    n, g, m = spark.sql(f"SELECT count(*), count(DISTINCT gauge_id), count(DISTINCT metric) FROM {table}").first()
    say(f"GAUGE-STATS {table}: {n} rows, {g} gauges, {m} metrics ({time.time() - t0:.0f}s)")
    if g != len(gauges) or m != 6 or n != 6 * len(gauges):
        raise RuntimeError(f"{table} has {n} rows for {g} gauges and {m} metrics, not 6 for each of {len(gauges)} gauges. Fix: read the raster read errors above.")


# --- 3. functions --------------------------------------------------------------------------------------------------------


def existing_functions(sql, schema):
    cat, sch = schema.split(".")
    rows, _ = sql.run(f"SELECT routine_name AS n FROM {cat}.information_schema.routines WHERE routine_schema = '{sch}'")
    return {r["n"] for r in rows}


def fromfile_skipped(sql, S, c, gbx_schema=None):
    """The functions of the Strata schema that read a raster through `gbx_rst_fromfile` and cannot run: they are not there, or `gbx_rst_fromfile`
    cannot be called on this warehouse (Databricks SQL 2026.49 and later refuse it). With any of them, the tables they fill that are not there either:
    what the checks, the grants and the RT call leave out."""
    import raster as R

    schema = S.schema_fq(c)
    have = existing_functions(sql, schema)
    skipped = [f for f in R.FROMFILE_FUNCTIONS if f in S.FUNCTIONS and f not in have]
    if not skipped and not R.fromfile_usable(lambda q: sql.run(q), gbx_schema or f"{c['catalog']}.{c['schema']}_gbx"):
        skipped = [f for f in R.FROMFILE_FUNCTIONS if f in S.FUNCTIONS]
    if skipped:
        cat, sch = schema.split(".")
        rows, _ = sql.run(f"SELECT table_name AS n FROM {cat}.information_schema.tables WHERE table_schema = '{sch}'")
        tables = {r["n"] for r in rows}
        skipped += [t for t in S.FROMFILE_TABLES if t not in tables]
    return skipped


def install_gbx(sql, c, wheel, gbx_schema, S, uc_deps="shared"):
    """Make sure the GeoBrix functions the gold functions call are in `gbx_schema` (the raster task installs most of them), and were
    installed from the wheel that is deployed now, in the mode the bundle says (`uc_deps`: variable `gbx_uc_deps`, `shared` or `volume`).

    A function from an older wheel, or in the other mode, is installed again: its sandbox may not reach PyPI, and every wheel change
    would otherwise leave functions that no longer start. In `volume` mode the wheel's folder must hold the staged wheels
    (`setup/uc_deps.py`, `wheels.txt`); without them the task stops, and never falls back to PyPI on its own.
    """
    from databricks.labs.gbx import uc

    have = existing_functions(sql, gbx_schema)
    need = [f for f in S.GBX_FUNCTIONS if f not in have]
    deps = uc_deps
    if deps not in ("shared", "volume"):
        raise SystemExit(f"--gbx-uc-deps is {deps!r}. Fix: use shared or volume (variable gbx_uc_deps).")
    if wheel and deps == "volume" and not os.path.isfile(os.path.join(os.path.dirname(wheel), "wheels.txt")):
        raise SystemExit(f"gbx_uc_deps is volume, but {os.path.dirname(wheel)} holds no wheels.txt (the staged packages). Fix: run strata_lf_setup --only uc_deps for this wheel, or set gbx_uc_deps to shared.")
    if wheel:
        python_fns = sorted(f for f in have if f.startswith("gbx__"))
        envs = {f: S.function_dependencies("\n".join(r["function_desc"] for r in sql.run(f"DESCRIBE FUNCTION EXTENDED {gbx_schema}.{f}")[0])) for f in python_fns}
        stale = S.stale_environments(envs, wheel, deps)
        if stale:
            say(f"GBX functions installed from another wheel or in another mode than {wheel} ({deps}): {stale}")
            need = list(S.GBX_FUNCTIONS)
    if not need:
        say(f"GBX functions: all {len(S.GBX_FUNCTIONS)} are in {gbx_schema}, from {wheel or 'the wheel they were installed from'}")
        return
    if not wheel:
        raise SystemExit(f"the GeoBrix functions {need} are not in {gbx_schema}. Fix: pass --gbx-wheel (the Volume path of the env wheel), or run the raster_tiles task first.")
    cat, sch = gbx_schema.split(".")
    sql.run(f"CREATE SCHEMA IF NOT EXISTS `{cat}`.`{sch}`")
    import raster as R

    R.run_install(uc.install(cat, sch, os.path.dirname(wheel), only=need, dry_run=True, deps=deps), sql.run, say)
    say(f"GBX functions installed in {gbx_schema}: {need} (deps {deps})")


def regrant_functions(sql, S, c, gbx_schema, principal, log=say, skip=()):
    """Grant EXECUTE on the functions again, to the app's service principal (`principal`: its application id).

    `CREATE OR REPLACE FUNCTION` drops the grants on the function it replaces, so a task that installs or replaces functions would leave
    the app with `INSUFFICIENT_PERMISSIONS` until the grant job ran. The statements are the grant job's own (`S.grant_statements`): the
    functions and the GeoBrix schema, not the tables. A function in `skip` was not created, so nothing is granted on it.
    """
    statements = [(what, st) for what, st in S.grant_statements(c, principal, gbx_schema, skip=skip) if what.startswith(("function ", "schema-execute "))]
    for _, st in statements:
        sql.run(st)
    log(f"GRANTS EXECUTE again on {len(statements)} function securables for {principal}")


def functions(sql, G, S, c, gbx_schema, wheel, uc_deps="shared", principal=None):
    """Install the GeoBrix functions, create the gold functions, and (with `principal`) grant EXECUTE on them again.

    A gold function that reads a raster through `gbx_rst_fromfile` cannot be created where that function is not in Unity Catalog, or where the
    warehouse refuses it (Databricks SQL 2026.49 and later): it is skipped, with one line that says why, and the others are created.
    """
    import raster as R

    schema = S.schema_fq(c)
    if "aoi_raster_stats" not in existing_functions(sql, schema):
        say(f"{schema}.aoi_raster_stats is not there: the raster_tiles task has not run, or it skipped the function (gbx_rst_fromfile needs a SQL warehouse pinned to Databricks SQL 2026.48). The functions that call it are skipped.")
    install_gbx(sql, c, wheel, gbx_schema, S, uc_deps)
    skipped = []
    for name in G.FUNCTIONS:
        t0 = time.time()
        try:
            sql.run(G.function_ddl(name, c["catalog"], c["schema"], gbx_schema=gbx_schema))
        except RuntimeError as exc:
            if name not in R.FROMFILE_FUNCTIONS or not R.fromfile_missing(exc):
                raise
            skipped.append(name)
            say(R.fromfile_skip_line(f"{schema}.{name}"))
            continue
        say(f"FUNCTION {schema}.{name} ({G.FUNCTIONS[name][2]}): created in {time.time() - t0:.1f}s")
    if principal:
        regrant_functions(sql, S, c, gbx_schema, principal, skip=skipped)
    else:
        say("GRANTS: no --grant-app or --grant-to, so the functions just replaced are not granted again; run the serving_grant job")


# --- 3. comments and tags ------------------------------------------------------------------------------------------------


def catalog_state(sql, c):
    """`({table: comment}, {table: {column: comment}}, {table: type})` of the Strata schema."""
    cat, sch = c["catalog"], c["schema"]
    t_rows, _ = sql.run(f"SELECT table_name, table_type, comment FROM {cat}.information_schema.tables WHERE table_schema = '{sch}'")
    c_rows, _ = sql.run(f"SELECT table_name, column_name, comment FROM {cat}.information_schema.columns WHERE table_schema = '{sch}'")
    tables = {r["table_name"]: r["comment"] for r in t_rows}
    kinds = {r["table_name"]: r["table_type"] for r in t_rows}
    columns = {}
    for r in c_rows:
        columns.setdefault(r["table_name"], {})[r["column_name"]] = r["comment"]
    return tables, columns, kinds


def comments(sql, S, c):
    tables, columns, kinds = catalog_state(sql, c)
    statements = S.comment_statements(c, tables, columns)
    for st in statements:
        sql.run(st)
    say(f"COMMENTS: {len(statements)} set")
    tags = S.tag_statements(c, kinds)
    for st in tags:
        sql.run(st)
    say(f"TAGS: {len(tags)} tables tagged {S.TAG_KEY}")
    tables, columns, _ = catalog_state(sql, c)
    bare = [f"{t}" for t in S.COMMENTS if t in tables and not tables[t]]
    bare_cols = [f"{t}.{col}" for t in S.COMMENTS if t in columns for col, text in columns[t].items() if not text]
    # a table or column without a comment is a gap the agent will trip over: say which (a pipeline's own columns are the author's)
    if bare or bare_cols:
        say(f"COMMENTS missing on {len(bare)} tables and {len(bare_cols)} columns: {(bare + bare_cols)[:12]}")


# --- 4. Lakehouse//RT ----------------------------------------------------------------------------------------------------


RT_CALLS = {
    "tiles view by key": "SELECT tile, tile_type FROM {s}.tiles WHERE tile_id = {tile_id} AND tileset = 'vector_basin'",
    "assets_near": "SELECT * FROM {s}.assets_near(-103.65, 31.98, 500)",
    "latest_readings": "SELECT * FROM {s}.latest_readings('{aoi}')",
    "tile": "SELECT {s}.tile('vector_basin', {z}, {x}, {y}) AS tile",
    "preset": "SELECT metric, value, unit FROM {s}.aoi_raster_stats_preset WHERE aoi_name = 'hero'",
}


def a_vector_tile(rt, s):
    rows, _ = rt.run(f"SELECT tile_id, z, x, y FROM {s}.tiles_mvt WHERE z = 13 LIMIT 1")
    return rows[0]


def rt_check(rt, S, c, aoi, skip=()):
    """Call each lookup on RT. A table of `skip` (the preset rows of a skipped `aoi_raster_stats`) is not read; its call is left out with a line."""
    import raster as R

    s = S.schema_fq(c)
    t = a_vector_tile(rt, s)
    for name, template in RT_CALLS.items():
        if name == "preset" and "aoi_raster_stats_preset" in skip:
            say(R.fromfile_skip_line(f"{s}.aoi_raster_stats_preset", "The RT call that reads it is left out."))
            continue
        statement = template.format(s=s, aoi=aoi, **t)
        rows, ms = rt.run(statement)
        say(f"RT {name}: {len(rows)} rows in {ms:.0f} ms")
    say(f"RT: the tiles view is readable on RT; a view needs no per-table fallback ({', '.join(S.RT_TABLES)} read, {', '.join(S.RT_FUNCTIONS)} run)")


# --- 5. Lakebase ---------------------------------------------------------------------------------------------------------


class Lakebase:
    """The project, its catalog, the synced tables and the Postgres objects. `w` is a WorkspaceClient (or a fake)."""

    def __init__(self, w, project, branch="", database="", catalog="", log=say, schema=""):
        """`schema` empty: the synced tables are in the Lakebase catalog `catalog`, schema `public`. `schema` set: they are in that
        schema of the standard catalog `catalog` (no Lakebase catalog, so no CREATE CATALOG), and so is every Postgres object."""
        import _serving

        self.w, self.project, self.catalog, self.log = w, project, catalog, log
        self.schema = schema
        self.pg_schema = _serving.pg_schema_of(schema)
        self.branch, self.database = branch, database
        self.endpoint = ""
        self.host = ""

    def ensure_project(self):
        name = f"projects/{self.project}"
        try:
            p = self.w.postgres.get_project(name)
            self.log(f"LAKEBASE project {name}: reused")
        except Exception as exc:  # noqa: BLE001 - only a 404 means "make it"
            if not not_found(exc):
                raise
            from databricks.sdk.service.postgres import Project, ProjectSpec

            self.w.postgres.create_project(Project(spec=ProjectSpec(display_name=self.project)), project_id=self.project).wait()
            p = self.w.postgres.get_project(name)
            self.log(f"LAKEBASE project {name}: created")
        self.branch = self.branch or p.status.default_branch
        return p

    def require_project(self):
        """The project, which must exist: the steps that only read (check, measure, grants) never make one."""
        name = f"projects/{self.project}"
        try:
            p = self.w.postgres.get_project(name)
        except Exception as exc:  # noqa: BLE001 - only a 404 is "does not exist"
            if not not_found(exc):
                raise
            raise RuntimeError(
                f"the Lakebase project {name} does not exist. Fix: set the bundle variable lakebase_project to the project that holds the "
                "synced tables, or run the serving task's lakebase step, which makes it."
            ) from exc
        self.branch = self.branch or p.status.default_branch
        return p

    def resolve(self):
        """The database and the endpoint of the branch: the configured names, else the branch's own."""
        dbs = list(self.w.postgres.list_databases(self.branch))
        if not dbs:
            raise RuntimeError(f"the branch {self.branch} has no database. Fix: create one in the project, or pass lakebase_database.")
        db = next((d for d in dbs if d.name == self.database), None) if self.database else dbs[0]
        if db is None:
            raise RuntimeError(f"database {self.database} is not on the branch {self.branch}: {[d.name for d in dbs]}")
        self.database = db.name
        self.pg_database = db.status.postgres_database
        eps = list(self.w.postgres.list_endpoints(self.branch))
        if not eps:
            raise RuntimeError(f"the branch {self.branch} has no endpoint (compute). Fix: create one in the project.")
        # the synced tables and the saved areas are written, so the compute must be the read-write one
        writers = [e for e in eps if "READ_WRITE" in str(e.status.endpoint_type)]
        if not writers:
            raise RuntimeError(f"the branch {self.branch} has no read-write endpoint (found {[e.name for e in eps]}). Fix: add a read-write compute to the branch.")
        self.endpoint = writers[0].name
        self.host = writers[0].status.hosts.host
        self.autoscaling = (getattr(writers[0].status, "autoscaling_limit_min_cu", None), getattr(writers[0].status, "autoscaling_limit_max_cu", None))
        self.log(f"LAKEBASE branch {self.branch}, database {self.pg_database}, endpoint {self.endpoint}")

    def ensure_capacity(self, min_cu=0.5, max_cu=2.0):
        """The read-write compute autoscales between `min_cu` and `max_cu`: the tile tables are bigger than a 1 CU compute holds in memory. Only ever raised, never lowered."""
        lo, hi = getattr(self, "autoscaling", (None, None))
        if hi is not None and hi >= max_cu and (lo is not None and lo <= min_cu):
            self.log(f"LAKEBASE compute {self.endpoint}: {lo} to {hi} CU, as wanted or more")
            return
        from databricks.sdk.service.postgres import Endpoint, EndpointSpec, EndpointType, FieldMask

        # the update names its fields in the mask, but the spec still has to carry its (unchangeable) type
        spec = EndpointSpec(endpoint_type=EndpointType.ENDPOINT_TYPE_READ_WRITE, autoscaling_limit_min_cu=min(lo, min_cu) if lo is not None else min_cu, autoscaling_limit_max_cu=max(hi or 0, max_cu))
        self.w.postgres.update_endpoint(name=self.endpoint, endpoint=Endpoint(spec=spec), update_mask=FieldMask(field_mask=["spec.autoscaling_limit_min_cu", "spec.autoscaling_limit_max_cu"])).wait()
        self.log(f"LAKEBASE compute {self.endpoint}: autoscaling {lo} to {hi} CU raised to {spec.autoscaling_limit_min_cu} to {spec.autoscaling_limit_max_cu}")

    def ensure_catalog(self):
        """The Unity Catalog home of the synced tables. With a schema: that schema of the standard catalog, made when missing (the
        catalog is not touched). Without: the Lakebase catalog over the branch's database, made when there is none, reused when it is
        this branch's.

        A catalog of that name that points at another project, branch or database (or that is not a Lakebase catalog) is an error:
        the synced tables would be made in the wrong database.
        """
        if self.schema:
            return self.ensure_schema()
        try:
            have = self.w.postgres.get_catalog(f"catalogs/{self.catalog}")
        except Exception as exc:  # noqa: BLE001 - only a 404 means "there is no Lakebase catalog of this name"
            if not not_found(exc):
                raise
            have = None
        if have is None:
            try:
                self.w.catalogs.get(self.catalog)
            except Exception as exc:  # noqa: BLE001
                if not not_found(exc):
                    raise
            else:
                raise RuntimeError(
                    f"the catalog {self.catalog} exists but is not a Lakebase catalog. Fix: set the bundle variable lakebase_catalog to another name."
                )
            from databricks.sdk.service.postgres import Catalog, CatalogCatalogSpec

            spec = CatalogCatalogSpec(postgres_database=self.pg_database, branch=self.branch, create_database_if_missing=False)
            self.w.postgres.create_catalog(Catalog(spec=spec), catalog_id=self.catalog).wait()
            self.log(f"LAKEBASE catalog {self.catalog}: created over {self.branch}")
            return
        st = have.status
        if st.branch != self.branch or st.postgres_database != self.pg_database:
            raise RuntimeError(
                f"the catalog {self.catalog} points at {st.branch} database {st.postgres_database}, not {self.branch} database {self.pg_database}. "
                "Fix: set the bundle variable lakebase_catalog to another name, or lakebase_branch and lakebase_database to what the catalog holds."
            )
        self.log(f"LAKEBASE catalog {self.catalog}: reused (over {self.branch})")

    def ensure_schema(self):
        """The Unity Catalog schema `catalog.schema` of the synced tables, in a standard catalog: made when missing, never dropped."""
        full = f"{self.catalog}.{self.schema}"
        try:
            self.w.schemas.get(full)
            self.log(f"LAKEBASE schema {full}: reused (a standard catalog; no Lakebase catalog)")
            return
        except Exception as exc:  # noqa: BLE001 - only a 404 means "make it"
            if not not_found(exc):
                raise
        self.w.schemas.create(name=self.schema, catalog_name=self.catalog, comment="Strata: the Lakebase synced tables (Postgres schema of the same name)")
        self.log(f"LAKEBASE schema {full}: created (a standard catalog; no Lakebase catalog)")

    def synced_table(self, name):
        try:
            return self.w.postgres.get_synced_table(f"synced_tables/{self.catalog}.{self.pg_schema}.{name}")
        except Exception as exc:  # noqa: BLE001
            if not not_found(exc):
                raise
            return None

    @staticmethod
    def key_of(synced):
        """The primary key columns of a synced table as the API gives them, or None when the object does not say (it is then taken to be right)."""
        cols = getattr(getattr(synced, "spec", None), "primary_key_columns", None)
        return list(cols) if cols else None

    @staticmethod
    def key_set(columns):
        """A key as a set of lower-case column names: the order and the case the API lists them in do not make another key."""
        return {str(c).lower() for c in columns}

    def drop_synced(self, name):
        """Delete one synced table (Postgres table, pipeline entry and Unity Catalog table); the pipeline stays while another synced table uses it."""
        op = self.w.postgres.delete_synced_table(f"synced_tables/{self.catalog}.{self.pg_schema}.{name}")
        wait = getattr(op, "wait", None)
        if callable(wait):
            wait()

    def table_exists(self, full_name):
        try:
            return bool(self.w.tables.exists(full_name).table_exists)
        except Exception as exc:  # noqa: BLE001 - only a 404 means it is not there
            if not_found(exc):
                return False
            raise

    def ensure_synced(self, S, c, resync=True, timeout_s=900, sources=None, optional=False):
        """Create each synced table that is missing (all share one pipeline), then run one update of that pipeline and wait for ONLINE.

        `sources` (default `S.LAKEBASE_SOURCES`, the WKB copies) is `{synced name: {"source": delta table, "key" or "keys": primary key}}`. With `optional`,
        a source table the workspace does not have is skipped, with the reason printed, and `resync` False runs the update only when a table was made
        (the tile tables are big: a table that is there is not copied again).
        """
        from databricks.sdk.service.postgres import NewPipelineSpec, SyncedTable, SyncedTableSyncedTableSpec
        from databricks.sdk.service.postgres import SyncedTableSyncedTableSpecSyncedTableSchedulingPolicy as Policy

        sources = S.LAKEBASE_SOURCES if sources is None else sources
        pipeline = ""
        created = []
        wanted = []
        for name, meta in sources.items():
            source = f"{S.schema_fq(c)}.{meta['source']}"
            if optional and not self.table_exists(source):
                self.log(f"LAKEBASE synced table {name}: skipped, the workspace has no table {source}")
                continue
            wanted.append(name)
            have = self.synced_table(name)
            keys = meta["keys"] if "keys" in meta else [meta["key"]]
            if have is not None and self.key_of(have) is not None and self.key_set(self.key_of(have)) != self.key_set(keys):
                # the key of the source changed (the timelapse's `year` became the DATE `vintage`): the table cannot be updated to it, so this one table is replaced
                self.log(f"LAKEBASE synced table {name}: key {self.key_of(have)} is not the source's {keys}; dropped to be made again (the other synced tables are not touched)")
                self.drop_synced(name)
                have = None
            if have is not None:
                pipeline = pipeline or have.status.pipeline_id
                self.log(f"LAKEBASE synced table {name}: reused")
                continue
            spec = SyncedTableSyncedTableSpec(
                branch=self.branch, postgres_database=self.pg_database, primary_key_columns=keys,
                scheduling_policy=Policy.SNAPSHOT, source_table_full_name=source,
            )
            if pipeline:
                spec.existing_pipeline_id = pipeline
            else:
                spec.new_pipeline_spec = NewPipelineSpec(storage_catalog=c["catalog"], storage_schema=c["schema"])
            self.w.postgres.create_synced_table(SyncedTable(spec=spec), synced_table_id=f"{self.catalog}.{self.pg_schema}.{name}")
            pipeline = pipeline or self.synced_table(name).status.pipeline_id
            created.append(name)
            self.log(f"LAKEBASE synced table {name}: created from {source}, key {keys}")
        if not wanted:
            return []
        if resync or created:
            # a table added to a pipeline that has run stays offline until the pipeline runs again: a snapshot update loads them all
            t0 = time.time()
            try:
                u = self.w.pipelines.start_update(pipeline_id=pipeline)
            except Exception as exc:  # noqa: BLE001 - a new pipeline starts its own first update, which loads only the tables made before it began
                if "already exists" not in str(exc) and type(exc).__name__ != "ResourceConflict":
                    raise
                self.log(f"LAKEBASE the sync pipeline {pipeline} is already running its update ({type(exc).__name__}): waiting for it to end")
                self.wait_update_end(pipeline, timeout_s)
                states = {n: str(self.synced_table(n).status.detailed_state) for n in wanted}
                if all("ONLINE" in v for v in states.values()):
                    u = None
                else:
                    # a table made after that update began stays offline until the pipeline runs again: one more update loads them
                    self.log(f"LAKEBASE tables still offline after it ({[n for n, v in states.items() if 'ONLINE' not in v]}): running the pipeline again")
                    u = self.w.pipelines.start_update(pipeline_id=pipeline)
            while u is not None:
                state = self.w.pipelines.get_update(pipeline_id=pipeline, update_id=u.update_id).update.state.value
                if state in ("COMPLETED", "FAILED", "CANCELED"):
                    break
                if time.time() - t0 > timeout_s:
                    raise RuntimeError(f"the sync pipeline {pipeline} is still {state} after {timeout_s}s")
                time.sleep(5)
            if u is not None and state != "COMPLETED":
                raise RuntimeError(f"the sync update of pipeline {pipeline} ended {state}. Fix: open the pipeline's update and read its error.")
            if u is not None:
                self.log(f"LAKEBASE sync update {state} in {time.time() - t0:.0f}s")
        for name in wanted:
            st = self.synced_table(name).status.detailed_state
            if "ONLINE" not in str(st):
                raise RuntimeError(f"synced table {name} is {st}, not online. Fix: read the message of the table in Catalog Explorer.")
        return wanted

    def wait_update_end(self, pipeline, timeout_s, poll_s=10):
        """Waits until the pipeline has no update running (the pipeline's latest update is over)."""
        t0 = time.time()
        while True:
            latest = (self.w.pipelines.get(pipeline_id=pipeline).latest_updates or [None])[0]
            state = str(getattr(getattr(latest, "state", None), "value", getattr(latest, "state", "")) or "")
            if latest is None or state in ("COMPLETED", "FAILED", "CANCELED"):
                return
            if time.time() - t0 > timeout_s:
                raise RuntimeError(f"the sync pipeline {pipeline} is still {state} after {timeout_s}s")
            time.sleep(poll_s)

    def wait_online(self, S, timeout_s=900, poll_s=10, names=None):
        """Wait until every synced table of `names` (default `S.LAKEBASE_SOURCES`) is ONLINE; a FAILED one, or the time limit, raises with a Fix."""
        t0 = time.time()
        while True:
            states = {n: str(self.synced_table(n).status.detailed_state) for n in (S.LAKEBASE_SOURCES if names is None else names)}
            if all("ONLINE" in v for v in states.values()):
                self.log(f"LAKEBASE synced tables online in {time.time() - t0:.0f}s")
                return states
            bad = {n: v for n, v in states.items() if "FAILED" in v}
            if bad:
                raise RuntimeError(f"synced tables failed: {bad}. Fix: read the message of the table in Catalog Explorer.")
            if time.time() - t0 > timeout_s:
                raise RuntimeError(f"synced tables not online after {timeout_s}s: {states}. Fix: open the sync pipeline's update.")
            time.sleep(poll_s)

    def connect(self):
        import psycopg

        token = self.w.postgres.generate_database_credential(endpoint=self.endpoint).token
        user = self.w.current_user.me().user_name
        return psycopg.connect(host=self.host, user=user, password=token, dbname=self.pg_database, sslmode="require", autocommit=True)

    def setup_postgres(self, S):
        with self.connect() as conn:
            cur = conn.cursor()
            for st in S.pg_statements(self.pg_schema):
                cur.execute(st)
            for table in ("wells_sync", "federal_land_sync", "aoi_watersheds_sync"):
                cur.execute(f"SELECT count(*) FROM {self.pg_schema}.{table}")
                self.log(f"LAKEBASE postgres {self.pg_schema}.{table}: {cur.fetchone()[0]} rows")
            self.log(f"LAKEBASE postgres: {len(S.pg_statements(self.pg_schema))} statements in {self.pg_schema} (PostGIS, views, expression indexes, saved_aoi, annotation)")

    def verify_grant_targets(self, S, role):
        """The Postgres role and every table and view the grants name must exist. Raises, naming what is missing; changes nothing."""
        with self.connect() as conn:
            cur = conn.cursor()
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,))
            if cur.fetchone() is None:
                raise RuntimeError(
                    f"the Postgres role {role} does not exist. Fix: deploy the app with its postgres resource first (the platform makes the role), then run this step again."
                )
            missing = []
            for obj in S.pg_objects():
                cur.execute("SELECT to_regclass(%s)", (f"{self.pg_schema}.{obj}",))
                if cur.fetchone()[0] is None:
                    missing.append(obj)
            if missing:
                raise RuntimeError(f"not granted, these do not exist in Postgres yet: {missing}. Fix: run the serving task's lakebase step first.")

    def grant(self, S, role):
        """Postgres grants for the app's role, then a check that they hold. Raises, naming what is missing, before it grants anything."""
        self.verify_grant_targets(S, role)
        with self.connect() as conn:
            cur = conn.cursor()
            for st in S.pg_grants(role, self.pg_schema):
                cur.execute(st)
            for t in getattr(S, "PG_READ_IF_PRESENT", []):  # a scale synced table, when the scale tier made it
                cur.execute("SELECT to_regclass(%s)", (f"{self.pg_schema}.{t}",))
                if cur.fetchone()[0] is not None:
                    cur.execute(f'GRANT SELECT ON {self.pg_schema}.{t} TO "{role}"')
                    self.log(f"LAKEBASE postgres: SELECT on {t} granted")
            cur.execute(
                "SELECT has_table_privilege(%s, %s, 'INSERT') AND has_table_privilege(%s, %s, 'SELECT')",
                (role, f"{self.pg_schema}.saved_aoi", role, f"{self.pg_schema}.wells_sync"),
            )
            if not cur.fetchone()[0]:
                raise RuntimeError(f"the grants ran but the role {role} still cannot insert into saved_aoi or read wells_sync")
            self.log(f"LAKEBASE postgres grants for {role} in {self.pg_schema}: {len(S.pg_grants(role, self.pg_schema))} statements, checked")

    def missing_geometry_objects(self):
        """The geometry views and expression indexes of the synced tables that are not in Postgres (a re-sync can drop an index)."""
        want_indexes = ["wells_sync_geom_gix", "federal_land_sync_geom_gix", "aoi_watersheds_sync_geom_gix"]
        want_views = ["wells_geo", "federal_land_geo", "aoi_watersheds_geo"]
        out = []
        with self.connect() as conn:
            cur = conn.cursor()
            for name in want_indexes:
                cur.execute("SELECT 1 FROM pg_indexes WHERE schemaname = %s AND indexname = %s", (self.pg_schema, name))
                if cur.fetchone() is None:
                    out.append(f"index {name}")
            for name in want_views:
                cur.execute("SELECT to_regclass(%s)", (f"{self.pg_schema}.{name}",))
                if cur.fetchone()[0] is None:
                    out.append(f"view {name}")
        return out


def lakebase(w, ns, S, c, log=say):
    lb = Lakebase(w, ns.lakebase_project, ns.lakebase_branch, ns.lakebase_database, S.lakebase_catalog_name(c, ns.lakebase_catalog), log=log, schema=getattr(ns, "lakebase_schema", ""))
    lb.ensure_project()
    lb.resolve()
    lb.ensure_catalog()
    lb.ensure_capacity(max_cu=float(getattr(ns, "lakebase_max_cu", 2.0) or 2.0))
    lb.ensure_synced(S, c)
    # the tile tables: every one the workspace has, in a pipeline of their own, copied once (an update only for a table made now)
    lb.ensure_synced(S, c, resync=False, timeout_s=3600, sources=S.LAKEBASE_TILE_SOURCES, optional=True)
    # a sync swaps the Postgres table and can drop what was made on it: the views and indexes are made again on every run
    lb.setup_postgres(S)
    return lb


# --- 6. check ------------------------------------------------------------------------------------------------------------

HERO = "POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))"
CROSS_LINE = "POLYGON((-103.15 32.1, -102.95 32.1, -102.95 32.25, -103.15 32.25, -103.15 32.1))"
# a box over steep ground in the Chalk Bluff Draw-Pecos River watershed (NM): the checks of wells_on_slope read this window
STEEP_BOX = "POLYGON((-104.30 32.66, -104.20 32.66, -104.20 32.78, -104.30 32.78, -104.30 32.66))"
# a lease-sized area beside the hero one, about 14 km2: the same size as a preset, and not one of them
DRAWN = "POLYGON((-103.655 31.955, -103.615 31.955, -103.615 31.99, -103.655 31.99, -103.655 31.955))"
BOWTIE = "POLYGON((-103.5 31.5, -103.0 32.0, -103.0 31.5, -103.5 32.0, -103.5 31.5))"
OUTSIDE = "POLYGON((10 10, 10 11, 11 11, 11 10, 10 10))"


def screen(sql, s, wkt, name=None):
    n = "NULL" if name is None else f"'{name}'"
    rows, ms = sql.run(f"SELECT metric, value, unit, detail FROM {s}.screen_aoi('{wkt}', {n})")
    return {r["metric"]: float(r["value"]) for r in rows}, {r["metric"]: r["detail"] for r in rows}, ms


def check(sql, rt, lb, S, c, gbx_schema=None):
    s = S.schema_fq(c)
    gbx = gbx_schema or f"{c['catalog']}.{c['schema']}_gbx"
    problems = []

    def expect(ok, what):
        say(f"CHECK {'ok  ' if ok else 'FAIL'} {what}")
        if not ok:
            problems.append(what)

    skipped = fromfile_skipped(sql, S, c, gbx)
    if "screen_aoi" in skipped:
        # the checks of screen_aoi are left out as one; every other check below still fails hard
        import raster as R

        say(R.fromfile_skip_line(f"{s}.screen_aoi", "Its checks are left out."))
        hero_wells = int(sql.run(f"SELECT count(*) AS n FROM {s}.wells WHERE st_intersects(geom, st_geomfromwkt('{HERO}', 4326))")[0][0]["n"])
    else:
        m, _, ms = screen(sql, s, OUTSIDE)
        expect(all(v == 0 for v in m.values()), f"an area outside the data is all zero ({len(m)} metrics, {ms / 1000:.1f}s)")
        m, _, _ = screen(sql, s, BOWTIE)
        expect("wells_total" in m, "a bowtie is repaired, not raised")
        m, d, ms = screen(sql, s, CROSS_LINE)
        expect(m["wells_tx"] > 0 and m["wells_nm"] > 0 and m["wells_total"] == m["wells_tx"] + m["wells_nm"], f"an area across the state line counts both states (TX {m['wells_tx']:.0f}, NM {m['wells_nm']:.0f}, {ms / 1000:.1f}s)")
        brute, _ = sql.run(
            f"SELECT count(*) AS n FROM {s}.wells WHERE st_intersects(geom, st_makevalid(st_setsrid(try_to_geometry('{CROSS_LINE}'), 4326)))"
        )
        expect(m["wells_total"] == float(brute[0]["n"]), f"wells_total equals a plain st_intersects count ({brute[0]['n']})")
        brute, _ = sql.run(
            f"WITH a AS (SELECT st_makevalid(st_setsrid(try_to_geometry('{CROSS_LINE}'), 4326)) g) "
            f"SELECT 100 * st_area(st_transform(st_union_agg(st_intersection(f.geom, a.g)), 5070)) / (SELECT st_area(st_transform(g, 5070)) FROM a) AS pct "
            f"FROM {s}.silver_federal_land f, a WHERE st_intersects(f.geom, a.g)"
        )
        want = float(brute[0]["pct"] or 0)
        expect(abs(m["federal_land_pct"] - want) <= max(0.05, 0.01 * want), f"federal_land_pct through the cells ({m['federal_land_pct']:.4f}) equals the area of the dissolved whole-geometry intersection ({want:.4f})")
        brute, _ = sql.run(
            f"WITH a AS (SELECT st_makevalid(st_setsrid(try_to_geometry('{CROSS_LINE}'), 4326)) g) "
            f"SELECT 100 * st_area(st_transform(st_union_agg(st_intersection(f.geom, a.g)), 5070)) / (SELECT st_area(st_transform(g, 5070)) FROM a) AS pct "
            f"FROM {s}.silver_public_land f, a WHERE f.owner_class <> 'TX PSF minerals (surface sold)' AND st_intersects(f.geom, a.g)"
        )
        want_public = float(brute[0]["pct"] or 0)
        expect(
            abs(m["public_land_pct"] - want_public) <= max(0.05, 0.01 * want_public) and m["public_land_pct"] >= m["federal_land_pct"] - 1e-9,
            f"public_land_pct ({m['public_land_pct']:.4f}, {d['public_land_pct']}) equals the dissolved area of the surface rows of silver_public_land ({want_public:.4f}) and is at least the federal share",
        )
        hero, hd, ms = screen(sql, s, HERO, "hero")
        # the preset row the raster_tiles task stored for the hero, not a number written here: it moves with the lease
        stored, _ = sql.run(f"SELECT value FROM {s}.aoi_raster_stats_preset WHERE aoi_name = 'hero' AND metric = 'slope_gt_10pct_acres'")
        want = float(stored[0]["value"]) if stored else None
        expect(
            want is not None and abs(hero["slope_gt_10pct_acres"] - want) <= 1e-6 * max(1.0, want) and "precomputed" in hd["slope_gt_10pct_acres"],
            f"the hero area reads its preset raster rows ({hero['slope_gt_10pct_acres']:.2f} acres, stored {want}; {ms / 1000:.1f}s)",
        )
        hero_wells = int(hero["wells_total"])
    # the nearest wells of a point against the sphere distance of every well
    near, _ = rt.run(f"SELECT asset_id FROM {s}.assets_near(-103.65, 31.98, 1500) ORDER BY distance_m, asset_id") if rt else sql.run(f"SELECT asset_id FROM {s}.assets_near(-103.65, 31.98, 1500) ORDER BY distance_m, asset_id")
    allw, _ = sql.run(
        f"SELECT well_id FROM {s}.wells WHERE st_distancesphere(geom, st_point(-103.65, 31.98, 4326)) <= 1500 "
        f"ORDER BY st_distancesphere(geom, st_point(-103.65, 31.98, 4326)), well_id"
    )
    expect({r["asset_id"] for r in near} == {r["well_id"] for r in allw} and len(allw) > 0, f"assets_near finds the {len(allw)} wells within 1.5 km that a full scan finds")
    t = a_vector_tile(sql, s)
    a, _ = sql.run(f"SELECT length(tile) AS n FROM {s}.tiles WHERE tile_id = {t['tile_id']} AND tileset = 'vector_basin'")
    b, _ = (rt or sql).run(f"SELECT length({s}.tile('vector_basin', {t['z']}, {t['x']}, {t['y']})) AS n")
    # a classic warehouse answers in JSON (text) and RT in Arrow (numbers)
    expect(bool(a) and bool(b) and int(a[0]["n"]) == int(b[0]["n"]), f"tile(z, x, y) returns the tile the view holds by tile_id ({a[0]['n'] if a else None} bytes)")
    check_wells_on_slope(sql, s, expect, hero_wells, gbx, skip_slope="wells_on_slope" in skipped)
    check_proximity(sql, s, expect)
    if lb is not None:
        gone = lb.missing_geometry_objects()
        expect(not gone, "the Postgres geometry views and expression indexes are in place" + ("" if not gone else f", missing {gone}: run the lakebase step, which makes them again"))
        with lb.connect() as conn:
            cur = conn.cursor()
            cur.execute(f"INSERT INTO {lb.pg_schema}.saved_aoi (name, note, geom) VALUES ('check', '', ST_GeomFromText(%s, 4326)) RETURNING id", (HERO,))
            aid = cur.fetchone()[0]
            cur.execute(
                f"INSERT INTO {lb.pg_schema}.saved_aoi (name, note, geom) VALUES ('check multi', '', ST_GeomFromText(%s, 4326)) RETURNING id",
                ("MULTIPOLYGON(((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 31.98)),((-103.5 31.9, -103.4 31.9, -103.4 32.0, -103.5 31.9)))",),
            )
            mid = cur.fetchone()[0]
            cur.execute(
                f"SELECT count(*)::int FROM {lb.pg_schema}.wells_sync w, {lb.pg_schema}.saved_aoi a WHERE a.id = %s AND ST_Intersects(ST_SetSRID(ST_GeomFromWKB(w.wkb), 4326), a.geom)", (aid,)
            )
            pg = cur.fetchone()[0]
            cur.execute(f"DELETE FROM {lb.pg_schema}.saved_aoi WHERE id IN (%s, %s)", (aid, mid))
        sql_n, _ = sql.run(f"SELECT count(*) AS n FROM {s}.wells WHERE st_intersects(geom, st_geomfromwkt('{HERO}', 4326))")
        expect(pg == int(sql_n[0]["n"]), f"PostGIS counts the same wells in the hero area as SQL ({pg}), and saved_aoi takes a polygon and a multipolygon")
    if problems:
        raise SystemExit(f"{len(problems)} checks failed: {problems}")


def check_proximity(sql, s, expect):
    """`wells_proximity`, `pipeline_corridor_1km` and `wells_public_land` against a plain query on the silver tables: the same wells, no missing distance, the distance of
    the wells of the hero area against every line, and the wells of the corridor against the wells within 1 km."""
    n, _ = sql.run(
        f"SELECT (SELECT count(*) FROM {s}.wells WHERE geom IS NOT NULL) AS wells, count(*) AS rows, count(DISTINCT well_id) AS ids, "
        f"count(nearest_pipeline_m) AS pipe, count(nearest_road_m) AS road FROM {s}.wells_proximity"
    )
    n = {k: int(v) for k, v in n[0].items()}
    expect(n["rows"] == n["wells"] == n["ids"] and n["pipe"] == n["rows"] and n["road"] == n["rows"], f"wells_proximity has one row with both distances for each of the {n['wells']} wells with a position")
    # 40 wells of the hero area, against the distance to every pipeline and every road (a cross join: the table is built with a prefilter)
    for column, lines, where in (("nearest_pipeline_m", "silver_pipelines", ""), ("nearest_road_m", "silver_roads", "WHERE subtype = 'road'")):
        bad, _ = sql.run(
            f"WITH w AS (SELECT well_id, st_transform(geom, 5070) AS g FROM {s}.wells WHERE st_intersects(geom, st_geomfromwkt('{HERO}', 4326)) ORDER BY well_id LIMIT 40), "
            f"l AS (SELECT st_transform(geom, 5070) AS g FROM {s}.{lines} {where}), "
            f"d AS (SELECT w.well_id, min(st_distance(w.g, l.g)) AS d FROM w CROSS JOIN l GROUP BY w.well_id) "
            f"SELECT count(*) AS n, count_if(abs(p.{column} - d.d) > 0.2) AS off FROM d JOIN {s}.wells_proximity p ON p.well_id = d.well_id"
        )
        expect(int(bad[0]["n"]) > 0 and int(bad[0]["off"]) == 0, f"{column} of {bad[0]['n']} wells of the hero area equals the distance to every line of {lines}")
    # the corridor: a well is in it when the nearest pipeline is within 1 km (a corridor edge is a 1 km buffer approximated by segments: a margin of 1 in 1000)
    a, _ = sql.run(f"SELECT count(*) AS n FROM {s}.wells_proximity WHERE nearest_pipeline_m <= 1000")
    b, _ = sql.run(f"SELECT count(DISTINCT w.well_id) AS n FROM {s}.wells w JOIN {s}.pipeline_corridor_1km c ON st_intersects(w.geom, c.geom)")
    na, nb = int(a[0]["n"]), int(b[0]["n"])
    expect(na > 0 and abs(na - nb) <= max(5, na // 500), f"the wells in pipeline_corridor_1km ({nb}) are the wells with nearest_pipeline_m <= 1000 ({na})")
    # the wells on a landowner's land: the table against the plain spatial join it replaces, for the one owner a question names most (BLM)
    mine, _ = sql.run(f"SELECT count(DISTINCT well_id) AS n FROM {s}.wells_public_land WHERE owner_name = 'BLM' AND status = 'Active'")
    plain, _ = sql.run(
        f"SELECT count(DISTINCT w.well_id) AS n FROM {s}.wells w JOIN {s}.silver_public_land p ON st_intersects(p.geom, w.geom) WHERE p.owner_name = 'BLM' AND w.status = 'Active'"
    )
    expect(int(mine[0]["n"]) > 0 and int(mine[0]["n"]) == int(plain[0]["n"]), f"wells_public_land holds the {plain[0]['n']} active wells on BLM land that a plain spatial join finds")
    ov, _ = sql.run(f"SELECT count(*) AS n FROM {s}.pipeline_corridor_1km a JOIN {s}.pipeline_corridor_1km b ON a.corridor_id < b.corridor_id AND st_area(st_transform(st_intersection(a.geom, b.geom), 5070)) > 1")
    expect(int(ov[0]["n"]) == 0, "no two polygons of pipeline_corridor_1km overlap")


def check_wells_on_slope(sql, s, expect, hero_wells, gbx=None, skip_slope=False):
    """`wells_on_slope` and `steep_wells_by_watershed` against what a plain query says. Floors and agreements, not exact counts (the data moves).
    With `skip_slope` (`wells_on_slope` was skipped: it reads through `gbx_rst_fromfile`) the checks that call it, or that read through that function, are left out with one line."""
    gbx = gbx or s + "_gbx"
    steep_rows = []
    if skip_slope:
        import raster as R

        say(R.fromfile_skip_line(f"{s}.wells_on_slope", "Its checks are left out."))
    else:
        # the slope table (gbx_rst_samplepoints, one call per cell of wells) against gbx_rst_sample of each well, one call per well, on a
        # window of the raster at its own 10 m (no resolution: full resolution), so both read the same pixel
        one, ms = sql.run(
            f"WITH box AS (SELECT st_setsrid(try_to_geometry('{STEEP_BOX}'), 4326) AS g), "
            f"t AS (SELECT {gbx}.gbx_rst_fromfile(r.file, 'GTiff', box.g, 'EPSG:4326') AS t "
            f"FROM (SELECT * FROM {s}.rasters WHERE kind = 'slope' ORDER BY res_m, name LIMIT 1) r CROSS JOIN box) "
            f"SELECT w.well_id, try_element_at({gbx}.gbx_rst_sample(t.t, w.geom, 'EPSG:4326'), 1) AS live, b.slope_pct AS stored "
            f"FROM {s}.wells w CROSS JOIN box CROSS JOIN t LEFT JOIN {s}.wells_slope b ON b.well_id = w.well_id WHERE st_intersects(w.geom, box.g)"
        )
        # a well in an edge pixel of the window whose centre is outside the box reads NoData there: only the wells the window holds count
        pairs = [r for r in one if r["live"] is not None]
        gap = max((abs(float(r["live"]) - float(r["stored"])) for r in pairs if r["stored"] is not None), default=None)
        expect(
            len(pairs) >= 100 and gap is not None and gap <= 1e-6 and all(r["stored"] is not None for r in pairs),
            f"wells_slope equals gbx_rst_sample of each well at the raster's own resolution ({len(pairs)} wells, largest gap {gap}, {ms / 1000:.1f}s)",
        )
        # count(DISTINCT ...), not SELECT DISTINCT well_id: the warehouse refuses that bare form of this query (a Python function in a semi join)
        rows, ms = sql.run(f"SELECT count(DISTINCT well_id) AS n FROM {s}.wells_on_slope('{HERO}', 0)")
        got = int(rows[0]["n"])
        expect(got == hero_wells, f"wells_on_slope(hero, 0) gives every well of the hero area ({got} of {hero_wells}, {ms / 1000:.1f}s)")
        # the slope table is the raster sampled once: it must say what the live read says, well for well
        live, ms = sql.run(f"SELECT a.well_id, a.slope_pct AS live, b.slope_pct AS stored FROM {s}.wells_on_slope('{STEEP_BOX}', 0) a LEFT JOIN {s}.wells_slope b ON a.well_id = b.well_id")
        gap = max((abs(float(r["live"]) - float(r["stored"])) for r in live if r["stored"] is not None), default=None)
        expect(bool(live) and gap is not None and gap < 0.01 and all(r["stored"] is not None for r in live), f"wells_slope holds the slope wells_on_slope reads, well for well ({len(live)} wells, largest gap {gap}, {ms / 1000:.1f}s)")
        steep_rows, ms = sql.run(f"SELECT well_id, slope_pct, huc12, gauges_falling FROM {s}.wells_on_slope('{STEEP_BOX}', 10)")
        expect(bool(steep_rows) and all(float(r["slope_pct"]) >= 10.0 for r in steep_rows), f"wells_on_slope finds wells on steep ground, none under the floor ({len(steep_rows)} wells, {ms / 1000:.1f}s)")
        falling, _ = sql.run(
            f"SELECT w.huc, count(DISTINCT g.gauge_id) AS n FROM {s}.silver_watersheds w JOIN {s}.gauges_latest g "
            f"ON st_intersects(w.geom, g.geom) AND g.trend = 'falling' WHERE w.huc_level = 12 GROUP BY w.huc"
        )
        by_huc = {r["huc"]: int(r["n"]) for r in falling}
        expect(all(int(r["gauges_falling"]) == by_huc.get(r["huc12"], 0) for r in steep_rows), "gauges_falling of each well's watershed equals a direct count of the falling gauges in it")
    basin, ms = sql.run(f"SELECT huc12, gauges_falling, wells_total, wells_steep, max_slope_pct FROM {s}.steep_wells_by_watershed(10)")
    # the watersheds that have a falling gauge and a well on a slope of 10 or more, from the tables and not from the function
    steep, _ = sql.run(
        f"SELECT DISTINCT w.huc FROM {s}.silver_watersheds w JOIN {s}.gauges_latest g ON st_intersects(w.geom, g.geom) AND g.trend = 'falling' "
        f"JOIN {s}.wells x ON st_intersects(x.geom, w.geom) JOIN {s}.wells_slope ws ON ws.well_id = x.well_id AND ws.slope_pct >= 10 WHERE w.huc_level = 12"
    )
    expect(
        bool(basin)
        and all(int(r["gauges_falling"]) >= 1 and 1 <= int(r["wells_steep"]) <= int(r["wells_total"]) for r in basin)
        and {r["huc12"] for r in basin} == {r["huc"] for r in steep},
        f"steep_wells_by_watershed lists the watersheds with a falling gauge and a steep well, and no others ({len(basin)}, {ms / 1000:.1f}s)",
    )
    own = {r["huc12"] for r in steep_rows if int(r["gauges_falling"]) > 0}
    seen = {r["huc12"] for r in basin}
    if not skip_slope:
        expect(own <= seen, "every watershed with a steep well and a falling gauge in the Chalk Bluff window is among the basin-wide answers")


# --- 7. measure ---------------------------------------------------------------------------------------------------------


def timed(fn, runs):
    """Run `fn` once to warm it, then `runs` times; return the milliseconds of each."""
    fn()
    out = []
    for _ in range(runs):
        t0 = time.perf_counter()
        n = fn()
        out.append(((time.perf_counter() - t0) * 1000, n))
    return out


def measure(sql, rt, lb, S, c, runs=5):
    """Warm medians of each engine. Returns `[(engine, call, p50_ms, min_ms, max_ms, rows)]` and prints a table."""
    s = S.schema_fq(c)
    out = []

    def add(engine, call, results):
        ms = [m for m, _ in results]
        out.append((engine, call, statistics.median(ms), min(ms), max(ms), results[-1][1]))
        say(f"MEASURE {engine:9} {call:34} p50 {statistics.median(ms):8.0f} ms  min {min(ms):8.0f}  max {max(ms):8.0f}  rows {results[-1][1]}")

    add("DBSQL", "screen_aoi(hero wkt, 'hero')", timed(lambda: len(sql.run(f"SELECT * FROM {s}.screen_aoi('{HERO}', 'hero')")[0]), runs))
    # a drawn area: not a preset polygon (a preset is recognised and read from a table), so the rasters are read now
    add("DBSQL", "screen_aoi(drawn wkt, live raster read)", timed(lambda: len(sql.run(f"SELECT * FROM {s}.screen_aoi('{DRAWN}', NULL)")[0]), runs))
    if rt is not None:
        t = a_vector_tile(rt, s)
        add("RT", "assets_near(hero point, 500 m)", timed(lambda: len(rt.run(f"SELECT * FROM {s}.assets_near(-103.65, 31.98, 500)")[0]), runs))
        add("RT", "tiles view by tile_id", timed(lambda: len(rt.run(f"SELECT tile, tile_type FROM {s}.tiles WHERE tile_id = {t['tile_id']} AND tileset = 'vector_basin'")[0]), runs))
        add("RT", "tile(vector_basin, z, x, y)", timed(lambda: len(rt.run(f"SELECT {s}.tile('vector_basin', {t['z']}, {t['x']}, {t['y']}) AS tile")[0]), runs))
        add("RT", "latest_readings(hero wkt)", timed(lambda: len(rt.run(f"SELECT * FROM {s}.latest_readings('{HERO}')")[0]), runs))
        add("RT", "latest_readings(NULL: all gauges)", timed(lambda: len(rt.run(f"SELECT * FROM {s}.latest_readings(NULL)")[0]), runs))
    if lb is not None:
        with lb.connect() as conn:
            cur = conn.cursor()
            cur.execute(f"INSERT INTO {lb.pg_schema}.saved_aoi (name, note, geom) VALUES ('measure', '', ST_GeomFromText(%s, 4326)) RETURNING id", (HERO,))
            aid = cur.fetchone()[0]

            def count():
                cur.execute(
                    f"SELECT count(*)::int FROM {lb.pg_schema}.wells_sync w, {lb.pg_schema}.saved_aoi a WHERE a.id = %s AND ST_Intersects(ST_SetSRID(ST_GeomFromWKB(w.wkb), 4326), a.geom)", (aid,)
                )
                return cur.fetchone()[0]

            add("Lakebase", "PostGIS ST_Intersects count (hero)", [(ms, n) for ms, n in timed(count, runs)])
            cur.execute(f"DELETE FROM {lb.pg_schema}.saved_aoi WHERE id = %s", (aid,))
    return out


def save_measurements(sql, S, c, rows):
    """Keep the table the app's engine panel can read: one row for each call."""
    values = ", ".join(f"({S.q(e)}, {S.q(call)}, {p50:.1f}, {lo:.1f}, {hi:.1f}, {n})" for e, call, p50, lo, hi, n in rows)
    table = f"{S.schema_fq(c)}.engine_latency"
    sql.run(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM VALUES {values} AS t(engine, call, p50_ms, min_ms, max_ms, result_rows)")
    sql.run(f"COMMENT ON TABLE {table} IS 'Warm latency of each engine for the hero area, measured by the serving task: the median, least and greatest of 5 runs after a warm-up'")
    for col, text in {
        "engine": "DBSQL, RT or Lakebase",
        "call": "What was called",
        "p50_ms": "Median of the warm runs, in milliseconds, measured by the job that called it (a call from the app adds its own network)",
        "min_ms": "The fastest run",
        "max_ms": "The slowest run",
        "result_rows": "Rows of the last run",
    }.items():
        sql.run(f"COMMENT ON COLUMN {table}.{col} IS {S.q(text)}")
    say(f"MEASURE saved in {table}: {len(rows)} rows")


# --- 8. grants -----------------------------------------------------------------------------------------------------------


def privileges_of(rows):
    """The privilege names a `SHOW GRANTS` result holds, upper case."""
    return {str(r.get("ActionType", "")).upper() for r in rows}


def wheel_volume(gbx_wheel):
    """`(catalog, schema, volume)` of the Volume that holds the GeoBrix wheel (`/Volumes/<c>/<s>/<v>/...`), or None for no wheel path."""
    parts = [p for p in (gbx_wheel or "").split("/") if p]
    return tuple(parts[1:4]) if len(parts) >= 5 and parts[0] == "Volumes" else None


def volume_grants(S, application_id, gbx_wheel):
    """`[(securable description, statement)]`: what the app's service principal needs to read the GeoBrix wheel's Volume.

    A drawn-area `screen_aoi` runs a GeoBrix function whose wheel is installed from that Volume, so the caller needs `READ VOLUME` on
    it (and the `USE` privileges above it); without it the query fails.
    """
    vol = wheel_volume(gbx_wheel)
    if not vol:
        return []
    cat, sch, name = vol
    to = S.principal(application_id)
    return [
        (f"catalog {cat}", f"GRANT USE CATALOG ON CATALOG {cat} TO {to}"),
        (f"schema {cat}.{sch}", f"GRANT USE SCHEMA ON SCHEMA {cat}.{sch} TO {to}"),
        (f"volume {cat}.{sch}.`{name}`", f"GRANT READ VOLUME ON VOLUME {cat}.{sch}.`{name}` TO {to}"),
    ]


SCALE_TABLES = (
    "scale_stats", "scale_summary", "bigger_runs", "scale_cost",
    # the scale tier's screening and change, read by the Engines and Raster steps
    "scale_aoi", "scale_screening", "scale_screening_run", "scale_change_summary", "scale_change_polygons",
)
SCALE_FUNCTIONS = ("scale_screened",)
# The tile tables the app reads a tile from, each by its own name (config/tile_catalog.json): the three the serving grants already hold, the others when they exist.
# The view `tiles` is read with the view owner's rights, a table of it is not: the app needs `SELECT` on the table itself.
TILE_BASE_TABLES = ("tiles_terrain", "scale_tiles_mvt", "scale_tiles_png", "scale_tiles_terrain", "scale_tiles_naip", "scale_tiles_timelapse")
# the Volume of the lease products (terrain_tiles makes it); the app streams a product from it through the Files API
PRODUCTS_VOLUME = "products"
# made by the gauge_stats step where there are gauge readings: the Genie space reads it as its asker, the app's service principal gets it when it exists
GAUGE_TABLES = ("gauge_ground_stats",)


def scale_table_grants(sql, S, c, application_id, log=say):
    """`SELECT` on the scale tables and the optional tables (the EMIT plumes) that exist and `EXECUTE` on the scale functions that exist (the
    scale_stats task, the scale tier and the EMIT step make them, and they may not have run yet), and `READ VOLUME` on the products Volume
    when it is there. A table that is not there is skipped with a line saying why, never an error."""
    s = S.schema_fq(c)
    cat, sch = s.split(".")
    rows, _ = sql.run(f"SELECT table_name AS n FROM {cat}.information_schema.tables WHERE table_schema = '{sch}'")
    have = {r["n"] for r in rows}
    fns, _ = sql.run(f"SELECT routine_name AS n FROM {cat}.information_schema.routines WHERE routine_schema = '{sch}'")
    have_fn = {r["n"] for r in fns}
    vols, _ = sql.run(f"SELECT volume_name AS n FROM {cat}.information_schema.volumes WHERE volume_schema = '{sch}'")
    have_vol = {r["n"] for r in vols}
    to = S.principal(application_id)
    out = [(f"table {s}.{t}", f"GRANT SELECT ON TABLE {s}.{t} TO {to}") for t in (*SCALE_TABLES, *TILE_BASE_TABLES, *GAUGE_TABLES, *S.OPTIONAL_TABLES) if t in have]
    for t in S.OPTIONAL_TABLES:
        if t not in have:
            log(f"skipped (not in {s}: the step that makes it has not run in this workspace; the app answers its queries as 'building'): table {s}.{t}")
    out += [(f"function {s}.{f}", f"GRANT EXECUTE ON FUNCTION {s}.{f} TO {to}") for f in SCALE_FUNCTIONS if f in have_fn]
    if PRODUCTS_VOLUME in have_vol:
        out.append((f"volume {s}.`{PRODUCTS_VOLUME}`", f"GRANT READ VOLUME ON VOLUME {s}.`{PRODUCTS_VOLUME}` TO {to}"))
    return out


def grants(sql, lb, S, c, application_id, gbx_schema, log=say, gbx_wheel=""):
    """Grant the app's service principal what it reads and runs. Raises, naming everything that is missing, before it grants any of it.

    With `gbx_wheel` (the Volume path of the GeoBrix wheel) it also grants `READ VOLUME` on the wheel's Volume. It grants `SELECT` on the
    scale tables that exist.
    """
    import raster as R

    S.principal(application_id)  # a UUID, or nothing is run
    # a function that reads a raster through gbx_rst_fromfile may not be there, or may not run on this warehouse: say so, and grant the rest
    skipped = fromfile_skipped(sql, S, c, gbx_schema)
    for f in skipped:
        log(R.fromfile_skip_line(f"{S.schema_fq(c)}.{f}"))
    needs = S.securables(c, gbx_schema, skip=skipped)
    present = {}
    missing = []
    for kind, names in needs.items():
        for name in names:
            cat, sch, obj = name.split(".")
            if (kind, cat, sch) not in present:
                view, col, scol = ("tables", "table_name", "table_schema") if kind == "table" else ("routines", "routine_name", "routine_schema")
                rows, _ = sql.run(f"SELECT {col} AS n FROM {cat}.information_schema.{view} WHERE {scol} = '{sch}'")
                present[(kind, cat, sch)] = {r["n"] for r in rows}
            if obj not in present[(kind, cat, sch)]:
                missing.append(f"{kind} {name}")
    if missing:
        raise RuntimeError(f"not granted, these do not exist yet: {missing}. Fix: run the pipeline, the telemetry pipeline and the serving task, then this step again.")
    if lb is not None:
        # the Postgres role and tables are checked before any Unity Catalog grant, so a missing role leaves nothing half granted
        lb.verify_grant_targets(S, application_id)
    extra = volume_grants(S, application_id, gbx_wheel) + scale_table_grants(sql, S, c, application_id, log)
    for what, statement in S.grant_statements(c, application_id, gbx_schema, skip=skipped) + extra:
        try:
            sql.run(statement)
        except RuntimeError as exc:
            if what.startswith(("catalog ", "schema ")):
                log(f"skipped (the deployer cannot grant it; an owner of the catalog or schema must): {what}: {str(exc)[:160]}")
                continue
            raise
    # check what was granted, from the catalog's own view of the principal
    p = S.principal(application_id)
    absent = []
    for what, statement in S.grant_statements(c, application_id, gbx_schema, skip=skipped):
        kind, name = what.split(" ", 1)
        if kind in ("catalog", "schema"):
            continue  # the USE grants are best effort
        want = "SELECT" if kind == "table" else "EXECUTE"
        securable = "SCHEMA" if kind == "schema-execute" else kind.upper()
        rows, _ = sql.run(f"SHOW GRANTS {p} ON {securable} {name}")
        if not ({want, "ALL PRIVILEGES"} & privileges_of(rows)):
            absent.append(what)
    want_of = {"volume": "READ VOLUME", "table": "SELECT", "function": "EXECUTE"}
    for what, statement in extra:
        kind, name = what.split(" ", 1)
        if kind in want_of:
            rows, _ = sql.run(f"SHOW GRANTS {p} ON {kind.upper()} {name}")
            if not ({want_of[kind], "ALL PRIVILEGES"} & privileges_of(rows)):
                absent.append(what)
    if absent:
        raise RuntimeError(f"the grants ran but the principal does not hold them on: {absent}")
    log(f"GRANTS for {application_id}: {len(S.grant_statements(c, application_id, gbx_schema, skip=skipped)) + len(extra)} statements, checked")
    if lb is not None:
        lb.grant(S, application_id)


# --- main ---------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    _add_bundle_dirs()
    import _config

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs {', '.join(DEFAULT_STEPS)}")
    ap.add_argument("--warehouse-id", default="")
    ap.add_argument("--rt-warehouse-id", default="")
    ap.add_argument("--gbx-wheel", default="")
    ap.add_argument("--gbx-uc-deps", default="shared", choices=["shared", "volume"], help="how the GeoBrix UC functions get their packages: from PyPI (shared) or from the wheel folder (volume)")
    ap.add_argument("--gbx-uc-schema", default="", help="catalog.schema that already holds the GeoBrix functions; empty means <schema>_gbx")
    ap.add_argument("--lakebase-project", default="strata")
    ap.add_argument("--lakebase-branch", default="")
    ap.add_argument("--lakebase-database", default="")
    ap.add_argument("--lakebase-catalog", default="")
    ap.add_argument("--lakebase-max-cu", type=float, default=2.0, help="the compute autoscales up to this many capacity units (raised when lower, never lowered): the synced tile tables are 3 GB or more")
    ap.add_argument("--lakebase-schema", default="", help="a schema of the standard catalog lakebase_catalog for the synced tables; empty uses a Lakebase catalog and public")
    ap.add_argument("--grant-app", default="")
    ap.add_argument("--grant-to", default="")
    ap.add_argument("--grant-space-users", default="", help="comma list of users or groups that ask the Genie space: they get USE SCHEMA and EXECUTE on the GeoBrix schema's functions")
    ap.add_argument("--runs", type=int, default=5)
    return ap.parse_args(argv)


def main(argv=None):
    ns = parse_args(argv)
    import _config
    import _gold as G
    import _serving as S
    from databricks.sdk import WorkspaceClient

    c = _config.cfg_from_args(ns)
    steps = [x.strip() for x in ns.steps.split(",") if x.strip()] or list(DEFAULT_STEPS)
    bad = [x for x in steps if x not in STEPS]
    if bad:
        raise SystemExit(f"unknown steps {bad}. Fix: use {', '.join(STEPS)}.")
    w = WorkspaceClient()
    if not ns.warehouse_id:
        raise SystemExit("the serving task needs --warehouse-id. Fix: pass the SQL warehouse of the bundle (variable warehouse_id).")
    sql = Engine(w, ns.warehouse_id)
    rt = Engine(w, ns.rt_warehouse_id, realtime=True) if ns.rt_warehouse_id else None
    gbx_schema = ns.gbx_uc_schema or f"{c['catalog']}.{c['schema']}_gbx"
    lb = None
    t0 = time.time()
    if "gold" in steps:
        gold(sql, S, c)
    if "wells_slope" in steps:
        from pyspark.sql import SparkSession

        wells_slope(sql, SparkSession.builder.getOrCreate(), S, c)
    if "gauge_stats" in steps:
        from pyspark.sql import SparkSession

        gauge_ground_stats(sql, SparkSession.builder.getOrCreate(), S, c)
    if "functions" in steps:
        functions(sql, G, S, c, gbx_schema, ns.gbx_wheel, ns.gbx_uc_deps, _app_principal(ns))
    if "comments" in steps:
        comments(sql, S, c)
    if "rt" in steps:
        if rt:
            rt_check(rt, S, c, HERO, skip=fromfile_skipped(sql, S, c, gbx_schema))
        else:
            say("RT: skipped, no --rt-warehouse-id (the lookup functions run on a SQL warehouse as well)")
    if {"lakebase", "check", "measure", "grants"} & set(steps):
        lb = lakebase(w, ns, S, c) if "lakebase" in steps else _attach(w, ns, S, c)
    if "check" in steps:
        check(sql, rt, lb, S, c, gbx_schema)
    if "measure" in steps:
        rows = measure(sql, rt, lb, S, c, ns.runs)
        save_measurements(sql, S, c, rows)
    if "grants" in steps:
        target = ns.grant_to
        if not target and ns.grant_app:
            from ingest.raw_table import app_application_id

            target = app_application_id(ns.grant_app)
        if not target:
            raise SystemExit("the grants step needs --grant-app <app name> or --grant-to <application id>.")
        grants(sql, lb, S, c, target, gbx_schema, gbx_wheel=ns.gbx_wheel)
        users = [u.strip() for u in ns.grant_space_users.split(",") if u.strip()]
        off = fromfile_skipped(sql, S, c, gbx_schema) if users else []
        for what, statement in S.space_user_statements(gbx_schema, users, skip=off):
            sql.run(statement)
        if users:
            say(f"GRANTS for the Genie space users {users}: EXECUTE on {', '.join(S.gbx_names(S.GENIE_GBX_FUNCTIONS, off))} and the helpers of {gbx_schema}")
    say(f"serving task done in {time.time() - t0:.0f}s: {', '.join(steps)}")


def _app_principal(ns):
    """The application id of the app's service principal (`--grant-to`, or the app named by `--grant-app`), or None when there is none or
    the app is not there yet (the grant job grants it once the app exists)."""
    if ns.grant_to:
        return ns.grant_to
    if not ns.grant_app:
        return None
    from ingest.raw_table import app_application_id

    try:
        return app_application_id(ns.grant_app)
    except Exception as exc:  # noqa: BLE001 - an app that is not deployed yet is not an error of the functions step
        say(f"GRANTS: the app {ns.grant_app!r} has no service principal yet ({type(exc).__name__}): the grant job grants it")
        return None


def _attach(w, ns, S, c):
    """A Lakebase handle for the steps that only read (check, measure, grants). The project must already be there: a name that does not
    exist (a typo in `lakebase_project`) is an error with a Fix, and nothing is made."""
    lb = Lakebase(w, ns.lakebase_project, ns.lakebase_branch, ns.lakebase_database, S.lakebase_catalog_name(c, ns.lakebase_catalog), schema=getattr(ns, "lakebase_schema", ""))
    lb.require_project()
    lb.resolve()
    return lb


if __name__ == "__main__":
    main()
