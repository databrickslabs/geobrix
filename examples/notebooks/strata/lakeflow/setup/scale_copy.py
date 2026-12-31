"""Copy the scale tier's finished tables from the workspace that built them to a workspace that did not: run from the presenter's machine.

The scale tier (`strata_lf_scale`, `scale: core`) takes hours and a few hundred dollars, so a second workspace does not build it. The
app's steps that read it (the basin screening, the change over Loving and Ward, the AOI-S outline) need only six small tables and one
function. This script copies them, with the PMTiles archives (`gbx:data:stage-sample`, `databricks fs cp`) as the other half of the
tier. The source is only read.

    python setup/scale_copy.py --from-profile <p> --from-schema <catalog.schema> --from-warehouse <id> \\
        --to-profile <p> --to-schema <catalog.schema> --to-warehouse <id> --to-volume <catalog.schema.volume>

Steps (`--steps`, default `export,load,function,check`; `sync` is for a workspace that serves Lakebase):

1. `export`   each table is read with one SELECT on the source warehouse, a geometry column as WKB (`st_asbinary`), and written as
              Parquet to a temporary folder here, then uploaded to `<volume>/scale_copy/<table>.parquet` on the target.
2. `load`     `CREATE OR REPLACE TABLE <to>.<table> AS SELECT ... FROM read_files(<parquet>)` on the target warehouse, a geometry column
              made again by `st_geomfromwkb(col, <srid>)`, with the source's table and column comments. A table of that name that this
              script did not make (no `strata.scale_copy_from` property) is never replaced: the step stops, naming it.
3. `function` `scale_screened(aoi, n)`, from the screening task's own text (`serving/scale_screening.py::function_sql`), so the copy
              and a tier run give one function.
4. `sync`     the screening tables to Lakebase, through the screening task's `lakebase_sync` (the target's project, branch, database and
              Lakebase schema: the bundle's variables).
5. `view`     the view `tiles` rebuilt over every tile table the target has (the app's own builder), when tile tables were copied.
6. `archives` (not a default step) the PMTiles archives of the scale tier's tilesets (every tileset of the app's `tile_catalog.json` whose
              tile table is a `scale_tiles_*` one) from `<from-volume>/tiles/` to `<to-volume>/tiles/`, each with its size and sha256
              checked on the source and on the target; `--archive-names a,b` limits it to some. A time-keyed tileset is a tile series: the
              folder `tiles/<series>/` with its steps and then its `series.json` root (the steps the source root names), copied as one unit;
              name the series or any of its flights.
7. `check`    the same row count and checksum on both sides of every table, and the top rows of `scale_screened('aoi_s', 5)`.
              A difference fails the run and names the table.
"""

import argparse
import os
import shutil
import sys
import tempfile
import time

# the tables the app's steps read, in load order: the screening, the change, the counties
TABLES = (
    "scale_aoi",
    "scale_change_summary",
    "scale_change_polygons",
    "scale_screening",
    "scale_screening_aoi",
    "scale_screening_run",
)
# the figures of the scale tier (Data in play): copied only when asked for (`--tables stats` or `all`), and they replace the target's own
# scale_stats task's tables only by name (`--replace`)
STATS_TABLES = ("scale_stats", "scale_summary", "bigger_runs", "scale_cost")
# the scale tier's tile tables (one row for each tile): copied so the SQL warehouse, Lakehouse//RT and Lakebase serve the scale tilesets too
TILE_TABLES = ("scale_tiles_naip", "scale_tiles_mvt", "scale_tiles_png", "scale_tiles_terrain", "scale_tiles_timelapse")
GROUPS = {"functional": TABLES, "stats": STATS_TABLES, "tiles": TILE_TABLES, "all": TABLES + STATS_TABLES + TILE_TABLES}
KEEP_PROPERTIES = ("delta.enableChangeDataFeed",)  # besides every `gbx.tiles.` one: what a tile table is, per tileset
FUNCTION = "scale_screened"
TILE_CATALOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "..", "apps", "strata", "config", "tile_catalog.json")
MARK = "strata.scale_copy_from"  # the table property that says this script made the table, and from where (the scale_stats task reads it too)
FOLDER = "scale_copy"  # <volume>/scale_copy/<table>.parquet on the target
STEPS = ("export", "load", "function", "view", "sync", "check", "archives")
DEFAULT_STEPS = ("export", "load", "function", "check")
GEOMETRY = "geometry"


def tables_for(spec):
    """A group (`functional`, `stats`, `tiles`, `all`) or a comma list of table names of the groups."""
    if spec in GROUPS:
        return GROUPS[spec]
    names = tuple(t for t in spec.split(",") if t)
    bad = [t for t in names if t not in GROUPS["all"]]
    if not names or bad:
        raise SystemExit(f"--tables is {', '.join(GROUPS)} or a comma list of their tables, not {spec!r}. Fix: use one of them.")
    return names


def say(msg):
    print(msg, flush=True)


def q(text):
    """A SQL string literal."""
    return "'" + str(text).replace("\\", "\\\\").replace("'", "''") + "'"


def is_geometry(data_type):
    return str(data_type).lower().startswith(GEOMETRY)


def srid_of(data_type):
    """The SRID of a `geometry(4326)` column type; 4326 when the type names none (`geometry(any)`)."""
    t = str(data_type).lower()
    inner = t[t.find("(") + 1 : t.rfind(")")] if "(" in t else ""
    return int(inner) if inner.isdigit() else 4326


def export_select(fq, table, columns):
    """The read of the source: every column in order, a geometry as WKB (`columns` is `[(name, data_type)]`)."""
    cols = ", ".join(f"st_asbinary(`{n}`) AS `{n}`" if is_geometry(t) else f"`{n}`" for n, t in columns)
    return f"SELECT {cols} FROM {fq}.{table}"


def scale_archives(catalog):
    """The tilesets of the app's tile catalog that the scale tier makes: those whose tile table is a `scale_tiles_*` table."""
    return sorted(n for n, t in catalog["tilesets"].items() if str(t.get("table", "")).startswith("scale_tiles_"))


def tile_file(volume, rel):
    """`/Volumes/...` path of a file below `<volume>/tiles/`; `volume` is `catalog.schema.volume`."""
    cat, sch, vol = volume.split(".")
    return f"/Volumes/{cat}/{sch}/{vol}/tiles/{rel}"


def volume_file(volume, name):
    """`/Volumes/...` path of an archive in `<volume>/tiles/`; `volume` is `catalog.schema.volume`."""
    return tile_file(volume, f"{name}.pmtiles")


def archive_units(catalog, wanted=()):
    """`(flat tilesets, series)` the archives step copies. A tileset with a time column is a step of a tile series (`<tileset>/<token>.pmtiles`), so the series
    is the unit, not each flight; the others are one archive each. `wanted` (names of either kind, a flight naming its series) limits it; a name that is neither
    fails with a Fix."""
    names = scale_archives(catalog)
    sets = catalog["tilesets"]
    series_of = {n: sets[n]["tileset"] for n in names if "time_col" in sets[n]}
    flat = [n for n in names if n not in series_of]
    series = sorted(set(series_of.values()))
    if not wanted:
        return flat, series
    unknown = sorted(n for n in wanted if n not in flat and n not in series_of and n not in series)
    if unknown:
        raise SystemExit(f"{unknown} are not scale tilesets of the tile catalog ({', '.join(flat + series)}). Fix: name some of those.")
    chosen = {series_of.get(n, n) for n in wanted if n in series_of or n in series}
    return [n for n in flat if n in wanted], sorted(chosen)


def series_files(root_text):
    """The files of a tile series in the order to copy them: the steps its root names, then `series.json` (a root is never there before its steps). A root that is
    not JSON, names no step, or names a token that is no token fails with a Fix."""
    import json
    import re

    try:
        tokens = json.loads(root_text)["time"]["tokens"]
    except (ValueError, KeyError, TypeError) as exc:
        raise SystemExit(f"series.json is not a tile series root ({type(exc).__name__}). Fix: run the scale_timelapse_tiles task on the source.") from exc
    if not tokens or not all(isinstance(t, str) and re.fullmatch(r"[0-9]+(?:T[0-9.]+Z?)?", t) for t in tokens):
        raise SystemExit(f"series.json names no usable step ({tokens!r}). Fix: run the scale_timelapse_tiles task on the source.")
    return [f"{t}.pmtiles" for t in tokens] + ["series.json"]


def parquet_path(volume, table):
    """`/Volumes/...` path of a table's Parquet file on the target; `volume` is `catalog.schema.volume`."""
    cat, sch, vol = volume.split(".")
    return f"/Volumes/{cat}/{sch}/{vol}/{FOLDER}/{table}.parquet"


def load_sql(fq, table, columns, path, source, comment=None, cluster_by=(), properties=None):
    """The `CREATE OR REPLACE TABLE` that makes the copy from its Parquet file; `fq` is the target `catalog.schema`.

    A tile table keeps its clustering columns and its `gbx.tiles.` properties (`tile_properties`): they say what the table is."""
    cols = ", ".join(f"st_geomfromwkb(`{n}`, {srid_of(t)}) AS `{n}`" if is_geometry(t) else f"`{n}`" for n, t in columns)
    note = f" COMMENT {q(comment)}" if comment else ""
    cluster = f" CLUSTER BY ({', '.join(f'`{c}`' for c in cluster_by)})" if cluster_by else ""
    props = {**(properties or {}), MARK: source}
    plist = ", ".join(f"{q(k)} = {q(v)}" for k, v in sorted(props.items(), key=lambda kv: (kv[0] != MARK, kv[0])))
    return (
        f"CREATE OR REPLACE TABLE {fq}.{table}{cluster}{note} TBLPROPERTIES ({plist}) AS\n"
        f"SELECT {cols} FROM read_files({q(path)}, format => 'parquet')"
    )


def tile_properties(rows):
    """`(properties to keep, clustering columns)` from the `[key, value]` rows of `SHOW TBLPROPERTIES` of a table on the source."""
    import json

    props = {r[0]: r[1] for r in rows}
    keep = {k: v for k, v in props.items() if k.startswith("gbx.tiles.") or k in KEEP_PROPERTIES}
    cluster = [c[0] for c in json.loads(props["clusteringColumns"])] if props.get("clusteringColumns") else []
    return keep, cluster


def column_comment_sql(fq, table, comments):
    return [f"ALTER TABLE {fq}.{table} ALTER COLUMN `{c}` COMMENT {q(t)}" for c, t in comments.items() if t]


def checksum_select(fq, table, columns):
    """One row, `n` and `h`: the row count and the sum of a 64-bit hash of every row (a geometry as WKB), the same text on both sides."""
    cols = ", ".join(f"st_asbinary(`{n}`)" if is_geometry(t) else f"`{n}`" for n, t in columns)
    return f"SELECT count(*) AS n, CAST(sum(CAST(xxhash64({cols}) AS DECIMAL(38, 0))) AS STRING) AS h FROM {fq}.{table}"


def exists_select(fq, table):
    """One row when the target table is there."""
    cat, sch = fq.split(".")
    return f"SELECT table_name FROM {cat}.information_schema.tables WHERE table_schema = {q(sch)} AND table_name = {q(table)}"


def mark_show(fq, table):
    """The copy mark of a target table: `SHOW TBLPROPERTIES` answers one row, `[key, value]`, or a sentence when the table has no such property."""
    return f"SHOW TBLPROPERTIES {fq}.{table} ({q(MARK)})"


def has_mark(rows):
    """True when the `mark_show` rows name the property (its value is the source it was copied from)."""
    return bool(rows) and len(rows[0]) > 1 and rows[0][0] == MARK


def columns_select(fq, table):
    cat, sch = fq.split(".")
    return (
        f"SELECT column_name, full_data_type, comment FROM {cat}.information_schema.columns "
        f"WHERE table_schema = {q(sch)} AND table_name = {q(table)} ORDER BY ordinal_position"
    )


def table_comment_select(fq, table):
    cat, sch = fq.split(".")
    return f"SELECT comment FROM {cat}.information_schema.tables WHERE table_schema = {q(sch)} AND table_name = {q(table)}"


# --- the two workspaces ------------------------------------------------------------------------------------------------------


class Side:
    """One workspace: its client and the SQL warehouse its statements run on."""

    def __init__(self, profile, warehouse_id):
        from databricks.sdk import WorkspaceClient

        self.w = WorkspaceClient(profile=profile)
        self.warehouse_id = warehouse_id

    def run(self, statement):
        """Rows as lists of text (NULL as None); a statement that does not finish ok raises with the warehouse's message."""
        from databricks.sdk.service.sql import Disposition, ExecuteStatementRequestOnWaitTimeout, Format, StatementState

        r = self.w.statement_execution.execute_statement(
            statement=statement,
            warehouse_id=self.warehouse_id,
            wait_timeout="50s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
        )
        while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
            time.sleep(3)
            r = self.w.statement_execution.get_statement(r.statement_id)
        if r.status.state != StatementState.SUCCEEDED:
            err = r.status.error
            raise RuntimeError(f"statement failed ({r.status.state}): {err.message if err else ''}. Statement: {statement[:300]}")
        return (r.result.data_array if r.result and r.result.data_array else [])

    def table_to_parquet(self, statement, path):
        """Run `statement` and write its result to the Parquet file `path`, from the Arrow chunks the warehouse serves."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        import requests
        from databricks.sdk.service.sql import Disposition, ExecuteStatementRequestOnWaitTimeout, Format, StatementState

        r = self.w.statement_execution.execute_statement(
            statement=statement,
            warehouse_id=self.warehouse_id,
            wait_timeout="50s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
            disposition=Disposition.EXTERNAL_LINKS,
            format=Format.ARROW_STREAM,
        )
        while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
            time.sleep(3)
            r = self.w.statement_execution.get_statement(r.statement_id)
        if r.status.state != StatementState.SUCCEEDED:
            raise RuntimeError(f"export failed ({r.status.state}): {r.status.error.message if r.status.error else ''}")
        n_chunks = (r.manifest.total_chunk_count if r.manifest and r.manifest.total_chunk_count else 1)
        writer = None
        try:
            for i in range(n_chunks):
                chunk = r.result if i == 0 else self.w.statement_execution.get_statement_result_chunk_n(r.statement_id, i)
                for link in chunk.external_links or []:
                    body = requests.get(link.external_link, timeout=600)
                    body.raise_for_status()
                    table = pa.ipc.open_stream(body.content).read_all()
                    writer = writer or pq.ParquetWriter(path, table.schema)  # one chunk in memory at a time: a tile table is GBs
                    writer.write_table(table)
        finally:
            if writer is not None:
                writer.close()
        if writer is None:
            raise RuntimeError("the export returned no Arrow chunk")


# --- the steps -----------------------------------------------------------------------------------------------------------------


def describe(side, fq, table):
    """`([(name, data_type)], {name: comment}, table comment)` of a table on `side`."""
    rows = side.run(columns_select(fq, table))
    if not rows:
        raise SystemExit(f"{fq}.{table} is not on the source. Fix: build the scale tier there first (strata_lf_scale), or name the right --from-schema.")
    cols = [(r[0], r[1]) for r in rows]
    comments = {r[0]: r[2] for r in rows}
    tc = side.run(table_comment_select(fq, table))
    return cols, comments, (tc[0][0] if tc else None)


def export(src, dst, ns, tmp):
    for table in ns.tables:
        t0 = time.time()
        cols, _, _ = describe(src, ns.from_schema, table)
        local = os.path.join(tmp, f"{table}.parquet")
        src.table_to_parquet(export_select(ns.from_schema, table, cols), local)
        target = parquet_path(ns.to_volume, table)
        with open(local, "rb") as fh:
            dst.w.files.upload(target, fh, overwrite=True)
        say(f"EXPORT {table}: {os.path.getsize(local)} bytes -> {target} ({time.time() - t0:.0f}s)")


def load(src, dst, ns):
    for table in ns.tables:
        if table not in ns.replace and dst.run(exists_select(ns.to_schema, table)) and not has_mark(dst.run(mark_show(ns.to_schema, table))):
            raise SystemExit(
                f"{ns.to_schema}.{table} exists and this script did not make it (no {MARK} property). "
                "Fix: a tier run made it; leave it, or name it in --replace if the copy should take its place."
            )
        cols, comments, tc = describe(src, ns.from_schema, table)
        keep, cluster = tile_properties(src.run(f"SHOW TBLPROPERTIES {ns.from_schema}.{table}")) if table in TILE_TABLES else ({}, [])
        dst.run(load_sql(ns.to_schema, table, cols, parquet_path(ns.to_volume, table), ns.from_schema, tc, cluster, keep))
        for st in column_comment_sql(ns.to_schema, table, comments):
            dst.run(st)
        say(f"LOAD {ns.to_schema}.{table}: {len(cols)} columns")


def function(dst, ns):
    if "scale_screening" not in ns.tables:
        return
    sys.path[:0] = [p for p in (os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."), os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "serving")) if p not in sys.path]
    import scale_screening

    dst.run(scale_screening.function_sql(ns.to_schema))
    say(f"FUNCTION {ns.to_schema}.{FUNCTION}")


def view(dst, ns):
    """Rebuild the view `tiles` over every tile table the target has now, with the app's own builder (`tiles/_raster.py::tiles_view_sql`)."""
    if not set(ns.tables) & set(TILE_TABLES):
        return
    here = os.path.dirname(os.path.abspath(__file__))
    sys.path[:0] = [p for p in (os.path.join(here, ".."), os.path.join(here, "..", "transformations")) if p not in sys.path]
    from tiles import _raster as T

    cat, sch = ns.to_schema.split(".")
    have = {r[0] for r in dst.run(f"SELECT table_name FROM {cat}.information_schema.tables WHERE table_schema = {q(sch)}")}
    tables = [t for t in T.VIEW_TABLES if t in have]
    dst.run(T.tiles_view_sql(cat, sch, tables))
    say(f"VIEW {ns.to_schema}.tiles over {', '.join(tables)}")


def sync(dst, ns):
    if "scale_screening" not in ns.tables:
        return
    sys.path[:0] = [p for p in (os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."), os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "serving"), os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "transformations")) if p not in sys.path]
    import scale_screening

    cat, sch = ns.to_schema.split(".")
    c = {"catalog": cat, "schema": sch}
    scale_screening.lakebase_sync(dst.w, ns, c, log=say)
    say("SYNC scale_screening_sync and scale_screening_aoi_sync online")


def _sha_of_download(side, path, local):
    """Download a Volume file to `local` and return `(size, sha256)`."""
    import hashlib

    h, size = hashlib.sha256(), 0
    resp = side.w.files.download(path)
    with open(local, "wb") as out:
        while True:
            block = resp.contents.read(8 << 20)
            if not block:
                break
            out.write(block)
            h.update(block)
            size += len(block)
    return size, h.hexdigest()


def _copy_file(src, dst, from_path, to_path, local):
    """Copy one Volume file and return `(ok, size, size on the target, sha prefix on the source, sha prefix on the target)`, checked by size and sha256."""
    size, sha = _sha_of_download(src, from_path, local)
    with open(local, "rb") as fh:
        dst.w.files.upload(to_path, fh, overwrite=True)
    size2, sha2 = _sha_of_download(dst, to_path, local)
    os.remove(local)
    return (size, sha) == (size2, sha2), size, size2, sha[:16], sha2[:16]


def copy_series(src, dst, from_volume, to_volume, series, tmp):
    """Copy the tile series folder `tiles/<series>/` from one Volume to another: the steps the source root names, each checked, then the root. A step the source lacks
    fails before anything is written. The first file that differs after its copy stops the run with a Fix, so the root is never copied over a bad step. Returns `[]`."""
    t0 = time.time()
    root_local = os.path.join(tmp, f"{series}.series.json")
    _sha_of_download(src, tile_file(from_volume, f"{series}/series.json"), root_local)
    with open(root_local) as fh:
        files = series_files(fh.read())
    os.remove(root_local)
    for f in files[:-1]:  # the source has every step before the target gets any
        try:
            src.w.files.download(tile_file(from_volume, f"{series}/{f}")).contents.close()
        except Exception as exc:  # noqa: BLE001 - the SDK's NotFound, or a missing file of a fake
            raise SystemExit(f"{series}/{f}: the source root names it and the source Volume lacks it. Fix: run the scale_timelapse_tiles task on the source.") from exc
    dst.w.files.create_directory(tile_file(to_volume, series))
    for f in files:
        ok, size, size2, a, b = _copy_file(src, dst, tile_file(from_volume, f"{series}/{f}"), tile_file(to_volume, f"{series}/{f}"), os.path.join(tmp, f"{series}.{f}"))
        say(f"ARCHIVE {series}/{f}: {size} bytes sha256 {a} on the source, {size2} / {b} on the target {'ok' if ok else 'DIFFERS'}")
        if not ok:
            raise SystemExit(f"{series}/{f} differs after the copy; the series root was not copied. Fix: run the archives step again for {series} (--archive-names {series}).")
    say(f"SERIES {series}: {len(files) - 1} steps and the root copied ({time.time() - t0:.0f}s)")
    return []


def archives(src, dst, ns, tmp):
    import json

    with open(TILE_CATALOG) as fh:
        flat, series = archive_units(json.load(fh), ns.archive_names)
    bad = []
    for name in flat:
        t0 = time.time()
        ok, size, size2, a, b = _copy_file(src, dst, volume_file(ns.from_volume, name), volume_file(ns.to_volume, name), os.path.join(tmp, f"{name}.pmtiles"))
        say(f"ARCHIVE {name}: {size} bytes sha256 {a} on the source, {size2} / {b} on the target {'ok' if ok else 'DIFFERS'} ({time.time() - t0:.0f}s)")
        if not ok:
            bad.append(name)
    for name in series:
        bad += copy_series(src, dst, ns.from_volume, ns.to_volume, name, tmp)
    if bad:
        raise SystemExit(f"the archives {bad} differ after the copy. Fix: run the step again for those (--archive-names).")


def check(src, dst, ns):
    bad = []
    for table in ns.tables:
        cols, _, _ = describe(src, ns.from_schema, table)
        a = src.run(checksum_select(ns.from_schema, table, cols))[0]
        b = dst.run(checksum_select(ns.to_schema, table, cols))[0]
        ok = a == b
        say(f"CHECK {table}: source n={a[0]} h={a[1]}; target n={b[0]} h={b[1]} {'ok' if ok else 'DIFFERS'}")
        if not ok:
            bad.append(table)
    if "scale_screening" in ns.tables:
        top = f"SELECT cell_id, rank FROM {{}}.{FUNCTION}('aoi_s', 5) ORDER BY rank"
        a, b = src.run(top.format(ns.from_schema)), dst.run(top.format(ns.to_schema))
        say(f"CHECK {FUNCTION}('aoi_s', 5): {'same rows' if a == b else 'DIFFERENT rows'} ({len(b)} on the target)")
        if a != b:
            bad.append(FUNCTION)
    if bad:
        raise SystemExit(f"the copy differs from the source in {bad}. Fix: run the step `load` again after `export`.")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--from-profile", required=True)
    ap.add_argument("--from-schema", required=True, help="catalog.schema on the source workspace")
    ap.add_argument("--from-warehouse", required=True)
    ap.add_argument("--to-profile", required=True)
    ap.add_argument("--to-schema", required=True, help="catalog.schema on the target workspace")
    ap.add_argument("--to-warehouse", required=True)
    ap.add_argument("--to-volume", required=True, help="catalog.schema.volume on the target that holds the Parquet files")
    ap.add_argument("--steps", default=",".join(DEFAULT_STEPS), help=f"of {', '.join(STEPS)}")
    ap.add_argument("--from-volume", default="", help="catalog.schema.volume on the source that holds tiles/ (the archives step)")
    ap.add_argument("--archive-names", default="", help="comma list of scale tilesets (or a tile series) for the archives step; empty is all of them")
    ap.add_argument("--tables", default="functional", help=f"of {', '.join(GROUPS)}: the six tables the app's scale steps read, the four of Data in play, or both")
    ap.add_argument("--replace", default="", help="comma list of target tables that exist and were not made by this script, which the copy may replace")
    for name in ("lakebase-project", "lakebase-branch", "lakebase-database", "lakebase-catalog", "lakebase-schema"):
        ap.add_argument(f"--{name}", default="")
    ns = ap.parse_args(argv)
    ns.steps = [s for s in ns.steps.split(",") if s]
    ns.tables = tables_for(ns.tables)
    ns.archive_names = [t for t in ns.archive_names.split(",") if t]
    if "archives" in ns.steps and len(ns.from_volume.split(".")) != 3:
        raise SystemExit("the archives step needs --from-volume catalog.schema.volume. Fix: name the source's Volume.")
    ns.replace = {t for t in ns.replace.split(",") if t}
    if ns.replace - set(ns.tables):
        raise SystemExit(f"--replace names {sorted(ns.replace - set(ns.tables))}, which --tables does not copy. Fix: name only copied tables.")
    bad = [s for s in ns.steps if s not in STEPS]
    if bad:
        raise SystemExit(f"unknown step {bad}. Fix: use {', '.join(STEPS)}.")
    for flag in ("from_schema", "to_schema"):
        if len(getattr(ns, flag).split(".")) != 2:
            raise SystemExit(f"--{flag.replace('_', '-')} is catalog.schema. Fix: name both parts.")
    if len(ns.to_volume.split(".")) != 3:
        raise SystemExit("--to-volume is catalog.schema.volume. Fix: name all three parts.")
    return ns


def main(argv=None):
    ns = parse_args(argv)
    src, dst = Side(ns.from_profile, ns.from_warehouse), Side(ns.to_profile, ns.to_warehouse)
    tmp = tempfile.mkdtemp(prefix="strata-scale-copy-")
    try:
        if "export" in ns.steps:
            export(src, dst, ns, tmp)
        if "load" in ns.steps:
            load(src, dst, ns)
        if "function" in ns.steps:
            function(dst, ns)
        if "view" in ns.steps:
            view(dst, ns)
        if "sync" in ns.steps:
            sync(dst, ns)
        if "archives" in ns.steps:
            archives(src, dst, ns, tmp)
        if "check" in ns.steps:
            check(src, dst, ns)
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
