"""The raster tilesets of the basin: NAIP imagery, the hillshade and the slope overlay as web tiles.

Pure frame builders over the GeoBrix pyramid function, so a host test runs them; `raster_task.py` runs them on Databricks.

| tileset | source | zooms | tiles | table |
|---|---|---|---|---|
| `naip` | the latest vintage of NAIP, RGB, over the pad-scale window and over the escarpment lease | 12-17 | lossy WebP | `tiles_webp` |
| `hillshade` | the hillshade of the 10 m DEM | 8-14 | lossy WebP (grey) | `tiles_webp` |
| `slope` | the slope overlay: coral from a 10% grade, clear below | 8-14 | RGBA PNG | `tiles_png` |

A GeoBrix tile table holds one tile type, so each type has its own table (`tiles_mvt` is the vector tiles' one, written by
`tiles_task.py`), and the view `tiles` joins them for a reader that asks by tileset. A pyramid renders a tile through
rio-tiler. A Serverless task decodes at most 64 MiB of a virtual tile, and the renderer refuses a larger one with a Fix (it
used to give no rows). A source of the basin's size is far over it, so it is rendered from windows, split by tile: one job for each tile of a parent zoom reads its window and renders the zooms from the parent up,
and one job reads the whole raster from an overview and renders the zooms above the parent.
"""

from collections import namedtuple

from pyspark.sql import functions as F

Tileset = namedtuple("Tileset", "name fmt table zmin zmax description parent low_res")

# parent: the zoom whose tiles each get a job (the window of a job must stay under the 64 MiB a Serverless task decodes);
# low_res: the pixel size in metres the zooms above the parent are read at (one job reads the whole raster, from an overview)
TILESETS = (
    Tileset("naip", "WEBP", "tiles_webp", 12, 17, "NAIP aerial imagery, the latest flight, over the pad-scale window and the escarpment lease", 15, 8.0),
    Tileset("hillshade", "WEBP", "tiles_webp", 8, 14, "Hillshade of the 10 m elevation of the basin", 11, 100.0),
    Tileset("slope", "PNG", "tiles_png", 8, 14, "Slope of 10 percent or more, in coral, over the basin", 11, 100.0),
)
BY_NAME = {t.name: t for t in TILESETS}
TABLE_OF_TYPE = {"mvt": "tiles_mvt", "png": "tiles_png", "webp": "tiles_webp"}
# Terrain tilesets (PNG terrain-RGB, written by terrain_task.py) have a table of their own: a tile table holds imagery tiles or
# terrain tiles, not both. The view `tiles` lists it as a png table with its encoding.
TERRAIN_TABLE = "tiles_terrain"
TERRAIN_ENCODING = "terrain-rgb"

# A job: the raster file, the zooms to render, the polygon of the window (WKT, EPSG:4326; None reads the whole raster), the
# pixel size to read at (None reads the file's own), and the parent tile it owns (zoom, x, y; None owns every tile).
Job = namedtuple("Job", "path zmin zmax geom res owner", defaults=(None, None, None))


def expected_tiles(bounds_4326, z, footprint=None):
    """How many web tiles of zoom `z` meet `bounds_4326` (west, south, east, north): what a pyramid of the whole raster renders.

    With `footprint` (a shapely polygon in EPSG:4326, `raster_footprint`) it counts the tiles that meet the raster itself, not
    its box: a raster in a projected CRS is a slanted shape in lon/lat, and its box has corners with no data. A pyramid in
    shards renders no tile there, so it lies between the two counts.
    """
    import morecantile
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    tiles = tms.tiles(*bounds_4326, [int(z)])
    if footprint is None:
        return sum(1 for _ in tiles)
    return sum(1 for t in tiles if box(*tms.bounds(t)).intersects(footprint))


def expected_tile_set(bounds_4326, z, footprint):
    """The `(z, x, y)` of the zoom `z` tiles that meet the raster itself (its `footprint`), as a set."""
    import morecantile
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    return {(t.z, t.x, t.y) for t in tms.tiles(*bounds_4326, [int(z)]) if box(*tms.bounds(t)).intersects(footprint)}


def raster_footprint(path):
    """The outline of a raster file in EPSG:4326 (a shapely polygon, its edges followed in the file's own CRS)."""
    import rasterio
    from rasterio.warp import transform_geom
    from shapely.geometry import box, mapping, shape

    with rasterio.open(path) as d:
        outline = box(*d.bounds).segmentize(max(d.bounds.right - d.bounds.left, d.bounds.top - d.bounds.bottom) / 50)
        return shape(transform_geom(d.crs, "EPSG:4326", mapping(outline)))


def raster_bounds(path):
    """The extent of a raster file in EPSG:4326, as a pyramid sees it."""
    import rasterio
    from rasterio.warp import transform_bounds

    with rasterio.open(path) as d:
        return transform_bounds(d.crs, "EPSG:4326", *d.bounds)


def coverage(sources, z):
    """`(want, in_box)` at zoom `z` for the rasters of one tileset, `sources` being `(bounds_4326, footprint)` of each: the set of tiles
    that meet a raster's outline, and how many tiles meet a raster's box.

    A tileset may be drawn from several rasters (the NAIP of two windows). Their tiles must not meet: two rasters that render the
    same tile would give it twice, and a tile table holds a key once. Such a pair is refused, naming the shared tiles.
    """
    want, boxes = set(), set()
    for bounds, outline in sources:
        mine = expected_tile_set(bounds, z, outline)
        shared = want & mine
        if shared:
            raise ValueError(f"two rasters of the tileset render {len(shared)} of the same zoom {z} tiles ({sorted(shared)[:5]}). Fix: keep the windows of a tileset apart, or make them one raster.")
        want |= mine
        boxes |= expected_tile_set(bounds, z, box_of(bounds))
    return want, len(boxes)


def box_of(bounds_4326):
    from shapely.geometry import box

    return box(*bounds_4326)


# a low job decodes the raster at an overview no coarser than low_res, which can be twice as fine: a whole raster whose 4-band
# decode at low_res / 2 passes this is read in one window per tile of zmin instead (the read cap of a Serverless task is 64 MiB)
LOW_JOB_MAX_BYTES = 48 * 2**20


def low_bytes(bounds_4326, low_res, bands=4):
    """About the bytes a low job decodes for a raster of `bounds_4326`: 4 bands at half `low_res` (the overview it may get)."""
    import math

    w, s, e, n = bounds_4326
    lat = math.radians((s + n) / 2)
    px = (low_res / 2.0) or 1.0
    return int((e - w) * 111_320 * math.cos(lat) / px * (n - s) * 110_574 / px * bands)


def pixel_res(path, z, size=256):
    """The size of a pixel of a web tile of zoom `z` where the raster at `path` lies, in the units of its CRS.

    It is the ground width at the latitude of the raster's centre, so a window read at it takes the coarsest overview that is
    still at least as fine as the tile's own pixel (`gbx_rst_fromfile` `resolution`).
    """
    import math

    import rasterio

    west, south, east, north = raster_bounds(path)
    metres = 40075016.686 * math.cos(math.radians((south + north) / 2)) / (size * 2 ** int(z))
    with rasterio.open(path) as d:
        crs = d.crs
    if crs is not None and crs.is_projected:
        return metres / crs.linear_units_factor[1]
    return metres / 111319.49


def shard_jobs(path, bounds_4326, zmin, zmax, parent, low_res, buffer_zoom=None, read_zoom=None):
    """The jobs of a pyramid of a raster too big to decode whole: one per tile of zoom `parent`, and one for the zooms above.

    A parent job reads the window of its tile plus a margin of one tile of zoom `buffer_zoom` (default `zmax`) and renders
    the zooms `parent` to `zmax`; only the tiles inside its parent are rendered (`root`), so each tile is rendered once and has
    the pixels around it. The low job reads the whole raster at `low_res` metres (from an overview) and renders the zooms
    `zmin` to `parent - 1`; a raster too big for that (`low_bytes` over `LOW_JOB_MAX_BYTES`) gets one low job for each tile of
    zoom `zmin`, with the margin of one tile of zoom `parent - 1`.

    `read_zoom` reads each parent window at the pixel size of that zoom (`pixel_res`): a COG gives the coarsest overview that
    is still that fine, so a z16 tile reads 1.2 m pixels of a 0.6 m picture and not four times as many. None reads the
    file's own pixels. A margin of a tile of a zoom a few above `zmax` is plenty for the warp's kernel; the tiles of the
    margin are not rendered.
    """
    import morecantile
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    jobs = []
    if zmin < parent and low_bytes(bounds_4326, low_res) > LOW_JOB_MAX_BYTES:
        # the whole raster at low_res is over a task's read cap (a window of the escarpment's NAIP, 23 km at 4.8 m): one low job
        # for each tile of zoom zmin, which keeps only the tiles inside its own
        zl = min(parent - 1, zmax)
        t = tms.bounds(morecantile.Tile(0, 0, zl))
        margin = max(t.right - t.left, t.top - t.bottom)
        for tile in tms.tiles(*bounds_4326, [int(zmin)]):
            b = tms.bounds(tile)
            geom = box(b.left - margin, b.bottom - margin, b.right + margin, b.top + margin).wkt
            jobs.append(Job(path, zmin, zl, geom, float(low_res), (tile.z, tile.x, tile.y)))
    elif zmin < parent:
        jobs.append(Job(path, zmin, min(parent - 1, zmax), None, float(low_res), None))
    if zmax >= parent:
        zb = zmax if buffer_zoom is None else buffer_zoom
        t = tms.bounds(morecantile.Tile(0, 0, zb))
        margin = max(t.right - t.left, t.top - t.bottom)
        res = None if read_zoom is None else float(pixel_res(path, read_zoom))
        for tile in tms.tiles(*bounds_4326, [int(parent)]):
            b = tms.bounds(tile)
            geom = box(b.left - margin, b.bottom - margin, b.right + margin, b.top + margin).wkt
            jobs.append(Job(path, max(zmin, parent), zmax, geom, res, (tile.z, tile.x, tile.y)))
    return jobs


# the first bytes of each format: the renderer gives a transparent PNG for a tile outside the raster, whatever format was asked
_MAGIC_HEX = {"PNG": "89504E47", "WEBP": "52494646", "JPEG": "FFD8FF"}


def only_format(frame, fmt, col="bytes"):
    """`frame` without the rows whose payload is not `fmt`.

    A tile that lies outside the raster (the corner of a window's box, beside a slanted raster) is a transparent PNG
    whatever the format asked for, and a tile table holds one type. Such a tile is an empty tile, and a missing row means an
    empty tile, so it is left out. A tile that failed to render for another reason is not told from it here: the task's count
    of the tiles that meet the raster names any tile that is missing.
    """
    magic = _MAGIC_HEX[fmt.upper()]
    return frame.where(F.hex(F.substring(F.col(col), 1, len(magic) // 2)) == magic)


def pyramid_frame(spark, jobs, fmt="PNG", size=256, resampling="bilinear", rescale="auto"):
    """`(z, x, y, bytes)` for each job (`Job`, or a `(path, zmin, zmax)` tuple that reads the whole file).

    Each job is a row and the rows are spread by a column (the only way to get a task for each on Serverless). A window is
    read by `gbx_rst_fromfile` (the blocks of the window only, from the overview its `res` picks), and a job with an owner renders only
    the tiles under it. A whole raster over the read cap (64 MiB decoded on Serverless) is
    refused by the renderer with a Fix that names the windows: `shard_jobs` makes them, which is how a source the size of
    the basin is rendered.
    """
    from databricks.labs.gbx.rasterx import functions as rx

    jobs = [j if isinstance(j, Job) else Job(*j) for j in jobs]
    schema = "job string, path string, geom string, zmin int, zmax int, pz int, px int, py int"
    parts = []
    for res in sorted({j.res for j in jobs}, key=lambda r: (r is not None, r or 0.0)):
        rows = [
            (f"{i}", j.path, j.geom, int(j.zmin), int(j.zmax), *(j.owner if j.owner else (None, None, None)))
            for i, j in enumerate(jobs)
            if j.res == res
        ]
        # a NULL zoom in a tuple column would make the schema ambiguous: the schema is stated
        df = spark.createDataFrame(rows, schema).repartition(len(rows), "job")
        df = df.withColumn("tile", rx.rst_fromfile(F.col("path"), None, F.col("geom"), "EPSG:4326", res))
        # a window with an owner renders only the tiles under it (its margin's tiles are the neighbours' own); one with none, every tile
        out = rx.rst_xyzpyramid(df, "tile", "zmin", "zmax", fmt, size, resampling, rescale, "pz", "px", "py")
        parts.append(out.select("z", "x", "y", "bytes"))
    frame = parts[0]
    for p in parts[1:]:
        frame = frame.unionByName(p)
    return only_format(frame, fmt)


Rendered = namedtuple("Rendered", "out tiles render_s write_s render_s_per_tile")


def render_then_write(spark, frame, scratch_table, write):
    """Render the lazy tile `frame` into the plain Delta table `scratch_table`, then `write(df)` from that table: `Rendered`.

    A tile writer evaluates its source once, inside its own stage write, so a timer around it counts the render (the
    `gbx_rst_fromfile` reads and the pyramid) as writing. Here each has its own clock: `render_s` is the render, `write_s` the
    tile writer from rows already made. The scratch table is dropped after a write that succeeds and kept after one that
    fails, so the tiles can be looked at.
    """
    import time

    t0 = time.time()
    frame.write.mode("overwrite").saveAsTable(scratch_table)
    render_s = time.time() - t0
    tiles = spark.table(scratch_table).count()
    t1 = time.time()
    out = write(spark.table(scratch_table))
    write_s = time.time() - t1
    spark.sql(f"DROP TABLE IF EXISTS {scratch_table}")
    return Rendered(out, tiles, render_s, write_s, render_s / tiles if tiles else 0.0)


def run_within(fn, limit_s, what, say=print):
    """`fn()`, failed with a Fix when it runs past `limit_s` seconds (None: no limit), after the stack of the call it sits in.

    A Serverless task's log cannot be read while the task runs, so a stalled call is placed from inside: the call runs on a
    thread, and at the limit the thread's stack is printed and the task stops, instead of sitting silent to the job's timeout.
    """
    import sys
    import threading
    import traceback

    if limit_s is None:
        return fn()
    box = {}

    def go():
        try:
            box["out"] = fn()
        except BaseException as exc:  # noqa: BLE001 - raised again on the caller's thread
            box["exc"] = exc

    t = threading.Thread(target=go, name=f"gbx-phase {what}", daemon=True)
    t.start()
    t.join(limit_s)
    if t.is_alive():
        frame = sys._current_frames().get(t.ident)
        stack = "".join(traceback.format_stack(frame)) if frame is not None else "(no stack)"
        say(f"{what}: still running after {limit_s:.0f}s, in:\n{stack}")
        raise RuntimeError(f"{what} ran past its {limit_s:.0f}s limit; the stack above is where it sits. Fix: read that call, it is the slow one.")
    if "exc" in box:
        raise box["exc"]
    return box.get("out")


def render_batches(spark, jobs, frame_of, scratch_table, batches=8, say=print, label="pyramid", batch_limit_s=None, resume=False,
                   extra_first=None):  # fmt: skip
    """Render `jobs` in `batches` batches, `frame_of(batch)` each, into the plain table `scratch_table`, with a line per batch:
    `<label>: batch k of n, j of m jobs done (s)`. A render that stalls shows where, rather than as one silent write.
    `extra_first`, a frame, joins the first batch (a part's low zooms). Each batch's rows carry its number (`_batch`). With
    `resume`, the batches already in the table are skipped, so a task that ran out of time and is run again renders only the
    rest (a batch is one write: all of it is in the table, or none). Returns the number of rows in the table."""
    import time

    n = max(1, min(batches, len(jobs)))
    size = -(-len(jobs) // n)
    groups = [jobs[i : i + size] for i in range(0, len(jobs), size)]
    have = set()
    if resume and groups and spark.catalog.tableExists(scratch_table):
        old = spark.table(scratch_table).schema
        want = frame_of(groups[0]).withColumn("_batch", F.lit(1)).schema
        if [(f.name, f.dataType) for f in old] == [(f.name, f.dataType) for f in want]:
            have = {int(r[0]) for r in spark.table(scratch_table).select("_batch").distinct().collect()}
        else:
            # an older run's render (another schema, or no `_batch`): its rows are not this render's, so it starts again
            say(f"{label}: {scratch_table} holds another schema ({', '.join(f.name for f in old)}): rendered again from batch 1")
    say(f"{label}: {len(jobs)} jobs in {len(groups)} batches" + (f", {len(have)} already rendered: kept" if have else ""))
    t0, done, written = time.time(), 0, bool(have)
    for k, group in enumerate(groups, 1):
        done += len(group)
        if k in have:
            continue
        t1 = time.time()
        frame = frame_of(group)
        if k == 1 and extra_first is not None:
            frame = frame.unionByName(extra_first)
        mode = "append" if written else "overwrite"
        # an overwrite takes the batch's schema: a scratch table an older run left (no `_batch`) is replaced, not refused
        run_within(lambda: frame.withColumn("_batch", F.lit(k)).write.mode(mode).option("overwriteSchema", str(mode == "overwrite").lower())
                   .saveAsTable(scratch_table), batch_limit_s,
                   f"{label}: batch {k} of {len(groups)}", say=say)  # fmt: skip
        written = True
        say(f"{label}: batch {k} of {len(groups)}, {done} of {len(jobs)} jobs done ({time.time() - t1:.0f}s, {time.time() - t0:.0f}s in all)")
    return spark.table(scratch_table).count() if groups else 0


def retried(fn, what):
    """`fn()`, run again while Delta refuses it for another writer's commit: two tile tasks can write one tile table at once
    (relief_tiles, rs_tiles and lrm_tiles all write tiles_webp). GeoBrix retries its own tile writes the same way."""
    from databricks.labs.gbx.tiles._write import retry_conflict

    return retry_conflict(fn, what)


def write_raster_tileset(spark, frame, table, tileset, tile_type, metadata=None):
    """Write `frame` (`z`, `x`, `y`, `bytes`) to the tile table as one tileset; the other tilesets stay as they are.

    A new table is created. In an existing one the tileset's old tiles are deleted first, then the new ones appended (an
    `append` refuses a key that exists). `tile_type` is stated to the writer, which refuses payloads that contradict it.
    """
    import re

    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    if not re.fullmatch(r"[a-z0-9_]+", tileset):
        raise ValueError(f"tileset {tileset!r} is not a plain name. Fix: use lower-case letters, digits and underscores.")
    df = frame.withColumn("tileset", F.lit(tileset))
    mode = "overwrite"
    if spark.catalog.tableExists(table):
        retried(lambda: spark.sql(f"DELETE FROM {table} WHERE tileset = '{tileset}'"), f"the delete of {tileset}")
        mode = "append"
    return gbx_tiles_write(df, table, mode=mode, tileset_col="tileset", payload_col="bytes", tile_type=tile_type, metadata=metadata)


# The scale tier's tile tables, one view row set each: table -> (tile type, encoding, time column). The timelapse table holds one
# tileset (`naip_lease_a`) for every NAIP vintage, keyed by the DATE `vintage` (the first of January); the view names each slice `<tileset>_<year>`.
# The staging tables of those writers (`scale_tiles_naip_p<k>`, `scale_tiles_png_*_render`) are not tile tables and are never listed.
SCALE_TABLES = {
    "scale_tiles_mvt": ("mvt", None, None),
    "scale_tiles_png": ("png", None, None),
    "scale_tiles_terrain": ("png", TERRAIN_ENCODING, None),
    "scale_tiles_naip": ("webp", None, None),
    "scale_tiles_timelapse": ("webp", None, "vintage"),
}
# Every tile table the view `tiles` reads, in order: a table that does not exist yet is left out.
VIEW_TABLES = (*TABLE_OF_TYPE.values(), TERRAIN_TABLE, *SCALE_TABLES)


def view_part(catalog, schema, table):
    """One `SELECT` of the view `tiles`: the table's rows with their `tile_type`, `encoding`, and (a table keyed by a DATE) the year of the date in the tileset name."""
    if table == TERRAIN_TABLE:
        kind, enc, time_col = "png", TERRAIN_ENCODING, None
    elif table in SCALE_TABLES:
        kind, enc, time_col = SCALE_TABLES[table]
    else:
        kind, enc, time_col = next(k for k, v in TABLE_OF_TYPE.items() if v == table), None, None
    enc_sql = f"'{enc}'" if enc else "CAST(NULL AS STRING)"
    tileset = f"concat(tileset, '_', CAST(year({time_col}) AS STRING)) AS tileset" if time_col else "tileset"
    return f"SELECT {tileset}, tile_id, z, x, y, tile, '{kind}' AS tile_type, {enc_sql} AS encoding FROM `{catalog}`.`{schema}`.{table}"


def tiles_view_sql(catalog, schema, tables):
    """`CREATE OR REPLACE VIEW tiles`: the tile tables that exist, one row for each tile, with the tile type of its table.

    `encoding` is `terrain-rgb` for the terrain tables and NULL for every other tile. The one builder of the view: the raster, the
    terrain and the plume tasks and the scale lane all call `publish_tiles_view`, so none of them drops what another added."""
    parts = [view_part(catalog, schema, t) for t in tables]
    return f"CREATE OR REPLACE VIEW `{catalog}`.`{schema}`.tiles AS\n" + "\nUNION ALL\n".join(parts)


def publish_tiles_view(spark, catalog, schema):
    """Makes the view `tiles` over every tile table that exists now (`VIEW_TABLES`); returns the tables it reads."""
    tables = [t for t in VIEW_TABLES if spark.catalog.tableExists(f"{catalog}.{schema}.{t}")]
    spark.sql(tiles_view_sql(catalog, schema, tables))
    return tables
