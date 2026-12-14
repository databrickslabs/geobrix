"""The 1 m terrain of AOI-S (Loving and Ward): the `scale_terrain_slope` and `scale_terrain_tiles` tasks of the strata_lf_scale job.

The same GeoBrix calls as the raster and terrain tasks, run over the 3DEP 1 m mosaic of the scale tier (`cogs/scale/dem1m.vrt`):

1. `slope`  part k of n (whole tile rows): the 1 m mosaic cut into overlapping 1024-pixel tiles (`raster.terrain_tiles`:
            `gbx_rst_tooverlappingtiles`, 1%), the percent grade of each (`gbx_rst_slope`) and its coral overlay from a 10% grade
            (`gbx_rst_color_relief` of that grade), each tile made a COG with overviews by the `cog_gbx` writer (so a zoomed-out read takes an
            overview, not the 1 m pixels), in `cogs/scale/slope_1m/p<k>/` and `cogs/scale/slope_overlay_1m/p<k>/`. The whole mosaic in one
            task timed out at 50 min on dev.
   `mosaic` one `mint_vrt` of every part's COGs of one product (`--product`): `cogs/scale/slope_1m.vrt` or `cogs/scale/slope_overlay_1m.vrt`,
            and its row in the FILE table `scale_rasters`. A COG that does not open (cut short when its part ran out of time) is made again
            first. Each product is its own task: the header scan of 11,500 COGs on the Volume takes about 23 min.
2. `tiles`  web tiles z12-14 over AOI-S (below z12 the basin tilesets of the 10 m DEM serve): terrain-RGB of the 1 m DEM (its 64 tiles made COGs with overviews first, `dem1m_cog.vrt`:
            the tiles as published have none, and a coarse web tile would read 1 m pixels over the read cap) (`gbx_rst_terrainpyramid`, tileset `terrain_aoi_s` in
            `scale_tiles_terrain`) and the slope overlay (`gbx_rst_xyzpyramid`, PNG, tileset `slope_aoi_s` in `scale_tiles_png`): one job per
            z11 tile and zoom, read through `gbx_rst_fromfile` at the zoom's pixel size from the mosaic's overviews. Each tileset is published as
            `<volume>/tiles/<tileset>.pmtiles`.

    python tiles/scale_terrain.py --step slope --part 1 --parts 8 --scale core --catalog <c> --schema <s> --volume <v>
"""

import argparse
import os
import re
import shutil
import sys
import time
from pathlib import Path


def _add_bundle_dirs():
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "tiles" / "_terrain.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_terrain.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import raster as R  # noqa: E402

STEPS = ("slope", "mosaic", "tiles")
SCALES = ("hero", "core", "core_all")
# Over AOI-S the 1 m products are tiled z12-14. Their COGs carry overviews to 1/8 (8 m), which serve a z11 window of a z12-14 job under
# the read cap; a z8-10 tile over 1 m would need 1/64 or more. The basin's z8-11 terrain and slope come from the 10 m DEM already
# (the terrain and slope tilesets), so the app falls back to those below z12.
ZOOMS = (12, 14)
TERRAIN_TILESET, SLOPE_TILESET = "terrain_aoi_s", "slope_aoi_s"
TERRAIN_TABLE, PNG_TABLE = "scale_tiles_terrain", "scale_tiles_png"
REGISTER = [
    "gbx_rst_fromfile", "gbx_rst_tooverlappingtiles", "gbx_rst_slope", "gbx_rst_color_relief", "gbx_rst_terrainpyramid", "gbx_rst_xyzpyramid",
]  # fmt: skip


def say(msg):
    print(msg, flush=True)


def paths(c):
    root = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"
    cogs = f"{root}/cogs/scale"
    return {
        "dem": f"{cogs}/dem1m.vrt",
        "slope_dir": f"{cogs}/slope_1m",
        "overlay_dir": f"{cogs}/slope_overlay_1m",
        "slope": f"{cogs}/slope_1m.vrt",
        "overlay": f"{cogs}/slope_overlay_1m.vrt",
        "tiles": f"{root}/tiles",
    }


def products():
    """`[(name, overlap, op)]` of the slope step: the grade on overlapping tiles, and its overlay (the same tiles, the grade coloured)."""
    from databricks.labs.gbx.rasterx import functions as rx

    table = R.slope_color_table()
    return [
        ("slope_1m", R.TERRAIN_OVERLAP_PCT, lambda col: rx.rst_slope(col, "percent", 1.0, 1.0)),
        ("slope_overlay_1m", R.TERRAIN_OVERLAP_PCT, lambda col: rx.rst_color_relief(rx.rst_slope(col, "percent", 1.0, 1.0), table)),
    ]


def to_cogs(spark, tile_paths, out_dir):
    """Each GeoTIFF tile made a COG with overviews in `out_dir` by the `cog_gbx` writer (one task per tile); the COGs already there
    stay (`cogSkipIfExists`, the writer's default). Returns the sorted COG paths."""
    os.makedirs(out_dir, exist_ok=True)
    rows = [(p, Path(p).stem) for p in tile_paths]
    df = spark.createDataFrame(rows, "path string, name string").repartition(max(1, len(rows) // 8), "name")
    df.write.format("cog_gbx").option("compress", "deflate").option("cogBigTiff", "IF_SAFER").mode("append").save(out_dir)
    return _cogs(out_dir)


def part_rows(height, part, parts, tile=R.TERRAIN_TILE):
    """`(r0, r1)`: the pixel rows of part `part` (from 1) of `parts`, whole tile rows of the mosaic, as equal in count as can be."""
    if not 1 <= part <= parts:
        raise SystemExit(f"part {part} of {parts} does not exist. Fix: use --part 1 to {parts}.")
    rows = -(-height // tile)
    k, rem = divmod(rows, parts)
    start = (part - 1) * k + min(part - 1, rem)
    n = k + (1 if part <= rem else 0)
    return start * tile, (start + n) * tile


def square_rects(vrt, squares):
    """`[(col, row, width, height)]` in the pixels of the mosaic `vrt`: the place (`DstRect`) of each source whose file name holds one
    of the 3DEP 1 m squares `squares` (`x60y355`, ...). Both states' tiles of a square on the state line are found."""
    import xml.etree.ElementTree as ET

    want = [f"_{q}_" for q in squares]
    rects = []
    for src in ET.parse(vrt).getroot().iter():
        if not src.tag.endswith("Source"):
            continue
        name, dst = src.find("SourceFilename"), src.find("DstRect")
        if name is None or dst is None or not any(q in Path(name.text or "").name for q in want):
            continue
        a = {k: float(v) for k, v in dst.attrib.items()}
        rects.append((a["xOff"], a["yOff"], a["xSize"], a["ySize"]))
    return rects


def meets(w, rects):
    """Whether window `w` (`col, row, width, height`) overlaps one of `rects`."""
    return any(w[0] < x + dx and x < w[0] + w[2] and w[1] < y + dy and y < w[1] + w[3] for x, y, dx, dy in rects)


def drop_cogs(out_dir, stems):
    """Remove the COGs of `stems` from `out_dir` (either name the writer gives), so they are made again."""
    for stem in stems:
        for ext in (".tif", ".tif.cog"):
            f = os.path.join(out_dir, stem + ext)
            if os.path.exists(f):
                os.remove(f)


def redo_plan(wins, name, out_dir, rects):
    """`(todo, redo)` of a part: the windows to make, and those of them made again because they meet `rects`. A redo run makes only
    those: any other window without a COG means the mosaic's grid moved, which would remake the whole product, so it stops."""
    redo = [w for w in wins if meets(w, rects)] if rects else []
    gone = missing(wins, name, out_dir)
    if rects:
        extra = [w for w in gone if w not in redo]
        if extra:
            raise SystemExit(f"{len(extra)} tiles of {name} have no COG outside the squares asked for, for example {tile_stem(name, extra[0])}: "
                             "the 1 m mosaic's grid has moved. Fix: run the slope parts without --redo-squares to make every tile.")  # fmt: skip
    todo = gone + [w for w in redo if w not in gone]
    return todo, redo


def slope(spark, c, part=1, parts=1, partitions=256, redo_squares=()):
    """Part `part` of `parts` of the slope step: the grade and the overlay of the tile rows of the part, each tile a COG in `<product>/p<part>/`.
    `redo_squares` (3DEP 1 m squares such as `x60y355`) makes the tiles that meet those squares again, and only those: a square whose
    tiles were landed again."""
    import rasterio

    p = paths(c)
    if not os.path.exists(p["dem"]):
        raise SystemExit(f"{p['dem']} is not there. Fix: run the scale_rasters task first.")
    with rasterio.open(p["dem"]) as d:
        width, height = d.width, d.height
    r0, r1 = part_rows(height, part, parts)
    rects = square_rects(p["dem"], redo_squares) if redo_squares else []
    if redo_squares and not rects:
        raise SystemExit(f"{p['dem']} has no source of the squares {list(redo_squares)}. Fix: run scale_manifest, the dem parts and scale_rasters first.")
    say(f"SLOPE part {part} of {parts}: rows {r0}-{min(r1, height)} of the {width} x {height} 1 m mosaic ({-(-width // R.TERRAIN_TILE) * ((min(r1, height) - r0) // R.TERRAIN_TILE + 1)} tiles at most)")
    made = []
    for name, overlap, op in products():
        t0 = time.time()
        work = f"{os.path.dirname(p['dem'])}/.tiles_{name}_p{part}"
        out_dir = f"{p['slope_dir'] if name == 'slope_1m' else p['overlay_dir']}/p{part}"
        # the part's tiles of the grid, by window: the reader plans only these (a tileSize read plans every tile of the mosaic)
        wins = [w for w in R.grid_windows(width, height, overlap=overlap) if r0 <= w[1] < r1]
        todo, redo = redo_plan(wins, name, out_dir, rects)
        say(f"{name} part {part}: {len(wins)} tiles, {len(todo)} to make ({len(redo)} that meet {list(redo_squares)} made again)" if rects else
            f"{name} part {part}: {len(wins)} tiles, {len(todo)} without a COG yet")  # fmt: skip
        drop_cogs(out_dir, [tile_stem(name, w) for w in redo])
        if todo:
            shutil.rmtree(work, ignore_errors=True)
            tiles = R.terrain_tiles(spark, p["dem"], work, name, op, overlap=overlap, partitions=partitions, by_reader=True, windows=todo)
            say(f"{name} part {part}: {len(tiles)} tiles of the 1 m mosaic ({time.time() - t0:.0f}s)")
            to_cogs(spark, tiles, out_dir)
            shutil.rmtree(work, ignore_errors=True)
        cogs = _cogs(out_dir)
        size = sum(os.path.getsize(f) for f in cogs)
        say(f"{name} part {part}: {len(cogs)} COGs, {size / 1e9:.2f} GB in {out_dir} ({(time.time() - t0) / 60:.1f} min)")
        made.append((name, len(cogs), size))
    return made


def tile_stem(name, w):
    """The file stem `terrain_tiles` gives the tile of window `w` (`<name>_r<row>_c<col>`), which its COG keeps."""
    return f"{name}_r{int(w[1]):05d}_c{int(w[0]):05d}"


def _cogs(folder):
    from databricks.labs.gbx.ds._listing import list_files

    return list_files(folder, r".*\.(tiff?|cog)$", raise_on_empty=False) if os.path.isdir(folder) else []


def cog_stem(path):
    """The tile name of a COG file: `x` for `x.tif` (made on a worker) and for `x.tif.cog` (made on the driver by the writer's commit)."""
    name = Path(path).name
    for ext in (".tif.cog", ".tiff.cog", ".cog", ".tif", ".tiff"):
        if name.endswith(ext):
            return name[: -len(ext)]
    return Path(path).stem


def missing(wins, name, out_dir):
    """The windows of `wins` whose COG is not in `out_dir` yet: a part that ran out of time is run again for these only."""
    have = {cog_stem(f) for f in _cogs(out_dir)}
    return [w for w in wins if tile_stem(name, w) not in have]


def unreadable(paths_, workers=16, opener=None):
    """The COGs of `paths_` that do not open (a file cut short when its part ran out of time), by header opens on threads."""
    from concurrent.futures import ThreadPoolExecutor

    from databricks.labs.gbx.pyrx._env import open_raster

    def bad(path):
        try:
            with (opener or open_raster)(path) as d:
                return None if d.width > 0 and d.height > 0 else path
        except Exception:  # noqa: BLE001 - any open error means the file is not a raster
            return path

    with ThreadPoolExecutor(workers) as pool:
        return [x for x in pool.map(bad, paths_) if x]


def window_of(stem, wins):
    """The window of `wins` whose tile stem is `stem` (`<name>_r<row>_c<col>`), or None."""
    m = re.search(r"_r(\d+)_c(\d+)$", stem)
    if not m:
        return None
    r, cc = int(m.group(1)), int(m.group(2))
    return next((w for w in wins if w[0] == cc and w[1] == r), None)


def lists_overviews(vrt):
    """Whether a VRT lists its members' common overview factors (`<OverviewList>`): one minted before mint_vrt did reads low zooms at 1 m."""
    if not os.path.exists(vrt):
        return False
    with open(vrt, encoding="utf-8") as fh:
        return "<OverviewList" in fh.read()


def vrt_sources(vrt):
    """How many sources a VRT names (its `SourceFilename` elements), or -1 when there is no VRT: a mosaic of the same COGs is kept."""
    if not os.path.exists(vrt):
        return -1
    with open(vrt, encoding="utf-8") as fh:
        return fh.read().count("<SourceFilename")


def mosaic(spark, c, product):
    """One `mint_vrt` of every part's COGs of one product (`slope_1m` or `slope_overlay_1m`). A COG that does not open is made again
    first. Each product is its own task: the header scan of 11,500 COGs on the Volume takes about 23 min."""
    import rasterio
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    p = paths(c)
    folder, vrt = (p["slope_dir"], p["slope"]) if product == "slope_1m" else (p["overlay_dir"], p["overlay"])
    op = dict((n, (o, f)) for n, o, f in products())[product]
    t0 = time.time()
    cogs = [f for k in range(1, 100) for f in _cogs(f"{folder}/p{k}")] or _cogs(folder)
    bad = unreadable(cogs)
    say(f"{product}: {len(cogs)} COGs, {len(bad)} that do not open ({time.time() - t0:.0f}s)")
    if bad:
        with rasterio.open(p["dem"]) as d:
            wins = R.grid_windows(d.width, d.height, overlap=op[0])
        for path in bad:
            os.remove(path)
        by_dir = {}
        for path in bad:
            w = window_of(Path(path).stem, wins)
            if w is None:
                raise RuntimeError(f"{path}: not a tile name of the grid. Fix: remove it and run the mosaic again.")
            by_dir.setdefault(os.path.dirname(path), []).append(w)
        for out_dir, todo in by_dir.items():
            work = f"{out_dir}.again"
            shutil.rmtree(work, ignore_errors=True)
            tiles = R.terrain_tiles(spark, p["dem"], work, product, op[1], overlap=op[0], partitions=max(1, len(todo)), by_reader=True, windows=todo)
            to_cogs(spark, tiles, out_dir)
            shutil.rmtree(work, ignore_errors=True)
            say(f"{product}: {len(todo)} tiles made again in {out_dir}")
        cogs = [f for k in range(1, 100) for f in _cogs(f"{folder}/p{k}")]
        still = unreadable(cogs)
        if still:
            raise RuntimeError(f"{len(still)} COGs still do not open, for example {still[:3]}. Fix: read the part's log.")
    t1 = time.time()
    if not bad and vrt_sources(vrt) == len(cogs) and lists_overviews(vrt):
        say(f"{product}: {vrt} already holds these {len(cogs)} COGs: kept")
    else:
        mint_vrt(cogs, out=vrt)
    size = sum(os.path.getsize(f) for f in cogs)
    say(f"{product}: {len(cogs)} COGs, {size / 1e9:.2f} GB -> {vrt} ({time.time() - t1:.0f}s)")
    made = [(product, vrt, len(cogs), size)]
    register_rasters(spark, c, made)
    return made


RASTER_DDL = "name string, kind string, vintage string, path string, footprint_wkb binary, crs string, res_m double, source_crs string, note string"


def merged_rows(old, new):
    """The rows of `old` whose name is not in `new`, then `new`: a re-registered mosaic replaces its own row only."""
    names = {r["name"] for r in new}
    return [r for r in old if r["name"] not in names] + list(new)


def register_rasters(spark, c, made):
    """The mosaics' rows in the FILE table `scale_rasters` (the rows of the same names are replaced, the others kept).

    `gbx_file_write` writes a FILE table whole (it has no append), so the rows already there are read back first, with the
    footprint as WKB, and written again with these."""
    from databricks.labs.gbx.ds.file_gbx import gbx_file_write
    from pyspark.sql import functions as F

    from _geo import PRODUCT

    table = f"{c['catalog']}.{c['schema']}.scale_rasters"
    rows = [R.raster_row(vrt, name, note=f"mint_vrt of {n} COG tiles ({size / 1e9:.2f} GB) of gbx_rst_slope on the 1 m DEM mosaic") for name, vrt, n, size in made]
    old = []
    if spark.catalog.tableExists(table):
        cols = [F.col(n) for n in ("name", "kind", "vintage", "path")] + [F.call_function("st_asbinary", F.col("footprint")).alias("footprint_wkb")]
        cols += [F.col(n) for n in ("crs", "res_m", "source_crs", "note")]
        old = [r.asDict() for r in spark.table(table).select(*cols).collect()]
    every = merged_rows(old, rows)
    df = spark.createDataFrame([tuple(r[k.split()[0]] for k in RASTER_DDL.split(", ")) for r in every], RASTER_DDL)
    df = df.select("name", "kind", "vintage", "path", PRODUCT.from_wkb(F.col("footprint_wkb"), F.lit(4326)).alias("footprint"), "crs", "res_m", "source_crs", "note")
    gbx_file_write(df, table, file_mode="external", file_col="file", overwrite=True)
    say(f"SCALE_RASTERS {table}: {len(every)} rows ({len(rows)} for {[r['name'] for r in rows]})")


# --- 2. the tiles -----------------------------------------------------------------------------------------------------------------


def aoi_s_4326(spark, c):
    import shapely
    from shapely.ops import unary_union

    rows = spark.table(f"{c['catalog']}.{c['schema']}.scale_aoi").where("in_aoi_s").select("wkt").collect()
    if not rows:
        raise SystemExit("scale_aoi has no AOI-S county. Fix: run the scale_aoi task first.")
    return unary_union([shapely.from_wkt(r["wkt"]) for r in rows])


DEM_ROOT_ZOOM = 12  # the terrain jobs' root: a z12 tile and a z14 margin, read at the zoom's pixel size


def dem_jobs(path, aoi):
    """The terrain jobs of the 1 m mosaic over `aoi`: one for each z12 tile meeting it and each zoom of `ZOOMS`, rooted at that tile
    (`_terrain.window_job`: its window, a margin of one z14 tile, read at the zoom's pixel size). The mosaic lays the 10 m DEM under
    the 1 m tiles, so a window decodes from both: a z11 window read at 1/8 for z14 was 68.8 MB, over the read cap; a z12 one is about
    20 MB."""
    import morecantile
    from shapely.geometry import box
    from tiles import _terrain as X

    tms = morecantile.tms.get("WebMercatorQuad")
    roots = [t for t in tms.tiles(*aoi.bounds, [DEM_ROOT_ZOOM]) if box(*tms.bounds(t)).intersects(aoi)]
    return [X.window_job(path, t, z) for z in range(ZOOMS[0], ZOOMS[1] + 1) for t in roots]


OVERLAY_COARSE_RES_M = 8.0  # the coarse overlay z12 reads: its tiles have a 32 m pixel, and the 1 m overlay's only overview is 2 m
OVERLAY_ROOT_ZOOM = 13  # the detailed overlay jobs' root: a z13 tile and a z16 margin at the 2 m overview, 4 bands, about 27 MB


def overlay_jobs(path, aoi, coarse=None):
    """The jobs of the slope overlay over `aoi`, each rooted at its tile and its window read at the pixel size of its deepest
    zoom. z13-14 from the 1 m overlay `path`: one job per z13 tile meeting `aoi`, a margin of one z16 tile, read at the z14 pixel
    (the overlay's 2 m overview, its only one: its 1024-pixel COGs share no coarser). z12 from `coarse`, the overlay at 8 m
    (`overlay_coarse`): one job per z12 tile. A z12 tile is 8.35 km, 4,176 pixels of 4 bands at 2 m, 70 MB with no margin:
    over the read cap, so it cannot come from the 1 m overlay. The basin DEM's jobs (`_terrain.zoom_jobs`, a z11 window at full size
    from z13) suit a 10 m raster, not this one."""
    from shapely.geometry import box
    from tiles import _raster as T

    import morecantile

    tms = morecantile.tms.get("WebMercatorQuad")
    jobs = T.shard_jobs(path, aoi.bounds, OVERLAY_ROOT_ZOOM, ZOOMS[1], OVERLAY_ROOT_ZOOM, None, buffer_zoom=16, read_zoom=ZOOMS[1])
    if coarse is not None:
        jobs += T.shard_jobs(coarse, aoi.bounds, ZOOMS[0], ZOOMS[0], ZOOMS[0], None, buffer_zoom=14, read_zoom=ZOOMS[0])

    def meets(j):
        return j.owner is None or box(*tms.bounds(morecantile.Tile(j.owner[1], j.owner[2], j.owner[0]))).intersects(aoi)

    return [j for j in jobs if meets(j)]


def coarse_is_current(path, overlay, bounds_4326, res=OVERLAY_COARSE_RES_M, tol_px=3):
    """Whether the coarse overlay at `path` can be kept: at `res`, inside the grid of `bounds_4326` (to `tol_px` pixels), and newer
    than the 1 m overlay it was made from. It covers only where the overlay has data (the 1 m DEM stops short of AOI-S's box: 45 rows
    on dev), so it is no copy of the whole grid, and the grid test of `raster.picture_is_current` would refuse it every time. A
    refusal says why."""
    import rasterio

    def no(why):
        say(f"OVERLAY COARSE {path}: made again ({why})")
        return False

    if not os.path.exists(path):
        return no("not there")
    if not os.path.exists(overlay) or os.path.getmtime(path) < os.path.getmtime(overlay):
        return no(f"older than {overlay}")
    transform, width, height = R._grid(bounds_4326, R.UTM, res)
    x0, y1 = transform.c - tol_px * res, transform.f + tol_px * res
    x1, y0 = transform.c + (width + tol_px) * res, transform.f - (height + tol_px) * res
    with rasterio.open(path) as s:
        b, a = s.bounds, s.transform.a
    if abs(a - res) >= 1e-6:
        return no(f"its pixel is {a} m, not {res} m")
    if not (b.left >= x0 and b.right <= x1 and b.bottom >= y0 and b.top <= y1):
        return no(f"its bounds {tuple(round(v) for v in b)} are not inside the grid {tuple(round(v) for v in (x0, y0, x1, y1))}")
    return True


def overlay_coarse(spark, c, aoi):
    """`cogs/scale/slope_overlay_8m.cog`: the 1 m slope overlay at 8 m over `aoi`, for its z12 tiles. Made like the coarse NAIP
    picture (`raster.naip_picture`, `overviews=True`): chunks read at the overlay's 2 m overview, resampled to 8 m, its 4 bands
    kept. Kept when it is current."""
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    p = paths(c)
    out = f"{os.path.dirname(p['overlay'])}/slope_overlay_8m.cog"
    if coarse_is_current(out, p["overlay"], aoi.bounds):
        say(f"OVERLAY COARSE {out} is current: kept")
        return out
    scratch = new_local_temp_dir("strata_overlay_coarse_")
    work = f"{os.path.dirname(p['overlay'])}/.work_overlay_coarse"
    try:
        out = R.naip_picture(spark, [], aoi.bounds, os.path.dirname(out), "slope_overlay_8m", scratch, work, res=OVERLAY_COARSE_RES_M,
                             chunk=2048, make=lambda w: w, overviews=True, mosaic=p["overlay"])  # fmt: skip
        remove_soon(work)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return out


def remove_soon(folder):
    """Remove `folder` on a thread of its own, off the timed path. The coarse overlay's chunks are written by the executors, so
    they are on the Volume (a driver's local disk is not theirs), and removing about 700 files there one by one took minutes:
    the step goes on to the overlay pyramid meanwhile. A folder left part-removed is removed by the next build first
    (`naip_picture` clears its chunks folder)."""
    import threading

    t = threading.Thread(target=shutil.rmtree, args=(folder,), kwargs={"ignore_errors": True}, name=f"remove {folder}", daemon=True)
    t.start()
    return t


def keep_aoi(spark, frame, aoi):
    """The tiles of `frame` that meet `aoi`, at every zoom."""
    from tiles import _terrain as X

    keys = spark.createDataFrame(sorted(X.tile_keys([aoi], ZOOMS[0], ZOOMS[1])), "z int, x int, y int")
    return frame.join(keys, ["z", "x", "y"], "left_semi")


def tiles(spark, c):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles
    from tiles import _raster as T
    from tiles import _terrain as X

    p = paths(c)
    for need in (p["dem"], p["overlay"]):
        if not os.path.exists(need):
            raise SystemExit(f"{need} is not there. Fix: run scale_rasters and scale_terrain_slope first.")
    aoi = aoi_s_4326(spark, c)
    fq = f"{c['catalog']}.{c['schema']}"
    os.makedirs(p["tiles"], exist_ok=True)
    t0 = time.time()
    underlay = timed("UNDERLAY 10 m over AOI-S", lambda: aoi_underlay(spark, c, aoi), PHASE_LIMIT_S["coarse"])
    say("DEM COGs: start")
    dem = dem_cogs(spark, c, underlay, aoi)
    say(f"DEM {dem}: the 1 m tiles as COGs with overviews ({time.time() - t0:.0f}s)")
    terrain_jobs = dem_jobs(dem, aoi)
    say(f"TERRAIN pyramid: start, {len(terrain_jobs)} jobs")
    frame = terrain_frame_all(spark, terrain_jobs, aoi)
    meta = {"name": TERRAIN_TILESET, "description": "Terrain-RGB of the 3DEP 1 m DEM over Loving and Ward counties", "attribution": X.ATTRIBUTION}
    X.write_terrain(spark, frame, f"{fq}.{TERRAIN_TABLE}", True, tileset=TERRAIN_TILESET, metadata=meta)
    n = spark.table(f"{fq}.{TERRAIN_TABLE}").where(f"tileset = '{TERRAIN_TILESET}'").count()
    say(f"TILES {TERRAIN_TILESET}: {n:,} terrain-RGB tiles z{ZOOMS[0]}-{ZOOMS[1]} ({time.time() - t0:.0f}s)")
    timed(f"PMTILES {TERRAIN_TILESET} export", lambda: gbx_tiles_to_pmtiles(spark, f"{fq}.{TERRAIN_TABLE}", f"{p['tiles']}/{TERRAIN_TILESET}.pmtiles",
                                                                            tileset=TERRAIN_TILESET, metadata=meta), PHASE_LIMIT_S["pmtiles"])  # fmt: skip
    t1 = time.time()
    timed(f"overlay VRT open ({vrt_sources(p['overlay']):,} sources)", lambda: _open_close(p["overlay"]), PHASE_LIMIT_S["vrt_open"])
    coarse = timed("OVERLAY COARSE 8 m", lambda: overlay_coarse(spark, c, aoi), PHASE_LIMIT_S["coarse"])
    jobs = overlay_jobs(p["overlay"], aoi, coarse)
    scratch = f"{fq}.{PNG_TABLE}_{SLOPE_TILESET}_render"
    rows = T.render_batches(spark, jobs, lambda batch: T.pyramid_frame(spark, batch, fmt="PNG"), scratch, say=say, label="overlay pyramid",
                             batch_limit_s=PHASE_LIMIT_S["batch"], resume=True)  # fmt: skip
    say(f"overlay pyramid: {rows:,} tiles rendered ({time.time() - t1:.0f}s)")
    meta = {"name": SLOPE_TILESET, "description": "Slope of 10 percent or more, in coral, from the 3DEP 1 m DEM over Loving and Ward counties", "attribution": X.ATTRIBUTION}
    overlay = keep_aoi(spark, spark.table(scratch).drop("_batch"), aoi)
    timed(f"TILES {SLOPE_TILESET} write", lambda: T.write_raster_tileset(spark, overlay, f"{fq}.{PNG_TABLE}", SLOPE_TILESET, "png", metadata=meta), PHASE_LIMIT_S["write"])
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    n2 = spark.table(f"{fq}.{PNG_TABLE}").where(f"tileset = '{SLOPE_TILESET}'").count()
    say(f"TILES {SLOPE_TILESET}: {n2:,} PNG tiles z{ZOOMS[0]}-{ZOOMS[1]} ({time.time() - t1:.0f}s)")
    timed(f"PMTILES {SLOPE_TILESET} export", lambda: gbx_tiles_to_pmtiles(spark, f"{fq}.{PNG_TABLE}", f"{p['tiles']}/{SLOPE_TILESET}.pmtiles",
                                                                          tileset=SLOPE_TILESET, metadata=meta), PHASE_LIMIT_S["pmtiles"])  # fmt: skip
    for name in (TERRAIN_TILESET, SLOPE_TILESET):
        path = f"{p['tiles']}/{name}.pmtiles"
        say(f"PMTILES {path}: {os.path.getsize(path) / 1e6:.1f} MB")
    T.publish_tiles_view(spark, c["catalog"], c["schema"])  # the view `tiles` reads these tables too
    return n, n2


# the limit of each timed phase of the tiles step (seconds): a phase past it prints the stack of the call it sits in and
# stops the task (`_raster.run_within`). Each is several times the phase's measured time on dev.
PHASE_LIMIT_S = {"vrt_open": 300, "pmtiles": 900, "write": 1200, "batch": 1200, "coarse": 3600}  # coarse overlay: 1169 s, then its chunks' removal


def timed(what, fn, limit_s=None):
    """`fn()`, between a start line and an end line with its seconds, so a stall shows which call it sits in; past `limit_s`
    the stack of that call is printed and the task stops."""
    from tiles import _raster as T

    say(f"{what}: start")
    t0 = time.time()
    out = T.run_within(fn, limit_s, what, say=say)
    say(f"{what}: done ({time.time() - t0:.0f}s)")
    return out


def _open_close(path):
    """Open the raster at `path` on the driver and close it: the header read every job of a pyramid makes."""
    from databricks.labs.gbx.pyrx._env import open_raster

    with open_raster(path) as d:
        return d.width, d.height


def wait_for(paths_, tries=12, wait=5.0, exists=os.path.exists, sleep=time.sleep):
    """The paths of `paths_` still not there after `tries` checks: a file a worker wrote can show late on the driver's mount."""
    missing = list(paths_)
    for attempt in range(tries):
        missing = [p for p in missing if not exists(p)]
        if not missing or attempt == tries - 1:
            break
        sleep(wait)
    return missing


def dem_cogs(spark, c, underlay, aoi):
    """`cogs/scale/dem1m_cog.vrt`: the 3DEP 1 m tiles made COGs with overviews (the `cog_gbx` writer, one task each) and one
    `mint_vrt` of them over the 10 m DEM (`terrain_source`). The tiles as published have no overviews, so a web tile of z14 or coarser would read its window at 1 m: over
    the read cap (a z11 window at 1 m is 1.8 GB decoded; refused). COGs already made are kept."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    p = paths(c)
    out_dir = f"{os.path.dirname(p['dem'])}/dem1m_cog"
    vrt = f"{os.path.dirname(p['dem'])}/dem1m_cog.vrt"
    files = newest_last([r["path"] for r in spark.table(f"{c['catalog']}.{c['schema']}.scale_rasters").where("kind = 'dem1m'").select("path").collect()],
                        p["dem"])  # fmt: skip
    if not files:
        raise SystemExit("scale_rasters has no dem1m row. Fix: run the scale_rasters task first.")
    have = {cog_stem(f) for f in _cogs(out_dir)}
    todo = [f for f in files if Path(f).stem not in have]
    if todo:
        to_cogs(spark, todo, out_dir)
    # each COG by its own name, waited for (a listing on the driver lags the workers' writes). The cog_gbx writer names a COG it made
    # on a worker <name>.tif and one it deferred to its commit on the driver (a source over the executor's 256 MiB cap) <file>.cog,
    # so <name>.tif.cog: 13 of the 64 DEM tiles came out that way on dev. Either name is the tile's COG.
    want = [os.path.join(out_dir, f"{Path(f).stem}.tif") for f in files]
    late = wait_for(want, exists=lambda p: os.path.exists(p) or os.path.exists(p + ".cog"))
    cogs = [w if os.path.exists(w) else w + ".cog" for w in want if w not in late]
    bad = unreadable(cogs)
    if bad or late:
        raise RuntimeError(f"{len(cogs)} DEM COGs for {len(files)} tiles, {len(late)} not on the Volume after a minute, {len(bad)} that do not open. Fix: remove those and run the tiles step again.")
    return terrain_source(cogs, underlay, vrt, windows=job_windows_utm(aoi))


def terrain_source(cogs, underlay, vrt, windows=()):
    """`vrt`, the terrain tiles' source: the 10 m `underlay` first and the 1 m COGs `cogs` on top (newest last), at 1 m, minted again
    when its members or their order change. A later source paints over an earlier one where it has heights, so every pixel the
    underlay covers has a height: where no 1 m tile reaches (Reeves and Pecos counties, beside AOI-S), `gbx_rst_terrainpyramid` would
    write its `nodata_height`, 0 m, an 800 m pit in 3D. The same rule the relief follows: the coarser height where the finer has none.
    The underlay must cover every job window (`windows`, boxes in EPSG:26913), or the task stops with a Fix."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from land.scale_task import vrt_members

    if not os.path.exists(underlay):
        raise SystemExit(f"{underlay} is not there. Fix: run the tiles step again (it lands the 10 m DEM over AOI-S first).")
    gaps = uncovered(underlay, windows)
    if gaps:
        raise SystemExit(f"{underlay} does not cover {len(gaps)} terrain job windows, for example {gaps[0]}: those pixels would be 0 m. "
                         "Fix: remove it, and run the tiles step again to land it over the windows' box.")  # fmt: skip
    members = [underlay, *cogs]
    if vrt_members(vrt) != [os.path.basename(f) for f in members] or not lists_overviews(vrt):
        mint_vrt(members, out=vrt, resolution=1.0)
    return vrt


def uncovered(raster, windows):
    """The boxes of `windows` (EPSG:26913) that the valid footprint box of `raster` does not hold."""
    import rasterio

    with rasterio.open(raster) as d:
        b = d.bounds
    return [w for w in windows if not (b.left <= w[0] and b.bottom <= w[1] and b.right >= w[2] and b.top >= w[3])]


def underlay_bbox(aoi, pad_deg=0.01):
    """The lon/lat box of every terrain job window over `aoi` (`dem_jobs`), with a margin: the box the 10 m underlay is landed over."""
    import shapely

    boxes = [shapely.from_wkt(j.geom).bounds for j in dem_jobs("", aoi)]
    return (min(b[0] for b in boxes) - pad_deg, min(b[1] for b in boxes) - pad_deg, max(b[2] for b in boxes) + pad_deg, max(b[3] for b in boxes) + pad_deg)


def job_windows_utm(aoi):
    """The terrain job windows over `aoi` as boxes in EPSG:26913."""
    import shapely
    from rasterio.warp import transform_bounds

    return [transform_bounds("EPSG:4326", R.UTM, *shapely.from_wkt(j.geom).bounds, densify_pts=21) for j in dem_jobs("", aoi)]


def aoi_underlay(spark, c, aoi):
    """`cogs/scale/dem_10m_aoi_s.cog`: the 3DEP 10 m DEM over the box of every terrain job window (`underlay_bbox`), landed with
    `DemDownloader` and warped onto UTM 13N at 10 m (`raster.grid_warp`, as the basin's dem_10m.cog is made). The basin DEM stops
    at 102.8 W, short of Ward's SE tiles. Kept when it is there and covers the windows."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.sample import DemDownloader

    p = paths(c)
    out = f"{os.path.dirname(p['dem'])}/dem_10m_aoi_s.cog"
    if os.path.exists(out) and not uncovered(out, job_windows_utm(aoi)):
        say(f"UNDERLAY {out} covers every job window: kept")
        return out
    bbox = underlay_bbox(aoi)
    raw = f"{os.path.dirname(os.path.dirname(os.path.dirname(p['dem'])))}/raw/scale/dem10_aoi_s"
    rows = DemDownloader().download(bbox, raw, resolution="finest", spark=spark).collect()
    bad = [r for r in rows if not r.is_out_file_valid]
    if bad or not rows:
        raise RuntimeError(f"{len(bad)} of {len(rows)} 10 m DEM tiles did not land as valid files. Fix: run the tiles step again.")
    scratch = new_local_temp_dir("strata_underlay_")
    work = f"{os.path.dirname(p['dem'])}/.work_underlay"
    try:
        vrt = mint_vrt(sorted(r.out_file_path for r in rows), out=f"{work}/dem10_4269.vrt")
        out = R.grid_warp(spark, vrt, bbox, os.path.dirname(out), "dem_10m_aoi_s", scratch, work, R.DEM_RES_M, resampling="bilinear", as_float=True)
        remove_soon(work)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    say(f"UNDERLAY {out}: {len(rows)} 3DEP 10 m tiles over {tuple(round(v, 3) for v in bbox)}, {os.path.getsize(out) / 1e6:.0f} MB")
    return out


def newest_last(files, dem_vrt):
    """`files` (the 1 m tiles) in the order of the 1 m mosaic `dem_vrt` (`scale_rasters` mints it newest publication last), so the
    COG mosaic gives an overlap to the same, newer project. A file the mosaic does not name goes first, by name."""
    from land.scale_task import vrt_members

    order = {n: i for i, n in enumerate(vrt_members(dem_vrt) or [])}
    return sorted(files, key=lambda f: (order.get(os.path.basename(f), -1), os.path.basename(f)))


def terrain_frame_all(spark, jobs, aoi):
    """The terrain-RGB tiles of the jobs that meet `aoi` (every zoom cut to it: `zone_filter` keeps the low zooms whole)."""
    from tiles import _terrain as X

    return keep_aoi(spark, X.terrain_frame(spark, jobs, X.tile_keys([aoi], ZOOMS[0], ZOOMS[1])), aoi)


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--step", required=True, choices=STEPS)
    ap.add_argument("--scale", default="hero", help=f"the tier: {', '.join(SCALES)}; hero does nothing")
    ap.add_argument("--part", type=int, default=1)
    ap.add_argument("--parts", type=int, default=1)
    ap.add_argument("--redo-squares", default="", help="slope step: 3DEP 1 m squares (x60y355,...) whose tiles are made again")
    ap.add_argument("--product", default="slope_1m", choices=("slope_1m", "slope_overlay_1m"), help="mosaic step: which product")
    return ap.parse_args(argv)


def main(argv=None):
    ns = parse_args(argv)
    if ns.scale not in SCALES:
        raise SystemExit(f"unknown scale {ns.scale!r}. Fix: use one of {', '.join(SCALES)}.")
    if ns.scale == "hero":
        say(f"scale=hero: the scale terrain adds nothing ({ns.step} skipped). Fix: set the bundle variable scale to core to run it.")
        return 0
    from databricks.labs.gbx import register
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    register(spark)
    c = _config.cfg_from_args(ns)
    if ns.step == "slope":
        slope(spark, c, ns.part, ns.parts, redo_squares=tuple(q for q in ns.redo_squares.split(",") if q.strip()))
    elif ns.step == "mosaic":
        mosaic(spark, c, ns.product)
    else:
        tiles(spark, c)
    return 0


if __name__ == "__main__":
    _rc = main()
    if _rc:
        sys.exit(_rc)
