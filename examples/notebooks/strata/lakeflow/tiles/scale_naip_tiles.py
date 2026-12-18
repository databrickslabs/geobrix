"""NAIP 2024 over AOI-S (Loving and Ward) as web imagery to its native 0.6 m: the `scale_naip_*` tasks of strata_lf_scale.

The source is the scale tier's 2024 mosaic, `cogs/scale/naip_2024.vrt` (146 COGs, 101.6 GB, four bands, minted with the overview
factors its members share: the Planetary Computer COGs carry 2 to 32). The pyramid reads its red, green and blue as a mosaic of its own,
`cogs/scale/naip_2024_rgb.vrt` (`mint_vrt(bands=[1, 2, 3])`, the same grid, black as NoData, made by the `coarse` step), so a window decodes
three bands and no band select follows (it was `gbx_rst_band` x3, `gbx_rst_frombands` and `gbx_rst_initnodata`, five re-encodings of
the window); then `gbx_rst_xyzpyramid` as lossy WebP.

Steps (`--step`):

1. `coarse`   z8-11: the whole AOI-S is a few thousand pixels at z11's 76 m, but the deepest overview of the 0.6 m files (1/32, 19 m)
              would still read a z8 window over the read cap. So GeoBrix makes one coarse RGB picture of AOI-S at 38 m once
              (`raster.naip_picture`, the hero picture's calls) and the low zooms read it: `cogs/scale/naip_2024_rgb_38m.cog`.
              It also mints the RGB mosaic `cogs/scale/naip_2024_rgb.vrt` the z12-18 windows read.
2. `pyramid`  part k of n of z12-18: one job per tile of the parent zoom (z-2, and z-3 at z18: a window of 4 or 8 tiles a side plus
              a quarter tile of margin, read through `gbx_rst_fromfile` at the zoom's pixel size from the mosaic's overviews, under the
              read cap); only the tiles that meet AOI-S are kept. Part 1 also renders z8-11 from the coarse picture. Each part writes
              its own staging table `scale_tiles_naip_p<k>` (one writer per table).
3. `publish`  the staging tables into `scale_tiles_naip` (tileset `naip_aoi_s`) in one write, the archive `tiles/naip_aoi_s.pmtiles`,
              then the staging tables are dropped.

    python tiles/scale_naip_tiles.py --step pyramid --part 1 --parts 8 --scale core --catalog <c> --schema <s> --volume <v>
"""

import argparse
import os
import shutil
import sys
import time
from collections import namedtuple
from pathlib import Path


def _add_bundle_dirs():
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "tiles" / "_raster.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_raster.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import raster as R  # noqa: E402

STEPS = ("coarse", "pyramid", "publish")
SCALES = ("hero", "core", "core_all")
PARTS = 8
BATCHES = 8  # render batches of a part: a part that runs out of time and is run again keeps the batches it finished
TILESET, TABLE = "naip_aoi_s", "scale_tiles_naip"
LOW, HIGH = (8, 11), (12, 18)
COARSE_RES_M = 38.0
TILE_SIZE = 256
Job = namedtuple("Job", "z pz px py geom res")


def say(msg):
    print(msg, flush=True)


def paths(c):
    root = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"
    return {"mosaic": f"{root}/cogs/scale/naip_2024.vrt", "rgb_mosaic": f"{root}/cogs/scale/naip_2024_rgb.vrt", "coarse": f"{root}/cogs/scale/naip_2024_rgb_38m.cog", "cogs": f"{root}/cogs/scale",
            "tiles": f"{root}/tiles"}  # fmt: skip


def pixel_m(z, lat=31.6, size=TILE_SIZE):
    """The ground width of a pixel of a web tile of zoom `z` at the latitude of AOI-S."""
    import math

    return 40075016.686 * math.cos(math.radians(lat)) / (size * 2**z)


def parent_zoom(z):
    """The zoom of a job's window for zoom `z`, so the window stays under the read cap: a window of 2^(z-pz) tiles and `MARGIN_TILES` of one
    of margin each side is read at the overview no coarser than the zoom's pixel, up to 2x finer than it (factors 2..32 of 0.6 m).
    4 tiles a side below z18 (under 40 MB of 4 bands at worst); at z18 the read is native 0.6 m, finer than z18's 0.51 m pixel never
    happens, so 8 tiles a side (under 25 MB)."""
    return z - 3 if z >= 18 else z - 2


# The margin of a window, in tiles of the zoom it renders: the warp's kernel reaches a few source pixels past a tile, so a quarter of a
# tile (64 output pixels) is far past it. A whole tile of margin read 2.25 times the tiles a z17 job renders and 1.56 times a z18 job's.
MARGIN_TILES = 0.25


def high_jobs(aoi, margin_tiles=MARGIN_TILES):
    """The jobs of z12-18 over `aoi` (EPSG:4326): one per parent tile meeting it, the window that tile plus `margin_tiles` of a tile of the zoom around it."""
    import morecantile
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    out = []
    for z in range(HIGH[0], HIGH[1] + 1):
        pz = parent_zoom(z)
        t = tms.bounds(morecantile.Tile(0, 0, z))
        margin = margin_tiles * max(t.right - t.left, t.top - t.bottom)
        for p in tms.tiles(*aoi.bounds, [pz]):
            b = tms.bounds(p)
            if not box(*b).intersects(aoi):
                continue
            geom = box(b.left - margin, b.bottom - margin, b.right + margin, b.top + margin).wkt
            out.append(Job(z, p.z, p.x, p.y, geom, float(round(pixel_m(z), 3))))
    return out


def part_jobs(jobs, part, parts):
    """Part `part` (from 1) of `parts`: every `parts`-th job of the list sorted by zoom and tile, so each part has every zoom's share."""
    if not 1 <= part <= parts:
        raise SystemExit(f"part {part} of {parts} does not exist. Fix: use --part 1 to {parts}.")
    return sorted(jobs)[part - 1 :: parts]


def aoi_s(spark, c):
    import shapely
    from shapely.ops import unary_union

    rows = spark.table(f"{c['catalog']}.{c['schema']}.scale_aoi").where("in_aoi_s").select("wkt").collect()
    if not rows:
        raise SystemExit("scale_aoi has no AOI-S county. Fix: run the scale_aoi task first.")
    return unary_union([shapely.from_wkt(r["wkt"]) for r in rows])


def mosaic_pixel(vrt):
    """The pixel size in metres of a VRT's grid, from its GeoTransform (the RGB mosaic is minted on the grid of the four-band one)."""
    import re

    with open(vrt, encoding="utf-8") as fh:
        m = re.search(r"<GeoTransform>\s*[^,]+,\s*([^,]+),", fh.read())
    return abs(float(m.group(1)))


def rgb_mosaic_current(vrt):
    """Whether the RGB mosaic is there with three bands and the overview list its members share."""
    import re

    if not os.path.exists(vrt):
        return False
    with open(vrt, encoding="utf-8") as fh:
        xml = fh.read()
    return len(re.findall(r"<VRTRasterBand ", xml)) == 3 and "<OverviewList" in xml


def mint_rgb_mosaic(files, p):
    """`cogs/scale/naip_2024_rgb.vrt`: the red, green and blue of the 2024 files on the grid of `naip_2024.vrt`, black (0) as NoData,
    unless it is there already."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    if rgb_mosaic_current(p["rgb_mosaic"]):
        return p["rgb_mosaic"], False
    mint_vrt(files, out=p["rgb_mosaic"], resolution=mosaic_pixel(p["mosaic"]), nodata=0, bands=[1, 2, 3])
    return p["rgb_mosaic"], True


def high_frame(spark, path, jobs):
    """`(z, x, y, bytes)` of the jobs: each window read at its zoom's pixel size from the RGB mosaic `path`, `gbx_rst_xyzpyramid` for its zoom, rooted at its parent (the tiles of its margin are not rendered)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F
    from tiles import _raster as T

    parts = []
    # one frame per zoom: the read resolution of gbx_rst_fromfile is a literal of the call, as in tiles/_raster.pyramid_frame
    for res in sorted({j.res for j in jobs}):
        rows = [(f"{j.z}_{j.pz}_{j.px}_{j.py}", path, j.geom, j.z, j.z, j.pz, j.px, j.py) for j in jobs if j.res == res]
        df = spark.createDataFrame(rows, "job string, path string, geom string, zmin int, zmax int, pz int, px int, py int")
        df = df.repartition(max(1, len(rows)), "job").withColumn("tile", rx.rst_fromfile(F.col("path"), None, F.col("geom"), "EPSG:4326", res))
        out = rx.rst_xyzpyramid(df, "tile", "zmin", "zmax", "WEBP", TILE_SIZE, "bilinear", "auto", "pz", "px", "py")
        parts.append(out.select("z", "x", "y", "bytes"))
    frame = parts[0]
    for f in parts[1:]:
        frame = frame.unionByName(f)
    return T.only_format(frame, "WEBP")


def low_frame(spark, coarse):
    """z8-11 from the coarse picture, read whole at its own 38 m (a few megabytes)."""
    from tiles import _raster as T

    return T.pyramid_frame(spark, [T.Job(coarse, LOW[0], LOW[1], None, COARSE_RES_M, None)], fmt="WEBP")


def keep_aoi(spark, frame, aoi, zmin, zmax):
    from tiles import _terrain as X

    keys = spark.createDataFrame(sorted(X.tile_keys([aoi], zmin, zmax)), "z int, x int, y int")
    return frame.join(keys, ["z", "x", "y"], "left_semi")


def coarse(spark, c):
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    p = paths(c)
    aoi = aoi_s(spark, c)
    files = [r["path"] for r in spark.table(f"{c['catalog']}.{c['schema']}.scale_rasters").where("kind = 'naip' AND vintage = '2024'").select("path").collect()]
    if not files:
        raise SystemExit("scale_rasters has no 2024 NAIP. Fix: run the scale_rasters task first.")
    t0 = time.time()
    vrt, made = mint_rgb_mosaic(files, p)
    say(f"RGB MOSAIC {vrt}: {'minted' if made else 'is current: kept'} ({time.time() - t0:.0f}s)")
    if R.picture_is_current(p["coarse"], aoi.bounds, res=COARSE_RES_M):
        say(f"COARSE {p['coarse']} is current: kept")
        return p["coarse"]
    t0 = time.time()
    scratch = new_local_temp_dir("strata_naip_coarse_")
    try:
        work = f"{p['cogs']}/.work_naip_coarse"
        out = R.naip_picture(spark, files, aoi.bounds, p["cogs"], "naip_2024_rgb_38m", scratch, work, res=COARSE_RES_M, overviews=True)
        shutil.rmtree(work, ignore_errors=True)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    say(f"COARSE {out}: {os.path.getsize(out) / 1e6:.1f} MB from {len(files)} files at {COARSE_RES_M:g} m ({time.time() - t0:.0f}s)")
    return out


def pyramid(spark, c, part, parts):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write
    from pyspark.sql import functions as F
    from tiles import _raster as T

    p = paths(c)
    for need in (p["rgb_mosaic"], p["coarse"]):
        if not os.path.exists(need):
            raise SystemExit(f"{need} is not there. Fix: run scale_rasters and scale_naip_coarse first.")
    aoi = aoi_s(spark, c)
    mine = part_jobs(high_jobs(aoi), part, parts)
    by_z = {}
    for j in mine:
        by_z[j.z] = by_z.get(j.z, 0) + 1
    say(f"PYRAMID part {part} of {parts}: {len(mine)} jobs {dict(sorted(by_z.items()))}{' and z8-11 from the coarse picture' if part == 1 else ''}")
    t0 = time.time()
    stage = f"{c['catalog']}.{c['schema']}.{TABLE}_p{part}"
    scratch = f"{stage}_render"
    low = keep_aoi(spark, low_frame(spark, p["coarse"]), aoi, *LOW) if part == 1 else None
    tiles = T.render_batches(spark, mine, lambda batch: keep_aoi(spark, high_frame(spark, p["rgb_mosaic"], batch), aoi, *HIGH), scratch,
                             batches=BATCHES, say=say, label=f"PYRAMID part {part}", resume=True, extra_first=low)  # fmt: skip
    render_s = time.time() - t0
    t1 = time.time()
    rendered = spark.table(scratch).drop("_batch").withColumn("tileset", F.lit(TILESET))
    gbx_tiles_write(rendered, stage, mode="overwrite", tileset_col="tileset", payload_col="bytes", tile_type="webp")
    spark.sql(f"DROP TABLE IF EXISTS {scratch}")
    say(f"RENDER {tiles:,} tiles in {render_s:.0f}s ({render_s / max(tiles, 1):.3f} s/tile); WRITE {time.time() - t1:.0f}s")
    counts = {r["z"]: r["n"] for r in spark.table(stage).groupBy("z").agg(F.count("*").alias("n")).collect()}
    say(f"PYRAMID part {part}: {sum(counts.values()):,} tiles {dict(sorted(counts.items()))} in {stage} ({(time.time() - t0) / 60:.1f} min)")
    return counts


def publish(spark, c, parts):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles, gbx_tiles_write
    from tiles import _terrain as X

    p = paths(c)
    fq = f"{c['catalog']}.{c['schema']}"
    stages = [f"{fq}.{TABLE}_p{k}" for k in range(1, parts + 1)]
    missing = [s for s in stages if not spark.catalog.tableExists(s)]
    if missing:
        raise SystemExit(f"{missing} not there. Fix: run the scale_naip_pyramid parts first.")
    frame = spark.table(stages[0]).select("tileset", "z", "x", "y", "tile")
    for s in stages[1:]:
        frame = frame.unionByName(spark.table(s).select("tileset", "z", "x", "y", "tile"))
    t0 = time.time()
    meta = {"name": TILESET, "description": "NAIP 2024 aerial imagery over Loving and Ward counties to its native 0.6 m (z18)",
            "attribution": "USDA Farm Production and Conservation Business Center, NAIP"}  # fmt: skip
    gbx_tiles_write(frame, f"{fq}.{TABLE}", mode="overwrite", tileset_col="tileset", payload_col="tile", tile_type="webp", metadata=meta)
    n = spark.table(f"{fq}.{TABLE}").count()
    aoi = aoi_s(spark, c)
    want = len(X.tile_keys([aoi], LOW[0], HIGH[1]))
    say(f"TILES {TILESET}: {n:,} WebP tiles z{LOW[0]}-{HIGH[1]} in {fq}.{TABLE}, {want:,} meet AOI-S ({time.time() - t0:.0f}s)")
    if n < 0.99 * want:
        raise RuntimeError(f"{n} tiles written, {want} meet AOI-S. Fix: read the parts' logs for a window that gave no tiles.")
    os.makedirs(p["tiles"], exist_ok=True)
    path = f"{p['tiles']}/{TILESET}.pmtiles"
    t1 = time.time()
    gbx_tiles_to_pmtiles(spark, f"{fq}.{TABLE}", path, tileset=TILESET, metadata=meta)
    say(f"PMTILES {path}: {os.path.getsize(path) / 1e9:.2f} GB ({time.time() - t1:.0f}s)")
    from tiles import _raster as T

    T.publish_tiles_view(spark, c["catalog"], c["schema"])  # the view `tiles` reads this table too
    for s in stages:
        spark.sql(f"DROP TABLE IF EXISTS {s}")
    return n


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--step", required=True, choices=STEPS)
    ap.add_argument("--scale", default="hero", help=f"the tier: {', '.join(SCALES)}; hero does nothing")
    ap.add_argument("--part", type=int, default=1)
    ap.add_argument("--parts", type=int, default=PARTS)
    return ap.parse_args(argv)


def main(argv=None):
    ns = parse_args(argv)
    if ns.scale not in SCALES:
        raise SystemExit(f"unknown scale {ns.scale!r}. Fix: use one of {', '.join(SCALES)}.")
    if ns.scale == "hero":
        say(f"scale=hero: the AOI-S imagery step adds nothing ({ns.step} skipped). Fix: set the bundle variable scale to core to run it.")
        return 0
    from databricks.labs.gbx import register
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    register(spark)
    c = _config.cfg_from_args(ns)
    if ns.step == "coarse":
        coarse(spark, c)
    elif ns.step == "pyramid":
        pyramid(spark, c, ns.part, ns.parts)
    else:
        publish(spark, c, ns.parts)
    return 0


if __name__ == "__main__":
    _rc = main()
    if _rc:
        sys.exit(_rc)
