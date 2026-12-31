"""Every NAIP vintage over Lease A and its window, as web tiles to z16 for the app's timelapse: the `scale_timelapse_*` tasks of strata_lf_scale.

The window is `NAIP_BBOX` (the pad window around the hero lease, about 10 x 10 km), which spans the Texas-New Mexico line at 32 N.

Steps (`--step`):

1. `land`   every NAIP vintage over the window, cut to it at its native pixel size (`NaipDownloader.download`, the land task's
            call for the hero imagery), to `raw/scale/timelapse/<year>/`. Files already there and valid are kept.
2. `pictures` part k of 4: one slice per Texas vintage (2012 to 2024, every two years). A slice is that year's Texas files and the
            New Mexico files of the same year: both states image the quarter quads on the line, so a Texas flight covers the window. The RGB picture COG of each slice of the part by GeoBrix (`raster.naip_picture`, bands 1-3 by
            `gbx_rst_band` and `gbx_rst_frombands`, 0.6 m, the hero picture's calls), `cogs/scale/timelapse/naip_lease_a_<year>.cog`.
3. `tiles`  for each slice `gbx_rst_xyzpyramid` z12-16 as lossy WebP (sharded by z15 tile, the low zooms from the picture at 8 m), all slices in one tile
            table with a DATE time column: `scale_tiles_timelapse`, tileset `naip_lease_a`, time column `vintage` (the first of January of the year);
            and one tile series, `<volume>/tiles/naip_lease_a/<year>.pmtiles` for each slice and `series.json` as its root. The writer infers the
            period (`P2Y`: the vintages are every two years) and the tokens are the years.

    python tiles/scale_timelapse.py --step pictures --part 1 --parts 4 --scale core --catalog <c> --schema <s> --volume <v>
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
        if (spot / "tiles" / "_raster.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_raster.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import raster as R  # noqa: E402

STEPS = ("land", "pictures", "tiles")
PICTURE_PARTS = 4
SCALES = ("hero", "core", "core_all")
TILESET, TABLE, TIME_COL, VINTAGE_COL = "naip_lease_a", "scale_tiles_timelapse", "year", "vintage"  # TIME_COL is the input's year; the table keys by VINTAGE_COL
ZOOMS, PARENT, LOW_RES_M = (12, 16), 15, 8.0
# A parent window is read at the pixel size of the finest zoom, so a COG with overviews gives the 1.2 m one for z16 and not the 0.6 m pixels,
# and carries a margin of a z18 tile (130 m: some 60 z16 pixels, far past the warp's kernel); the tiles of the margin are not rendered.
READ_ZOOM, MARGIN_ZOOM = 16, 18


def say(msg):
    print(msg, flush=True)


def paths(c):
    root = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"
    return {"raw": f"{root}/raw/scale/timelapse", "cogs": f"{root}/cogs/scale/timelapse", "tiles": f"{root}/tiles"}


class Phases:
    """The wall time of each phase of a step, one `TIMING <phase>: <s>s (<total>s since the step began)` line each, so a run shows where its time went."""

    def __init__(self, clock=time.time):
        self.clock, self.t0 = clock, clock()
        self.last = self.t0

    def lap(self, name):
        now = self.clock()
        say(f"TIMING {name}: {now - self.last:.0f}s ({now - self.t0:.0f}s since the step began)")
        self.last = now


def with_vintage(frame):
    """The frame with its integer `year` replaced by the DATE `vintage`, the first of January of that year (`P1Y` steps, and the token is the year)."""
    from pyspark.sql import functions as F

    return frame.withColumn(VINTAGE_COL, F.make_date(TIME_COL, F.lit(1), F.lit(1))).drop(TIME_COL)


def series_summary(root):
    """What the series root says of its steps: `{tokens, period, unit, bytes}` with the size of each step's archive. A step the root names and the folder lacks fails with a Fix."""
    import json

    doc = json.loads(Path(f"{root}/series.json").read_text())["time"]
    sizes = {}
    for token in doc["tokens"]:
        archive = Path(f"{root}/{token}.pmtiles")
        if not archive.is_file():
            raise RuntimeError(f"{archive}: the root names step {token} and the archive is not there. Fix: run the scale_timelapse_tiles task again.")
        sizes[token] = archive.stat().st_size
    return {"tokens": list(doc["tokens"]), "period": doc.get("period"), "unit": doc.get("unit"), "bytes": sizes}


def slices(by_year_state):
    """`{texas_year: [files]}` from `{(year, state): [files]}`: each Texas vintage with the New Mexico files of the same year. At this
    window both states image the same quarter quads on the line, so a Texas flight covers the window by itself and a New Mexico flight
    of another year (2011) is left out rather than painted over it. A year with no Texas flight is no slice."""
    out = {}
    for y in sorted(y for y, st in by_year_state if st == "tx"):
        out[y] = sorted(by_year_state[(y, "tx")] + by_year_state.get((y, "nm"), []))
    return out


def land(c):
    from databricks.labs.gbx.sample import NaipDownloader
    from land.sources import NAIP_BBOX, NAIP_MAX_MPP, _spark

    spark = _spark()
    dl = NaipDownloader()
    found = dl.discover(NAIP_BBOX, spark=spark).select("year", "item_id").distinct().collect()
    years = sorted({int(r["year"]) for r in found if r["year"]})
    say(f"TIMELAPSE vintages over the window: {years}")
    t0 = time.time()
    for year in years:
        out = f"{paths(c)['raw']}/{year}"
        got = dl.download(NAIP_BBOX, out, year=year, max_mpp=NAIP_MAX_MPP, spark=spark).collect()
        bad = [r for r in got if not r.is_out_file_valid]
        if bad or not got:
            raise RuntimeError(f"NAIP {year}: {len(bad)} of {len(got)} files did not validate. Fix: run the land step again.")
        say(f"TIMELAPSE {year}: {len(got)} files, {sum(r['out_file_sz'] or 0 for r in got) / 1e9:.2f} GB ({time.time() - t0:.0f}s)")
    return years


STATE_RE = re.compile(r"(?:^|_)(tx|nm)_m_\d")  # the NAIP downloader names a file after its STAC item: image_<state>_m_<quad>...


def state_of(path):
    """`tx` or `nm` from the file's name (the STAC item it was cut from), or None."""
    m = STATE_RE.search(Path(path).name.lower())
    return m.group(1) if m else None


def files_by_year_state(raw):
    """`{(year, state): [files]}` of the landed NAIP, the state from each file's name. A file whose name gives none fails with a Fix."""
    from databricks.labs.gbx.ds._listing import list_files

    out = {}
    for f in list_files(raw, r".*\.tiff?$", raise_on_empty=False) if os.path.isdir(raw) else []:
        year, state = int(Path(f).relative_to(raw).parts[0]), state_of(f)
        if state is None:
            raise RuntimeError(f"{f}: no state in the name. Fix: land the timelapse again (the downloader names files image_<state>_m_...).")
        out.setdefault((year, state), []).append(f)
    return out


def picture_ok(cog, bounds):
    """Whether a slice's picture COG is there and on the window's 0.6 m grid to within 3 pixels. `raster.picture_is_current` allows 1,
    and a picture of the window comes out 2 pixels wider and 1 taller (the chunks reach one pixel past their edges); it is the same
    picture, so it is kept rather than made again."""
    import rasterio

    if not os.path.exists(cog):
        return False
    transform, width, height = R._grid(bounds, R.UTM, R.NAIP_RES_M)
    with rasterio.open(cog) as s:
        t = s.transform
        return abs(t.a - R.NAIP_RES_M) < 1e-6 and abs(t.c - transform.c) < 3 * R.NAIP_RES_M and abs(t.f - transform.f) < 3 * R.NAIP_RES_M and \
            abs(s.width - width) <= 3 and abs(s.height - height) <= 3


def part_years(years, part, parts):
    """The slice years of part `part` (from 1) of `parts`: every `parts`-th year, so the parts take about as many pictures each."""
    if not 1 <= part <= parts:
        raise SystemExit(f"part {part} of {parts} does not exist. Fix: use --part 1 to {parts}.")
    return sorted(years)[part - 1 :: parts]


def pictures(spark, c, part, parts):
    """The RGB picture COG of each slice of the part (`raster.naip_picture`), kept when it is current."""
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from land.sources import NAIP_BBOX

    p = paths(c)
    os.makedirs(p["cogs"], exist_ok=True)
    groups = slices(files_by_year_state(p["raw"]))
    if not groups:
        raise SystemExit(f"no NAIP under {p['raw']}. Fix: run the scale_timelapse_land task first.")
    mine = part_years(groups, part, parts)
    say(f"TIMELAPSE pictures part {part} of {parts}: {mine} of {sorted(groups)}")
    scratch = new_local_temp_dir("strata_timelapse_")
    try:
        for year in mine:
            t0 = time.time()
            name, files = f"naip_lease_a_{year}", groups[year]
            cog = f"{p['cogs']}/{name}.cog"
            if picture_ok(cog, NAIP_BBOX):
                say(f"TIMELAPSE {year}: {cog} is current: kept")
                continue
            work = f"{p['cogs']}/.work_{name}"
            R.naip_picture(spark, files, NAIP_BBOX, p["cogs"], name, scratch, work)
            shutil.rmtree(work, ignore_errors=True)
            say(f"TIMELAPSE {year}: picture {cog} ({os.path.getsize(cog) / 1e6:.0f} MB) from {len(files)} files ({time.time() - t0:.0f}s)")
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return mine


def tiles(spark, c):
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles, gbx_tiles_write
    from land.sources import NAIP_BBOX
    from pyspark.sql import functions as F
    from tiles import _raster as T

    phases = Phases()
    p = paths(c)
    os.makedirs(p["cogs"], exist_ok=True)
    os.makedirs(p["tiles"], exist_ok=True)
    groups = slices(files_by_year_state(p["raw"]))
    if not groups:
        raise SystemExit(f"no NAIP under {p['raw']}. Fix: run the scale_timelapse_land task first.")
    say(f"TIMELAPSE slices: { {y: len(fs) for y, fs in groups.items()} }")
    fq = f"{c['catalog']}.{c['schema']}"
    table = f"{fq}.{TABLE}"
    scratch = new_local_temp_dir("strata_timelapse_")
    frames = []
    try:
        for year, files in groups.items():
            t0 = time.time()
            name = f"naip_lease_a_{year}"
            cog = f"{p['cogs']}/{name}.cog"
            if not picture_ok(cog, NAIP_BBOX):
                raise SystemExit(f"{cog} is missing or not of the window. Fix: run the scale_timelapse_pictures parts first.")
            jobs = T.shard_jobs(cog, T.raster_bounds(cog), ZOOMS[0], ZOOMS[1], PARENT, LOW_RES_M, buffer_zoom=MARGIN_ZOOM, read_zoom=READ_ZOOM)
            frames.append(T.pyramid_frame(spark, jobs, fmt="WEBP").withColumn(TIME_COL, F.lit(int(year))))
            say(f"TIMELAPSE {year}: picture {cog} ({os.path.getsize(cog) / 1e6:.0f} MB, {len(files)} files), {len(jobs)} pyramid jobs ({time.time() - t0:.0f}s)")
        frame = frames[0]
        for f in frames[1:]:
            frame = frame.unionByName(f)
        frame = with_vintage(frame)
        meta = {"name": TILESET, "description": "NAIP aerial imagery of every Texas flight 2012-2024 over the hero lease's window, one slice a year",
                "attribution": "USDA Farm Production and Conservation Business Center, NAIP"}  # fmt: skip
        phases.lap("plan (the slices, the pyramid jobs of every year)")

        def write(df):
            return gbx_tiles_write(df, table, mode="overwrite", time_col=VINTAGE_COL, tileset_col="tileset", payload_col="bytes",
                                   tile_type="webp", metadata=meta)  # fmt: skip

        done = T.render_then_write(spark, frame.withColumn("tileset", F.lit(TILESET)), f"{table}_render", write)
        say(f"RENDER {done.tiles:,} tiles in {done.render_s:.0f}s ({done.render_s_per_tile:.3f} s/tile); WRITE {done.write_s:.0f}s")
        phases.lap("render and write")
        counts = {r["year"]: r["n"] for r in spark.table(table).groupBy(F.year(VINTAGE_COL).alias("year")).agg(F.count("*").alias("n")).collect()}
        say(f"TILES {TILESET}: {sum(counts.values()):,} WebP tiles z{ZOOMS[0]}-{ZOOMS[1]} in {table}, per year {dict(sorted(counts.items()))}")
        phases.lap("counts")
        root = f"{p['tiles']}/{TILESET}"
        t0 = time.time()
        gbx_tiles_to_pmtiles(spark, table, root, time="all", tileset=TILESET, metadata=meta)
        export_s = time.time() - t0
        phases.lap("series export")
        got = series_summary(root)
        say(f"SERIES {root}/series.json: {len(got['tokens'])} steps {got['tokens']}, period {got['period']}, unit {got['unit']}")
        say(f"SERIES export {export_s:.0f}s for {len(got['tokens'])} steps in one write ({export_s / len(got['tokens']):.1f} s a step); "
            f"bytes per step {', '.join(f'{k} {v / 1e6:.1f} MB' for k, v in got['bytes'].items())}")
        T.publish_tiles_view(spark, c["catalog"], c["schema"])  # the view `tiles` reads this table too, a tileset for each year
        phases.lap("view publish")
        return counts
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--step", required=True, choices=STEPS)
    ap.add_argument("--scale", default="hero", help=f"the tier: {', '.join(SCALES)}; hero does nothing")
    ap.add_argument("--part", type=int, default=1)
    ap.add_argument("--parts", type=int, default=PICTURE_PARTS)
    return ap.parse_args(argv)


def main(argv=None):
    ns = parse_args(argv)
    if ns.scale not in SCALES:
        raise SystemExit(f"unknown scale {ns.scale!r}. Fix: use one of {', '.join(SCALES)}.")
    if ns.scale == "hero":
        say(f"scale=hero: the timelapse adds nothing ({ns.step} skipped). Fix: set the bundle variable scale to core to run it.")
        return 0
    c = _config.cfg_from_args(ns)
    if ns.step == "land":
        land(c)
        return 0
    if ns.step == "pictures":
        from databricks.labs.gbx import register
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()
        register(spark)
        pictures(spark, c, ns.part, ns.parts)
        return 0
    from databricks.labs.gbx import register
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    register(spark)
    tiles(spark, c)
    return 0


if __name__ == "__main__":
    _rc = main()
    if _rc:
        sys.exit(_rc)
