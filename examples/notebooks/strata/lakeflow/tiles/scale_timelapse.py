"""Every NAIP vintage over Lease A and its window, as web tiles to z16 for the app's timelapse: the `scale_timelapse_*` tasks of strata_lf_scale.

The window is `NAIP_BBOX` (the pad window around the hero lease, about 10 x 10 km), which spans the Texas-New Mexico line at 32 N.

Steps (`--step`):

1. `land`   every NAIP vintage over the window, cut to it at its native pixel size (`NaipDownloader.download`, the land task's
            call for the hero imagery), to `raw/scale/timelapse/<year>/`. Files already there and valid are kept.
2. `pictures` part k of 4: one slice per Texas vintage (2012 to 2024, every two years). A slice is that year's Texas files and the
            New Mexico files of the same year, or of the year before when New Mexico flew then (2011 for 2012), so each slice covers
            the whole window. The RGB picture COG of each slice of the part by GeoBrix (`raster.naip_picture`, bands 1-3 by
            `gbx_rst_band` and `gbx_rst_frombands`, 0.6 m, the hero picture's calls), `cogs/scale/timelapse/naip_lease_a_<year>.cog`.
3. `tiles`  for each slice `gbx_rst_xyzpyramid` z12-16 as lossy WebP (sharded by z15 tile, the low zooms from the picture at 8 m), all slices in one tile
            table with a time column: `scale_tiles_timelapse`, tileset `naip_lease_a`, time column `year`; and one PMTiles archive per
            slice, `<volume>/tiles/naip_lease_a_<year>.pmtiles`.

    python tiles/scale_timelapse.py --step pictures --part 1 --parts 4 --scale core --catalog <c> --schema <s> --volume <v>
"""

import argparse
import os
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
TILESET, TABLE, TIME_COL = "naip_lease_a", "scale_tiles_timelapse", "year"
ZOOMS, PARENT, LOW_RES_M = (12, 16), 15, 8.0
NM_BACK = 1  # a New Mexico flight this many years before a Texas one fills the slice (2011 for 2012)


def say(msg):
    print(msg, flush=True)


def paths(c):
    root = f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"
    return {"raw": f"{root}/raw/scale/timelapse", "cogs": f"{root}/cogs/scale/timelapse", "tiles": f"{root}/tiles"}


def slices(by_year_state):
    """`{texas_year: [files]}` from `{(year, state): [files]}`: a Texas vintage and the New Mexico one of its year, or of the year
    before (`NM_BACK`), so a slice covers both sides of the state line. A New Mexico flight no Texas one pairs with is left out."""
    tx = sorted(y for y, st in by_year_state if st == "tx")
    out = {}
    for y in tx:
        nm = next((by_year_state[(n, "nm")] for n in (y, y - NM_BACK) if (n, "nm") in by_year_state), [])
        out[y] = sorted(by_year_state[(y, "tx")] + nm)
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


def files_by_year_state(raw):
    """`{(year, state): [files]}` of the landed NAIP. At this window the state line is the 32nd parallel and a quarter quad lies on one
    side of it, so a file whose centre is north of 32 N is New Mexico's."""
    from databricks.labs.gbx.ds._listing import list_files

    out = {}
    for f in list_files(raw, r".*\.tiff?$", raise_on_empty=False) if os.path.isdir(raw) else []:
        year = int(Path(f).relative_to(raw).parts[0])
        out.setdefault((year, "nm" if _north_of_line(f) else "tx"), []).append(f)
    return out


def _north_of_line(path, line_lat=32.0):
    """Whether a file lies north of 32 N (New Mexico at this window): the centre of its bounds in EPSG:4326."""
    import rasterio
    from rasterio.warp import transform_bounds

    with rasterio.open(path) as s:
        w, so, e, n = transform_bounds(s.crs, "EPSG:4326", *s.bounds)
    return (so + n) / 2 > line_lat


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
            if R.picture_is_current(cog, NAIP_BBOX):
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
            if not R.picture_is_current(cog, NAIP_BBOX):
                raise SystemExit(f"{cog} is missing or not of the window. Fix: run the scale_timelapse_pictures parts first.")
            jobs = T.shard_jobs(cog, T.raster_bounds(cog), ZOOMS[0], ZOOMS[1], PARENT, LOW_RES_M)
            frames.append(T.pyramid_frame(spark, jobs, fmt="WEBP").withColumn(TIME_COL, F.lit(int(year))))
            say(f"TIMELAPSE {year}: picture {cog} ({os.path.getsize(cog) / 1e6:.0f} MB, {len(files)} files), {len(jobs)} pyramid jobs ({time.time() - t0:.0f}s)")
        frame = frames[0]
        for f in frames[1:]:
            frame = frame.unionByName(f)
        meta = {"name": TILESET, "description": "NAIP aerial imagery of every Texas flight 2012-2024 over the hero lease's window, one slice a year",
                "attribution": "USDA Farm Production and Conservation Business Center, NAIP"}  # fmt: skip
        t1 = time.time()
        gbx_tiles_write(frame.withColumn("tileset", F.lit(TILESET)), table, mode="overwrite", time_col=TIME_COL, tileset_col="tileset",
                        payload_col="bytes", tile_type="webp", metadata=meta)  # fmt: skip
        counts = {r[TIME_COL]: r["n"] for r in spark.table(table).groupBy(TIME_COL).agg(F.count("*").alias("n")).collect()}
        say(f"TILES {TILESET}: {sum(counts.values()):,} WebP tiles z{ZOOMS[0]}-{ZOOMS[1]} in {table}, per year {dict(sorted(counts.items()))} ({time.time() - t1:.0f}s)")
        for year in groups:
            path = f"{p['tiles']}/{TILESET}_{year}.pmtiles"
            gbx_tiles_to_pmtiles(spark, table, path, time=int(year), tileset=TILESET, metadata={**meta, "name": f"{TILESET}_{year}"})
            say(f"PMTILES {path}: {os.path.getsize(path) / 1e6:.1f} MB")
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
