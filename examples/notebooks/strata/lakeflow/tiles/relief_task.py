"""Shaded relief and remote-sensing views of the leases: the `relief_tiles` and `rs_tiles` tasks of the strata_lf job.

GeoBrix does every pixel (`tiles/_relief.py`); the numpy in `tiles/_relief_oracle.py` only checks. Steps (`--steps`, default all;
`--layers` picks the tilesets, default all of `_relief.LAYERS`):

1. `dem1m`    the 3DEP 1 m tiles over the escarpment window (`ESCARPMENT_NAIP_BBOX`: Lease B and the 10 km ring of its pad) to
              `raw/dem1m_escarpment/` (`DemDownloader.download_1m`; a tile on the Volume is kept). Only for `relief` and `relief_naip`.
2. `derive`   a COG for each layer and window under `<volume>/cogs/relief/`: the relief of the 1 m DEM and of the 10 m basin DEM
              (`gbx_rst_hillshade` multidirectional times `gbx_rst_color_relief`, by `gbx_rst_mapalgebra`), the NAIP drape (the 2024
              picture of `raster_tiles` times the hillshade), and for each NAIP vintage over Lease A's pad window and the escarpment
              window the false-colour infrared (bands 4, 1, 2, stretched) and the NDVI ramp (`gbx_rst_ndvi`, `gbx_rst_color_relief`).
3. `tiles`    WebP web tiles of each layer in `tiles_webp` (`gbx_rst_xyzpyramid` by parent tile, `gbx_tiles_write`), with a count
              of the tiles that meet each raster.
4. `publish`  `<volume>/tiles/<layer>.pmtiles` and the table `raster_layers`: one row for each layer with its GeoBrix call.
5. `check`    fails the task unless the hillshade and the relief agree with the oracle on a sample of Lease B, each CIR band follows
              its NAIP band (4, 1, 2), the NDVI lies in [-1, 1] and agrees with the oracle, and no tile inside a lease is empty.

    python tiles/relief_task.py --catalog <catalog> --schema <schema> --volume <volume> [--layers relief,relief_naip] [--steps ...]
"""

import argparse
import json
import os
import shutil
import sys
import time
from pathlib import Path


def _add_bundle_dirs():
    """Put the bundle folder and its `transformations` folder on sys.path (a job task may have no `__file__`)."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "tiles" / "_relief.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_relief.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import raster as R  # noqa: E402
from _bronze import fq  # noqa: E402
from land.sources import ESCARPMENT_AOI_WKT, ESCARPMENT_NAIP_BBOX, HERO_AOI_WKT  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _raster as T  # noqa: E402
from tiles import _relief as RL  # noqa: E402

STEPS = ("dem1m", "derive", "tiles", "publish", "check")
DEM1M_LAYERS = ("relief", "relief_naip")
# the two windows of the NAIP views: name -> (box in EPSG:4326, the lease inside it). Each lease and RS_MARGIN_M around it: the
# z10-16 views frame a lease, and a window of the lease, not of the flight, follows a lease that moves.
RS_MARGIN_M = 1000.0
WINDOWS = {
    "lease_a": (RL.bbox_4326(RL.utm_box(HERO_AOI_WKT, RS_MARGIN_M)), HERO_AOI_WKT),
    "lease_b": (RL.bbox_4326(RL.utm_box(ESCARPMENT_AOI_WKT, RS_MARGIN_M)), ESCARPMENT_AOI_WKT),
}
LEASE_OF_LAYER = {"relief": ("lease_b",), "relief_naip": ("lease_b",), "relief_basin": ("lease_a", "lease_b"), "lrm": ("lease_a",), "lrm_naip": ("lease_a",)}
LRM_LAYERS = ("lrm", "lrm_naip")


def say(msg):
    print(msg, flush=True)


def box_wkt(b):
    return "POLYGON(({0} {1}, {2} {1}, {2} {3}, {0} {3}, {0} {1}))".format(*b)


def res_of(path):
    import rasterio

    with rasterio.open(path) as s:
        return round(abs(s.res[0]), 3)


def comment(spark, table, text):
    spark.sql(f"COMMENT ON TABLE {table} IS '{text.replace(chr(39), chr(39) * 2)}'")


def dirs(c):
    p = _config.paths_from(c)
    root = os.path.dirname(p["raw_dir"])
    return {"raw": p["raw_dir"], "cogs": f"{root}/cogs", "out": f"{root}/cogs/relief", "tiles": p["tiles_dir"]}


def tifs(folder):
    from databricks.labs.gbx.ds._listing import list_files

    return list_files(folder, r".*\.tiff?$", recursive=True, raise_on_empty=False) if os.path.isdir(folder) else []


def by_year(folder):
    """`{year: [files]}` of the NAIP files under `folder/<year>/`."""
    out = {}
    for f in tifs(folder):
        y = R.vintage_of(f)
        if y is not None:
            out.setdefault(int(y), []).append(f)
    return out


def naip_vintages(raw):
    """`{window: {year: files}}` of the two NAIP windows: Lease A's pad window (the oldest flight of the change act and the newest
    of `naip`) and the escarpment window (both flights of the change act). Both windows must have the years of the layers."""
    pad_old, pad_new = by_year(f"{raw}/naip_change/pad_window"), by_year(f"{raw}/naip")
    esc = by_year(f"{raw}/naip_change/escarpment")
    out = {"lease_a": {}, "lease_b": {}}
    if pad_old:
        out["lease_a"][min(pad_old)] = sorted(pad_old[min(pad_old)])
    if pad_new:
        out["lease_a"][max(pad_new)] = sorted(pad_new[max(pad_new)])
    for y in (min(esc), max(esc)) if esc else ():
        out["lease_b"][y] = sorted(esc[y])
    want = {int(n.split("_")[1]) for n in (lay.name for lay in RL.LAYERS) if n.startswith(("cir_", "ndvi_"))}
    for w, years in out.items():
        if set(years) != want:
            raise RuntimeError(f"the NAIP of {w} has the vintages {sorted(years)}, not {sorted(want)}. Fix: run the land task for naip and naip_change (land_force=true).")
    return out


# --- 1. the 1 m DEM ---------------------------------------------------------------------------------------------------------


def lrm_bbox():
    """Lease A and `LRM_MARGIN_M` around it, as an EPSG:4326 box: the area of the local relief layers."""
    return RL.bbox_4326(RL.utm_box(HERO_AOI_WKT, RL.LRM_MARGIN_M))


def land_dem1m(c, folder="dem1m_escarpment", bbox=ESCARPMENT_NAIP_BBOX, states=("TX",), force=False):
    """The 3DEP 1 m tiles over a box, whole, on the Volume (GeoBrix's downloader; a re-run fetches what is missing). Lease A
    straddles the Texas-New Mexico line, so its box takes a tile of each state's project in the squares on the line."""
    from databricks.labs.gbx.sample import DemDownloader

    out = f"{dirs(c)['raw']}/{folder}"
    t0 = time.time()
    rows = DemDownloader().download_1m(list(bbox), out, workers=4, force=force, remove_superseded=True, s3_fallback_states=tuple(states)).collect()
    files = tifs(out)
    say(f"DEM1M {out}: {len(rows)} tiles in the manifest, {len(files)} files, {sum(os.path.getsize(f) for f in files) / 1e9:.2f} GB ({time.time() - t0:.0f}s)")
    if not files:
        raise RuntimeError(f"no 3DEP 1 m tile landed in {out}. Fix: read the downloader's message above, then run the dem1m step again.")
    return files


# --- 2. the COGs ------------------------------------------------------------------------------------------------------------


def windows_in(path, box_utm):
    """The `(col, row, width, height)` windows of `R.grid_windows` over the raster at `path` that meet `box_utm`."""
    import rasterio

    with rasterio.open(path) as s:
        t, w, h = s.transform, s.width, s.height
    keep = []
    for col, row, ww, hh in R.grid_windows(w, h):
        x0, y1 = t.c + col * t.a, t.f + row * t.e
        x1, y0 = x0 + ww * t.a, y1 + hh * t.e
        if x0 < box_utm[2] and x1 > box_utm[0] and y0 < box_utm[3] and y1 > box_utm[1]:
            keep.append((col, row, ww, hh))
    return keep


def escarpment_box_utm():
    from rasterio.warp import transform_bounds

    return transform_bounds("EPSG:4326", RL.UTM, *ESCARPMENT_NAIP_BBOX, densify_pts=21)


def escarpment_picture(cogs):
    """The newest NAIP picture over the escarpment window that `raster_tiles` made; refused if it is of an earlier window."""
    found = sorted(p for p in (os.listdir(cogs) if os.path.isdir(cogs) else []) if p.startswith("naip_") and p.endswith("_rgb_escarpment.cog"))
    if not found:
        raise RuntimeError("no NAIP picture of the escarpment under cogs/. Fix: run raster_tiles (derive) first.")
    path = f"{cogs}/{found[-1]}"
    if not R.picture_is_current(path, ESCARPMENT_NAIP_BBOX):
        raise RuntimeError(f"{path} is not on the escarpment window {ESCARPMENT_NAIP_BBOX} (made for an earlier one). Fix: run raster_tiles (derive) again.")
    return path


def cog_name(layer, window=None):
    fixed = {"relief": "relief_1m_escarpment", "relief_naip": "relief_naip_1m_escarpment", "relief_basin": "relief_10m_basin", "lrm": "lrm_1m_lease_a", "lrm_naip": "lrm_naip_1m_lease_a"}
    return fixed.get(layer) or f"{layer}_{window}"


def lease_a_picture(cogs):
    """The newest NAIP picture over Lease A's pad window that `raster_tiles` made (`naip_<year>_rgb.cog`)."""
    found = sorted(p for p in (os.listdir(cogs) if os.path.isdir(cogs) else []) if p.startswith("naip_") and p.endswith("_rgb.cog"))
    if not found:
        raise RuntimeError("no NAIP picture of the pad window under cogs/. Fix: run raster_tiles (derive) first.")
    return f"{cogs}/{found[-1]}"


def cores(path, windows, margin_m):
    """`[(row_off, col_off, core_wkt, read_wkt)]` of `windows` on the raster at `path`: each window's own part of the grid (the
    overlap with a neighbour is split at its middle) and that part grown by `margin_m`, both UTM polygons. Clipping each tile to
    its own part makes tiles that meet with no overlap, so a result that is not the same in two tiles' margins leaves no seam."""
    import rasterio

    with rasterio.open(path) as s:
        t, width, height = s.transform, s.width, s.height
    grid = R.grid_windows(width, height)
    cols = sorted({(w[0], w[0] + w[2]) for w in grid})
    rows = sorted({(w[1], w[1] + w[3]) for w in grid})

    def parts(spans, size):
        out = {}
        for i, (a, b) in enumerate(spans):
            lo = a if i == 0 else (a + spans[i - 1][1]) // 2
            hi = b if i == len(spans) - 1 else (spans[i + 1][0] + b) // 2
            out[a] = (lo, min(hi, size))
        return out

    pc, pr = parts(cols, width), parts(rows, height)
    out = []
    for col, row, _w, _h in windows:
        (c0, c1), (r0, r1) = pc[col], pr[row]
        x0, x1 = t.c + c0 * t.a, t.c + c1 * t.a
        y1, y0 = t.f + r0 * t.e, t.f + r1 * t.e
        m = margin_m
        out.append((row, col, box_wkt((x0, y0, x1, y1)), box_wkt((x0 - m, y0 - m, x1 + m, y1 + m))))
    return out


def core_tiles(spark, src, out_dir, name, op, windows, margin_m, partitions=128):
    """`op(piece, read_wkt)` on the windows of `src` (read by `raster_gbx` as virtual tiles), each clipped to its own part of the
    grid (`cores`) by `gbx_rst_clip` and written by `gtiff_gbx` as `<name>_r<row>_c<col>.tif`. Returns the paths."""
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._listing import list_files
    from databricks.labs.gbx.rasterx import functions as rx

    manager.register_sources(spark, only=["gtiff_gbx", "raster_gbx"])
    os.makedirs(out_dir, exist_ok=True)
    src_df = spark.read.format("raster_gbx").option("virtualTiles", "true").option("windows", json.dumps([[int(v) for v in w] for w in windows])).load(src)
    pieces = src_df.select(F.col("tile").alias("piece"), F.col("tile.window.row_off").alias("r"), F.col("tile.window.col_off").alias("c"))
    parts = spark.createDataFrame(cores(src, windows, margin_m), "r long, c long, core string, readw string")
    out = pieces.join(parts, ["r", "c"]).repartition(min(partitions, max(1, len(windows))), "r", "c").select(
        F.format_string(f"{name}_r%05d_c%05d", F.col("r"), F.col("c")).alias("source"),
        rx.rst_clip(op(F.col("piece"), F.col("readw")), F.col("core"), F.lit(False), F.lit(RL.UTM)).alias("tile"))
    out.where(F.col("tile").isNotNull()).write.format("gtiff_gbx").option("nameCol", "source").mode("overwrite").save(out_dir)
    paths = list_files(out_dir, r".*\.tiff?$", raise_on_empty=False)
    if len(paths) != len(windows):
        raise RuntimeError(f"{name}: {len(paths)} of {len(windows)} tiles written. Fix: read the job log for the tile's error.")
    return paths


def derive_lrm(spark, c, names, have, scratch):
    """The local relief COGs of Lease A: the 1 m DEM's smooth on a `LRM_SMOOTH_M` grid (`R.grid_warp`, average), then each tile
    of the DEM less it, coloured, times its hillshade, bare and over the NAIP picture, each clipped to its own part (`core_tiles`)."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt

    d = dirs(c)
    files = tifs(f"{d['raw']}/dem1m_lease_a")
    if not files:
        raise RuntimeError("no 1 m DEM under raw/dem1m_lease_a. Fix: run the dem1m step with an lrm layer.")
    vrt = mint_vrt(files, out=f"{d['out']}/dem1m_lease_a.vrt")
    box = RL.utm_box(HERO_AOI_WKT, RL.LRM_MARGIN_M)
    smooth_name = f"lrm_smooth_{int(RL.LRM_SMOOTH_M)}m"
    smooth = have(smooth_name)
    if not smooth:
        t0 = time.time()
        work = f"{d['out']}/.work_{smooth_name}"
        smooth = R.grid_warp(spark, vrt, lrm_bbox(), d["out"], smooth_name, scratch, work, RL.LRM_SMOOTH_M, resampling="average", as_float=True, chunk=64)
        shutil.rmtree(work, ignore_errors=True)
        say(f"COG {smooth}: the {RL.LRM_SMOOTH_M:g} m smooth of {len(files)} 1 m tiles ({time.time() - t0:.0f}s)")
    wins = windows_in(vrt, box)
    margin = 3 * RL.LRM_SMOOTH_M
    say(f"LRM VRT {vrt}: {len(files)} tiles, {len(wins)} windows meet Lease A and {RL.LRM_MARGIN_M:g} m around it")
    made = {}
    pic = lease_a_picture(d["cogs"]) if "lrm_naip" in names else None
    for name in [n for n in LRM_LAYERS if n in names]:
        cog = cog_name(name)
        if not have(cog):
            t0 = time.time()
            tiles_dir = f"{d['out']}/.tiles_{cog}"
            shutil.rmtree(tiles_dir, ignore_errors=True)
            k = 0 if name == "lrm" else 1
            paths = core_tiles(spark, vrt, tiles_dir, cog, lambda p, r, k=k: RL.lrm_ops(p, smooth, r, pic if k else None)[k], wins, margin)
            R.mosaic_to_cog(paths, d["out"], cog, scratch)
            shutil.rmtree(tiles_dir, ignore_errors=True)
            say(f"COG {cog}: {os.path.getsize(f'{d['out']}/{cog}.cog') / 1e6:.0f} MB from {len(paths)} tiles ({time.time() - t0:.0f}s)")
        made[name] = {"paths": [f"{d['out']}/{cog}.cog"], "call": RL.lrm_call(vrt, smooth, pic if name == "lrm_naip" else None), "legend": RL.LRM_LEGEND}
    return made


def derive(spark, c, names, force=False):
    """Make the COG of each layer (`cog_name`); return `{layer: {"paths": [...], "call": text}}`."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    d = dirs(c)
    os.makedirs(d["out"], exist_ok=True)
    made = {}
    scratch = new_local_temp_dir("strata_relief_")

    def have(name):
        p = f"{d['out']}/{name}.cog"
        return p if (os.path.exists(p) and not force) else None

    def terrain(name, source, op, **kw):
        if have(name):
            say(f"COG {name}: kept")
            return have(name)
        t0 = time.time()
        tiles_dir = f"{d['out']}/.tiles_{name}"
        shutil.rmtree(tiles_dir, ignore_errors=True)
        paths = R.terrain_tiles(spark, source, tiles_dir, name, op, **kw)
        say(f"{name}: {len(paths)} tiles written ({time.time() - t0:.0f}s)")
        out = R.mosaic_to_cog(paths, d["out"], name, scratch)
        shutil.rmtree(tiles_dir, ignore_errors=True)
        say(f"COG {out}: {os.path.getsize(out) / 1e6:.0f} MB ({time.time() - t0:.0f}s)")
        return out

    try:
        if set(names) & set(DEM1M_LAYERS):
            files = tifs(f"{d['raw']}/dem1m_escarpment")
            if not files:
                raise RuntimeError("no 1 m DEM under raw/dem1m_escarpment. Fix: run the dem1m step.")
            vrt = mint_vrt(files, out=f"{d['out']}/dem1m_escarpment.vrt")
            wins = windows_in(vrt, escarpment_box_utm())
            say(f"DEM1M VRT {vrt}: {len(files)} tiles, {len(wins)} windows of {R.TERRAIN_TILE} pixels meet the escarpment window")
            if "relief" in names:
                made["relief"] = {"paths": [terrain(cog_name("relief"), vrt, RL.relief_op, by_reader=True, windows=wins, partitions=128)], "call": RL.relief_call(vrt)}
            if "relief_naip" in names:
                pic = escarpment_picture(d["cogs"])
                made["relief_naip"] = {"paths": [terrain(cog_name("relief_naip"), vrt, RL.drape_op(pic, RL.PRODUCT_RES_M), by_reader=True, windows=wins, partitions=128)],
                                       "call": RL.drape_call(vrt, pic, RL.PRODUCT_RES_M)}
        if "relief_basin" in names:
            dem = f"{d['cogs']}/dem_10m.cog"
            made["relief_basin"] = {"paths": [terrain(cog_name("relief_basin"), dem, RL.relief_op)], "call": RL.relief_call(dem)}
        if set(names) & set(LRM_LAYERS):
            made.update(derive_lrm(spark, c, names, have, scratch))
        rs = [n for n in names if n.startswith(("cir_", "ndvi_"))]
        if rs:
            vint = naip_vintages(d["raw"])
            for n in rs:
                kind, year = n.split("_")[0], int(n.split("_")[1])
                stretch = cir_stretch(spark, vint, year, d["out"]) if kind == "cir" else None
                paths, calls = [], []
                for w, (bbox, _lease) in WINDOWS.items():
                    files = vint[w][year]
                    name = cog_name(n, w)
                    op = RL.cir_op(stretch) if kind == "cir" else RL.ndvi_op
                    if not have(name):
                        t0 = time.time()
                        work = f"{d['out']}/.work_{name}"
                        R.naip_picture(spark, files, bbox, d["out"], name, scratch, work, res=RL.PRODUCT_RES_M, make=op)
                        shutil.rmtree(work, ignore_errors=True)
                        say(f"COG {name}: {os.path.getsize(f'{d['out']}/{name}.cog') / 1e6:.0f} MB from {len(files)} files ({time.time() - t0:.0f}s)")
                    else:
                        say(f"COG {name}: kept")
                    paths.append(f"{d['out']}/{name}.cog")
                    vrt = f"<mint_vrt of the {year} NAIP of {w}, {len(files)} files>"
                    calls.append(f"{w}: " + (RL.cir_call(vrt, stretch) if kind == "cir" else RL.ndvi_call(vrt)))
                made[n] = {"paths": paths, "call": " | ".join(calls), "stretch": stretch}
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return made


HIST_GRID = 5  # the CIR stretch reads a 5 x 5 grid of squares of each window
HIST_SQUARE_M = 600.0  # each square at the flight's own pixel: 600 m at 0.3 m is 2000 x 2000 x 4 bands, 16 MB, under a task's read cap


def hist_squares(bbox, n=HIST_GRID, side=HIST_SQUARE_M):
    """`n` x `n` squares (UTM WKT) spread evenly over a window (EPSG:4326 box): the sample the CIR stretch is taken from."""
    from rasterio.warp import transform_bounds

    x0, y0, x1, y1 = transform_bounds("EPSG:4326", RL.UTM, *bbox, densify_pts=21)
    h = side / 2
    out = []
    for i in range(n):
        for j in range(n):
            cx, cy = x0 + (i + 0.5) * (x1 - x0) / n, y0 + (j + 0.5) * (y1 - y0) / n
            out.append(box_wkt((cx - h, cy - h, cx + h, cy + h)))
    return out


def cir_stretch(spark, vint, year, out_dir):
    """`{band: (lo, hi)}` of the CIR bands of one vintage: the 2nd and 98th percentiles of each band over both windows, from
    `gbx_rst_histogram` of a grid of squares of each window read at the flight's own pixel (a NAIP VRT has no overviews, and a
    whole window is over a task's read cap). Kept in `<out>/cir_<year>_stretch.json`."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.rasterx import functions as rx

    keep = f"{out_dir}/cir_{year}_stretch.json"
    rows = []
    for w, (bbox, _lease) in WINDOWS.items():
        groups = {}
        for f in vint[w][year]:
            groups.setdefault(res_of(f), []).append(f)
        for res, files in sorted(groups.items()):
            vrt = mint_vrt(sorted(files), out=f"{out_dir}/.hist_{year}_{w}_{res:g}m.vrt")
            rows += [(vrt, sq) for sq in hist_squares(bbox)]
    df = spark.createDataFrame(rows, "vrt string, wkt string").repartition(min(len(rows), 64), "wkt")
    t = rx.rst_initnodata(rx.rst_fromfile(F.col("vrt"), None, F.col("wkt"), F.lit(RL.UTM)))
    hists = df.select(rx.rst_histogram(t, F.lit(256), F.lit(0.0), F.lit(256.0)).alias("h")).where(F.col("h").isNotNull()).collect()
    stretch = {}
    for b in RL.CIR_BANDS:
        counts = [0] * 256
        for r in hists:
            for i, n in enumerate(r.h.get(f"band_{b}") or []):
                counts[i] += n
        stretch[b] = RL.percentiles_of(counts)
    with open(keep, "w") as fh:
        json.dump({str(k): v for k, v in stretch.items()}, fh)
    say(f"CIR {year} stretch (2nd and 98th percentiles of each band, {len(hists)} of {len(rows)} squares read): {stretch}")
    return stretch


# --- 3. the tiles -------------------------------------------------------------------------------------------------------------


def legend_of(name):
    """The colour ramp of a layer for a map legend: `[{"value", "rgb"}]` with the value in its unit (metres, NDVI), or None."""
    stops = RL.LRM_STOPS if name.startswith("lrm") else RL.NDVI_STOPS if name.startswith("ndvi") else RL.HYPSO_STOPS if name in ("relief", "relief_basin") else None
    if stops is None:
        return None
    unit = "m above or below the 30 m average" if name.startswith("lrm") else "NDVI" if name.startswith("ndvi") else "m"
    return {"unit": unit, "stops": [{"value": v, "rgb": list(rgb)} for v, rgb in stops]}


def layer_meta(name, call):
    lay = RL.BY_NAME[name]
    meta = {"name": name, "description": lay.description, "attribution": lay.attribution, "gbx_call": f"{call} {RL.tiles_tail(lay)}"}
    if legend_of(name):
        meta["legend"] = json.dumps(legend_of(name))
    return meta


def build_tiles(spark, c, made, names):
    from tiles import raster_task as RT

    report = {}
    for name in names:
        lay = RL.BY_NAME[name]
        paths = made[name]["paths"]
        jobs = []
        for p in paths:
            jobs += T.shard_jobs(p, T.raster_bounds(p), lay.zmin, lay.zmax, lay.parent, lay.low_res)
        srcs = [(T.raster_bounds(p), T.raster_footprint(p)) for p in paths]
        for z in range(lay.zmin, lay.zmax + 1):
            T.coverage(srcs, z)  # refuses two windows that would render one tile, before any render
        t0 = time.time()
        table = fq(c, lay.table)
        say(f"TILESET {name}: {len(jobs)} jobs ({sum(1 for j in jobs if j.owner)} parent tiles of z{lay.parent}) from {len(paths)} raster(s)")
        T.write_raster_tileset(spark, T.pyramid_frame(spark, jobs, fmt="WEBP"), table, name, "webp", metadata=layer_meta(name, made[name]["call"]))
        rows = spark.table(table).where(F.col("tileset") == name).groupBy("z").agg(F.count("*").alias("tiles"), F.sum(F.length("tile")).alias("bytes")).orderBy("z").collect()
        for r in rows:
            say(f"ZOOM {name} z{r.z}: {r.tiles} tiles, {r.bytes} bytes")
        say(f"TILESET {name}: {sum(r.tiles for r in rows)} tiles, {sum(r.bytes for r in rows) / 1e6:.1f} MB in {table} ({time.time() - t0:.0f}s)")
        RT.check_counts(spark, table, name, paths, lay)
        report[name] = (sum(r.tiles for r in rows), sum(r.bytes for r in rows))
    return report


# --- 4. the archives and the layer table --------------------------------------------------------------------------------------

LAYER_COMMENT = (
    "One row for each relief and remote-sensing tileset of the leases (relief_tiles and rs_tiles tasks): its tile table, zooms, "
    "source rasters, PMTiles archive and the exact GeoBrix call that made its pixels (gbx_call). GeoBrix does all the pixel work."
)


def publish(spark, c, made, names):
    from datetime import datetime, timezone

    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    folder = dirs(c)["tiles"]
    os.makedirs(folder, exist_ok=True)
    rows = []
    for name in names:
        lay = RL.BY_NAME[name]
        path = f"{folder}/{name}.pmtiles"
        meta = layer_meta(name, made[name]["call"])
        t0 = time.time()
        gbx_tiles_to_pmtiles(spark, fq(c, lay.table), path, tileset=name, metadata=meta)
        info = pmtiles_info(path)
        say(f"PMTILES {path}: {os.path.getsize(path)} bytes, {info['tile_count']} tiles, z{info['min_zoom']}-{info['max_zoom']}, {info['tile_type']} ({time.time() - t0:.1f}s)")
        rows.append((name, lay.table, "webp", lay.zmin, lay.zmax, lay.description, list(made[name]["paths"]), path, int(info["tile_count"]), int(os.path.getsize(path)),
                     meta["gbx_call"], json.dumps({str(k): v for k, v in (made[name].get("stretch") or {}).items()}) or None, datetime.now(timezone.utc)))
    T.publish_tiles_view(spark, c["catalog"], c["schema"])  # the view `tiles` reads these tables too
    table = fq(c, RL.LAYER_TABLE)
    schema = ("tileset string, tile_table string, tile_type string, min_zoom int, max_zoom int, description string, sources array<string>, "
              "pmtiles string, tiles bigint, pmtiles_bytes bigint, gbx_call string, cir_stretch string, created_at timestamp")
    df = spark.createDataFrame(rows, schema)
    if spark.catalog.tableExists(table):
        def replace():  # run again whole on another task's commit: the delete of rows already gone is a no-op
            spark.sql(f"DELETE FROM {table} WHERE tileset IN ({', '.join(repr(n) for n in names)})")
            df.write.mode("append").saveAsTable(table)

        T.retried(replace, "the raster_layers rows")
    else:
        df.write.saveAsTable(table)
    calls = "; ".join(f"{r[0]}: {r[10]}" for r in rows)
    comment(spark, table, f"{LAYER_COMMENT} Calls of this run: {calls}")
    say(f"LAYERS {table}: {len(rows)} rows written")


# --- 5. the checks ------------------------------------------------------------------------------------------------------------

SAMPLE_M = 600.0  # the side of the square of Lease B the hillshade and relief are checked on


def fail(msg):
    raise RuntimeError(f"check failed: {msg}. Fix: read the step that made it.")


def check_relief(spark, c):
    """The hillshade (GeoBrix, on a window of the 1 m DEM) and the relief COG against the oracle on a square of Lease B; the
    single-sun hillshade must fail the same comparison (so the check can tell the variant)."""
    import numpy as np
    import rasterio
    from databricks.labs.gbx.rasterx import functions as rx
    from rasterio.windows import from_bounds
    from tiles import _relief_oracle as O

    d = dirs(c)
    vrt = f"{d['out']}/dem1m_escarpment.vrt"
    x0, y0, x1, y1 = RL.utm_box(ESCARPMENT_AOI_WKT)
    cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
    h = SAMPLE_M / 2
    sq = (cx - h, cy - h, cx + h, cy + h)
    wkt = box_wkt(sq)
    with rasterio.open(vrt) as s:
        win = from_bounds(*sq, s.transform).round_offsets().round_lengths()
        z = s.read(1, window=win).astype("float64")
        res = abs(s.res[0])
        t = s.window_transform(win)
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._listing import list_files

    manager.register_sources(spark, only=["gtiff_gbx"])
    out_dir = f"{d['out']}/.check_hillshade"
    shutil.rmtree(out_dir, ignore_errors=True)
    df = spark.createDataFrame([(vrt, wkt)], "p string, w string")
    df.select(F.lit("hillshade_sample").alias("source"), RL.hillshade_col(rx.rst_fromfile(F.col("p"), None, F.col("w"), F.lit(RL.UTM))).alias("tile")).write.format(
        "gtiff_gbx").option("nameCol", "source").mode("overwrite").save(out_dir)
    with rasterio.open(list_files(out_dir, r".*\.tiff?$")[0]) as g:
        got = g.read(1).astype("float64")
        gt = g.transform
    shutil.rmtree(out_dir, ignore_errors=True)
    # align the GeoBrix window to the oracle's window by the pixel offset of their origins
    dx, dy = int(round((gt.c - t.c) / res)), int(round((t.f - gt.f) / res))
    want = O.hillshade_multi(z, res, res, RL.ALTITUDE, RL.Z_FACTOR)  # the interior of z: offset 1
    one = O.hillshade_one(z, res, res, RL.AZIMUTH, RL.ALTITUDE, RL.Z_FACTOR)
    gy0, gx0 = 1 - dy, 1 - dx
    hh, ww = min(want.shape[0], got.shape[0] - gy0 - 1), min(want.shape[1], got.shape[1] - gx0 - 1)
    g = got[gy0:gy0 + hh, gx0:gx0 + ww]
    w_, o_ = want[:hh, :ww], one[:hh, :ww]
    valid = g > 0
    ok, share = O.within(g[valid] - w_[valid], 1.0, 0.99)
    say(f"CHECK hillshade: {int(valid.sum())} pixels of a {SAMPLE_M:g} m square of Lease B, {share:.2%} within 1 grey level of the multidirectional oracle, max {np.abs(g[valid] - w_[valid]).max():.2f}")
    if not ok:
        fail(f"the hillshade matches the multidirectional oracle on {share:.2%} of the sample (99% wanted)")
    ok_one, share_one = O.within(g[valid] - o_[valid], 1.0, 0.99)
    say(f"CHECK hillshade control: the single-sun oracle matches {share_one:.2%} (must fail)")
    if ok_one:
        fail("the single-sun hillshade matches as well as the multidirectional one, so the check cannot tell them apart")
    # the relief COG over the same square against colour_of(DEM) times the blend of the oracle's hillshade
    with rasterio.open(f"{d['out']}/{cog_name('relief')}.cog") as s:
        rwin = from_bounds(*sq, s.transform).round_offsets().round_lengths()
        rel = s.read([1, 2, 3], window=rwin).astype("float64").transpose(1, 2, 0)
        rt = s.window_transform(rwin)
    ox, oy = int(round((rt.c - t.c) / res)), int(round((t.f - rt.f) / res))
    a, k = RL.blend_coefficients(RL.LIFT_RELIEF)
    exp = O.relief_of(O.colour_of(z[1:-1, 1:-1], RL.HYPSO_STOPS), want, a, k)
    ry0, rx0 = 1 - oy, 1 - ox
    hh, ww = min(exp.shape[0], rel.shape[0] - ry0 - 1), min(exp.shape[1], rel.shape[1] - rx0 - 1)
    r_ = rel[ry0:ry0 + hh, rx0:rx0 + ww]
    e_ = exp[:hh, :ww]
    m = r_.min(axis=-1) > 0
    ok, share = O.within(r_[m] - e_[m], 3.0, 0.99)
    say(f"CHECK relief: {int(m.sum())} pixels, {share:.2%} of the bands within 3 levels of the oracle (colour of the DEM times the blend), max {np.abs(r_[m] - e_[m]).max():.1f}")
    if not ok:
        fail(f"the relief COG matches the oracle on {share:.2%} of the bands (99% wanted)")


def check_lrm(spark, c):
    """The bare local relief COG of Lease A against the oracle on a 600 m square at the lease's centre: the oracle's local
    relief (the DEM less its block means on the smooth's grid, bilinear) through the ramp, times the oracle's hillshade, within 4
    levels on 98% of the bands. A colour of the DEM alone, with no local relief taken, must fail the same test."""
    import numpy as np
    import rasterio
    from rasterio.windows import from_bounds
    from tiles import _relief_oracle as O

    d = dirs(c)
    x0, y0, x1, y1 = RL.utm_box(HERO_AOI_WKT)
    cx, cy, h = round((x0 + x1) / 2), round((y0 + y1) / 2), SAMPLE_M / 2 + 3 * RL.LRM_SMOOTH_M
    with rasterio.open(f"{d['out']}/dem1m_lease_a.vrt") as s:
        win = from_bounds(cx - h, cy - h, cx + h, cy + h, s.transform).round_offsets().round_lengths()
        z = s.read(1, window=win).astype("float64")
        zt = s.window_transform(win)
    with rasterio.open(f"{d['out']}/lrm_smooth_{int(RL.LRM_SMOOTH_M)}m.cog") as s:
        st = s.transform
    lrm = O.lrm_of(z, zt, st, RL.LRM_SMOOTH_M)[1:-1, 1:-1]
    shade = O.hillshade_multi(z, 1.0, 1.0, RL.ALTITUDE, RL.Z_FACTOR)
    a, k = RL.blend_coefficients(RL.LRM_LIFT)
    want = O.relief_of(O.colour_of(lrm, RL.LRM_STOPS), shade, a, k)
    with rasterio.open(f"{d['out']}/{cog_name('lrm')}.cog") as s:
        left, top = zt.c + zt.a, zt.f + zt.e  # the interior of z: one pixel in from its corner
        rwin = from_bounds(left, top + zt.e * (z.shape[0] - 2), left + zt.a * (z.shape[1] - 2), top, s.transform).round_offsets().round_lengths()
        got = s.read([1, 2, 3], window=rwin, boundless=True).astype("float64").transpose(1, 2, 0)
    hh, ww = min(got.shape[0], want.shape[0]), min(got.shape[1], want.shape[1])
    g, w_ = got[:hh, :ww], want[:hh, :ww]
    m = np.isfinite(lrm[:hh, :ww]) & (g.min(axis=-1) > 0)
    ok, share = O.within(g[m] - w_[m], 4.0, 0.98)
    say(f"CHECK lrm: {int(m.sum())} pixels of a {SAMPLE_M:g} m square of Lease A, {share:.2%} of the bands within 4 levels of the oracle (the DEM less its {RL.LRM_SMOOTH_M:g} m block means, the ramp, the hillshade)")
    if not ok:
        fail(f"the local relief matches the oracle on {share:.2%} of the bands (98% wanted)")
    flat = O.relief_of(O.colour_of(np.zeros_like(lrm), RL.LRM_STOPS), shade, a, k)[:hh, :ww]
    if O.within(g[m] - flat[m], 4.0, 0.98)[0]:
        fail("a local relief of zero everywhere passes the same test, so the check cannot see the relief")


def sample_points(wkt, crs, n=2000, seed=7):
    """`n` points inside the lease polygon, in `crs` (a fixed seed: the check is the same every run)."""
    import numpy as np
    import pyproj
    from shapely import contains_xy
    from shapely import wkt as shp_wkt
    from shapely.ops import transform as shp_transform

    poly = shp_transform(pyproj.Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform, shp_wkt.loads(wkt))
    rng = np.random.default_rng(seed)
    x0, y0, x1, y1 = poly.bounds
    pts = []
    while len(pts) < n:
        xs, ys = rng.uniform(x0, x1, 4 * n), rng.uniform(y0, y1, 4 * n)
        inside = contains_xy(poly, xs, ys)
        pts += list(zip(xs[inside], ys[inside]))
    return pts[:n]


def _sample(path, pts):
    import numpy as np
    import rasterio

    with rasterio.open(path) as s:
        return np.array([v for v in s.sample(pts)], dtype="float64")


def _sample_on_grid(path, pts, like):
    """`_sample` of `path` read on the grid of the raster `like`, each of its pixels the average of the source pixels in it:
    a 0.6 m or 0.3 m flight is compared with the 1 m layer made from it pixel for pixel, not one source pixel against the
    average of several (on desert ground the near-infrared and red agree so closely that the noise of one 0.6 m pixel can
    swap them). A source already on that grid is sampled as it is."""
    import numpy as np
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.vrt import WarpedVRT

    with rasterio.open(like) as g, rasterio.open(path) as s:
        if s.crs == g.crs and abs(abs(s.res[0]) - abs(g.res[0])) < 1e-9:
            return np.array([v for v in s.sample(pts)], dtype="float64")
        with WarpedVRT(s, crs=g.crs, transform=g.transform, width=g.width, height=g.height, resampling=Resampling.average) as v:
            return np.array([v for v in v.sample(pts)], dtype="float64")


CIR_MAX_MEDIAN_ERROR = 8.0  # levels: the layer and the oracle average the flight's pixels onto the 1 m grid a little differently
NDVI_SQUARE_M = 1000.0  # the NDVI check reads this square of a lease at the flight's own pixel (1 km at 0.6 m is 11 MB, under a task's read cap)


def ndvi_square(vrt, lease):
    """A `NDVI_SQUARE_M` square (UTM) at the centre of the part of the lease the flight's files cover (Lease A straddles the
    state line, and the Texas files stop at it)."""
    import rasterio

    x0, y0, x1, y1 = RL.utm_box(lease)
    with rasterio.open(vrt) as s:
        b = s.bounds
    x0, y0, x1, y1 = max(x0, b.left), max(y0, b.bottom), min(x1, b.right), min(y1, b.top)
    if x0 >= x1 or y0 >= y1:
        raise RuntimeError(f"the NAIP files {vrt} do not meet the lease. Fix: run the land task for naip and naip_change.")
    cx, cy, h = (x0 + x1) / 2, (y0 + y1) / 2, NDVI_SQUARE_M / 2
    return (cx - h, cy - h, cx + h, cy + h)


def check_cir_ndvi(spark, c, names):
    """Each CIR band follows its NAIP band (4, 1, 2: the best correlation of the three, and over 0.9); an RGB picture fails the
    same test (the control). The NDVI by GeoBrix over each lease lies in [-1, 1], its mean agrees with the oracle within 0.01,
    and the NDVI COG's colours at the sample points are the ramp's colour of the oracle's NDVI there."""
    import numpy as np
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.rasterx import functions as rx
    from tiles import _relief_oracle as O

    d = dirs(c)
    vint = naip_vintages(d["raw"])
    for name in [n for n in names if n.startswith(("cir_", "ndvi_"))]:
        kind, year = name.split("_")[0], int(name.split("_")[1])
        for w, (bbox, lease) in WINDOWS.items():
            files = vint[w][year]
            pts = sample_points(lease, RL.UTM)
            layer = f"{d['out']}/{cog_name(name, w)}.cog"
            out = _sample(layer, pts)
            # the files of one pixel size at a time (a flight across the state line has two: Texas 0.6 m, New Mexico 0.3 m); the
            # group that holds the most sample points is the one compared
            best = None
            for res in sorted({res_of(f) for f in files}):
                # the fourth band is data, as in the layer (`raster.nir_band_as_data`)
                vrt = R.nir_band_as_data(mint_vrt([f for f in files if res_of(f) == res], out=f"{d['out']}/.check_{year}_{w}_{res:g}m.vrt"))
                got = _sample_on_grid(vrt, pts, layer)
                mm = (got.min(axis=1) > 0) & (out[:, :3].min(axis=1) > 0)
                if best is None or mm.sum() > best[2].sum():
                    best = (vrt, got, mm)
            src_vrt, src, m = best
            m = m & np.isfinite(out[:, :3]).all(axis=1) & np.isfinite(src[:, :4]).all(axis=1)  # the statistics take valid points only
            if m.sum() < 200:
                fail(f"{name} over {w}: only {int(m.sum())} of {len(pts)} sample points of the lease hold data in both the layer and its NAIP files "
                     f"(the files {os.path.basename(src_vrt)} or the COG miss the lease, or are NoData there)")
            for what, a, k in (("the layer", out[m][:, :3], 3), ("its NAIP files", src[m][:, :4], 4)):
                flat = O.flat_bands(a[:, :k])
                if flat:
                    fail(f"{name} over {w}: band(s) {flat} of {what} hold one value ({[float(a[0, b - 1]) for b in flat]}) at all {int(m.sum())} "
                         "points; a near-infrared band read as alpha by a warp comes out 255 everywhere")
            if kind == "cir":
                # each channel is the stretch of the band it holds: the band whose stretched value is closest wins. A correlation
                # cannot tell the order on desert ground, where the near-infrared and the red agree to r 0.95
                with open(f"{d['out']}/cir_{year}_stretch.json") as fh:
                    stretch = {int(k): tuple(v) for k, v in json.load(fh).items()}
                order = O.band_by_value(out[m][:, :3], src[m][:, :4], stretch, RL.CIR_BANDS)
                say(f"CHECK {name} {w}: CIR bands are the stretch of NAIP bands {[b for b, _ in order]} (median error {[round(e, 1) for _, e in order]} levels) over {int(m.sum())} points")
                if [b for b, _ in order] != list(RL.CIR_BANDS) or max(e for _, e in order) > CIR_MAX_MEDIAN_ERROR:
                    fail(f"{name} over {w}: the channels are the stretch of NAIP bands {order}, not {list(RL.CIR_BANDS)} within {CIR_MAX_MEDIAN_ERROR:g} levels")
                natural = O.channel_error(out[m][:, 0], src[m][:, 0], stretch[RL.CIR_BANDS[0]])  # the red band in the red channel
                if natural <= 3 * max(order[0][1], 1.0):
                    fail(f"the control (red in the red channel, median error {natural:.1f}) is as close as the near-infrared, so the test cannot tell the order")
                continue
            # NDVI: the GeoBrix value over the lease against the oracle, then the colours
            sq = ndvi_square(src_vrt, lease)
            wkt = box_wkt(sq)
            st = spark.createDataFrame([(src_vrt, wkt)], "p string, w string").select(
                rx.rst_stats_partial(rx.rst_ndvi(rx.rst_initnodata(rx.rst_fromfile(F.col("p"), None, F.col("w"), F.lit(RL.UTM))), F.lit(RL.RED_BAND), F.lit(RL.NIR_BAND)))[0].alias("s")).collect()[0].s
            import rasterio
            from rasterio.windows import from_bounds

            with rasterio.open(src_vrt) as s:
                a = s.read(window=from_bounds(*sq, s.transform).round_offsets().round_lengths()).astype("float64")
            valid = (a[:4].min(axis=0) > 0)
            nd = O.ndvi_of(a[RL.RED_BAND - 1], a[RL.NIR_BAND - 1])[valid]
            mean = st["sum"] / st["count"]
            say(f"CHECK {name} {w}: GeoBrix NDVI over a {NDVI_SQUARE_M:g} m square of the lease min {st['min']:.4f} max {st['max']:.4f} mean {mean:.4f} ({int(st['count'])} pixels); oracle mean {np.nanmean(nd):.4f} ({nd.size} pixels)")
            if not (-1.0 <= st["min"] and st["max"] <= 1.0):
                fail(f"{name} over {w}: NDVI from {st['min']} to {st['max']}, outside [-1, 1]")
            if abs(mean - float(np.nanmean(nd))) > 0.01:
                fail(f"{name} over {w}: the mean NDVI {mean:.4f} is not within 0.01 of the oracle's {np.nanmean(nd):.4f}")
            want = O.colour_of(O.ndvi_of(src[m][:, RL.RED_BAND - 1], src[m][:, RL.NIR_BAND - 1]), RL.NDVI_STOPS)
            ok, share = O.within(np.abs(out[m][:, :3] - want).max(axis=1), 24.0, 0.9)
            say(f"CHECK {name} {w}: {share:.1%} of {int(m.sum())} points have the ramp's colour of the oracle's NDVI within 24 levels (both on the 1 m grid of the layer)")
            if not ok:
                fail(f"{name} over {w}: only {share:.1%} of the points have the ramp's colour of their NDVI (90% wanted)")


def check_empty(spark, c, names):
    """No tile that meets a lease is empty there: every tile of every zoom that meets the lease polygon exists, and at least 99.5%
    of its pixels inside the lease are opaque."""
    d_leases = {"lease_a": HERO_AOI_WKT, "lease_b": ESCARPMENT_AOI_WKT}
    for name in names:
        lay = RL.BY_NAME[name]
        leases = LEASE_OF_LAYER.get(name, ("lease_a", "lease_b"))
        keys = [(w, t) for w in leases for z in range(lay.zmin, lay.zmax + 1) for t in RL.lease_tiles(d_leases[w], z)]
        want = spark.createDataFrame(sorted({t for _, t in keys}), "z int, x int, y int")
        table = spark.table(fq(c, lay.table)).where(F.col("tileset") == name).select("z", "x", "y", "tile")
        got = {(r.z, r.x, r.y): bytes(r.tile) for r in table.join(want, ["z", "x", "y"]).collect()}
        bad = [(w, t, why) for w, t in keys for why in [RL.empty_in_lease(got.get(t), t, d_leases[w])] if why]
        say(f"CHECK {name}: {len(keys)} tiles meet the lease(s) {list(leases)} at z{lay.zmin}-{lay.zmax}; {len(bad)} empty there")
        if bad:
            fail(f"{name}: {len(bad)} tiles empty inside a lease, for example {bad[:5]}")


# --- main ----------------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs all")
    ap.add_argument("--layers", default="", help=f"comma list of {', '.join(lay.name for lay in RL.LAYERS)}; empty takes all")
    ap.add_argument("--force", default="false", help="make the COGs again, whatever is on the Volume")
    return ap.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    steps = [s for s in ns.steps.split(",") if s] or list(STEPS)
    names = [s for s in ns.layers.split(",") if s] or [lay.name for lay in RL.LAYERS]
    bad = [s for s in steps if s not in STEPS] + [n for n in names if n not in RL.BY_NAME]
    if bad:
        raise SystemExit(f"unknown step or layer {bad}. Fix: --steps takes {', '.join(STEPS)}; --layers takes {', '.join(RL.BY_NAME)}")
    force = ns.force.lower() in ("1", "true", "yes")
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_fromfile", "gbx_rst_xyzpyramid", "gbx_rst_gdal", "gbx_rst_mapalgebra", "gbx_rst_initnodata", "gbx_rst_band", "gbx_rst_frombands",
                          "gbx_rst_resample_to_res", "gbx_rst_hillshade", "gbx_rst_color_relief", "gbx_rst_ndvi", "gbx_rst_align_to", "gbx_rst_boundingbox",
                          "gbx_rst_histogram", "gbx_rst_stats_partial"])
    t_all = time.time()
    if "dem1m" in steps and set(names) & set(DEM1M_LAYERS):
        land_dem1m(c, force=force)
    if "dem1m" in steps and set(names) & set(LRM_LAYERS):
        land_dem1m(c, "dem1m_lease_a", lrm_bbox(), ("TX", "NM"), force=force)
    made = derive(spark, c, names, force=force) if {"derive", "tiles", "publish"} & set(steps) else {}
    if "tiles" in steps:
        build_tiles(spark, c, made, names)
    if "publish" in steps:
        publish(spark, c, made, names)
    if "check" in steps:
        if "relief" in names:
            check_relief(spark, c)
        if "lrm" in names:
            check_lrm(spark, c)
        check_cir_ndvi(spark, c, names)
        check_empty(spark, c, names)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
