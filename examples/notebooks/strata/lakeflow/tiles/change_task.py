"""New ground disturbance between the oldest 4-band NAIP and the newest: the `change` task of the strata_lf job (after `land`
and `pipeline`: it reads the staged NAIP and the `wells` table).

Steps (`--steps`, default all):

1. `derive`    for each window (the pad window around the hero lease, the escarpment lease): a VRT of each vintage on the Volume
               (`mint_vrt`), then per 1024-pixel tile of the newer one, GeoBrix: the older warped onto the newer grid, NDVI and
               brightness, 2.4 m blocks, the change rule and the mask (`transformations/change.py`), kept for the step in
               `change_blocks`; the mask's polygons go to `change_pieces`, and the NDVI drop of the blocks becomes a COG,
               `<volume>/cogs/change/ndvi_drop_<window>.cog`.
2. `polygons`  the product: `change_polygons` (dissolved, made valid, opened, area-filtered, the nearest well and the nearest
               pipeline, `nearest_pipeline_m`, from the centroid in EPSG:5070) with the NDVI drop of each polygon (GeoBrix, from
               the COG), and `change_summary` for both preset leases.
3. `tiles`     the older vintage as the tileset `naip_<year>` (WebP, z12-17, `tiles_webp`) and the polygons as `change` (MVT,
               gzip, z10-16, `tiles_mvt`).
4. `publish`   `naip_<year>.pmtiles` and `change.pmtiles` under `<volume>/tiles/`.
5. `check`     fails the task unless the summary is reproduced from the geometry of `change_polygons` alone, every
               `nearest_pipeline_m` is the exact nearest (`st_dwithin` against every line), the three largest
               polygons and the three largest pads are change in the two vintages read with rasterio and numpy (the oracle),
               and every tile that meets the older picture is written.

    python tiles/change_task.py --catalog <catalog> --schema <schema> --volume <volume>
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
        if (spot / "tiles" / "_change.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("tiles/_change.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
import _config  # noqa: E402
import change as C  # noqa: E402
import raster as R  # noqa: E402
from _bronze import fq  # noqa: E402
from land.sources import ESCARPMENT_AOI_WKT, HERO_AOI_WKT, NAIP_CHANGE_WINDOWS  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from tiles import _change as TC  # noqa: E402
from tiles import _raster as T  # noqa: E402
from tiles import _vector as V  # noqa: E402

STEPS = ("derive", "polygons", "tiles", "publish", "check")
GBX_FUNCTIONS = [
    "gbx_rst_fromfile", "gbx_rst_tooverlappingtiles", "gbx_rst_align_to", "gbx_rst_initnodata", "gbx_rst_ndvi", "gbx_rst_mapalgebra",
    "gbx_rst_resample_to_res", "gbx_rst_histogram", "gbx_rst_threshold", "gbx_rst_polygonize", "gbx_rst_clip", "gbx_rst_avg",
    "gbx_rst_band", "gbx_rst_frombands", "gbx_rst_xyzpyramid", "gbx_st_asmvt_pyramid",
]
LEASES = (C.Lease("hero", HERO_AOI_WKT, "pad_window"), C.Lease("escarpment", ESCARPMENT_AOI_WKT, "escarpment"))
ATTRIBUTION = "USDA Farm Production and Conservation Business Center, NAIP"
POLYGONS_COMMENT = (
    "Ground newly disturbed between two NAIP flights (well pads, roads cut off): GeoBrix finds the changed 2.4 m blocks in the "
    "pixels (bright and bare now, not before), the product dissolves, opens and filters them, and finds the nearest well and the nearest pipeline. "
    "One row per polygon, a patch: every row is a patch of new ground, of any size, so \"new ground\" or \"cleared ground\" is every row. "
    "A pad is a patch of 1 to 5 acres (is_pad), so the pads are some of the patches. "
    "\"No well on it yet\" means has_well_100m = false (no well record within 100 m of the patch). "
    "The distances are precomputed: nearest_pipeline_m (from the centroid of the patch, in metres on EPSG:5070) and nearest_well_m; rank or filter on them, "
    "do not measure at query time. geometry is GEOMETRY(4326)."
)
POLYGONS_COLUMNS = {
    "id": "chg_<window>_<n>, numbered north to south",
    "geometry": "The polygon, GEOMETRY(4326)",
    "acres": "Area in acres (computed in UTM zone 13N, EPSG:26913)",
    "ndvi_drop": "Mean NDVI of the older flight less the newer one over the polygon, less the lease's NDVI shift (change_calibration)",
    "first_year": "The older NAIP flight",
    "last_year": "The newer NAIP flight",
    "nearest_well_m": "PRECOMPUTED: metres from the polygon to the nearest well of the wells table (EPSG:26913), NULL when none is within 5 km",
    "nearest_pipeline_m": "PRECOMPUTED: metres from the centroid of the patch to the nearest pipeline of silver_pipelines, EPSG:5070 ground distance; never NULL. Rank (ORDER BY nearest_pipeline_m) or filter on it directly instead of st_distance at query time",
    "has_well_100m": "True when a well record lies within 100 m of the polygon; \"no well on it yet\" is has_well_100m = false",
    "is_pad": "True when the patch is 1 to 5 acres, the size of a cleared well pad; larger ones are joined pads or facilities. A patch is any new ground (every row), a pad only a patch with is_pad. Use is_pad only when a question says pad",
    "window_name": "pad_window (around the hero lease) or escarpment",
}
SUMMARY_COMMENT = (
    "New disturbance in each preset lease since the older NAIP flight: acres inside the lease, new pads (1 to 5 acres, centre "
    "inside the lease; a lower bound) and those with no well record within 100 m. One row per lease."
)
SUMMARY_COLUMNS = {
    "aoi_name": "hero or escarpment",
    "since_year": "The older NAIP flight",
    "to_year": "The newer NAIP flight",
    "disturbed_acres_new": "Acres of new disturbance inside the lease",
    "new_pads": "New pads (1 to 5 acres) whose centre is inside the lease: a lower bound (joined pads over 5 acres and pads on ground already bare and bright in the older flight are not counted)",
    "pads_without_well_100m": "New pads with no well record within 100 m",
    "note": "Why a lease has no numbers, when it has none",
}


def say(msg):
    print(msg, flush=True)


def _quote(text):
    return text.replace("'", "''")


def comment(spark, table, text, columns):
    spark.sql(f"COMMENT ON TABLE {table} IS '{_quote(text)}'")
    for col, t in columns.items():
        spark.sql(f"ALTER TABLE {table} ALTER COLUMN {col} COMMENT '{_quote(t)}'")


def dirs(c):
    p = _config.paths_from(c)
    root = os.path.dirname(p["raw_dir"])
    return {"raw": p["raw_dir"], "cogs": f"{root}/cogs/change", "tiles": p["tiles_dir"]}


def _tifs(folder):
    from databricks.labs.gbx.ds._listing import list_files

    return list_files(folder, r".*\.tiff?$", recursive=False, raise_on_empty=False) if os.path.isdir(folder) else []


def _years(folder):
    return sorted(int(n) for n in os.listdir(folder) if n.isdigit()) if os.path.isdir(folder) else []


def vintages(c):
    """`{window: (old_year, old_files, new_year, new_files)}` of the staged NAIP; a window with one vintage is left out."""
    d = dirs(c)
    out = {}
    for win in NAIP_CHANGE_WINDOWS:
        root = f"{d['raw']}/naip_change/{win.name}"
        years = _years(root)
        if not years:
            say(f"WINDOW {win.name}: no older NAIP under {root}")
            continue
        old_year = years[0]
        if win.newest:
            if len(years) < 2:
                say(f"WINDOW {win.name}: one vintage only ({years})")
                continue
            new_year, new_root = years[-1], root
        else:
            new_root = f"{d['raw']}/naip"
            new_year = _years(new_root)[-1]
        out[win.name] = (old_year, _tifs(f"{root}/{old_year}"), new_year, _tifs(f"{new_root}/{new_year}"))
    if not out:
        raise RuntimeError("no window has two NAIP vintages. Fix: run the land task for naip and naip_change.")
    return out


# --- 1. the pixels -------------------------------------------------------------------------------------------------------------


CALIBRATION_COMMENT = (
    "The thresholds of the change rule of each lease, derived from its pixels on the ground that did not change: the NDVI shift "
    "between the flights (median over the blocks valid in both), and the brightness bars of a pad (on the older flight, shared by "
    "both leases, the quantile of the reference lease's stable bare ground; on each newer flight, the same rank of the lease's own "
    "stable bare ground). One row per lease."
)
CALIBRATION_COLUMNS = {
    "window_name": "pad_window (around the hero lease) or escarpment",
    "old_year": "The older NAIP flight",
    "new_year": "The newer NAIP flight",
    "old_flight": "The day of the older flight (from the NAIP file names)",
    "new_flights": "The days of the newer flight",
    "ndvi_shift": "Median of the block mean NDVI, older less newer, over the blocks valid in both flights",
    "bright_old_min": "Brightness bar of a pad on the older flight (mean of red, green, blue, 0-255)",
    "bright_new_min": "Brightness bar of a pad on the newer flight",
    "rank": "The rank of the older bar in this lease's stable bare ground; the newer bar is that quantile of the newer flight",
    "stable_blocks": "2.4 m blocks bare in both flights (stable bare ground)",
    "valid_blocks": "2.4 m blocks valid in both flights",
    "lease_covered": "Share of the lease where both flights have pixels: change is found only there",
    "bar_source": "Where the older flight's bar comes from: one flight shared by the leases (the reference lease), or each lease's own",
    "quantile": "The quantile of the stable bare ground the older bar is set at (BRIGHT_QUANTILE)",
    "quantile_choice": "Why that quantile: Otsu's split of the reference lease's stable bare ground, and the numbers at the quantiles tried",
    "otsu_brightness": "Otsu's split of the reference lease's older stable bare ground (brightness)",
    "otsu_rank": "The rank of that split in the same ground",
    "sensitivity": "JSON: for each quantile tried, each lease's acres, new pads and pads without a well within 100 m",
    "ndvi_bare": "The bare test (NDVI_BARE): a pixel greener than this is a shrub, a block with none is bare",
    "ndvi_bare_sensitivity": "JSON: for each NDVI_BARE tried (the stable ground and the rule made again at each), each lease's acres, new pads and pads without a well",
    "shared_rank_tol": "The tolerance (SHARED_RANK_TOL) within which a shared older bar must sit of the quantile in a lease's own stable ground",
    "shared_rank_tol_sensitivity": "JSON: for each tolerance tried, each lease's older bar source and its acres, new pads and pads without a well",
    "gbx_calls": "The GeoBrix calls of this lease, one element per output: output (a table, a COG or a column) and call (the steps that made it, as run, with this lease's values, joined by ' | ')",
}


def _windows(vint):
    return [w for w in NAIP_CHANGE_WINDOWS if w.name in vint]


def derive(spark, c, vint):
    """The 2.4 m blocks of each lease (by GeoBrix), the thresholds from them (`change_calibration`), then the change pieces
    (`change_pieces`) and the NDVI drop COG of each lease. Returns `{window: Calibration}`."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

    d = dirs(c)
    os.makedirs(d["cogs"], exist_ok=True)
    scratch = new_local_temp_dir("strata_change_")
    info, hists = {}, {}
    try:
        # 1. the blocks of each lease, kept in a table so the calibration and the rule read them, not the chain
        for win in _windows(vint):
            old_year, old_files, new_year, new_files = vint[win.name]
            t0 = time.time()
            old_vrt = mint_vrt(old_files, out=f"{d['cogs']}/{win.name}_{old_year}.vrt")
            keep = C.intersect(C.window_utm(win.bbox), C.bounds_of(old_vrt))
            if keep is None:
                raise RuntimeError(f"the staged {old_year} NAIP of {win.name} does not meet its window {win.bbox} (the window moved?). Fix: land naip and naip_change again (land_force=true).")
            lease = C.window_utm(_shp_bounds(win.lease_wkt))
            new_files, new_res = C.lease_grid_files(new_files, lease, keep)
            mosaic_call = None
            if len({round(C.grid_of(f).res, 3) for f in new_files}) == 1:
                new_vrt = mint_vrt(new_files, out=f"{d['cogs']}/{win.name}_{new_year}.vrt")
            else:  # no one pixel size covers the lease: GeoBrix mosaics the four bands to the coarsest size first
                say(f"WINDOW {win.name}: the {new_year} flight has pixel sizes {sorted({round(C.grid_of(f).res, 3) for f in new_files})} over the lease; mosaicking to {new_res:g} m")
                mosaic = R.naip_picture(spark, new_files, win.bbox, d["cogs"], f"{win.name}_{new_year}_mosaic", scratch, f"{d['cogs']}/.work_{win.name}_mosaic", res=new_res, bands=(1, 2, 3, 4))
                shutil.rmtree(f"{d['cogs']}/.work_{win.name}_mosaic", ignore_errors=True)
                new_vrt = mint_vrt([mosaic], out=f"{d['cogs']}/{win.name}_{new_year}.vrt")
                mosaic_call = R.picture_call(new_res, bands=(1, 2, 3, 4))
            box = C.intersect(keep, C.bounds_of(new_vrt))
            g = C.grid_of(new_vrt)
            say(f"WINDOW {win.name}: {old_year} ({len(old_files)} files, {C.grid_of(old_vrt).res:g} m, flight {C.flight_dates(old_files)}) against {new_year} ({len(new_files)} files at {g.res:g} m, the finest that covers the lease, flights {C.flight_dates(new_files)}); box {[round(v) for v in box]}")
            blocks_table = fq(c, f"change_blocks_{win.name}")
            C.block_frame(spark, new_vrt, old_vrt, box, fused=True).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(blocks_table)
            n = spark.table(blocks_table).count()
            say(f"BLOCKS {win.name}: {n} tiles at {g.res * C.BLOCK:g} m ({time.time() - t0:.0f}s)")
            t1 = time.time()
            shift, ho, hn, stable, valid = C.calibrate_lease(spark.table(blocks_table), win.name, C.flight_dates(old_files), C.flight_dates(new_files))
            covered = C.lease_valid_share(spark.table(blocks_table), win.lease_wkt, g.res * C.BLOCK)
            say(f"CALIBRATE {win.name}: NDVI shift {shift:.4f} over {valid} blocks valid in both flights; {stable} blocks bare in both ({stable / valid:.0%}); both flights cover {covered:.1%} of the lease ({time.time() - t1:.0f}s)")
            info[win.name] = dict(old_year=old_year, new_year=new_year, old_vrt=old_vrt, new_vrt=new_vrt, res=g.res * C.BLOCK, shift=shift, stable=stable, valid=valid,
                                  old_flight=C.flight_dates(old_files), new_flights=C.flight_dates(new_files), table=blocks_table, covered=covered, mosaic_call=mosaic_call)
            hists[win.name] = (ho, hn)
        # 2. the bars, at BRIGHT_QUANTILE and at the quantiles of SENSITIVITY (whose numbers go to the table), and Otsu's split
        flights = {k: v["old_flight"] for k, v in info.items()}
        ref = C.REFERENCE_WINDOW if C.REFERENCE_WINDOW in hists else next(iter(hists))
        n_b, lo_b, hi_b = C.BRIGHT_HIST
        otsu_value, otsu_q = C.otsu_rank(hists[ref][0], lo_b, hi_b)
        say(f"OTSU {ref}: the stable bare ground of the older flight splits at brightness {otsu_value:.1f}, rank {otsu_q:.3f}")
        sensitivity = {}
        on = bool(C.SENSITIVITY or C.NDVI_BARE_SENSITIVITY or C.RANK_TOL_SENSITIVITY)
        for q in sorted({*C.SENSITIVITY, C.BRIGHT_QUANTILE}) if on else ():
            cals_q, _ = calibrations(info, hists, flights, q)
            sensitivity[q] = quick_summary(spark, c, info, cals_q, f"q{int(round(q * 100))}")
            say(f"SENSITIVITY quantile {q:g}: " + "; ".join(f"{k}: {a:.2f} acres, {p} pads, {w} without a well" for k, (a, p, w) in sensitivity[q].items()))
        cals, sources = calibrations(info, hists, flights, C.BRIGHT_QUANTILE)
        choice = quantile_choice(otsu_value, otsu_q, sensitivity)
        say(f"QUANTILE {C.BRIGHT_QUANTILE:g}: {choice}")
        # NDVI_BARE: the stable ground and the rule are made again at each value (the shift does not depend on it)
        bare_sens = {C.NDVI_BARE: sensitivity[C.BRIGHT_QUANTILE]} if on else {}
        for nb in C.NDVI_BARE_SENSITIVITY:
            hists_b, stable_b = {}, {}
            for name, v in info.items():
                _, ho, hn, st, _ = C.calibrate_lease(spark.table(v["table"]), name, v["old_flight"], v["new_flights"], bare_max=nb, shift=v["shift"])
                hists_b[name], stable_b[name] = (ho, hn), st
            cals_b, _ = calibrations(info, hists_b, flights, C.BRIGHT_QUANTILE, bare=nb, stable=stable_b)
            bare_sens[nb] = quick_summary(spark, c, info, cals_b, f"b{int(round(nb * 1000))}")
            say(f"SENSITIVITY NDVI_BARE {nb:g}: " + "; ".join(f"{k}: {a:.2f} acres, {p} pads, {w} without a well" for k, (a, p, w) in bare_sens[nb].items()))
        # SHARED_RANK_TOL: a lease is run again only where the tolerance changes its older bar
        tol_sens = {C.SHARED_RANK_TOL: {"sources": sources, "numbers": sensitivity[C.BRIGHT_QUANTILE]}} if on else {}
        for t in C.RANK_TOL_SENSITIVITY:
            cals_t, sources_t = calibrations(info, hists, flights, C.BRIGHT_QUANTILE, tol=t)
            same = all(abs(cals_t[k].bright_old_min - cals[k].bright_old_min) < 1e-9 for k in cals)
            nums = sensitivity[C.BRIGHT_QUANTILE] if same else quick_summary(spark, c, info, cals_t, f"t{int(round(t * 100))}")
            tol_sens[t] = {"sources": sources_t, "numbers": nums}
            say(f"SENSITIVITY SHARED_RANK_TOL {t:g}: {'same bars' if same else 'bars change'}; " + "; ".join(f"{k}: {a:.2f} acres, {p} pads, {w} without a well" for k, (a, p, w) in nums.items()))
        # 3. the rule, the pieces and the drop COG of each lease
        pieces_table, first, rows = fq(c, "change_pieces"), True, []
        def numbers(v):
            return {k: {"acres": a, "new_pads": p, "pads_without_well_100m": w} for k, (a, p, w) in v.items()}

        sens_json = json.dumps({f"{q:g}": numbers(v) for q, v in sensitivity.items()})
        bare_json = json.dumps({f"{b:g}": numbers(v) for b, v in sorted(bare_sens.items())})
        tol_json = json.dumps({f"{t:g}": {"bar_source": v["sources"], **numbers(v["numbers"])} for t, v in sorted(tol_sens.items())})
        for name, v in info.items():
            t0 = time.time()
            ruled = C.rule_frame(spark.table(v["table"]), cals[name])
            C.pieces_frame(ruled).withColumn("window_name", F.lit(name)).write.mode("overwrite" if first else "append").option("overwriteSchema", "true").saveAsTable(pieces_table)
            first = False
            n = spark.table(pieces_table).where(F.col("window_name") == name).count()
            tiles_dir = f"{d['cogs']}/.tiles_drop_{name}"
            shutil.rmtree(tiles_dir, ignore_errors=True)
            paths = C.write_block_tiles(ruled, "drop", tiles_dir, f"drop_{name}")
            cog = R.mosaic_to_cog(paths, d["cogs"], f"ndvi_drop_{name}", scratch)
            shutil.rmtree(tiles_dir, ignore_errors=True)
            say(f"PIECES {name}: {n} polygons of changed blocks; COG {cog} {os.path.getsize(cog) / 1e6:.1f} MB ({time.time() - t0:.0f}s)")
            lease_wkt = next(w.lease_wkt for w in NAIP_CHANGE_WINDOWS if w.name == name)
            steps = C.made_by(cals[name], v["new_vrt"], v["old_vrt"], v["res"], cog, sources[name], lease_wkt, v.get("mosaic_call"))
            calls = [{"output": o, "call": t} for o, t in C.calls_by_output(steps, name)]
            rows.append((name, v["old_year"], v["new_year"], cals[name].old_flight, cals[name].new_flights, float(cals[name].ndvi_shift), float(cals[name].bright_old_min),
                         float(cals[name].bright_new_min), float(cals[name].quantile), int(cals[name].stable_blocks), int(cals[name].valid_blocks), float(v["covered"]),
                         sources[name], float(C.BRIGHT_QUANTILE), choice, float(otsu_value), float(otsu_q), sens_json,
                         float(C.NDVI_BARE), bare_json, float(C.SHARED_RANK_TOL), tol_json, calls))
        table = fq(c, "change_calibration")
        schema = (
            "window_name string, old_year int, new_year int, old_flight string, new_flights string, ndvi_shift double, bright_old_min double, "
            "bright_new_min double, rank double, stable_blocks bigint, valid_blocks bigint, lease_covered double, bar_source string, "
            f"quantile double, quantile_choice string, otsu_brightness double, otsu_rank double, sensitivity string, ndvi_bare double, "
            f"ndvi_bare_sensitivity string, shared_rank_tol double, shared_rank_tol_sensitivity string, gbx_calls {C.CALLS_TYPE}"
        )
        spark.createDataFrame(rows, schema).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
        comment(spark, table, CALIBRATION_COMMENT, CALIBRATION_COLUMNS)
        comment(spark, pieces_table, "The polygons of the changed 2.4 m blocks of each tile, before the product dissolves them (change_polygons). Made by: rx.rst_polygonize(blocks.select('r', 'c', 'x0', 'x1', 'y0', 'y1', 'mask'), 'mask', 1, 4); the calls of each lease are in change_calibration.gbx_calls.", {})
        for v in info.values():
            spark.sql(f"DROP TABLE IF EXISTS {v['table']}")
        return cals
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def calibrations(info, hists, flights, q, bare=None, tol=None, stable=None):
    """`({window: Calibration}, {window: bar source})` at the quantile `q` of the older flight's stable bare ground, with the bare
    test `bare` (NDVI_BARE) and the shared-bar tolerance `tol` (SHARED_RANK_TOL). `stable` overrides the stable block counts."""
    bare = C.NDVI_BARE if bare is None else bare
    old_bars, sources = C.older_bars(hists, flights, q=q, tol=tol)
    cals = {}
    for name, v in info.items():
        new_bar, rank = C.newer_bar(old_bars[name], *hists[name])
        n_stable = (stable or {}).get(name, v["stable"])
        cals[name] = C.Calibration(name, v["shift"], old_bars[name], new_bar, rank, n_stable, v["valid"], ",".join(v["old_flight"]), ",".join(v["new_flights"]), bare)
        say(f"BARS q={q:g} bare<{bare:g} {name}: a pad is brightness >= {old_bars[name]:.1f} in {v['old_year']} and >= {new_bar:.1f} in {v['new_year']} (rank {rank:.3f}); older bar: {sources[name]}")
    return cals, sources


def quick_summary(spark, c, info, cals, tag):
    """`{aoi_name: (acres, new pads, pads without a well)}` of the rule at `cals`: the pieces, the product's polygons and the
    summary, in scratch tables that are dropped after. The same SQL as the outputs, without the NDVI drop."""
    pieces, polys, summ = fq(c, f"change_pieces_{tag}"), fq(c, f"change_polygons_{tag}"), fq(c, f"change_summary_{tag}")
    try:
        first = True
        for name, v in info.items():
            C.pieces_frame(C.rule_frame(spark.table(v["table"]), cals[name])).withColumn("window_name", F.lit(name)).write.mode("overwrite" if first else "append").option("overwriteSchema", "true").saveAsTable(pieces)
            first = False
        windows = {w: (v["old_year"], v["new_year"]) for w, v in info.items()}
        spark.sql(C.polygons_sql(pieces, fq(c, "wells"), polys, windows))
        spark.sql(C.summary_sql(polys, summ, LEASES, windows))
        return {r.aoi_name: (float(r.disturbed_acres_new), int(r.new_pads), int(r.pads_without_well_100m)) for r in spark.table(summ).collect()}
    finally:
        for t in (pieces, polys, summ):
            spark.sql(f"DROP TABLE IF EXISTS {t}")


def quantile_choice(otsu_value, otsu_q, sensitivity):
    """The rationale of `BRIGHT_QUANTILE`, from the run's own evidence: Otsu's split of the reference lease's stable bare ground,
    and how much the hero's numbers move across the quantiles tried."""
    hero = {q: v.get("hero") for q, v in sensitivity.items() if v.get("hero")}
    qs = sorted(hero)
    spread = "; the sensitivity passes were not run (change_sensitivity=true runs them)" if not qs else ""
    if len(qs) > 1:
        lo, hi = hero[qs[0]], hero[qs[-1]]
        spread = f"; across quantiles {qs[0]:g}-{qs[-1]:g} the hero moves from {lo[0]:.1f} to {hi[0]:.1f} acres and {lo[1]} to {hi[1]} pads"
    near = abs(otsu_q - C.BRIGHT_QUANTILE) <= 0.05
    return (
        f"{C.BRIGHT_QUANTILE:g} kept: the brighter quarter of the ground bare in both flights; Otsu's split of that ground (brightness "
        f"{otsu_value:.1f}) is at rank {otsu_q:.3f}, {'within' if near else 'outside'} 0.05 of it{spread}"
    )


def _shp_bounds(wkt):
    from shapely import wkt as shp_wkt

    return shp_wkt.loads(wkt).bounds


def read_calibration(spark, c):
    """`{window: (Calibration, calls text)}` from `change_calibration`; the text is its `gbx_calls`, output by output."""
    res = {}
    for r in spark.table(fq(c, "change_calibration")).collect():
        text = " || ".join(f"{e['output']}: {e['call']}" for e in (r.gbx_calls or []))
        res[r.window_name] = (C.Calibration(r.window_name, r.ndvi_shift, r.bright_old_min, r.bright_new_min, r.rank, r.stable_blocks, r.valid_blocks, r.old_flight, r.new_flights), text)
    return res


# --- 2. the product --------------------------------------------------------------------------------------------------------------


def polygons(spark, c, vint):
    d = dirs(c)
    windows = {w: (v[0], v[2]) for w, v in vint.items()}
    stage, out, summary = fq(c, "change_polygons_stage"), fq(c, "change_polygons"), fq(c, "change_summary")
    t0 = time.time()
    spark.sql(C.polygons_sql(fq(c, "change_pieces"), fq(c, "wells"), stage, windows))
    n = spark.table(stage).count()
    say(f"POLYGONS {stage}: {n} ({time.time() - t0:.0f}s)")
    parts = []
    for w in windows:
        cog = f"{d['cogs']}/ndvi_drop_{w}.cog"
        parts.append(C.zonal_drop(spark, spark.table(stage).where(F.col("window_name") == w).select("id", "wkt_utm"), cog))
    drops = parts[0]
    for p in parts[1:]:
        drops = drops.unionByName(p)
    cols = ["id", "geometry", "acres", F.round("ndvi_drop", 4).alias("ndvi_drop"), "first_year", "last_year", "nearest_well_m", "nearest_pipeline_m", "has_well_100m", "is_pad", "window_name"]
    pipe = spark.sql(C.pipeline_distance_sql(stage, fq(c, "silver_pipelines")))  # from the stage table: the dissolve is not made again
    final = spark.table(stage).join(drops, "id", "left").join(pipe, "id", "left").select(*cols)
    final.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(out)
    spark.sql(f"DROP TABLE IF EXISTS {stage}")
    cal = read_calibration(spark, c)
    made = " || ".join(f"{w}: {cal[w][1]}" for w in windows if w in cal)
    comment(spark, out, f"{POLYGONS_COMMENT} Made by: {made} || product: {C.PRODUCT_CALL}", POLYGONS_COLUMNS)
    agg = spark.table(out).groupBy("window_name").agg(F.count("*").alias("n"), F.round(F.sum("acres"), 1).alias("acres"), F.sum(F.col("is_pad").cast("int")).alias("pads"), F.round(F.avg("ndvi_drop"), 4).alias("drop")).collect()
    for r in agg:
        say(f"CHANGE {r.window_name}: {r.n} polygons, {r.acres} acres, {r.pads} pad-sized, mean NDVI drop {r.drop}")
    covered = {r.window_name: r.lease_covered for r in spark.table(fq(c, "change_calibration")).select("window_name", "lease_covered").collect()}
    spark.sql(C.summary_sql(out, summary, LEASES, windows, covered))
    comment(spark, summary, f"{SUMMARY_COMMENT} Made by: {C.SUMMARY_CALL} over change_polygons, whose GeoBrix calls are in its comment and in change_calibration.gbx_calls.", SUMMARY_COLUMNS)
    for r in spark.table(summary).orderBy("aoi_name").collect():
        say(f"SUMMARY {r.aoi_name}: {r.disturbed_acres_new} acres newly disturbed since {r.since_year} (to {r.to_year}), {r.new_pads} new pads, {r.pads_without_well_100m} without a well within 100 m {r.note or ''}")
    return out


# --- 3. the tiles ----------------------------------------------------------------------------------------------------------------


def old_picture(spark, c, vint):
    """The RGB picture COG of the older vintage over the pad window, by GeoBrix (`R.naip_picture`, as the newest's), made once."""
    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from land.sources import NAIP_BBOX

    old_year, old_files, _, _ = vint["pad_window"]
    d = dirs(c)
    name = f"naip_{old_year}_rgb"
    path = f"{d['cogs']}/{name}.cog"
    res = C.grid_of(old_files[0]).res
    if R.picture_is_current(path, NAIP_BBOX, res):  # a picture of an earlier window (NAIP_BBOX moved) is made again
        return old_year, path, res
    scratch = new_local_temp_dir("strata_change_pic_")
    work = f"{d['cogs']}/.work_{name}"
    try:
        t0 = time.time()
        out = R.naip_picture(spark, old_files, NAIP_BBOX, d["cogs"], name, scratch, work, res=res)
        say(f"PICTURE {out}: {os.path.getsize(out) / 1e6:.0f} MB at {res:g} m ({time.time() - t0:.0f}s): {R.picture_call(res)}")
        return old_year, out, res
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        shutil.rmtree(work, ignore_errors=True)


def old_meta(ts, res):
    """The metadata of the older vintage's tileset and archive, with the GeoBrix calls that made it."""
    return {"name": ts.name, "description": ts.description, "attribution": ATTRIBUTION, "made_by": f"{R.picture_call(res)} -> {TC.raster_tiles_call(ts)}"}


def change_meta():
    return {"name": TC.CHANGE_TILESET, "description": "Ground newly disturbed between two NAIP flights", "attribution": ATTRIBUTION, "vector_layers": TC.change_vector_layers(), "made_by": TC.CHANGE_TILES_CALL}


def count_tiles(spark, table, name, path, ts):
    """Fail unless every tile that meets the picture's outline is written (0.1% may be missing), zoom by zoom."""
    bounds = T.raster_bounds(path)
    outline = T.raster_footprint(path)
    present = {(r.z, r.x, r.y) for r in spark.table(table).where(F.col("tileset") == name).select("z", "x", "y").collect()}
    for z in range(ts.zmin, ts.zmax + 1):
        want = T.expected_tile_set(bounds, z, outline)
        have = {t for t in present if t[0] == z}
        missing = sorted(want - have)
        say(f"TILE-COUNT {name} z{z}: {len(have)} written, {len(want)} meet the picture, {len(missing)} missing")
        if len(missing) > 0.001 * len(want):
            raise RuntimeError(f"tileset {name} z{z}: {len(missing)} of {len(want)} tiles missing, e.g. {missing[:5]}. Fix: read the job log for a window that gave no tiles.")


def build_tiles(spark, c, vint):
    year, pic, res = old_picture(spark, c, vint)
    ts = TC.old_tileset(year)
    t0 = time.time()
    jobs = T.shard_jobs(pic, T.raster_bounds(pic), ts.zmin, ts.zmax, ts.parent, ts.low_res)
    frame = T.pyramid_frame(spark, jobs, fmt=ts.fmt)
    T.write_raster_tileset(spark, frame, fq(c, ts.table), ts.name, "webp", metadata=old_meta(ts, res))
    say(f"TILESET {ts.name}: {spark.table(fq(c, ts.table)).where(F.col('tileset') == ts.name).count()} tiles in {fq(c, ts.table)} ({time.time() - t0:.0f}s)")
    count_tiles(spark, fq(c, ts.table), ts.name, pic, ts)
    t1 = time.time()
    rows = V.gzip_tiles(TC.change_tile_rows(spark.table(fq(c, "change_polygons"))))
    V.write_tileset(spark, rows, fq(c, V.TILE_TABLE), TC.CHANGE_TILESET, metadata=change_meta(), tile_compression=V.TILE_COMPRESSION)
    stats = spark.table(fq(c, V.TILE_TABLE)).where(F.col("tileset") == TC.CHANGE_TILESET).agg(F.count("*").alias("n"), F.max(F.length("tile")).alias("big")).collect()[0]
    say(f"TILESET {TC.CHANGE_TILESET}: {stats.n} tiles in {fq(c, V.TILE_TABLE)}, largest {stats.big} bytes ({time.time() - t1:.0f}s)")
    if not stats.n:
        raise RuntimeError("the change tileset has no tiles. Fix: run the polygons step; change_polygons is empty.")
    return ts


# --- 4. the archives ---------------------------------------------------------------------------------------------------------------


def publish(spark, c, vint):
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    folder = dirs(c)["tiles"]
    os.makedirs(folder, exist_ok=True)
    ts = TC.old_tileset(vint["pad_window"][0])
    res = C.grid_of(vint["pad_window"][1][0]).res
    for name, table, meta in ((ts.name, ts.table, old_meta(ts, res)), (TC.CHANGE_TILESET, V.TILE_TABLE, change_meta())):
        path = f"{folder}/{name}.pmtiles"
        t0 = time.time()
        gbx_tiles_to_pmtiles(spark, fq(c, table), path, tileset=name, metadata=meta)
        info = pmtiles_info(path)
        header = {k: info[k] for k in ("tile_type", "tile_compression", "min_zoom", "max_zoom", "bounds", "tile_count")}
        say(f"PMTILES {path}: {os.path.getsize(path)} bytes in {time.time() - t0:.1f}s; header {header}")
    T.publish_tiles_view(spark, c["catalog"], c["schema"])  # the view `tiles` reads these tables too


# --- 5. the checks ---------------------------------------------------------------------------------------------------------------


def check(spark, c, vint):
    """Fail the task when the summary, or the three largest polygons and the three largest pads, disagree with an independent
    reading. A polygon with no pixel valid in both flights fails (`C.spot_verdict`)."""
    cals = read_calibration(spark, c)
    summary = {r.aoi_name: r.asDict() for r in spark.table(fq(c, "change_summary")).collect()}
    again = {r.aoi_name: r.asDict() for r in spark.sql(C.recount_sql(fq(c, "change_polygons"), fq(c, "wells"), LEASES)).collect()}
    failures = []
    for name, s in summary.items():
        a = again[name]
        say(f"CHECK {name}: summary {s['disturbed_acres_new']} acres, {s['new_pads']} pads, {s['pads_without_well_100m']} without a well; recount from the geometry {a['acres']:.2f} acres (EPSG:5070), {a['pads']} pads, {a['no_well']} without a well (EPSG:32613 buffer), {a['borderline']} borderline")
        failures += [f"{name}: {f}" for f in C.recount_verdict(s, a)]
    near = spark.sql(C.pipeline_recount_sql(fq(c, "change_polygons"), fq(c, "silver_pipelines"))).first().asDict()
    say(f"CHECK nearest_pipeline_m: {near['patches']} patches, {near['missing']} without a distance, {near['unreached']} with no pipeline within it, {near['closer']} with a nearer pipeline (st_dwithin of the centroid against every line)")
    failures += C.pipeline_recount_verdict(near)
    pick = ["id", "acres", "ndvi_drop", "window_name", F.call_function("st_astext", F.call_function("st_transform", F.col("geometry"), F.lit(C.UTM_SRID))).alias("wkt")]
    t = spark.table(fq(c, "change_polygons"))
    largest = t.orderBy(F.desc("acres")).limit(3).select(*pick).collect() + t.where("is_pad").orderBy(F.desc("acres")).limit(3).select(*pick).collect()
    if len(largest) < 3:
        failures.append(f"{len(largest)} change polygons, fewer than 3")
    for p in largest:
        old_year, old_files, new_year, new_files = vint[p.window_name]
        cal = cals[p.window_name][0]
        d = dirs(c)
        lease = C.window_utm(_shp_bounds(next(w.lease_wkt for w in NAIP_CHANGE_WINDOWS if w.name == p.window_name)))
        keep = C.intersect(C.bounds_of(f"{d['cogs']}/{p.window_name}_{old_year}.vrt"), C.bounds_of(f"{d['cogs']}/{p.window_name}_{new_year}.vrt"))
        files, res = C.lease_grid_files(new_files, lease, keep)
        s = C.spot_check(p.wkt, files, old_files, res, cal)
        bad = C.spot_verdict(s, p.ndvi_drop, cal)
        say(f"CHECK {p.id} ({p.acres} acres): {s['flagged_share']:.0%} of its {s['blocks']} blocks meet the rule in numpy; brightness {s['bright_old']:.0f} in {old_year}, {s['bright_new']:.0f} in {new_year}; NDVI drop {s['ndvi_drop']:.4f} (numpy) against {p.ndvi_drop} (GeoBrix){'; FAILS: ' + '; '.join(bad) if bad else ''}")
        failures += [f"{p.id}: {f}" for f in bad]
    if failures:
        raise RuntimeError(f"check failed: {'; '.join(failures)}. Fix: read the derive and polygons steps.")
    say("CHECK ok: the summary is reproduced from the geometry, and the largest polygons and pads are change in both vintages")


# --- main --------------------------------------------------------------------------------------------------------------------------


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--steps", default="", help=f"comma list of {', '.join(STEPS)}; empty runs all")
    ap.add_argument("--sensitivity", default="false", help="true runs the rule again at the values of change.SENSITIVITY_ON (a calibration run); off by default")
    return ap.parse_args(argv)


def set_sensitivity(on):
    """Turn the sensitivity passes on (the values of `C.SENSITIVITY_ON`) or off (none), for this run."""
    for name, values in C.SENSITIVITY_ON.items():
        setattr(C, name, tuple(values) if on else ())


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    c = _config.cfg_from_args(ns)
    steps = [s for s in ns.steps.split(",") if s] or list(STEPS)
    bad = [s for s in steps if s not in STEPS]
    if bad:
        raise SystemExit(f"unknown step {bad}. Fix: --steps takes {', '.join(STEPS)}")
    spark = SparkSession.builder.getOrCreate()
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    from databricks.labs.gbx import register

    register(spark, only=GBX_FUNCTIONS)
    t_all = time.time()
    vint = vintages(c)
    for w, (oy, of, ny, nf) in vint.items():
        say(f"VINTAGES {w}: {oy} ({len(of)} files) and {ny} ({len(nf)} files)")
    if "derive" in steps:
        set_sensitivity(str(ns.sensitivity).strip().lower() in ("1", "true", "yes"))
        say(f"SENSITIVITY passes: {'on' if C.SENSITIVITY else 'off'}")
        derive(spark, c, vint)
    if "polygons" in steps:
        polygons(spark, c, vint)
    if "tiles" in steps:
        build_tiles(spark, c, vint)
    if "publish" in steps:
        publish(spark, c, vint)
    if "check" in steps:
        check(spark, c, vint)
    say(f"DONE in {time.time() - t_all:.0f}s")


if __name__ == "__main__":
    main()
