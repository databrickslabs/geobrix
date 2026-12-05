"""Stage the inputs of the notebook series for the listed seasons and the AOI: the first task of the h3_pixels_crop_yield_lf job.

It ports notebook 01 (`01_download`) without its Sentinel-2 and field-detection inputs: Stage IV precipitation, the 2006-2020
normals, gridMET (wind, maximum temperature, vapour pressure deficit), GRACE-DA and HLS (Earthdata token), the CSB field
polys, the NASS county yields (full AOI) and the Census county shapes (full AOI). It writes no Delta table but the
`downloads` ledger (in the bundle schema); the pipeline's Auto Loader inventories list the staged files.

The skip logic is config_nb's: `recorded_downloads` / `held_valid` decide, per dataset and season, from a stat of each
recorded file, so a run over held seasons takes minutes. A season NASS has not published is logged as pending: it is
forecast-only and never fails the run. A run for another area than the one the raw dir was staged for (its `_aoi.json`
marker, or the area the ledger records under it) stops before it writes (`check_aoi`), unless `--force-aoi true`.

When a part of the dataset layer (`<dataset>@<season>`) is staged whole, land marks it in `<raw dir>/_staged/<part>.json`
(`{"files": n, "bytes": b, "h3_res": r, "keys": {...}}`): every `downloads` row of the dataset and season is valid and its file is there; HLS also holds a
complete scene (red, NIR, Fmask) of the part's sensor; gridMET heat holds both variables. The marker also records what land
measured on the part's first tile, so no pipeline flow has to act on data (`_fit`): the fitted H3 resolution, the sub-tile side,
the date rule and, for HLS, the scene count and gridding partitions. Land refuses a part whose resolution differs from Stage IV's
normals' or from the one its dataset holds in another season. The pipeline grids a part once, after its marker appears.

    python land/land.py --catalog geospatial_docs --schema h3_pixels_crop_yield_lf --volume data \\
        --raw-dir "" --full-aoi true --seasons 2022,2023,2024,2025,2026 --earthdata-secret <catalog.schema.key>
"""
from __future__ import annotations

import argparse
import datetime as dt
import functools
import json
import os
import sys
from pathlib import Path


def transformations_dir(here=None):
    """The folder of the shared modules (`_config.py`, `_downloads.py`): next to the land folder. A job task runs this file
    with its own folder on sys.path and maybe no `__file__`, so the sys.path entries and the working directory are tried too."""
    spots = [Path(here).parent / "transformations"] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p) / "transformations", Path(p).parent / "transformations"]
    for spot in spots:
        if (spot / "_downloads.py").is_file():
            return str(spot.resolve())
    raise ImportError("transformations/_downloads.py not found next to the land folder. Fix: deploy the whole bundle folder.")


_here = globals().get("__file__")
_shared = transformations_dir(os.path.dirname(os.path.abspath(_here)) if _here else (sys.path[0] if sys.path else None))
if _shared not in sys.path:
    sys.path.insert(0, _shared)

import _config as C  # noqa: E402
import _downloads as D  # noqa: E402

SEASONAL = ("stage4", "gridmet", "grace", "hls", "gridmet_heat")  # one downloader call per season, in notebook 01's order
UNSEASONED = ("normals", "csb")  # one call, no season
EARTHDATA_DATASETS = ("grace", "hls")  # need the Earthdata token
LABELS = {"stage4": "Stage IV", "gridmet": "gridMET", "grace": "GRACE-DA", "hls": "HLS (August)", "gridmet_heat": "gridMET heat"}


ResolutionMismatch = C.ResolutionMismatch  # raised here, defined in _config so the measuring code can raise it too


class AoiMismatch(RuntimeError):
    """The ledger holds files staged for another area under this run's raw dir."""


def dirs(raw):
    return {"root": raw, **{k: f"{raw}/{k}" for k in ("csb", "stage4", "normals", "nass", "grace", "gridmet", "hls")},
            "census": D.counties_paths(raw)[0]}


def log_line(dataset, season, outcome, n=0):
    """One line per (dataset, season): `held (n files)`, `downloaded n`, or `pending (NASS not published)`."""
    tag = dataset if season is None else f"{dataset} {season}"
    text = {"held": f"held ({n} files)", "downloaded": f"downloaded {n}", "pending": "pending (NASS not published)"}.get(outcome, outcome)
    return f"... {tag}: {text}"


# ---- what to download and what to refuse (pure) ------------------------------------------------------------------------------


def classify(rows, seasons, bbox, exists=os.path.exists, force=False, months=D.MONTHS):
    """{(dataset, season): (skip, n)}: for each call a run would make, whether the ledger holds it and how many files it records."""
    out = {}
    for season in seasons:
        for ds in SEASONAL:
            out[(ds, season)] = D.held_valid(rows, ds, season, exists=exists, force=force, scope=D.download_scope(ds, bbox, months))
    for ds in UNSEASONED:
        out[(ds, None)] = D.held_valid(rows, ds, None, exists=exists, force=force, scope=D.download_scope(ds, bbox, months))
    return out


def plan_downloads(rows, seasons, bbox, exists=os.path.exists, force=False, months=D.MONTHS):
    """The (dataset, season) downloader calls the ledger does not hold. Per season: Stage IV, gridMET, GRACE-DA, HLS, then gridMET
    heat; after the last season, the normals and the CSB (season None: no season)."""
    return [k for k, (skip, _) in classify(rows, seasons, bbox, exists, force, months).items() if not skip]


def aoi_label(aoi):
    return {C.aoi_text(C.IOWA_BBOX): "full Iowa", C.aoi_text(C.DEMO_BBOX): "demo (Story + Boone)"}.get(aoi, "custom")


def check_aoi(rows, aoi, force, raw_dir=None, marker=None):
    """Raise AoiMismatch when the raw dir was staged for another area than `aoi` (text of the run's bbox): its marker
    (`<raw_dir>/_aoi.json`, checked first) names another area, or `rows` (the ledger) record one for files under `raw_dir`.
    A small-area run would otherwise take the held seasons of a full-Iowa raw dir for its own, and replace them."""
    if marker and marker != aoi and not force:
        raise AoiMismatch(f"the raw dir {raw_dir or ''} is marked (_aoi.json) as staged for AOI {marker} ({aoi_label(marker)}); "
                          f"this run is for AOI {aoi} ({aoi_label(aoi)}). Fix: point schema and raw_dir at this run's own folder, "
                          "or set force_aoi=true (--force-aoi) to stage for this area there and re-mark it.")
    under = (raw_dir.rstrip("/") + "/") if raw_dir else None
    other = sorted({r["aoi"] for r in rows if r.get("aoi") and r["aoi"] != aoi
                    and (under is None or str(r.get("out_file_path") or "").startswith(under))})
    if other and not force:
        held = "; ".join(f"{a} ({aoi_label(a)})" for a in other)
        raise AoiMismatch(f"the downloads ledger records files staged for AOI {held}{' under ' + raw_dir if raw_dir else ''}; "
                          f"this run is for AOI {aoi} ({aoi_label(aoi)}). Fix: point schema and raw_dir at this run's own folder, "
                          "or pass --force-aoi to stage for this area there.")


def _name(row):
    return os.path.basename(str(row.get("out_file_path") or ""))


def staged_plan(rows, seasons, exists=os.path.exists, size=None):
    """{part: (files, bytes)} of the parts of the dataset layer that `rows` (the `downloads` ledger) hold whole for `seasons`.
    `<dataset>@<season>` for stage4, normals, gridmet, gridmet_heat, grace, hls_l30 and hls_s30: every row of the dataset (and
    season) is valid and its file exists, there is at least one row, gridmet_heat holds tmmx and vpd, and an HLS sensor holds a
    complete scene. `precip_anomaly@<season>` follows where stage4 and normals are both held. `size(path)` gives a file's
    bytes where a row records none."""
    from databricks.labs.gbx.sample.hls import parse_name

    def sized(r):
        if r.get("out_file_sz") is not None:
            return int(r["out_file_sz"])
        try:
            return int((size or os.path.getsize)(r["out_file_path"]))
        except OSError:
            return 0

    def whole(ds, season):
        mine = [r for r in rows if r["dataset"] == ds and r["season"] == season]
        ok = bool(mine) and all(r["is_out_file_valid"] and r["out_file_path"] and exists(r["out_file_path"]) for r in mine)
        return mine if ok else []

    out = {}
    for season in seasons:
        for ds in ("stage4", "gridmet", "grace"):
            if mine := whole(ds, season):
                out[f"{ds}@{season}"] = (len(mine), sum(sized(r) for r in mine))
        if mine := whole("gridmet_heat", season):
            if all(any(_name(r).startswith(f"{v}_") for r in mine) for v in D.GRIDMET_HEAT_VARS):
                out[f"gridmet_heat@{season}"] = (len(mine), sum(sized(r) for r in mine))
        if mine := whole("normals", None):
            out[f"normals@{season}"] = (len(mine), sum(sized(r) for r in mine))
        if mine := whole("hls", season):
            # The sensors of a season are marked together: every sensor with a file in the ledger, each with a complete scene, or
            # none, so the layer and the scores (the August NDVI mean takes both) never hold one sensor and a later other.
            scenes = {}
            for r in mine:
                info = parse_name(str(r["out_file_path"]))
                if info:
                    scenes.setdefault(info["scene_id"], {"sensor": info["sensor"], "assets": set()})["assets"].add(info["asset_name"])
            present = {sc["sensor"] for sc in scenes.values()}
            complete = {sc["sensor"] for sc in scenes.values() if sc["assets"] >= {"red", "nir", "fmask"}}
            if present and present == complete:
                for sensor in sorted(present):
                    pick = [r for r in mine if (parse_name(str(r["out_file_path"])) or {}).get("sensor") == sensor]
                    out[f"hls_{sensor.lower()}@{season}"] = (len(pick), sum(sized(r) for r in pick))
        if f"stage4@{season}" in out and f"normals@{season}" in out:
            out[f"precip_anomaly@{season}"] = tuple(a + b for a, b in zip(out[f"stage4@{season}"], out[f"normals@{season}"]))
    return out


def check_resolutions(new, held, raw=None):
    """Raise ResolutionMismatch when `new` ({part: {"h3_res": r, "keys": {...}}}, measured now) and `held` (the markers already
    written) disagree: the keys of one part, Stage IV and the normals of a season (the anomaly joins them), or one dataset in two
    seasons, or the HLS sensors of one season. The check runs before any marker is written; `raw` gives the path of each held marker
    the message names (land keeps a measured marker, and the pipeline does not rebuild a part it already gridded)."""
    def redo(parts):
        """The way back for parts already marked (only a held part has a marker file to name), or "" where none is held."""
        files = [C.staged_marker_path(raw, p) if raw else f"_staged/{p}.json" for p in sorted(parts) if p in held]
        if not files:
            return ""
        return (f" Deleting the marker of a held part ({', '.join(files)}) makes land measure it again, but the pipeline does not "
                "rebuild a part it already gridded. To change a held part, use a fresh schema or drop the pipeline tables.")

    got = {p: m["h3_res"] for p, m in held.items() if "h3_res" in m}
    got.update({p: m["h3_res"] for p, m in new.items()})
    for part, m in new.items():
        res = {k: v["h3_res"] for k, v in (m.get("keys") or {}).items()}
        if len(set(res.values())) > 1:
            raise ResolutionMismatch(f"{part}: its keys fit different H3 resolutions {res}, and the layer holds one a dataset. "
                                     "Fix: check the staged files of this part.")
    for part in sorted(got):
        dataset, _, season = part.rpartition("@")
        if dataset == "stage4" and f"normals@{season}" in got and got[part] != got[f"normals@{season}"]:
            raise ResolutionMismatch(f"Stage IV fits H3 res {got[part]} and the normals res {got[f'normals@{season}']} in {season}, so "
                                     "the precipitation anomaly cannot join them. Fix: check the staged Stage IV and normals files.")
    for part in sorted(got):
        season = part.rpartition("@")[2]
        sensors = {p: r for p, r in got.items() if p.startswith("hls_") and p.rpartition("@")[2] == season}
        if part == min(sensors, default=None) and len(set(sensors.values())) > 1:
            raise ResolutionMismatch(f"the HLS sensors of {season} fit different H3 resolutions {sensors}, and the layer scores one "
                                     "August NDVI mean. Fix: check the staged HLS files, then run the land task again." + redo(sensors))
    for part in sorted(new):
        dataset = part.rpartition("@")[0]
        other = {p: r for p, r in got.items() if p.rpartition("@")[0] == dataset and r != got[part]}
        if other:
            raise ResolutionMismatch(f"{part} fits H3 res {got[part]}, but {dataset} is held at res {sorted(set(other.values()))} "
                                     f"({', '.join(sorted(other))}), and the layer holds one resolution a dataset. "
                                     "Fix: stage this season with the same files as the held ones." + redo(set(other) | {part}))


def check_field_resolution(field_h3_res, got):
    """NB02 cell 5: the field cells must be at least as fine as every dataset's fitted cells (`got`: {part: res})."""
    if got and field_h3_res is not None and field_h3_res < max(got.values()):
        worst = sorted(p for p, r in got.items() if r == max(got.values()))
        raise ResolutionMismatch(f"the field resolution (field_h3_res) is {field_h3_res}, finer datasets need more: {', '.join(worst)} "
                                 f"fit H3 res {max(got.values())}. Fix: set field_h3_res to at least {max(got.values())}.")


def mark_staged(raw, rows, seasons, exists=os.path.exists, size=None, describe=None, field_h3_res=None):
    """Write the marker of each part `staged_plan` finds whole (see `_config.write_staged_marker`). `describe(part)` measures
    one part on its first tile (`describe_part`) and returns {"h3_res", "keys"}; it runs only for a part with no measured marker.
    The resolution guards (`check_resolutions`) run before any marker is written. `precip_anomaly@<season>` follows where its
    Stage IV and normals parts are both measured, and takes their resolution. `field_h3_res` (the run's setting) must be at least
    as fine as every part's resolution (NB02). Returns the parts written."""
    plan = staged_plan(rows, seasons, exists, size)
    held = C.staged_part_info(raw)
    measured = {p for p, m in held.items() if "h3_res" in m}
    new = {p: describe(p) for p in plan if p not in measured and not p.startswith("precip_anomaly")}
    known = {**{p: held[p] for p in measured}, **new}
    for season in seasons:
        s4, nr, an = f"stage4@{season}", f"normals@{season}", f"precip_anomaly@{season}"
        if s4 in known and nr in known and an not in measured:
            new[an] = {"h3_res": known[s4]["h3_res"]}
    check_resolutions({p: m for p, m in new.items() if not p.startswith("precip_anomaly")}, held, raw)
    check_field_resolution(field_h3_res, {**{p: m["h3_res"] for p, m in held.items() if "h3_res" in m},
                                          **{p: m["h3_res"] for p, m in new.items()}})
    out = []
    for part, params in sorted(new.items()):
        n, b = plan.get(part, (0, 0))
        if C.write_staged_marker(raw, part, n, b, params):
            out.append(part)
    return out


def describe_part(spark, c, raw, part):
    """Measure one part on its first tile (the notebook's 02_fit_resolution and the first-tile reads of 03_datasets_to_h3): for
    each key of the part, `_fit.key_params` on the tiles a flow would grid (read from the staged files, not from an inventory).
    Returns {"h3_res": r, "keys": {key: params}}, `schema_file` in each key for the NetCDF reads."""
    import _fit
    import _layer as LY

    dataset, _, season = part.rpartition("@")
    season = int(season)
    inv_cache = {}

    def inv(name):
        if name not in inv_cache:
            inv_cache[name] = LY.listing_inventory(spark, dirs(raw)[name], name)
        return inv_cache[name]

    keys = {}
    for key in LY.part_keys(dataset):
        sf = LY.schema_file_for(raw, key)
        if key in LY.FILE_READ_KEYS and not sf:
            raise ValueError(f"{part}: no staged file of {key} to take the read schema from (a flow would have to open a file of "
                             "the table to find it). Fix: run the land task for this season so the files are staged, then again.")
        tiles = LY.part_tiles(spark, key, season, inv, c["bbox"], c["aoi_wkt"], c["hls_mask_bits"], sf, stage4_dir=dirs(raw)["stage4"])
        scenes = LY.hls_scene_rows(inv, key, season) if key in LY.HLS_DATASETS else None
        keys[key] = {**_fit.key_params(tiles, key, scenes), "schema_file": sf}
    res = {k["h3_res"] for k in keys.values()}
    if len(res) > 1:
        raise ResolutionMismatch(f"{part}: its keys fit different H3 resolutions {sorted(res)}. Fix: check the staged files.")
    print(f"... measured {part}: H3 res {res.pop()}")
    return {"h3_res": keys[next(iter(keys))]["h3_res"], "keys": keys}


def nass_report(seasons, years, counts=None):
    """(log lines, pending seasons) of NASS county yields for `seasons`, given the years the filtered table holds.
    A season after the latest year is pending, not an error; a gap below it raises ValueError."""
    published, pending = D.nass_published(seasons, years)
    lines = [f"... nass_yields {y}: held" + (f" ({counts[y]} counties)" if counts and y in counts else "") for y in published]
    return lines + [log_line("nass_yields", y, "pending") for y in pending], pending


def final_check(rows, seasons, expected):
    """The problems with the ledger after a run: an invalid row of this run's seasons, or an expected dataset with no row."""
    bad = [r for r in rows if not r["is_out_file_valid"] and (r["season"] is None or r["season"] in seasons)]
    problems = [f"{len(bad)} invalid files, for example {[r['out_file_path'] for r in bad[:3]]}"] if bad else []
    missing = sorted(set(expected) - {r["dataset"] for r in rows})
    return problems + ([f"no downloads rows for {missing}"] if missing else [])


def claim_aoi(raw, rows, aoi, force):
    """Refuse a run for another area than the raw dir was staged for (`check_aoi`: the marker, then the ledger), before any
    write. `force` replaces another area only where the raw dir holds no staged markers: those parts' run-once flows have run at
    the other area and are not rebuilt. Then mark the raw dir with this run's area, where it has no marker or `force` replaces another."""
    marker = C.read_aoi_marker(raw)
    try:
        check_aoi(rows, aoi, False, raw_dir=raw, marker=marker)
    except AoiMismatch:
        if not force:
            raise
        held = sorted(C.staged_parts(raw))
        if held:
            raise AoiMismatch(f"force_aoi=true cannot stage AOI {aoi} ({aoi_label(aoi)}) in {raw}: {C.STAGED_DIR}/ holds the markers of "
                              f"{len(held)} staged parts ({', '.join(held[:4])}{', ...' if len(held) > 4 else ''}), whose run-once flows have run "
                              "at the other area and will not be rebuilt. Fix: use a fresh schema and raw_dir, or drop the bundle's pipeline "
                              f"tables and delete {raw}/{C.STAGED_DIR}/ and {raw}/_aoi.json first.") from None
    if marker != aoi:
        C.write_aoi_marker(raw, aoi)


# ---- secrets -----------------------------------------------------------------------------------------------------------------


def read_secret(spark, ref):
    """Read a UC secret `catalog.schema.key` with the 3-argument `dbutils.secrets.get`; None (never raises) when it is unreadable.
    The value is never printed."""
    parts = ref.split(".")
    if len(parts) != 3:
        print(f"... unexpected secret ref '{ref}' (want catalog.schema.key)")
        return None
    try:
        try:
            from pyspark.dbutils import DBUtils

            dbutils = DBUtils(spark)
        except Exception:  # pragma: no cover - depends on the runtime
            from databricks.sdk.dbutils import RemoteDbUtils

            dbutils = RemoteDbUtils()
        return dbutils.secrets.get(*parts)
    except Exception as e:
        print(f"... secret read failed for '{ref}': {type(e).__name__}")
        return None


# ---- the downloads -----------------------------------------------------------------------------------------------------------


def _call(dataset, season, dl, spark, d, bbox):
    """The downloader result of one planned call: the notebook's own call (notebook 01 cells 3 and 9)."""
    from pyspark.sql import functions as F

    if dataset == "stage4":
        df = dl["stage4"].download([season], D.MONTHS["stage4"], d["stage4"], force=False, spark=spark)
    elif dataset == "gridmet":
        df = dl["gridmet"].download([season], d["gridmet"], force=False, spark=spark)
    elif dataset == "grace":
        df = dl["grace"].download(bbox, d["grace"], temporal=(f"{season}-05-01", f"{season}-09-30"), force=False, spark=spark)
    elif dataset == "hls":
        df = dl["hls"].download(bbox, d["hls"], temporal=(f"{season}-08-01", f"{season}-08-31"), force=False, spark=spark)
    elif dataset == "gridmet_heat":
        df = functools.reduce(_union, [dl["gridmet_heat"][v].download([season], d["gridmet"], force=False, spark=spark)
                                       for v in D.GRIDMET_HEAT_VARS])
    elif dataset == "normals":
        df = dl["nclim"].normals(d["normals"], force=False, spark=spark)
    elif dataset == "csb":
        df = dl["csb"].download(d["csb"], state_fips="19", force=False, spark=spark)
    else:
        raise ValueError(dataset)
    return df.withColumn("season", F.lit(season).cast("int"))


def _union(a, b):
    return a.unionByName(b)


def stage_nass(spark, raw, seasons, bbox):
    """The NASS Quick Stats file and its filtered county yields (a parquet next to it, which the pipeline's nass_county_yield reads)."""
    from databricks.labs.gbx import progress

    nass_dir = dirs(raw)["nass"]
    nass_file, parquet, record = D.nass_paths(nass_dir)
    recorded = json.loads(Path(record).read_text()) if os.path.isfile(record) else None
    years = {r["year"] for r in spark.read.parquet(parquet).select("year").distinct().collect()} if os.path.isdir(parquet) else set()
    kept = D.kept_nass_file(seasons, nass_file, recorded, years) if os.path.isdir(parquet) else None
    if kept:
        print(f"... nass_yields: held (1 files; {kept[0]}, {kept[1] / 1e6:.1f} MB, whole)")
        staged = spark.createDataFrame([(kept[0], "crops", nass_file, kept[1], True, dt.datetime.now(), None)], D.DOWNLOAD_DDL)
    else:
        staged = D.stage_nass_file(spark, nass_dir)
        with progress.step("Reading the NASS crops file", expected="1-3 min") as st:
            rows = D.iowa_corn_yields(nass_file)
            st.rows(len(rows))
        spark.createDataFrame(rows, D.NASS_DDL).coalesce(1).write.mode("overwrite").parquet(parquet)
        got = staged.first()
        Path(record).write_text(json.dumps({"name": got["item_id"], "size": int(got["out_file_sz"])}))
        print("... nass_yields: downloaded 1")
    D.record_downloads(spark, staged, "nass_yields", bbox)

    from pyspark.sql import functions as F

    yields = spark.read.parquet(parquet)
    assert yields.groupBy("county_fips", "year").count().where("count > 1").count() == 0, "two NASS yields for one county and year"
    assert yields.where("NOT county_fips RLIKE '^19[0-9]{3}$'").count() == 0, "a NASS county code outside Iowa"
    assert yields.select("ag_district").distinct().count() == 9, "Iowa has nine NASS agricultural districts"
    held_years = {r["year"] for r in yields.select("year").distinct().collect()}
    by_year = (yields.where(F.col("year").isin(sorted(set(seasons) & held_years))).groupBy("year")
               .agg(F.count("*").alias("counties"), F.round(F.avg("yield_bu_ac"), 1).alias("mean_bu_ac"),
                    F.min("yield_bu_ac").alias("min_bu_ac"), F.max("yield_bu_ac").alias("max_bu_ac")).orderBy("year").collect())
    counts = {r["year"]: r["counties"] for r in by_year}
    lines, pending = nass_report(seasons, held_years, counts)
    print("\n".join(lines))
    for r in by_year:
        print(f"... {r['year']}: {r['counties']} counties with a yield, mean {r['mean_bu_ac']} bu/acre ({r['min_bu_ac']} to {r['max_bu_ac']})")
        assert D.nass_year_looks_right(r["counties"], r["min_bu_ac"], r["max_bu_ac"]), f"{r['year']}: NASS yields look wrong"
    return pending


def stage_counties(spark, raw, bbox):
    """The Census county shapes (a zipped shapefile; the pipeline's iowa_counties reads it)."""
    from databricks.labs.gbx.sample import fetch_files

    folder, file = D.counties_paths(raw)
    os.makedirs(folder, exist_ok=True)
    was_valid = D.shapefile_zip_valid(file)
    got = fetch_files([("cb_2023_us_county_500k", "counties", D.COUNTIES_URL, os.path.basename(file))], folder, D.shapefile_zip_valid,
                      ("www2.census.gov",), force=False, spark=spark, label="Census counties")
    assert got.first()["is_out_file_valid"], f"{D.COUNTIES_URL} did not download whole. Fix: run land again."
    D.record_downloads(spark, got, "census_counties", bbox)
    print(log_line("census_counties", None, "held" if was_valid else "downloaded", 1))


def run_land(spark, c, earthdata_secret, force_aoi=False, exists=os.path.exists, secret_reader=None, downloaders=None,
             skip_earthdata=False, describe=None):
    """Stage the inputs of `c` (a `_config` dict). Raises AoiMismatch before it writes anything for a run of another area.
    A download that needs the Earthdata token fails where the secret cannot be read, unless `skip_earthdata`."""
    spark.sql(f"USE CATALOG {c['catalog']}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {c['schema']}")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {c['schema']}.{c['volume']}")
    spark.sql(f"USE SCHEMA {c['schema']}")
    raw, bbox, seasons = C.raw_dir(c), c["bbox"], c["seasons"]
    aoi = C.aoi_text(bbox)
    print(f"... land: AOI {aoi} ({aoi_label(aoi)}), seasons {seasons}, raw dir {raw}")

    ledger = D.recorded_downloads(spark, list(SEASONAL + UNSEASONED))
    claim_aoi(raw, ledger, aoi, force_aoi)  # before anything else is written

    for folder in dirs(raw).values():
        os.makedirs(folder, exist_ok=True)
    D.stamp_download_scope(spark, ["stage4", "gridmet", "grace", "hls"], bbox)  # a table from before the area and months columns
    rows = D.recorded_downloads(spark, list(SEASONAL + UNSEASONED))
    held = classify(rows, seasons, bbox, exists)
    calls = [k for k, (skip, _) in held.items() if not skip]
    for (ds, season), (skip, n) in held.items():
        if skip:
            print(log_line(ds, season, "held", n))

    skipped = []
    if any(ds in EARTHDATA_DATASETS for ds, _ in calls):  # the token is read only when a download needs it
        token = (secret_reader or read_secret)(spark, earthdata_secret)
        if token:
            os.environ["EARTHDATA_TOKEN"] = token
            print(f"... EARTHDATA_TOKEN loaded from {earthdata_secret}")
        elif not skip_earthdata:
            raise RuntimeError(f"land: {len([k for k in calls if k[0] in EARTHDATA_DATASETS])} HLS or GRACE-DA downloads need an Earthdata "
                               f"token, and the UC secret {earthdata_secret} could not be read. Fix: create the secret and grant "
                               "this job read access, or set skip_earthdata=true (--skip-earthdata) to leave those datasets out.")
        else:
            skipped = [k for k in calls if k[0] in EARTHDATA_DATASETS]
            calls = [k for k in calls if k not in skipped]
            for ds, season in skipped:
                print(log_line(ds, season, f"skipped (no Earthdata token; HLS and GRACE-DA need the UC secret {earthdata_secret})"))

    dl = downloaders if downloaders is not None else D.make_downloaders()
    d = dirs(raw)
    frames = {}
    for ds, season in calls:
        print(f"... {ds if season is None else f'season {season}'}: {LABELS.get(ds, ds)}")
        frames.setdefault(ds, []).append(_call(ds, season, dl, spark, d, bbox))
    for ds, parts in frames.items():
        D.record_downloads(spark, functools.reduce(_union, parts), ds, bbox)
    if frames:
        after = D.recorded_downloads(spark, list(frames))
        for ds, season in calls:
            print(log_line(ds, season, "downloaded", sum(1 for r in after if r["dataset"] == ds and r["season"] == season)))

    if c["full_aoi"]:
        stage_nass(spark, raw, seasons, bbox)
        stage_counties(spark, raw, bbox)
    else:
        print("... NASS county yields and the Census county shapes are not staged: the model reads them, and it needs full_aoi=true")

    expected = set(SEASONAL + UNSEASONED) - ({"grace", "hls"} if skipped else set())
    expected |= {"nass_yields", "census_counties"} if c["full_aoi"] else set()
    problems = final_check(D.recorded_downloads(spark, sorted(expected)), seasons, expected)
    if problems:
        raise RuntimeError("land: " + "; ".join(problems) + ". Fix: run land again (valid files are kept).")
    if describe is None:  # the notebook's gridding, measured here once: the gbx SQL functions, as the pipeline registers them
        import _fit
        import _layer as LY

        C.register_gbx(spark, full=True)
        _fit.check_spread_key(spark, LY.FANOUT)
        describe = functools.partial(describe_part, spark, c, raw)
    for part in mark_staged(raw, D.recorded_downloads(spark, list(SEASONAL + UNSEASONED)), seasons, exists, describe=describe,
                            field_h3_res=c["field_h3_res"]):
        print(f"... staged {part}")
    print(f"... land done: {len(held) - len(calls) - len(skipped)} calls held, {len(calls)} downloaded, {len(skipped)} skipped")
    return 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Stage the H3 Pixels (Crop Yield) inputs")
    C.add_cfg_args(p)
    p.add_argument("--earthdata-secret", default="geospatial_docs.vapor_eyes.earthdata_token",
                   help="catalog.schema.key of a UC secret holding an Earthdata Login token (HLS and GRACE-DA)")
    p.add_argument("--force-aoi", nargs="?", const="true", default=False, type=C.flag,
                   help="true: stage for this area even where the raw dir is marked or recorded for another one")
    p.add_argument("--skip-earthdata", nargs="?", const="true", default=False, type=C.flag,
                   help="true: leave HLS and GRACE-DA out when the Earthdata secret cannot be read, instead of failing")
    return p.parse_args(argv)


def main(argv=None):
    from pyspark.sql import SparkSession

    a = parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    return run_land(spark, C.cfg_from_args(a), a.earthdata_secret, force_aoi=a.force_aoi, skip_earthdata=a.skip_earthdata)


if __name__ == "__main__":
    # A Serverless Python task treats any SystemExit, even 0, as a failure: raise only on a failure code.
    _rc = main()
    if _rc:
        raise SystemExit(_rc)
