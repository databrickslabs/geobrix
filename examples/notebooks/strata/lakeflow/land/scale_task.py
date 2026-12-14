"""The scale tier of the Strata data: the tasks of the `strata_lf_scale` job, one `--step` and one `--part` each.

The bundle variable `scale` is `hero` (the default: every task here prints that it adds nothing), `core` (order a: Loving and Ward counties) or
`core_all` (order b, every NAIP vintage: held, the task refuses it). The tier is landed whole, never swapped in: each file goes to local disk, is
checked, and is written whole to the Volume (`databricks.labs.gbx.sample`), with a manifest, so a part that fails or is run again fetches only
what is missing. Nothing is listed on the Volume to find what to fetch: the parts read the table `scale_manifest`, which the `manifest` step builds once.

Steps:

1. `manifest`  the AOI (the county polygons from Census TIGERweb), the NAIP items over it for the tier's vintages with each file's size, and the
               3DEP 1 m tiles over it: the table `scale_manifest`. `--dry-run` builds and prints it and writes nothing.
2. `naip`      part k of n of the NAIP files, whole, to `raw/scale/naip/<year>/`  (`NaipDownloader.download(whole=True, items=, part=)`).
3. `dem1m`     part k of n of the 3DEP 1 m tiles to `raw/scale/dem1m/`  (`DemDownloader.download_1m(items=, part=)`).
4. `vectors`   part k of 13 of the vector sources to `raw/scale/vectors/`: 1 Overture (six types, Texas and New Mexico), 2 and 5-8 the Texas
               wells in five longitude bands, 3 and 9-12 the RRC pipelines (layer 13) in the same bands, 4 the federal and state leases and the
               RRC survey abstracts, 13 the RRC pipelines of layer 14, the New Mexico wells and the EIA pipelines.
5. `rasters`   the FILE table `scale_rasters` (one row for each landed file) and one `mint_vrt` mosaic for each NAIP vintage and for the DEM, in
               `cogs/scale/`.
6. `aoi`       the seven footprint counties as `scale_aoi` (Census TIGERweb), the AOI-S flag on Loving and Ward: `land/scale_aoi.py`.
               The landed vector files are read by the pipeline (`scale_sdp_bronze`, `scale_sdp_silver`).

    python land/scale_task.py --step naip --part 2 --parts 4 --scale core --catalog <c> --schema <s>
"""

import argparse
import json
import os
import re
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path


def _add_bundle_dirs():
    """Put the bundle folder and its `transformations` folder on sys.path. A job task may have no `__file__`, so sys.path and the cwd are tried too."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "land" / "sources.py").is_file():
            for d in (spot, spot / "transformations"):
                if str(d) not in sys.path:
                    sys.path.insert(0, str(d))
            return
    raise ImportError("land/sources.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
from land import sources  # noqa: E402
from transformations import _config  # noqa: E402

STEPS = ("manifest", "naip", "dem1m", "vectors", "rasters", "aoi")
SCALES = ("hero", "core", "core_all")
MANIFEST_TABLE = "scale_manifest"
MANIFEST_DDL = (
    "source STRING, item_id STRING, year INT, name STRING, href STRING, bytes BIGINT, size_basis STRING, scale STRING, built_at TIMESTAMP, "
    "project STRING, utm_zone INT, x INT, y INT, published STRING"
)
ROOT = "raw/scale"

# what a tier lands. `held` is a tier that is built in the plan and waits for the user's go.
TIERS = {
    "core": {
        "counties": ("Loving", "Ward"),
        "state_fips": "48",
        "naip_years": (2012, 2024),
        "naip_parts": 4,
        "dem_parts": 2,
        "naip_workers": 16,
        "dem_workers": 4,
    },
    "core_all": {"held": "core_all is order (b), every NAIP vintage: held for the user's go. Fix: set scale=core."},
}
TIGERWEB = "https://tigerweb.geo.census.gov/arcgis/rest/services/TIGERweb/State_County/MapServer/11/query"
NAIP_HOST = "naipeuwest.blob.core.windows.net"

# Texas and New Mexico by bounding box: a vector source is read by box, so a box takes in a little of the next state
TX_BBOX = (-106.65, 25.84, -93.51, 36.50)
NM_BBOX = (-109.05, 31.33, -103.00, 37.00)
RRC = "https://gis.rrc.texas.gov/server/rest/services/rrc_public/RRC_Public_Viewer_Srvs/MapServer"
# The RRC server pages about 1,000 features in 2 s, one page after the other: its 1.4 million wells and 0.5 million pipeline segments
# do not fit one 50-minute part (both timed out at 49 min on dev, 2026-12-12). Each is cut into longitude bands of about 250,000 wells
# (the bands from the server's own counts by longitude); a feature on a band's edge comes in twice and the pipeline's silver keeps it once.
TX_BANDS = (TX_BBOX[0], -102.0, -100.0, -98.5, -97.0, TX_BBOX[2])


def band(i, bands=TX_BANDS):
    """The Texas box cut to longitude band `i` (from 1)."""
    return (bands[i - 1], TX_BBOX[1], bands[i], TX_BBOX[3])


# (name, service, layer, bbox): one GeoJSON each. The count a server states can be a little low (the RRC's is), so a count that differs is a note.
# Part 1 is Overture; parts 2 and 5-8 the Texas wells by band, 3 and 9-12 the RRC pipelines (layer 13) by band, 4 the leases, 13 the rest.
ARCGIS_PARTS = {
    2: [("wells_tx_b1", RRC, 1, band(1))],
    3: [("rrc_pipelines_b1", RRC, 13, band(1))],
    4: [
        ("blm_leases_tx", "https://nlsdbpubgis.blm.gov/arcgishub/rest/services/HUB/BLM_Natl_MLRS_Oil_and_Gas_Leases/FeatureServer", 0, TX_BBOX),
        ("blm_leases_nm", "https://nlsdbpubgis.blm.gov/arcgishub/rest/services/HUB/BLM_Natl_MLRS_Oil_and_Gas_Leases/FeatureServer", 0, NM_BBOX),
        ("glo_leases", "https://services1.arcgis.com/YWG34dhJxrbxQWdF/arcgis/rest/services/Oil_and_Gas_Leases_Active/FeatureServer", 0, TX_BBOX),
        ("rrc_surveys", RRC, 24, TX_BBOX),
    ],
    **{3 + i: [(f"wells_tx_b{i}", RRC, 1, band(i))] for i in range(2, 6)},
    **{7 + i: [(f"rrc_pipelines_b{i}", RRC, 13, band(i))] for i in range(2, 6)},
    13: [
        ("rrc_pipelines_14", RRC, 14, TX_BBOX),
        ("wells_nm_ocd", "https://gis.emnrd.nm.gov/arcgis/rest/services/OCDView/Wells_Public/FeatureServer", 0, NM_BBOX),
        (
            "eia_pipelines",
            "https://services2.arcgis.com/FiaPA4ga0iQKduv3/arcgis/rest/services/Natural_Gas_Interstate_and_Intrastate_Pipelines_1/FeatureServer",
            0,
            (NM_BBOX[0], TX_BBOX[1], TX_BBOX[2], NM_BBOX[3]),
        ),
    ],
}
VECTOR_PARTS = 13
OVERTURE_TYPES = (
    ("buildings", "building"),
    ("transportation", "segment"),
    ("transportation", "connector"),
    ("places", "place"),
    ("base", "infrastructure"),
    ("base", "water"),
)


def say(msg):
    print(msg, flush=True)


def _truthy(value):
    return str(value).strip().lower() in ("1", "true", "yes", "y")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--step", required=True, choices=STEPS)
    ap.add_argument("--scale", default="hero", help=f"the tier: {', '.join(SCALES)}")
    ap.add_argument("--part", type=int, default=1, help="this part, from 1")
    ap.add_argument("--parts", type=int, default=0, help="how many parts there are; 0 takes the tier's own count")
    ap.add_argument("--force", nargs="?", const="true", default="false", help="fetch even a file that is on the Volume and valid")
    ap.add_argument("--dry-run", nargs="?", const="true", default="false", help="manifest step: build and print, write nothing")
    return ap.parse_args(argv)


def tier_for(scale):
    """The tier's settings, or None for `hero`. `core_all` and a word that is not a tier stop the task with a Fix."""
    if scale not in SCALES:
        raise SystemExit(f"unknown scale {scale!r}. Fix: use one of {', '.join(SCALES)}.")
    if scale == "hero":
        return None
    tier = TIERS[scale]
    if tier.get("held"):
        raise SystemExit(tier["held"])
    return tier


def part_of(part, parts):
    """`(k, n)` for the library, k from 0, from a 1-based `--part` of `--parts`."""
    if not (1 <= part <= parts):
        raise SystemExit(f"part {part} of {parts} does not exist. Fix: use --part 1 to {parts}.")
    return part - 1, parts


def scale_dir(c, *rel):
    return os.path.join(f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}", ROOT, *rel)


def _retry(fn, what, tries=3, wait=20):
    return sources._retry(fn, tries=tries, wait=wait, what=what)


# --- 1. the manifest ----------------------------------------------------------------------------------------------------


def fetch_aoi(tier, get=None):
    """The AOI as a GeoJSON MultiPolygon string: the tier's counties from Census TIGERweb (EPSG:4326), and the county names it found."""
    import requests

    names = ", ".join(f"'{n}'" for n in tier["counties"])
    params = {
        "where": f"STATE='{tier['state_fips']}' AND BASENAME IN ({names})",
        "outFields": "BASENAME",
        "outSR": "4326",
        "f": "geojson",
    }

    def go():
        r = (get or requests.get)(TIGERWEB, params=params, timeout=90, headers=sources._UA)
        r.raise_for_status()
        return r.json()

    doc = _retry(go, "TIGERweb counties")
    feats = doc.get("features", [])
    found = sorted(f["properties"]["BASENAME"] for f in feats)
    if found != sorted(tier["counties"]):
        raise RuntimeError(f"TIGERweb returned {found}, not {sorted(tier['counties'])}. Fix: check the county names and the state code.")
    polys = []
    for f in feats:
        g = f["geometry"]
        polys += g["coordinates"] if g["type"] == "MultiPolygon" else [g["coordinates"]]
    return json.dumps({"type": "MultiPolygon", "coordinates": polys}), found


def _unsigned(href):
    """A signed URL without its query: the manifest holds no token, the download signs the file again when it fetches it."""
    return href.split("?", 1)[0]


def naip_sizes(items, head=None, workers=16):
    """`{item_id: bytes}` of NAIP items by a HEAD request to each (the hrefs are signed, so they work now)."""
    from concurrent.futures import ThreadPoolExecutor

    import requests

    def one(item):
        item_id, _year, href = item

        def go():
            r = (head or requests.head)(href, allow_redirects=True, timeout=60)
            r.raise_for_status()
            return int(r.headers["Content-Length"])

        return item_id, _retry(go, f"HEAD {item_id}", wait=5)

    with ThreadPoolExecutor(workers) as pool:
        return dict(pool.map(one, items))


def build_manifest(tier, scale, now, naip=None, dem=None, aoi=None, sizes=None):
    """`(rows, aoi_counties)`: the manifest rows for the tier. `naip`, `dem`, `aoi` and `sizes` are test seams for the downloaders and the AOI."""
    from databricks.labs.gbx.sample import DemDownloader, NaipDownloader

    geojson, counties = aoi or fetch_aoi(tier)
    items = (naip or NaipDownloader()).items_for_aoi(geojson, year=list(tier["naip_years"]))
    if not items:
        raise RuntimeError("the STAC search found no NAIP item over the AOI. Fix: check the county polygons and the vintages.")
    sizes = sizes if sizes is not None else naip_sizes(items)
    rows = []
    for item_id, year, href in items:
        name = href.split("?", 1)[0].rsplit("/", 1)[-1]
        rows.append(("naip", item_id, int(year), name, _unsigned(href), int(sizes[item_id]), "content-length", scale, now, None, None, None, None, None))
    tiles = (dem or DemDownloader()).discover_1m(json.loads(geojson), s3_fallback_states=("TX", "NM")).collect()
    for t in tiles:
        name = t["href"].rsplit("/", 1)[-1]
        # a 1 m square is its UTM zone, x and y: the part's manifest marks a tile a newer project replaced only by those
        rows.append(
            ("dem1m", t["item_id"], None, name, t["href"], int(t["size_bytes"] or 0), "tnm-api-stated", scale, now, t["project"], t["utm_zone"], t["x"], t["y"],
             t["publication_date"])  # fmt: skip
        )
    if not tiles:
        raise RuntimeError("the National Map lists no 3DEP 1 m tile over the AOI. Fix: check the county polygons.")
    return rows, counties


def estimates(rows, naip_parts, dem_parts):
    """Per-part sizes and the minutes each part takes at three copy rates (14, 50 and 75 MB per second, aggregate), as printable lines."""
    out = []
    for source, n in (("naip", naip_parts), ("dem1m", dem_parts)):
        mine = [r for r in rows if r[0] == source]
        total = sum(r[5] for r in mine)
        per = total / n
        mins = [per / (rate * 1e6) / 60 for rate in (14, 50, 75)]
        out.append(f"{source}: {len(mine)} files, {total / 1e9:.1f} GB, {n} parts of about {per / 1e9:.1f} GB: {mins[0]:.0f} / {mins[1]:.0f} / {mins[2]:.0f} min at 14 / 50 / 75 MB/s")
    return out


def step_manifest(spark, c, tier, scale, dry=False, **seams):
    now = datetime.now(timezone.utc)
    rows, counties = build_manifest(tier, scale, now, **seams)
    say(f"MANIFEST {scale}: counties {counties}")
    for line in estimates(rows, tier["naip_parts"], tier["dem_parts"]):
        say(f"MANIFEST {line}")
    years = {}
    for r in rows:
        if r[0] == "naip":
            years[r[2]] = years.get(r[2], 0) + 1
    say(f"MANIFEST naip files by year: {dict(sorted(years.items()))}")
    if dry:
        say("MANIFEST dry run: nothing written")
        return rows
    fq = f"{c['catalog']}.{c['schema']}.{MANIFEST_TABLE}"
    spark.createDataFrame(rows, MANIFEST_DDL).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(fq)
    spark.sql(
        f"COMMENT ON TABLE {fq} IS 'The files the scale tier lands: NAIP COGs (content length of each) and 3DEP 1 m tiles (the size the National Map states, which can be over the file). "
        "Built once by the manifest step; the parts read it. The hrefs hold no token.'"
    )
    say(f"MANIFEST {fq}: {len(rows)} rows")
    return rows


def read_manifest(spark, c, source):
    """The manifest rows of a source, sorted. Fails with a Fix when the manifest step has not run."""
    fq = f"{c['catalog']}.{c['schema']}.{MANIFEST_TABLE}"
    try:
        rows = spark.table(fq).where(f"source = '{source}'").collect()
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(f"cannot read {fq}: {type(exc).__name__}. Fix: run the manifest step first.") from exc
    if not rows:
        raise SystemExit(f"{fq} has no {source} rows. Fix: run the manifest step first.")
    return sorted(rows, key=lambda r: r["item_id"])


# --- 2 and 3. NAIP and the 1 m DEM --------------------------------------------------------------------------------------


def step_naip(spark, c, tier, part, parts, force=False, dl=None):
    from databricks.labs.gbx.sample import NaipDownloader

    rows = read_manifest(spark, c, "naip")
    items = [(r["item_id"], int(r["year"]), r["href"]) for r in rows]
    k, n = part_of(part, parts or tier["naip_parts"])
    out = scale_dir(c, "naip")
    os.makedirs(out, exist_ok=True)
    say(f"NAIP part {part} of {n}: {len(items)} items in the manifest, whole files to {out}")
    t0 = time.time()
    res = (dl or NaipDownloader()).download(
        None, out, whole=True, items=items, part=(k, n), workers=tier["naip_workers"], force=force
    )
    got = res.collect()
    say(f"NAIP part {part} of {n}: {len(got)} files, {sum(r['out_file_sz'] or 0 for r in got) / 1e9:.2f} GB in {time.time() - t0:.0f}s")
    return got


def step_dem(spark, c, tier, part, parts, force=False, dl=None):
    from databricks.labs.gbx.sample import DemDownloader

    rows = read_manifest(spark, c, "dem1m")
    k, n = part_of(part, parts or tier["dem_parts"])
    out = scale_dir(c, "dem1m")
    os.makedirs(out, exist_ok=True)
    say(f"DEM1M part {part} of {n}: {len(rows)} tiles in the manifest, whole files to {out}")
    t0 = time.time()
    got = (dl or DemDownloader()).download_1m(None, out, workers=tier["dem_workers"], items=_dem_items(spark, rows), part=(k, n), force=force).collect()
    say(f"DEM1M part {part} of {n}: {len(got)} files, {sum(r['out_file_sz'] or 0 for r in got) / 1e9:.2f} GB in {time.time() - t0:.0f}s")
    return got


def _dem_items(spark, rows):
    """The manifest rows as `discover_1m` rows (`download_1m` takes those, and lists nothing again)."""
    return spark.createDataFrame(
        [(r["item_id"], r["project"], r["utm_zone"], r["x"], r["y"], _get(r, "published"), r["bytes"], None, r["href"]) for r in rows],
        "item_id string, project string, utm_zone int, x int, y int, publication_date string, size_bytes long, item_bbox array<double>, href string",
    )


# --- 4. the vectors -----------------------------------------------------------------------------------------------------


def _have(path, check, force):
    return (not force) and os.path.exists(path) and bool(check(path))


def land_arcgis(out_dir, spec, force=False, downloader=None):
    """One ArcGIS layer as `<name>.geojson` in `out_dir`, kept when the file is there and valid. Returns `(name, features, server_count)`."""
    from databricks.labs.gbx.sample import ArcGisFeatureDownloader

    name, service, layer, bbox = spec
    dest = os.path.join(out_dir, f"{name}.geojson")
    if _have(dest, sources.vector_valid, force):
        say(f"VECTOR {name}: kept (valid file on the Volume)")
        return name, None, None
    dl = (downloader or ArcGisFeatureDownloader)(service, layer, out_sr=None)
    got = _retry(lambda: dl.download(bbox, dest, strict_count=False), name, tries=2, wait=30)
    say(f"VECTOR {name}: {got['features']} features, server count {got['server_count']}, {os.path.getsize(dest) / 1e6:.0f} MB")
    if not sources.vector_valid(dest):
        raise OSError(f"{name}.geojson did not validate after the write. Fix: run the part again.")
    return name, got["features"], got["server_count"]


def overture_keep(boxes):
    """A pyarrow filter on Overture's `bbox` struct that keeps a row meeting any of `boxes` (west, south, east, north)."""
    import pyarrow.dataset as ds

    expr = None
    for w, s, e, n in boxes:
        one = (ds.field("bbox", "xmin") <= e) & (ds.field("bbox", "xmax") >= w) & (ds.field("bbox", "ymin") <= n) & (ds.field("bbox", "ymax") >= s)
        expr = one if expr is None else (expr | one)
    return expr


def overture_type_file(fs, parts, boxes, dest, local, label):
    """One Overture type as a GeoParquet file `dest` (written whole): each part is read in record batches under a filter on the `bbox` struct (row-group
    pushdown) into a local file, then the part files are merged batch by batch, with the `geo` metadata's bbox set to the rows kept. Returns the row count."""
    import pyarrow.dataset as ds
    import pyarrow.parquet as pq

    from databricks.labs.gbx.sample._volume_io import publish_file

    import pyarrow as pa

    keep = overture_keep(boxes)
    files, rows = [], 0
    extents = []
    for i, path in enumerate(parts, start=1):
        part_file = os.path.join(local, f"{label}_{i}.parquet")

        def read(path=path, part_file=part_file):
            data = ds.dataset(path, filesystem=fs, format="parquet")
            writer, n, seen = None, 0, []
            try:
                for batch in data.to_batches(filter=keep):
                    if not batch.num_rows:
                        continue
                    table = pa.Table.from_batches([batch])
                    if writer is None:
                        writer = pq.ParquetWriter(part_file, table.schema, compression="zstd")
                    writer.write_table(table)
                    n += table.num_rows
                    got = sources._extent_of(table)
                    if got:
                        seen.append(got)
            finally:
                if writer is not None:
                    writer.close()
            return n, seen

        n, seen = _retry(read, f"overture {label} part {i}", tries=2, wait=20)
        extents += seen
        say(f"... overture {label}: part {i} of {len(parts)}: {n} rows")
        if n:
            files.append(part_file)
            rows += n
    if not files:
        raise OSError(f"no Overture {label} row meets Texas or New Mexico")
    merged = os.path.join(local, f"{label}.parquet")
    extent = [min(e[0] for e in extents), min(e[1] for e in extents), max(e[2] for e in extents), max(e[3] for e in extents)]
    sources._merge_parts(files, extent, merged)
    os.makedirs(os.path.dirname(dest), exist_ok=True)
    publish_file(merged, dest)
    return rows


def land_overture(out_dir, force=False, types=OVERTURE_TYPES, boxes=(TX_BBOX, NM_BBOX), source=None):
    """The six Overture types for Texas and New Mexico, one GeoParquet file each in `out_dir`. `source(theme, type)` gives `(fs, paths, release)` (a test seam)."""
    import pyarrow.fs as pafs

    from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
    from databricks.labs.gbx.sample import OvertureClient

    def discover(theme, type_):
        frame = _retry(lambda: OvertureClient().discover(_union(boxes), themes=[theme]).collect(), f"overture discover {theme}")
        rows = [r for r in frame if r["type"] == type_ and sources.OVERTURE_S3_HOST in r["href"]]
        if not rows:
            raise OSError(f"Overture lists no {theme}/{type_} part over Texas and New Mexico")
        paths = ["overturemaps-us-west-2/" + r["href"].split(".amazonaws.com/", 1)[1].split("?")[0] for r in rows]
        return pafs.S3FileSystem(anonymous=True, region="us-west-2"), paths, rows[0]["release"]

    local = new_local_temp_dir("gbx_overture_scale_")
    out = {}
    try:
        for theme, type_ in types:
            dest = os.path.join(out_dir, f"overture_{type_}.parquet")
            if _have(dest, sources.geoparquet_valid, force):
                say(f"VECTOR overture_{type_}: kept (valid file on the Volume)")
                continue
            fs, paths, release = (source or discover)(theme, type_)
            n = overture_type_file(fs, paths, boxes, dest, local, type_)
            say(f"VECTOR overture_{type_}: {n} rows, release {release}, {os.path.getsize(dest) / 1e6:.0f} MB")
            out[type_] = n
    finally:
        shutil.rmtree(local, ignore_errors=True)
    return out


def _union(boxes):
    return (min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes))


def step_vectors(c, tier, part, force=False, overture=None, arcgis=None):
    n = VECTOR_PARTS
    if not 1 <= part <= n:
        raise SystemExit(f"vectors has {n} parts. Fix: use --part 1 to {n}.")
    out = scale_dir(c, "vectors")
    os.makedirs(out, exist_ok=True)
    t0 = time.time()
    if part == 1:
        (overture or land_overture)(out, force=force)
    else:
        for spec in ARCGIS_PARTS[part]:
            (arcgis or land_arcgis)(out, spec, force=force)
    say(f"VECTORS part {part} of {n} done in {time.time() - t0:.0f}s")


# --- 5. the FILE table and the VRT mosaics ------------------------------------------------------------------------------


def _get(r, key):
    """`r[key]`, or None for a row of an older manifest that has no such column."""
    d = r if isinstance(r, dict) else r.asDict()
    return d.get(key)


def group_files(rows, base):
    """`{group: [path]}` of the files the manifest names: NAIP by year, the DEM as one group. Paths are built from the manifest, never listed.
    The DEM is in the order of publication, the newest last: in the mosaic a later source paints over an earlier one where both have
    heights, so where two projects overlap in a square the newer wins (the name breaks a tie, and goes first with no date)."""
    out, dem = {}, []
    for r in rows:
        if r["source"] == "naip":
            out.setdefault(f"naip_{r['year']}", []).append(os.path.join(base, "naip", str(r["year"]), r["name"]))
        else:
            dem.append(((_get(r, "published") or ""), r["name"]))
    groups = {k: sorted(v) for k, v in out.items()}
    if dem:
        groups["dem1m"] = [os.path.join(base, "dem1m", name) for _, name in sorted(dem)]
    return dict(sorted(groups.items()))


def wait_for(paths, tries=10, wait=3.0):
    """The paths that are still not on the Volume after `tries` stats (a worker's write can show late on the driver)."""
    missing = list(paths)
    for attempt in range(tries):
        missing = [p for p in missing if not os.path.exists(p)]
        if not missing or attempt == tries - 1:
            break
        time.sleep(wait)
    return missing


def lists_overviews(vrt):
    """Whether a VRT lists the overview factors its members share (`<OverviewList>`, written by mint_vrt since it reads them)."""
    with open(vrt, encoding="utf-8") as fh:
        return "<OverviewList" in fh.read()


def vrt_members(vrt):
    """The file names of the sources of a VRT's first band, in its order (a warped member's sidecar names its own source), or None."""
    import xml.etree.ElementTree as ET

    try:
        root = ET.parse(vrt).getroot()
    except (OSError, ET.ParseError):
        return None
    band = root.find("VRTRasterBand")
    if band is None:
        return None
    out = []
    for src in band:
        name = src.find("SourceFilename")
        if name is None:
            continue
        path = name.text or ""
        if path.endswith(".vrt"):  # a warped member: the file it warps
            try:
                inner = ET.parse(path if os.path.isabs(path) else os.path.join(os.path.dirname(vrt), path)).getroot().find(".//SourceDataset")
                path = inner.text if inner is not None else path
            except (OSError, ET.ParseError):
                pass
        out.append(os.path.basename(path))
    return out


def mosaic_res(rows):
    """The pixel size of a group's mosaic: the size most of its files have (ties: the finer). `mint_vrt` would take the finest, and a
    few 0.3 m New Mexico quarter quads on the state line would put all of Loving and Ward on a 0.3 m grid, four times the pixels."""
    counts = {}
    for r in rows:
        key = round(r["res_m"], 3)
        counts[key] = counts.get(key, 0) + 1
    return min(counts, key=lambda k: (-counts[k], k))


def step_rasters(spark, c, tier, force=False):
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.ds.file_gbx import gbx_file_write

    import raster as R

    base = scale_dir(c)
    mani = spark.table(f"{c['catalog']}.{c['schema']}.{MANIFEST_TABLE}").collect()
    groups = group_files(mani, base)
    missing = wait_for([p for ps in groups.values() for p in ps])
    if missing:
        raise SystemExit(f"{len(missing)} manifest file(s) are not on the Volume, for example {missing[:3]}. Fix: run the naip and dem1m parts again.")
    cogs = os.path.join(f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}", "cogs", "scale")
    os.makedirs(cogs, exist_ok=True)
    rows = []
    for group, files in groups.items():
        t0 = time.time()
        vrt = os.path.join(cogs, f"{group}.vrt")
        kind = "dem1m" if group == "dem1m" else "naip"
        vintage = None if group == "dem1m" else group.split("_")[1]
        mine = [R.raster_row(f, kind, vintage=vintage, note="whole source file; scale tier") for f in files]
        res = mosaic_res(mine)
        # a VRT minted before mint_vrt listed its members' overviews (<OverviewList>) reads the low zooms at full resolution, and one of
        # other files, or of the same in another order (a later source wins an overlap), is another mosaic: mint again
        if force or not os.path.exists(vrt) or not lists_overviews(vrt) or vrt_members(vrt) != [os.path.basename(f) for f in files]:
            # NAIP declares no NoData; black (0) is NoData as the change task reads it, and a file on another grid is warped into the
            # mosaic with 0 outside its footprint (mint_vrt refuses a warp with no NoData to fill with)
            mint_vrt(files, out=vrt, resolution=res, nodata=0 if kind == "naip" else None)
        sizes = sorted({round(r["res_m"], 3) for r in mine})
        say(f"VRT {group}: {len(files)} files at {sizes} m -> {vrt} at {res:g} m ({time.time() - t0:.0f}s)")
        rows += mine
        rows.append(R.raster_row(vrt, f"{kind}_vrt", vintage=vintage, note=f"mint_vrt mosaic of {len(files)} files at {res:g} m"))
    df = spark.createDataFrame(
        rows, "name string, kind string, vintage string, path string, footprint_wkb binary, crs string, res_m double, source_crs string, note string"
    )
    from _geo import PRODUCT
    from pyspark.sql import functions as F

    df = df.select("name", "kind", "vintage", "path", PRODUCT.from_wkb(F.col("footprint_wkb"), F.lit(4326)).alias("footprint"), "crs", "res_m", "source_crs", "note")
    table = f"{c['catalog']}.{c['schema']}.scale_rasters"
    gbx_file_write(df, table, file_mode="external", file_col="file", overwrite=True)
    spark.sql(f"COMMENT ON TABLE {table} IS 'The raster files of the scale tier, one row for each landed NAIP COG and 3DEP 1 m tile and for each mint_vrt mosaic, with a FILE column.'")
    say(f"SCALE_RASTERS {table}: {len(rows)} rows, {len(groups)} mosaics")
    return rows


# --- the task -----------------------------------------------------------------------------------------------------------


def main(argv=None):
    from pyspark.sql import SparkSession

    ns = parse_args(argv)
    tier = tier_for(ns.scale)
    if tier is None:
        say(f"scale={ns.scale}: the scale tier adds nothing ({ns.step} part {ns.part} skipped). Fix: set the bundle variable scale to core to land it.")
        return 0
    c = _config.cfg_from_args(ns)
    force = _truthy(ns.force)
    spark = SparkSession.builder.getOrCreate()
    if ns.step == "manifest":
        step_manifest(spark, c, tier, ns.scale, dry=_truthy(ns.dry_run))
    elif ns.step == "naip":
        step_naip(spark, c, tier, ns.part, ns.parts, force)
    elif ns.step == "dem1m":
        step_dem(spark, c, tier, ns.part, ns.parts, force)
    elif ns.step == "vectors":
        step_vectors(c, tier, ns.part, force)
    elif ns.step == "aoi":
        from land import scale_aoi

        scale_aoi.step_aoi(spark, c)
    else:
        step_rasters(spark, c, tier, force)
    return 0


if __name__ == "__main__":
    # A Serverless task runs under IPython, where sys.exit(0) raises SystemExit and fails the task: exit only on failure.
    _rc = main()
    if _rc:
        sys.exit(_rc)
