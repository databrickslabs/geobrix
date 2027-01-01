"""Loaders for the statewide land step: TIGER counties and block groups, the University Lands wells, the WorldCover collection.

Downloads go to `<out_dir>/_source/` (scratch file, size check, `os.replace`), so a re-run reads the file it
already has. Nothing here needs Spark except `texas_wells`, which the library downloader drives. The
aggregation (`sum_blocks_to_groups`) is pure.
"""

import json
import os
from typing import Dict, Iterable, List, Optional, Sequence

from databricks.labs.gbx.sample.wells import WellsDownloader

#: Texas, lon/lat (west, south, east, north).
TX_BBOX = (-106.65, 25.84, -93.51, 36.50)
#: ESA WorldCover on the Planetary Computer: the STAC collection, the asset that holds the land-cover class
#: raster, and the product year.
WORLDCOVER = {"collection": "esa-worldcover", "asset": "map", "year": 2021}

TIGER_COUNTIES_URL = (
    "https://www2.census.gov/geo/tiger/GENZ2024/shp/cb_2024_us_county_500k.zip"
)
#: TIGER2020 block groups (geometry) and blocks (the 2020 census count, `POP20`, per block).
TIGER_BG_URL = "https://www2.census.gov/geo/tiger/TIGER2020/BG/tl_2020_{fips}_bg.zip"
TIGER_BLOCKS_URL = "https://www2.census.gov/geo/tiger/TIGER2020/TABBLOCK20/tl_2020_{fips}_tabblock20.zip"
_CHUNK = 1 << 20
#: A wells.geojson at or under this many bytes is an empty or failed download (the library downloader's own floor).
_WELLS_FLOOR = 1024


def download_file(url: str, dest: str, get=None) -> str:
    """Download `url` to `dest` once: skip an existing file, else write `<dest>.part`, check its size against the
    server's Content-Length and publish it with `os.replace`. Returns `dest`.

    `get` is `requests.get` by default (a seam for tests).
    """
    if os.path.isfile(dest) and os.path.getsize(dest) > 0:
        return dest
    if get is None:
        import requests

        get = requests.get
    os.makedirs(os.path.dirname(os.path.abspath(dest)), exist_ok=True)
    part = dest + ".part"
    resp = get(url, timeout=300, stream=True)
    resp.raise_for_status()
    expected = resp.headers.get("Content-Length")
    written = 0
    try:
        with open(part, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=_CHUNK):
                fh.write(chunk)
                written += len(chunk)
        if expected is not None and written != int(expected):
            raise RuntimeError(
                f"Downloaded {written} bytes from {url} but the server announced {expected}. "
                "Fix: rerun; the transfer was cut short."
            )
        if written == 0:
            raise RuntimeError(
                f"Downloaded no bytes from {url}. Fix: rerun; check the URL is still served."
            )
        os.replace(part, dest)
    finally:
        if os.path.exists(part):
            os.remove(part)
    return dest


def sum_blocks_to_groups(
    rows: Iterable[dict], county_fips: Sequence[str]
) -> Dict[str, int]:
    """Sum 2020 block populations to block groups: `{geoid12: total}`.

    Each row has `GEOID20` (the 15-digit block id: state 2, county 3, tract 6, block 4, whose first digit is
    its block group) and `POP20`. The block group is `GEOID20[:12]`; only blocks in the counties of
    `county_fips` (`GEOID20[2:5]`) are kept. A block with no `POP20` counts as 0.
    """
    counties = set(county_fips)
    out: Dict[str, int] = {}
    for r in rows:
        gid = str(r["GEOID20"])
        if gid[2:5] not in counties:
            continue
        pop = r["POP20"]
        out[gid[:12]] = out.get(gid[:12], 0) + (0 if pop is None else int(pop))
    return out


def blocks_in_counties(blocks, county_fips: Sequence[str]):
    """The rows of a blocks frame (`GEOID20`, `POP20`) in the listed counties, filtered in pandas so that only
    those rows are turned into dicts (Texas has about 900,000 blocks)."""
    return blocks[blocks["GEOID20"].astype(str).str[2:5].isin(list(county_fips))]


def _write_geoparquet(table, path: str, metadata: Optional[Dict[str, str]] = None) -> str:
    """Write a pyarrow table with a WKB column `geom_wkb` as GeoParquet (scratch file, then rename). `metadata`
    adds key-value pairs to the file's schema metadata."""
    import pyarrow.parquet as pq

    geo = {
        "version": "1.0.0",
        "primary_column": "geom_wkb",
        "columns": {"geom_wkb": {"encoding": "WKB", "geometry_types": []}},
    }
    meta = {b"geo": json.dumps(geo).encode()}
    meta.update({k.encode(): v.encode() for k, v in (metadata or {}).items()})
    table = table.replace_schema_metadata(meta)
    part = path + ".part"
    pq.write_table(table, part)
    os.replace(part, path)
    return path


def _read_zip(path: str, **kw):
    import pyogrio

    return pyogrio.read_dataframe(path, **kw)


def tiger_counties(state_fips: str, out_dir: str, get=None) -> str:
    """The counties of one state as GeoParquet `counties_<state_fips>.parquet` (`geoid, name, geom_wkb`), from the
    2024 TIGER cartographic boundary file. Returns the path."""
    import pyarrow as pa
    import shapely

    dest = os.path.join(out_dir, f"counties_{state_fips}.parquet")
    if os.path.isfile(dest):
        return dest
    src = download_file(
        TIGER_COUNTIES_URL,
        os.path.join(out_dir, "_source", os.path.basename(TIGER_COUNTIES_URL)),
        get,
    )
    df = _read_zip(src)
    df = df[df["STATEFP"] == state_fips]
    table = pa.table(
        {
            "geoid": pa.array(df["GEOID"].astype(str).tolist(), pa.string()),
            "name": pa.array(df["NAME"].astype(str).tolist(), pa.string()),
            "geom_wkb": pa.array(shapely.to_wkb(df.geometry.values), pa.binary()),
        }
    )
    return _write_geoparquet(table, dest)


#: The key of the block-group file's metadata that lists the counties (sorted FIPS codes) it was built for.
BG_COUNTIES_KEY = "gbx.counties"


def _file_counties(path: str) -> Optional[List[str]]:
    """The counties a block-group file was built for (its `gbx.counties` metadata); None for a file with no record."""
    import pyarrow.parquet as pq

    meta = pq.read_schema(path).metadata or {}
    raw = meta.get(BG_COUNTIES_KEY.encode())
    return None if raw is None else json.loads(raw)


def block_groups(
    state_fips: str, county_fips: List[str], out_dir: str, get=None
) -> str:
    """Block groups of the listed counties with their 2020 population, as GeoParquet `block_groups_<state_fips>.parquet`
    (`geoid, population, geom_wkb`). Returns the path.

    Geometry is the TIGER2020 block-group file; population is `POP20` of the TIGER2020 block file summed to
    block groups (`sum_blocks_to_groups`). Both are fetched once into `<out_dir>/_source/` (the block file
    for Texas is about 750 MB). Coordinates are NAD83 lon/lat, which this treats as WGS 84.

    The file name holds the state only, so the file records the counties it was built for (sorted FIPS codes,
    in its `gbx.counties` metadata). A call for other counties rebuilds the file; the same counties keep it.
    """
    import pyarrow as pa
    import shapely

    dest = os.path.join(out_dir, f"block_groups_{state_fips}.parquet")
    counties = sorted(set(county_fips))
    if os.path.isfile(dest) and _file_counties(dest) == counties:
        return dest
    src = os.path.join(out_dir, "_source")
    blocks_zip = download_file(
        TIGER_BLOCKS_URL.format(fips=state_fips),
        os.path.join(src, f"tl_2020_{state_fips}_tabblock20.zip"),
        get,
    )
    bg_zip = download_file(
        TIGER_BG_URL.format(fips=state_fips),
        os.path.join(src, f"tl_2020_{state_fips}_bg.zip"),
        get,
    )
    blocks = _read_zip(blocks_zip, columns=["GEOID20", "POP20"], read_geometry=False)
    pops = sum_blocks_to_groups(
        blocks_in_counties(blocks, county_fips).to_dict("records"), county_fips
    )
    bg = _read_zip(bg_zip, columns=["GEOID"])
    bg = bg[bg["GEOID"].isin(pops.keys())]
    geoids = bg["GEOID"].astype(str).tolist()
    table = pa.table(
        {
            "geoid": pa.array(geoids, pa.string()),
            "population": pa.array([pops[g] for g in geoids], pa.int64()),
            "geom_wkb": pa.array(shapely.to_wkb(bg.geometry.values), pa.binary()),
        }
    )
    return _write_geoparquet(table, dest, {BG_COUNTIES_KEY: json.dumps(counties)})


def texas_wells(out_dir: str, spark=None) -> str:
    """Download the University Lands WellSHL layer for Texas to `<out_dir>/wells.geojson`; returns that path.

    This is the University Lands (University of Texas System) "WellSHL" feature layer (28,835 wells when measured, all
    on University Lands acreage in West Texas), not every Texas well (about a million are on record). The service states no licence. The library `WellsDownloader` pages the service and checks the paged
    total against the server's `returnCountOnly`, so a short download raises. An existing, non-trivial
    `wells.geojson` is kept: a re-run does not page the service again.
    """
    dest = os.path.join(out_dir, "wells.geojson")
    if os.path.isfile(dest) and os.path.getsize(dest) > _WELLS_FLOOR:
        return dest  # a re-run reads the file it has; the service is not paged again
    WellsDownloader().download(TX_BBOX, out_dir, spark=spark)
    return dest


def _epoch_ms_to_date(ms):
    """An ArcGIS date (milliseconds since 1970-01-01, negative before it) as a `datetime.date`; None when missing."""
    import datetime

    if ms is None:
        return None
    return (
        datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=int(ms))
    ).date()


def read_wells(path: str) -> List[dict]:
    """The wells of the University Lands WellSHL GeoJSON at `path` (see `texas_wells`) as dicts, one per well with a point.

    Keys: `api` (the 10-digit API number as text), `operator` (`CompanyName`), `status` (`ZoneStatus`), `type`
    (`HoleDirection`: V vertical, H horizontal), `spud_date` (a date, or None), `county`, `lon` and `lat`. A feature
    with no point geometry is left out.
    """
    import json

    with open(path) as fh:
        features = json.load(fh)["features"]
    out = []
    for f in features:
        geom = f.get("geometry") or {}
        coords = geom.get("coordinates")
        if geom.get("type") != "Point" or not coords or len(coords) < 2:
            continue
        p = f.get("properties") or {}
        api = p.get("API")
        out.append(
            {
                "api": None if api is None else str(int(api)).zfill(10),
                "operator": p.get("CompanyName"),
                "status": p.get("ZoneStatus"),
                "type": p.get("HoleDirection"),
                "spud_date": _epoch_ms_to_date(p.get("SpudDate")),
                "county": p.get("County"),
                "lon": float(coords[0]),
                "lat": float(coords[1]),
            }
        )
    return out
