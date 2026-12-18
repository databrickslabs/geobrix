"""Compare each tileset's header bounds with the tiles it really holds, per zoom. Read-only.

    .venv-spatial/bin/python examples/apps/strata/scripts/check_tile_bounds.py [--fixtures] [--profile <cli profile> --warehouse <sql warehouse id>] \
        [--schema geospatial_docs.strata] [--volume data]

A MapLibre source never asks for a tile outside its `bounds` (the header box of the archive), so a header box tighter than the data at some zoom drops the
edge tiles of that zoom as the map pans. This lists, for each tileset, the tiles that are in the data but outside the header box: the box is short there.

  --fixtures            the archives under examples/apps/strata/fixtures (reads every tile of each)
  --profile/--warehouse the tile tables of a workspace (SELECT only) and the 127-byte header of each archive on the volume (one ranged read each)

Exit 0 always; the report is the result. A tile counts as inside when MapLibre's own test accepts it: from the floor of the box's west and north edges to the
ceil of its east and south edges, at that zoom.
"""

from __future__ import annotations

import argparse
import json
import math
import struct
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(HERE))

MAX_LAT = 85.0511287798


def frac(lng: float, lat: float, z: int) -> tuple[float, float]:
    n = 2**z
    lat = max(-MAX_LAT, min(MAX_LAT, lat))
    rad = math.radians(lat)
    return (lng + 180) / 360 * n, (1 - math.log(math.tan(rad) + 1 / math.cos(rad)) / math.pi) / 2 * n


def allowed(bounds: tuple[float, float, float, float], z: int) -> tuple[int, int, int, int]:
    """MapLibre's TileBounds.contains at a zoom: x in [floor(west), ceil(east)), y in [floor(north), ceil(south))."""
    w, s, e, n = bounds
    x0, y0 = frac(w, n, z)
    x1, y1 = frac(e, s, z)
    return math.floor(x0), math.floor(y0), math.ceil(x1) - 1, math.ceil(y1) - 1


def header(buf: bytes) -> dict:
    """The fields of a PMTiles v3 header that matter here (bounds in e7 degrees at 102, zooms at 100 and 101)."""
    if buf[:7] != b"PMTiles":
        raise ValueError("not a PMTiles archive")
    min_z, max_z = buf[100], buf[101]
    w, s, e, n = (v / 1e7 for v in struct.unpack_from("<iiii", buf, 102))
    return {"minzoom": min_z, "maxzoom": max_z, "bounds": (w, s, e, n)}


def report(name: str, hdr: dict, ranges: dict[int, tuple[int, int, int, int, int]]) -> dict:
    """`ranges[z]` = (min x, min y, max x, max y, tile count). Returns the zooms where data tiles fall outside the header box."""
    short = []
    for z, (x0, y0, x1, y1, count) in sorted(ranges.items()):
        ax0, ay0, ax1, ay1 = allowed(hdr["bounds"], z)
        miss = {side: d for side, d in (("west", ax0 - x0), ("north", ay0 - y0), ("east", x1 - ax1), ("south", y1 - ay1)) if d > 0}
        if miss:
            short.append({"z": z, "short_by_tiles": miss, "data": [x0, y0, x1, y1], "header_allows": [ax0, ay0, ax1, ay1], "tiles": count})
    return {"tileset": name, "header": hdr, "zooms": [min(ranges), max(ranges)] if ranges else None, "short": short}


def fixtures() -> list[dict]:
    from pmtiles.reader import MmapSource, Reader, all_tiles

    out = []
    for p in sorted((ROOT / "fixtures").glob("*.pmtiles")):
        with open(p, "rb") as f:
            hdr = header(f.read(127))
            f.seek(0)
            reader_src = MmapSource(f)
            ranges: dict[int, list[int]] = {}
            for (z, x, y), _data in all_tiles(reader_src):
                r = ranges.setdefault(z, [x, y, x, y, 0])
                r[0], r[1], r[2], r[3], r[4] = min(r[0], x), min(r[1], y), max(r[2], x), max(r[3], y), r[4] + 1
            _ = Reader  # the import documents which reader the app's fixtures use
            out.append({"source": "fixture", **report(p.stem, hdr, {z: tuple(v) for z, v in ranges.items()})})
    return out


def workspace(profile: str, warehouse: str, schema: str, volume: str) -> list[dict]:
    import subprocess
    import urllib.request

    from fixtures_from_dev import run

    catalog, sch = schema.split(".")
    env = json.loads(subprocess.run(["databricks", "auth", "env", "--profile", profile], check=True, capture_output=True, text=True).stdout)["env"]
    token = json.loads(subprocess.run(["databricks", "auth", "token", "--profile", profile], check=True, capture_output=True, text=True).stdout)["access_token"]
    host = env["DATABRICKS_HOST"].rstrip("/")
    out = []
    # the header box of each archive on the volume: the first 127 bytes, by one ranged read
    headers = {}
    listing = subprocess.run(["databricks", "fs", "ls", f"dbfs:/Volumes/{catalog}/{sch}/{volume}/tiles", "-l", "--profile", profile], check=True, capture_output=True, text=True).stdout
    for line in listing.splitlines():
        name = line.split()[-1] if line.split() else ""
        if name.endswith(".pmtiles"):
            req = urllib.request.Request(f"{host}/api/2.0/fs/files/Volumes/{catalog}/{sch}/{volume}/tiles/{name}", headers={"Authorization": f"Bearer {token}", "Range": "bytes=0-126"})
            with urllib.request.urlopen(req) as resp:  # noqa: S310 - the workspace host from the CLI profile
                headers[name.removesuffix(".pmtiles")] = header(resp.read())
    for table in ("tiles_mvt", "tiles_png", "tiles_webp", "tiles_terrain"):
        rows = run(profile, warehouse, f"SELECT tileset, z, min(x) AS x0, min(y) AS y0, max(x) AS x1, max(y) AS y1, count(*) AS n FROM {schema}.{table} GROUP BY tileset, z")
        by: dict[str, dict[int, tuple]] = {}
        for r in rows:
            by.setdefault(r["tileset"], {})[int(r["z"])] = (int(r["x0"]), int(r["y0"]), int(r["x1"]), int(r["y1"]), int(r["n"]))
        for name, ranges in by.items():
            if name not in headers:
                out.append({"source": f"{schema}.{table}", "tileset": name, "header": None, "short": [], "note": "no archive of this name on the volume"})
                continue
            out.append({"source": f"{schema}.{table}", **report(name, headers[name], ranges)})
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fixtures", action="store_true")
    ap.add_argument("--profile")
    ap.add_argument("--warehouse")
    ap.add_argument("--schema", default="geospatial_docs.strata")
    ap.add_argument("--volume", default="data")
    ap.add_argument("--json", action="store_true", help="print the report as JSON")
    a = ap.parse_args()
    results = []
    if a.fixtures:
        results += fixtures()
    if a.profile:
        results += workspace(a.profile, a.warehouse, a.schema, a.volume)
    if a.json:
        print(json.dumps(results, indent=2, default=list))
        return
    for r in results:
        verdict = "SHORT" if r["short"] else "ok"
        zs = f"z{r['zooms'][0]}-{r['zooms'][1]}" if r.get("zooms") else ""
        print(f"{verdict:6} {r['source']:34} {r['tileset']:16} {zs}")
        for s in r["short"]:
            print(f"         z{s['z']}: data x {s['data'][0]}..{s['data'][2]} y {s['data'][1]}..{s['data'][3]}, header allows x {s['header_allows'][0]}..{s['header_allows'][2]} y {s['header_allows'][1]}..{s['header_allows'][3]} (short by {s['short_by_tiles']}, {s['tiles']} tiles at this zoom)")


if __name__ == "__main__":
    main()
