"""Ask a deployed Strata app for tiles from every engine and compare them with the Volume's, read-only.

    python examples/apps/strata/scripts/probe_engines.py --profile <cli profile> [--app strata] [--per-zoom 2] [--only naip,slope] [--clear-cache]

For each tileset of the app it reads a few tiles at three zooms through /api/tiles/<source>/..., with the Volume first (so its time is a
cold read), then DBSQL, Lakehouse RT and Lakebase. Lakebase serves the synced tile tables, so its bytes must equal the Volume's too. It prints, for each tileset and engine, the p50 and p95 of the server-side time of the
tiles the engine served, how many fell back to the Volume (and why), and whether the bytes equal the Volume's. It exits 1 when a tileset the catalog
(config/tile_catalog.json) says an engine holds fell back, or an engine's bytes differ. The token comes from `databricks auth token`; nothing is written to the workspace.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENGINES = ("dbsql", "rt", "lakebase")
HERO = (-103.84, 32.0)


def token(profile: str) -> str:
    out = subprocess.run(["databricks", "auth", "token", "--profile", profile, "-o", "json"], check=True, capture_output=True, text=True).stdout
    return json.loads(out)["access_token"]


def app_url(profile: str, app: str) -> str:
    out = subprocess.run(["databricks", "apps", "get", app, "--profile", profile, "-o", "json"], check=True, capture_output=True, text=True).stdout
    return json.loads(out)["url"].rstrip("/")


def tile_of(lon: float, lat: float, z: int) -> tuple[int, int]:
    n = 2**z
    return int((lon + 180) / 360 * n), int((1 - math.asinh(math.tan(math.radians(lat))) / math.pi) / 2 * n)


def picks(info: dict, per_zoom: int) -> list[tuple[int, int, int]]:
    w, s, e, n = info["bounds"]
    lon, lat = HERO if (w <= HERO[0] <= e and s <= HERO[1] <= n) else ((w + e) / 2, (s + n) / 2)
    out = []
    for z in sorted({info["minzoom"], (info["minzoom"] + info["maxzoom"]) // 2, info["maxzoom"]}):
        x0, y0 = tile_of(lon, lat, z)
        out += [(z, x0 + dx, y0 + dy) for dx in range(per_zoom) for dy in range(per_zoom)]
    return out


def get(base: str, tok: str, path: str) -> tuple[int, dict, bytes]:
    req = urllib.request.Request(base + path, headers={"Authorization": f"Bearer {tok}"})
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}, r.read()
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, e.read()


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    v = sorted(values)
    k = (len(v) - 1) * q
    lo, hi = math.floor(k), math.ceil(k)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", required=True)
    ap.add_argument("--app", default="strata")
    ap.add_argument("--per-zoom", type=int, default=2, help="tiles along each side at each of three zooms (2 gives 4 x 3 = 12)")
    ap.add_argument("--only", default="", help="comma-separated tilesets")
    ap.add_argument("--clear-cache", action="store_true", help="at the end, empty the app's caches (POST /api/admin/cache/clear), so the tiles this read are not served from them on stage")
    ns = ap.parse_args()
    base, tok = app_url(ns.profile, ns.app), token(ns.profile)
    catalog = json.loads((ROOT / "config" / "tile_catalog.json").read_text())["tilesets"]
    _, _, body = get(base, tok, "/api/tiles/info")
    info = json.loads(body)
    names = [n for n in (ns.only.split(",") if ns.only else sorted(catalog)) if n]
    failures: list[str] = []
    print(f"{'tileset':22} {'source':8} {'n':>3} {'p50 ms':>8} {'p95 ms':>8} {'fallback':>9}  same bytes")
    for name in names:
        if name not in info:
            print(f"{name:22} {'-':8} no archive on the Volume: the tile route cannot serve it")
            continue
        rows = []
        for z, x, y in picks(info[name], ns.per_zoom):
            row = {}
            for src in ("volume", *ENGINES):
                t0 = time.perf_counter()
                st, h, b = get(base, tok, f"/api/tiles/{src}/{name}/{z}/{x}/{y}")
                row[src] = {"status": st, "source": h.get("x-strata-source", ""), "ms": float(h.get("x-strata-ms", "nan")), "sha": hashlib.sha1(b).hexdigest() if b else None, "wall": (time.perf_counter() - t0) * 1000}
            rows.append(row)
        for src in ("volume", *ENGINES):
            mine = [r[src] for r in rows]
            served = [c for c in mine if c["status"] == 200 and c["source"].split(";")[0] == src and "fallback" not in c["source"]]
            fell = [c for c in mine if "fallback=" in c["source"]]
            reasons = sorted({c["source"].split("fallback=")[1] for c in fell})
            ms = [c["ms"] for c in served if not math.isnan(c["ms"])]
            same = ""
            if src in ("dbsql", "rt", "lakebase"):
                pairs = [(r[src], r["volume"]) for r in rows if r[src]["source"] == src and r[src]["status"] == 200]
                diff = [1 for a, v in pairs if a["sha"] != v["sha"]]
                same = f"{len(pairs) - len(diff)}/{len(pairs)}"
                if diff:
                    failures.append(f"{name} {src}: {len(diff)} tile(s) differ from the Volume's")
            if fell and src in ("dbsql", "rt", "lakebase") and name in catalog:
                failures.append(f"{name} {src}: {len(fell)} of {len(mine)} tiles fell back ({', '.join(reasons)})")
            p50 = f"{statistics.median(ms):.0f}" if ms else "-"
            p95 = f"{pct(ms, 0.95):.0f}" if ms else "-"
            fb = f"{len(fell)}/{len(mine)}" + (f" {','.join(reasons)}" if reasons else "")
            print(f"{name:22} {src:8} {len(served):>3} {p50:>8} {p95:>8} {fb:>9}  {same}")
    print()
    if ns.clear_cache:
        req = urllib.request.Request(base + "/api/admin/cache/clear", data=b"{}", method="POST", headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                print(f"the app's caches emptied: HTTP {r.status}")
        except urllib.error.HTTPError as e:
            failures.append(f"emptying the app's caches answered {e.code}")
    for f in failures:
        print("FAIL", f)
    print("ok" if not failures else f"{len(failures)} problem(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
