"""Brand locations from All the Places: one GeoJSON file per chain, from the project's latest weekly run.

All the Places (https://www.alltheplaces.xyz) scrapes store locators into GeoJSON; the output is released as CC0.
`RUN_URL` redirects to the latest run, no key. Brand names and locations only: parking counts are not in these files
(`tapetro` and `loves` read the counts from the brands' own pages).
"""

import os

from . import _http

RUN_URL = "https://data.alltheplaces.xyz/runs/latest/output/{spider}.geojson"

# The truck-stop and travel-centre spiders the series reads (Pilot / Flying J, Love's, TA / Petro, Road Ranger, Kwik Trip).
SPIDERS = ("pilot_flying_j", "loves_us", "travelcenters_of_america_us", "road_ranger_us", "kwik_trip")


def fetch(spiders, out_dir, _get=None):
    """Download `{spider}.geojson` for each spider into `out_dir`; a file already there is kept. Returns the paths."""
    _get = _get or _http.get
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for sp in spiders:
        path = os.path.join(out_dir, f"{sp}.geojson")
        if not (os.path.exists(path) and os.path.getsize(path) > 0):
            body = _get(RUN_URL.format(spider=sp))
            with open(path + ".part", "wb") as f:
                f.write(body)
            os.replace(path + ".part", path)
            print(f"ATP {sp}: {len(body):,} bytes")
        paths.append(path)
    return paths


def in_bbox(features, bbox):
    """The point features inside `bbox` = (west, south, east, north). A feature with no point geometry is dropped."""
    w, s, e, n = bbox
    out = []
    for ft in features:
        g = ft.get("geometry") or {}
        c = g.get("coordinates")
        if g.get("type") == "Point" and c and len(c) >= 2 and w <= c[0] <= e and s <= c[1] <= n:
            out.append(ft)
    return out
