"""OpenStreetMap features through the Overpass API: rest areas, truck parking, parking lots, chargers, truck fuel.

Data (c) OpenStreetMap contributors, ODbL: credit them on every map (`attribution.OSM`) and keep what you derive from
it in your own schema. The public Overpass server is shared: one request at a time, a pause between requests, and a big
area is cut into one-degree tiles (`tiles`) so no single query times out.
"""

import json
import os
import time
from urllib.parse import quote

from . import _cache, _http

OVERPASS_URL = "https://overpass-api.de/api/interpreter"

# kind -> the Overpass filters that select it (each is one `nwr` statement)
KINDS = {
    "rest_area": ['["highway"="rest_area"]'],
    "hgv_parking": ['["amenity"="parking"]["hgv"~"^(yes|designated)$"]', '["amenity"="parking"]["capacity:hgv"]'],
    "parking_lot": ['["amenity"="parking"]'],
    # parking that states a capacity of ten or more spaces; the crosswalk keeps a lot of 20 or more that is not for trucks
    "car_parking": ['["amenity"="parking"]["capacity"~"^[0-9]{2,}$"]'],
    "charging": ['["amenity"="charging_station"]'],
    "fuel_hgv": [
        '["highway"="services"]["hgv"]',
        '["amenity"="fuel"]["hgv"="yes"]',
        '["amenity"="fuel"]["fuel:HGV_diesel"="yes"]',
    ],
}


def query(bbox, kinds, timeout_s=180):
    """The Overpass QL text for `kinds` inside `bbox` = (west, south, east, north), with geometry (`out geom`)."""
    unknown = [k for k in kinds if k not in KINDS]
    if unknown:
        raise ValueError(f"unknown kind(s) {unknown}; known: {sorted(KINDS)}")
    w, s, e, n = bbox
    box = f"({s},{w},{n},{e})"
    stmts = "".join(f"nwr{flt}{box};" for k in kinds for flt in KINDS[k])
    return f"[out:json][timeout:{timeout_s}];({stmts});out geom;"


def tiles(bbox, step_deg=1.0):
    """`bbox` cut into tiles of at most `step_deg` degrees, west to east then south to north."""
    w, s, e, n = bbox
    out = []
    y = s
    while y < n - 1e-9:
        y2 = min(y + step_deg, n)
        x = w
        while x < e - 1e-9:
            x2 = min(x + step_deg, e)
            out.append((round(x, 6), round(y, 6), round(x2, 6), round(y2, 6)))
            x = x2
        y = y2
    return out


# The server answers 429 (every worker busy) or 504 when it is at capacity and asks for exponential backoff.
BUSY_CODES = (429, 504)
BUSY_WAITS_S = (30, 60, 120, 240)


def _post_when_free(_get, q, _sleep):
    """POST the query; a busy server is asked again after each of `BUSY_WAITS_S`, then its error is raised."""
    for wait in (*BUSY_WAITS_S, None):
        try:
            return _get(
                OVERPASS_URL,
                data=("data=" + quote(q)).encode(),
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
        except _http.HttpError as e:
            if e.code not in BUSY_CODES or wait is None:
                raise
            print(f"Overpass is busy (HTTP {e.code}); waiting {wait} s")
            _sleep(wait)


def fetch(bbox, kinds, out_dir, _get=None, pause_s=5.0, step_deg=1.0, _sleep=time.sleep):
    """One query per tile and kind, each saved as `{kind}_{i:03d}.json` in `out_dir`; a file already there is kept when it was made by the same query.

    Returns the paths in order. `pause_s` is the wait after each request that was made.
    """
    _get = _get or (lambda url, **kw: _http.get(url, timeout=200, **kw))
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for kind in kinds:
        for i, tile in enumerate(tiles(bbox, step_deg)):
            path = os.path.join(out_dir, f"{kind}_{i:03d}.json")
            q = query(tile, [kind])
            if not _cache.valid(path, _cache.key(query=q)):
                body = _post_when_free(_get, q, _sleep)
                with open(path + ".part", "wb") as f:
                    f.write(body)
                os.replace(path + ".part", path)
                _cache.stamp(path, _cache.key(query=q))
                print(f"Overpass {kind} tile {i}: {len(json.loads(body).get('elements', []))} elements")
                _sleep(pause_s)
            paths.append(path)
    return paths


def _ring(geometry):
    return [[p["lon"], p["lat"]] for p in geometry]


def to_features(osm_json):
    """GeoJSON features from an Overpass `out geom` answer: nodes as points, closed ways as polygons, open ways as lines.

    A relation becomes a multipolygon of its closed `outer` members (members that do not close are left out). Tags are
    kept as properties, with `osm_type` and `osm_id`; the feature `id` is `way/123`.
    """
    out = []
    for el in osm_json.get("elements", []):
        t = el.get("type")
        props = dict(el.get("tags") or {}, osm_type=t, osm_id=el.get("id"))
        geom = None
        if t == "node" and "lat" in el:
            geom = {"type": "Point", "coordinates": [el["lon"], el["lat"]]}
        elif t == "way" and el.get("geometry"):
            r = _ring(el["geometry"])
            geom = (
                {"type": "Polygon", "coordinates": [r]}
                if len(r) >= 4 and r[0] == r[-1]
                else {"type": "LineString", "coordinates": r}
            )
        elif t == "relation":
            rings = [
                _ring(m["geometry"]) for m in el.get("members", []) if m.get("role") == "outer" and m.get("geometry")
            ]
            rings = [r for r in rings if len(r) >= 4 and r[0] == r[-1]]
            if rings:
                geom = {"type": "MultiPolygon", "coordinates": [[r] for r in rings]}
        if geom:
            out.append({"type": "Feature", "id": f"{t}/{el.get('id')}", "properties": props, "geometry": geom})
    return out
