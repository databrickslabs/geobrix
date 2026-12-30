"""Truck traffic beside a point: FHWA's Highway Performance Monitoring System (HPMS) sections, by state, no key.

The Federal Highway Administration publishes each state's HPMS sections as a public ArcGIS feature service on
`geo.dot.gov`. A section carries the annual average daily traffic (`aadt`) and its single-unit (`aadt_single_unit`) and
combination (`aadt_combination`, the tractor-trailers) truck shares. `combination_near` asks the services of the states a
point can be in for the sections within `radius_m` metres and returns the busiest one. Credit "FHWA HPMS".
"""

import json
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlencode

from . import _http

SERVICE = "https://geo.dot.gov/server/rest/services/Hosted/HPMS_FULL_{state}_{year}/FeatureServer/0/query"
YEAR = 2024
FIELDS = "route_id,f_system,aadt,aadt_combination,aadt_single_unit"

# (south, west, north, east) of the states a site can be in: wide boxes, so a point near a border asks both states
STATE_BOXES = {
    "IL": (36.9, -91.6, 42.6, -87.0),
    "IN": (37.7, -88.2, 41.8, -84.7),
    "WI": (42.4, -92.9, 47.1, -86.7),
    "MI": (41.6, -90.5, 48.3, -82.1),
    "IA": (40.3, -96.7, 43.6, -90.1),
    "OH": (38.3, -84.9, 42.0, -80.5),
    "KY": (36.4, -89.6, 39.2, -81.9),
    "MN": (43.4, -97.3, 49.5, -89.4),
}


def candidate_states(lat, lon):
    """The states whose box holds the point (one or two near a border)."""
    return [s for s, (so, we, no, ea) in STATE_BOXES.items() if so <= lat <= no and we <= lon <= ea]


def query_url(state, lat, lon, radius_m=500, year=YEAR):
    """The query that returns the sections of `state` within `radius_m` metres of the point (attributes only)."""
    q = {
        "geometry": f"{lon},{lat}",
        "geometryType": "esriGeometryPoint",
        "inSR": 4326,
        "spatialRel": "esriSpatialRelIntersects",
        "distance": radius_m,
        "units": "esriSRUnit_Meter",
        "outFields": FIELDS,
        "returnGeometry": "false",
        "f": "json",
    }
    return SERVICE.format(state=state, year=year) + "?" + urlencode(q)


def busiest(features):
    """The section with the largest combination-truck AADT among `features` (the ArcGIS answer's `features`), or None.

    The result has `aadt_combination`, `aadt_single_unit`, `aadt`, `f_system` and `route_id`; a section with no
    combination count does not count.
    """
    best = None
    for f in features or []:
        a = f.get("attributes") or {}
        if a.get("aadt_combination") is None:
            continue
        if best is None or a["aadt_combination"] > best["aadt_combination"]:
            best = {k: a.get(k) for k in ("aadt_combination", "aadt_single_unit", "aadt", "f_system", "route_id")}
    return best


def combination_near(lat, lon, radius_m=500, year=YEAR, _get=None):
    """The busiest HPMS section within `radius_m` of the point, across the states the point can be in; None when none.

    A service that fails is skipped (and the point stays None only if every candidate fails or has no section).
    """
    _get = _get or _http.get
    best = None
    for st in candidate_states(lat, lon):
        try:
            body = json.loads(_get(query_url(st, lat, lon, radius_m, year)))
        except (_http.HttpError, _http.NetworkError, ValueError):
            continue
        hit = busiest(body.get("features"))
        if hit and (best is None or hit["aadt_combination"] > best["aadt_combination"]):
            best = dict(hit, state=st)
    return best


def for_points(points, radius_m=500, year=YEAR, threads=12, _get=None):
    """`points` is a list of `(key, lat, lon)`; returns `{key: result or None}` from `combination_near`, in parallel."""
    with ThreadPoolExecutor(max_workers=threads) as ex:
        res = list(ex.map(lambda p: combination_near(p[1], p[2], radius_m, year, _get=_get), points))
    return {p[0]: r for p, r in zip(points, res)}
