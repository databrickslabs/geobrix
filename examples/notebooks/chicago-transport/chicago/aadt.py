"""Truck traffic beside a point: FHWA's Highway Performance Monitoring System (HPMS) sections, by state, no key.

The Federal Highway Administration publishes each state's HPMS sections as a public ArcGIS feature service on
`geo.dot.gov`. A section carries the annual average daily traffic (`aadt`) and its single-unit (`aadt_single_unit`) and
combination (`aadt_combination`, the tractor-trailers) truck shares. `combination_near` asks the services of the states a
point can be in for the sections within `radius_m` metres and returns the busiest one. Credit "FHWA HPMS".
"""

import json
import time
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


ATTEMPTS = 3  # tries of one service request: a transient failure (5xx, network) waits 1 s, then 2 s, then gives up
BACKOFF_S = 1.0

_FIX = (
    "Fix: check that geo.dot.gov answers (open the service URL), that the HPMS year {year} service still exists "
    "(`aadt.YEAR`), then run the cell again."
)


def _ask(url, year, _get, _sleep):
    """One service answer (parsed JSON), or None when the body is not JSON.

    A 5xx, a network failure and an ArcGIS error body with a 5xx code inside an HTTP 200 are retried with a growing wait;
    after the last try, and at once for a 4xx, `HttpError` or `NetworkError` is raised with the step to take.
    """
    for attempt in range(ATTEMPTS):
        last = attempt == ATTEMPTS - 1
        try:
            raw = _get(url)
            try:
                body = json.loads(raw)
            except ValueError:
                return None  # not a JSON answer: no section
            if isinstance(body, dict) and body.get("error"):
                err = body["error"]
                code = int(err.get("code", 400)) if isinstance(err, dict) else 400
                msg = err.get("message", err) if isinstance(err, dict) else err
                raise _http.HttpError(code, str(msg), "", url)
            return body
        except _http.HttpError as e:
            if e.code < 500 or last:
                raise _http.HttpError(e.code, f"{e.reason}. {_FIX.format(year=year)}", e.body, e.url or url) from None
        except _http.NetworkError as e:
            if last:
                raise _http.NetworkError(f"{e} {_FIX.format(year=year)}") from None
        _sleep(BACKOFF_S * 2**attempt)


def combination_near(lat, lon, radius_m=500, year=YEAR, _get=None, _sleep=time.sleep):
    """The busiest HPMS section within `radius_m` of the point, across the states the point can be in; None when none.

    A service that fails is retried (see `_ask`) and then raises: a point is `None` only when no state has a section
    near it, or a state answers with a body that is not JSON.
    """
    _get = _get or _http.get
    best = None
    for st in candidate_states(lat, lon):
        body = _ask(query_url(st, lat, lon, radius_m, year), year, _get, _sleep)
        hit = busiest((body or {}).get("features"))
        if hit and (best is None or hit["aadt_combination"] > best["aadt_combination"]):
            best = dict(hit, state=st)
    return best


def for_points(points, radius_m=500, year=YEAR, threads=12, _get=None, _sleep=time.sleep):
    """`points` is a list of `(key, lat, lon)`; returns `{key: result or None}` from `combination_near`, in parallel.

    A failing service raises (the first failure of any point); a `None` is a point with no section near it.
    """
    with ThreadPoolExecutor(max_workers=threads) as ex:
        res = list(ex.map(lambda p: combination_near(p[1], p[2], radius_m, year, _get=_get, _sleep=_sleep), points))
    return {p[0]: r for p, r in zip(points, res)}
