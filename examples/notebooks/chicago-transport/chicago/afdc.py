"""EV charging stations from the AFDC Alternative Fuel Stations API (U.S. Department of Energy).

One call with the free `DEMO_KEY` returns every electric station of the states you name (`limit=all`), and the result is
cached to a file so the call is never repeated: `DEMO_KEY` allows only a few requests per hour per address, and a
shared Serverless egress address can be used up by other people. If the call is refused, the same data comes from the
name-and-email download form on https://afdc.energy.gov/data_download (no key, no account); put that JSON at
`out_path` and `fetch_stations` reads it.

Credit: `attribution.AFDC`. The station records state "any purpose whatsoever" reuse; power is the rated maximum.
"""

import json
import os
from urllib.parse import urlencode

from . import _cache, _http

AFDC_URL = "https://developer.nlr.gov/api/alt-fuel-stations/v1.json"

FALLBACK = (
    "No second call is made (a DEMO_KEY allows few requests per hour per address). Wait for the limit to reset, pass "
    "your own free key as api_key=, or download the stations from https://afdc.energy.gov/data_download (JSON, "
    "electric, your states) and save the file at out_path."
)


def request_url(states, api_key="DEMO_KEY"):
    """The one URL: every electric station (any status, any access) of `states`, as a single `limit=all` page."""
    q = {
        "api_key": api_key,
        "fuel_type": "ELEC",
        "state": ",".join(s.upper() for s in states),
        "status": "all",
        "access": "all",
        "limit": "all",
    }
    return f"{AFDC_URL}?{urlencode(q, safe=',')}"


def redacted_request_url(states, api_key="DEMO_KEY"):
    """`request_url` with the key replaced by `***`: the form to record or print."""
    return _http.redact(request_url(states, api_key))


def _read_cached(out_path, request_key):
    if not _cache.valid(out_path, request_key):
        return None
    try:
        with open(out_path, encoding="utf-8") as f:
            payload = json.load(f)
    except (OSError, ValueError):
        return None
    return payload if isinstance(payload, dict) and "fuel_stations" in payload else None


def fetch_stations(states, out_path, api_key="DEMO_KEY", _get=None):
    """The AFDC payload for `states` (a list such as `["IL", "IN", "WI"]`), from `out_path` when it is already there.

    A file at `out_path` that parses and holds `fuel_stations` is reused and nothing is requested, unless a sidecar
    shows it was fetched for other states. A file you downloaded yourself (no sidecar) is reused. Otherwise exactly one
    `limit=all` call is made (a 120 s timeout, no retry: a retry would spend a second call of the key's few per hour) and
    its JSON is written to `out_path` once. Any failure, a timeout or HTTP error or an answer that is not the station
    JSON, raises with the download-form fallback in the message. Returns the parsed payload.
    """
    request_key = _cache.key(states=sorted(s.upper() for s in states), fuel_type="ELEC")
    cached = _read_cached(out_path, request_key)
    if cached is not None:
        print(f"AFDC: reusing {out_path} ({len(cached['fuel_stations'])} stations)")
        return cached
    get = _get or (lambda url, **kw: _http.get(url, timeout=120, retries=0, **kw))
    try:
        body = get(request_url(states, api_key))
        payload = json.loads(body)
        if not isinstance(payload, dict) or "fuel_stations" not in payload:
            raise ValueError(f"the answer has no fuel_stations: {str(payload)[:200]}")
    except Exception as e:  # noqa: BLE001 - every failure gets the fallback text
        raise RuntimeError(f"AFDC call failed ({type(e).__name__}: {_http.redact(e)}). {FALLBACK}") from None
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    tmp = f"{out_path}.part"
    with open(tmp, "wb") as f:
        f.write(body)
    os.replace(tmp, out_path)
    _cache.stamp(out_path, request_key)
    print(f"AFDC: {len(payload['fuel_stations'])} stations written to {out_path}")
    return payload


def parse_stations(payload):
    """One dict per station: where it is, who runs it, and its ports by charging level and rated power.

    `ports_by_level` sums `ev_charging_units[].port_count` by `charging_level` (`1`, `2`, `dc_fast`); `max_kw` is the
    largest rated connector power (None when no connector states one); `nevi` is True for a NEVI-funded station.
    """
    out = []
    for s in payload.get("fuel_stations", []):
        by_level, max_kw = {}, None
        for u in s.get("ev_charging_units") or []:
            lvl = str(u.get("charging_level"))
            by_level[lvl] = by_level.get(lvl, 0) + int(u.get("port_count") or 0)
            for c in (u.get("connectors") or {}).values():
                kw = c.get("power_kw")
                if kw is not None and (max_kw is None or kw > max_kw):
                    max_kw = float(kw)
        funding = s.get("funding_sources") or []
        out.append(
            dict(
                id=s.get("id"),
                name=s.get("station_name"),
                lat=s.get("latitude"),
                lon=s.get("longitude"),
                street=s.get("street_address"),
                city=s.get("city"),
                state=s.get("state"),
                zip=s.get("zip"),
                status_code=s.get("status_code"),
                access_code=s.get("access_code"),
                facility_type=s.get("facility_type"),
                owner_type_code=s.get("owner_type_code"),
                network=s.get("ev_network"),
                maximum_vehicle_class=s.get("maximum_vehicle_class"),
                date_last_confirmed=s.get("date_last_confirmed"),
                open_date=s.get("open_date"),
                ports_dc=s.get("ev_dc_fast_num"),
                ports_l2=s.get("ev_level2_evse_num"),
                ports_l1=s.get("ev_level1_evse_num"),
                ports_by_level=by_level,
                ports_total=sum(by_level.values()) or None,
                max_kw=max_kw,
                connector_types=s.get("ev_connector_types") or [],
                funding_sources=funding,
                nevi="NEVI" in funding,
            )
        )
    return out
