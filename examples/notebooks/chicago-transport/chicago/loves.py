"""Love's Travel Stops: parking, shower and fuel-lane counts from the store-search API behind loves.com.

Read `TERMS_NOTE` before you run this. The fetch refuses to run until you pass `accept_terms=True`, because the terms
of use ask for written consent before automated access. Nothing fetched here is committed or republished; the
notebook shows counts and provider-level figures, never a per-store listing.

The shape (`number`, `preferredName`, latitude and longitude, and the `customFields` / `mappedCustomFields` lists of
`fieldName` and `fieldValue`) is the one the All the Places spider for this site reads; this module reads the same
names and tolerates the list or the dict form of the custom fields.
"""

import hashlib
import json
import os
import re
import time

from . import _cache, _http

SEARCH_URL = "https://www.loves.com/api/search_stores"

TERMS_NOTE = (
    "Love's Online Properties terms of use (https://www.loves.com/en/terms-of-use) say: 'Without the prior written "
    "consent of Love's, you are not allowed (i) to modify, copy, mine, scrape, distribute, transmit, display, perform, "
    "reproduce, publish, license, create derivative works from, transfer or sell any information or material ... "
    "obtained from the Online Properties'. robots.txt allows all paths. Read the terms yourself; run this only if "
    "you have Love's consent or your own reading of the terms allows it, fetch the pages once, keep the file private "
    "and pass accept_terms=True. Without it, the per-site count comes from the other sources (the All the Places "
    "locations plus OpenStreetMap parking, TPIMS and the NTAD truck-stop layer)."
)


def _norm(name):
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


def _fields(rec):
    """Every custom field of a store as {normalised name: raw value}, whether the API gives a list or a dict."""
    found = {}

    def add(entry):
        if isinstance(entry, dict):
            name = entry.get("fieldName") or entry.get("smaFieldName") or entry.get("name") or entry.get("key")
            if name is not None:
                found.setdefault(_norm(name), entry.get("fieldValue", entry.get("value")))
            sma = entry.get("smaFieldName")
            if sma is not None:
                found.setdefault(_norm(sma), entry.get("fieldValue", entry.get("value")))

    def walk(node):
        if isinstance(node, list):
            for e in node:
                add(e)
        elif isinstance(node, dict):
            if "fieldName" in node or "smaFieldName" in node:
                add(node)
            else:
                for k, v in node.items():
                    if isinstance(v, (list, dict)):
                        walk(v)
                    else:
                        found.setdefault(_norm(k), v)

    walk(rec.get("customFields") or [])
    walk(rec.get("mappedCustomFields") or {})
    return found


def _int(v):
    try:
        return int(str(v).replace(",", "").strip())
    except (TypeError, ValueError):
        return None


def _bool(v):
    s = str(v).strip().lower()
    return True if s in ("true", "yes", "1", "y") else False if s in ("false", "no", "0", "n") else None


def parse_store(rec):
    """One store as numbers: `parkingspaces`, `showercount`, `dieselpumps`, `def_lanes`, `bobtail`, `rv`, `catscales`
    are ints (a numeric string becomes an int, anything else None); `overnight` is a bool or None."""
    f = _fields(rec)
    cat = f.get("catscales", f.get("catscale"))
    lat = rec.get("latitude", rec.get("lat"))
    lon = rec.get("longitude", rec.get("lng", rec.get("lon")))
    return dict(
        store_number=_int(rec.get("number", rec.get("storeNumber"))),
        name=rec.get("preferredName") or rec.get("name"),
        lat=float(lat) if lat not in (None, "") else None,
        lon=float(lon) if lon not in (None, "") else None,
        parkingspaces=_int(f.get("parkingspaces")),
        showercount=_int(f.get("showercount")),
        dieselpumps=_int(f.get("dieselpumps")),
        def_lanes=_int(f.get("defoflanes", f.get("deflanes"))),
        overnight=_bool(f.get("overnightparking")),
        bobtail=_int(f.get("bobtailspaces")),
        rv=_int(f.get("rvparkingspaces")),
        catscales=_int(cat) if _int(cat) is not None else (1 if _bool(cat) else 0 if _bool(cat) is False else None),
    )


def _store_key(store):
    """The store number, or (for a record without one) a hash of the record, so it is still deduplicated."""
    n = store.get("number", store.get("storeNumber"))
    return str(n) if n not in (None, "") else hashlib.sha256(json.dumps(store, sort_keys=True).encode()).hexdigest()


def fetch_stores(
    points, out_path, page_size=100, _get=None, accept_terms=False, max_pages=12, pause_s=1.0, _sleep=time.sleep
):
    """Pages through the store search from each `(lat, lon)` in `points` and writes the distinct stores to `out_path`.

    Returns the number of stores. A file already at `out_path` that parses is reused (nothing is requested) unless its sidecar shows other points. The search
    sorts by distance from the point, so a page shorter than `page_size` ends that point. `accept_terms=True` is
    required: see `TERMS_NOTE`.
    """
    request_key = _cache.key(points=[list(pt) for pt in points], page_size=page_size)
    if _cache.valid(out_path, request_key):
        try:
            with open(out_path, encoding="utf-8") as f:
                return len(json.load(f))
        except ValueError:
            pass
    if not accept_terms:
        raise PermissionError(TERMS_NOTE)
    _get = _get or _http.get
    stores = {}
    for lat, lon in points:
        for page in range(max_pages):
            body = {"pageNumber": page, "pageSize": str(page_size), "lat": lat, "lng": lon}
            raw = _get(SEARCH_URL, headers={"Content-Type": "application/json"}, data=json.dumps(body).encode())
            batch = json.loads(raw).get("stores", [])
            for s in batch:
                stores.setdefault(_store_key(s), s)
            print(f"Love's: point ({lat:.3f}, {lon:.3f}) page {page + 1}: {len(batch)} stores, {len(stores)} distinct")
            if len(batch) < page_size:
                break
            _sleep(pause_s)
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(list(stores.values()), f)
    _cache.stamp(out_path, request_key)
    return len(stores)
