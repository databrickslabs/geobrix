"""Truck parking availability from the public TPIMS feeds (Illinois, Indiana, Kentucky, Minnesota).

Five public feeds, none needs a key or a registration. Illinois, Kentucky and Minnesota publish the MAASTO
TPIMS Data Exchange Spec V2.2 (a static and a dynamic JSON array each). Indiana publishes its own GeoJSON: rest
areas carry the static and the dynamic fields in one feature, and a second feed holds the highway-sign messages.

One parser module serves the notebook (`grab`) and the scheduled job (`jobs/tpims_poll.py`), so the two never drift:

* `fetch_all` fetches every feed in parallel and never raises: a failed fetch becomes a record with `error` set.
* `parse_sites` and `parse_snapshots` turn the fetch records into rows (a bad feed gives an error row, never a
  lost poll).
* `poll_once` writes one poll to Delta; `grab` repeats it for a short sample.

The feeds state no licence. Cite the source (`attribution.TPIMS`) and do not republish raw archives.
"""

import json
import re
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from pyspark.sql import types as T

from . import _http

# feed -> list of (kind, url). Iowa, Kansas, Michigan and Wisconsin publish a feed only after a registration, and
# Ohio's published host does not resolve, so none of them is here.
FEEDS = {
    "IL": [
        ("static", "https://truckparking.travelmidwest.com/TPIMS_Static.json"),
        ("dynamic", "https://truckparking.travelmidwest.com/TPIMS_Dynamic.json"),
    ],
    "KY": [
        ("static", "http://www.trimarc.org/dat/tpims/TPIMS_Static.json"),
        ("dynamic", "http://www.trimarc.org/dat/tpims/TPIMS_Dynamic.json"),
    ],
    "MN": [
        ("static", "https://iris.dot.state.mn.us/iris/TPIMS_static"),
        ("dynamic", "https://iris.dot.state.mn.us/iris/TPIMS_dynamic"),
    ],
    "IN": [("restarea", "https://content.trafficwise.org/json/rest_area.json")],
    "IN_SIGNS": [("signs", "https://content.trafficwise.org/json/tpims.json")],
}
STATE_OF = {"IN_SIGNS": "IN"}

# (south, west, north, east) of each state, for the coordinate check: a site outside its state's box is kept as
# published and flagged (Indiana's site IN-706 is published at latitude 47.73).
STATE_BOX = {
    "IL": (36.9, -91.6, 42.6, -87.0),
    "IN": (37.7, -88.2, 41.8, -84.7),
    "KY": (36.4, -89.6, 39.2, -81.9),
    "MN": (43.4, -97.3, 49.5, -89.4),
}


def utcnow():
    return datetime.now(timezone.utc)


def parse_ts(s):
    """Parse the feeds' timestamp spellings to an aware UTC datetime; None when absent or unparseable."""
    if not s or not isinstance(s, str):
        return None
    t = s.strip().replace(" ", "T", 1)
    t = re.sub(r"Z$", "+00:00", t)
    t = re.sub(r"([+-]\d{2})$", r"\1:00", t)  # "-05" -> "-05:00"
    try:
        d = datetime.fromisoformat(t)
    except ValueError:
        return None
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def to_int(v):
    """An int, or None for anything that is not one ("LOW", "Unknown", None). A negative number stays negative."""
    try:
        return int(str(v).strip())
    except (TypeError, ValueError):
        return None


def to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


# ---- fetching -----------------------------------------------------------------------------------------------


def fetch(feed, kind, url, _get=None):
    """One feed fetch. Never raises: a failure comes back as a record with `error` set and `data` None."""
    _get = _get or _http.get
    t0 = time.time()
    status, body, err = None, None, None
    try:
        raw = _get(url, headers={"Accept": "application/json"})
        body = raw.decode("utf-8", "replace") if isinstance(raw, (bytes, bytearray)) else raw
        status = 200
    except _http.HttpError as e:
        status, err = e.code, f"HTTPError {e.code}: {e.reason}"
    except _http.NetworkError as e:
        err = str(e)[:500]
    except Exception as e:  # noqa: BLE001 - any other failure becomes an error row
        err = f"{type(e).__name__}: {e}"[:500]
    data = None
    if body is not None:
        try:
            data = json.loads(body)
        except ValueError as e:
            err = f"JSON parse error: {e}"[:500]
    elif err is None:
        err = "empty response"
    return dict(
        feed=feed,
        kind=kind,
        url=url,
        http_status=status,
        error=err,
        raw=body,
        data=data,
        elapsed_ms=int((time.time() - t0) * 1000),
        bytes=len(body) if body else 0,
    )


def fetch_all(_get=None, include_static=True):
    """Fetch every feed in parallel. `include_static=False` skips the static files (the sites change hourly at most)."""
    jobs = [
        (feed, kind, url) for feed, items in FEEDS.items() for kind, url in items if include_static or kind != "static"
    ]
    with ThreadPoolExecutor(max_workers=len(jobs)) as ex:
        return list(ex.map(lambda j: fetch(*j, _get=_get), jobs))


# ---- parsers: each returns a list of dicts ------------------------------------------------------------------


def dyn_rows_maasto(f):
    out = []
    for r in f["data"]:
        raw = r.get("reportedAvailable")
        out.append(
            dict(
                site_id=r.get("siteId"),
                name=None,
                lat=None,
                lon=None,
                capacity=to_int(r.get("capacity")),
                available=to_int(raw),
                available_raw=None if raw is None else str(raw),
                trend=r.get("trend"),
                is_open=r.get("open"),
                trust_data=r.get("trustData"),
                source_ts_raw=r.get("timeStamp"),
                source_ts=parse_ts(r.get("timeStamp")),
            )
        )
    return out


def static_rows_maasto(f):
    out = []
    for r in f["data"]:
        loc = r.get("location") or {}
        out.append(
            dict(
                site_id=r.get("siteId"),
                name=r.get("name"),
                highway=r.get("relevantHighway"),
                direction=r.get("directionOfTravel"),
                reference_post=r.get("referencePost"),
                exit_id=r.get("exitID"),
                lat=to_float(loc.get("latitude")),
                lon=to_float(loc.get("longitude")),
                city=loc.get("city"),
                county=None,
                capacity=to_int(r.get("capacity")),
                ownership=r.get("ownership"),
                amenities=r.get("amenities") or [],
                source_ts=parse_ts(r.get("timeStamp")),
            )
        )
    return out


def restarea_rows(f):
    """Indiana rest_area.json: returns (dynamic rows, static rows)."""
    dyn, sta = [], []
    for ft in f["data"].get("features", []):
        p, g = ft.get("properties") or {}, ft.get("geometry") or {}
        t = p.get("tpims") or {}
        sid = f"IN-{t.get('site_nbr') or ft.get('id')}"
        lon, lat = to_float((g.get("coordinates") or [None, None])[0]), to_float(
            (g.get("coordinates") or [None, None])[1]
        )
        name = p.get("site_area_description") or p.get("site_area_location")
        raw = t.get("tpims_message")
        status = p.get("site_area_status")
        dyn.append(
            dict(
                site_id=sid,
                name=name,
                lat=lat,
                lon=lon,
                capacity=to_int(t.get("capacity")),
                available=to_int(t.get("spaces_available")),
                available_raw=None if raw is None else str(raw),
                trend=None,
                is_open=None if status is None else status == "open",
                trust_data=None,
                source_ts_raw=t.get("last_data"),
                source_ts=parse_ts(t.get("last_data")),
            )
        )
        sta.append(
            dict(
                site_id=sid,
                name=name,
                highway=t.get("route") or p.get("site_route"),
                direction=p.get("site_area_label"),
                reference_post=None if p.get("mile_marker") is None else str(p.get("mile_marker")),
                exit_id=t.get("exit_nbr"),
                lat=lat,
                lon=lon,
                city=t.get("city"),
                county=p.get("county_name"),
                capacity=to_int(t.get("capacity")),
                ownership=t.get("ownership"),
                amenities=[a if isinstance(a, str) else json.dumps(a) for a in (ft.get("amenities") or [])],
                source_ts=parse_ts(t.get("last_data")),
            )
        )
    return dyn, sta


def signs_rows(f):
    out = []
    for ft in f["data"].get("features", []):
        p, g = ft.get("properties") or {}, ft.get("geometry") or {}
        coords = g.get("coordinates") or [None, None]
        raw = p.get("message1")
        out.append(
            dict(
                site_id=f"INSIGN-{p.get('device_nbr')}",
                name=p.get("title"),
                lat=to_float(coords[1]),
                lon=to_float(coords[0]),
                capacity=None,
                available=to_int(raw),
                available_raw=None if raw is None else str(raw),
                trend=None,
                is_open=None,
                trust_data=None,
                source_ts_raw=p.get("ontime"),
                source_ts=parse_ts(p.get("ontime")),
            )
        )
    return out


def coord_flag(state, lat, lon):
    """None when the coordinates look right, else why not: `no_coords` or `outside_state`. The row is kept either way."""
    if lat is None or lon is None:
        return "no_coords"
    box = STATE_BOX.get(state)
    if box and not (box[0] <= lat <= box[2] and box[1] <= lon <= box[3]):
        return "outside_state"
    return None


def _parse_one(f):
    """One fetch record parsed: `dict(fetch, snaps, sites, n_rows, error)`. The record itself is not changed.

    `error` is the fetch's own error, or the parse failure's (the feed then gives no rows).
    """
    out = dict(fetch=f, snaps=[], sites=[], n_rows=0, error=f["error"])
    if f["data"] is None:
        return out
    kind = f["kind"]
    try:
        if kind == "dynamic":
            out["snaps"] = dyn_rows_maasto(f)
        elif kind == "static":
            out["sites"] = static_rows_maasto(f)
        elif kind == "restarea":
            out["snaps"], out["sites"] = restarea_rows(f)
        else:
            out["snaps"] = signs_rows(f)
    except Exception as e:  # noqa: BLE001 - a parse bug in one feed must not lose the others
        out.update(snaps=[], sites=[], error=f"parse error: {type(e).__name__}: {e}"[:500])
        return out
    out["n_rows"] = len(f["data"]) if kind == "static" else len(out["snaps"])
    return out


def parse_fetches(fetches):
    """Parse every fetch record once. Pass the result as `parsed=` to the three functions below to avoid re-parsing."""
    return [_parse_one(f) for f in fetches]


def parse_sites(fetches, parsed=None):
    """The static site rows of the fetch records (MAASTO static files and Indiana's rest areas), one per `site_id`.

    A row has the `SITE_SCHEMA` columns (`first_seen`, `last_seen` are filled when the table is written) and
    `coord_flag`: None, or why the coordinates are doubtful. Coordinates are kept as published.
    """
    sites = {}
    for p in parsed or parse_fetches(fetches):
        f = p["fetch"]
        feed = f["feed"]
        state = STATE_OF.get(feed, feed)
        for r in p["sites"]:
            sites[r["site_id"]] = dict(
                r, feed=feed, state=state, url=f["url"], coord_flag=coord_flag(state, r.get("lat"), r.get("lon"))
            )
    return list(sites.values())


def parse_snapshots(fetches, sites, fetch_id, fetch_ts, parsed=None):
    """The snapshot rows of the fetch records: one per site, plus one error row per failed non-static fetch.

    `sites` (rows from `parse_sites`, or the site table's rows; where a site is listed twice the later row wins) fill
    the name and coordinates of the MAASTO dynamic rows, which carry none. A parse failure gives an error row.
    """
    known = {s["site_id"]: (s.get("lat"), s.get("lon"), s.get("name")) for s in sites}
    out = []
    for p in parsed or parse_fetches(fetches):
        f = p["fetch"]
        feed, kind = f["feed"], f["kind"]
        state = STATE_OF.get(feed, feed)
        fid = f"{fetch_id}-{feed}-{kind}"
        for r in p["snaps"]:
            row = dict(
                r, fetch_id=fid, fetch_ts=fetch_ts, feed=feed, state=state, http_status=f["http_status"], error=None
            )
            if row["site_id"] and row["lat"] is None and row["site_id"] in known:
                row["lat"], row["lon"], row["name"] = known[row["site_id"]]
            out.append(row)
        if p["error"] and kind != "static":
            out.append(
                dict(
                    fetch_id=fid,
                    fetch_ts=fetch_ts,
                    feed=feed,
                    state=state,
                    site_id=None,
                    name=None,
                    lat=None,
                    lon=None,
                    capacity=None,
                    available=None,
                    available_raw=None,
                    trend=None,
                    is_open=None,
                    trust_data=None,
                    source_ts_raw=None,
                    source_ts=None,
                    http_status=f["http_status"],
                    error=p["error"],
                )
            )
    return out


def fetch_rows(fetches, fetch_id, fetch_ts, parsed=None):
    """One row per feed fetch for the `tpims_fetches` table (the raw payload as STRING, status, timing, error)."""
    out = []
    for p in parsed or parse_fetches(fetches):
        f = p["fetch"]
        out.append(
            dict(
                fetch_id=f"{fetch_id}-{f['feed']}-{f['kind']}",
                fetch_ts=fetch_ts,
                feed=f["feed"],
                state=STATE_OF.get(f["feed"], f["feed"]),
                kind=f["kind"],
                url=f["url"],
                http_status=f["http_status"],
                elapsed_ms=f["elapsed_ms"],
                bytes=f["bytes"],
                n_rows=p["n_rows"],
                error=p["error"],
                raw_payload=f["raw"],
            )
        )
    return out


# ---- tables -------------------------------------------------------------------------------------------------

SNAPSHOT_SCHEMA = T.StructType(
    [
        T.StructField("fetch_id", T.StringType()),
        T.StructField("fetch_ts", T.TimestampType()),
        T.StructField("feed", T.StringType()),
        T.StructField("state", T.StringType()),
        T.StructField("site_id", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("capacity", T.IntegerType()),
        T.StructField("available", T.IntegerType()),
        T.StructField("available_raw", T.StringType()),
        T.StructField("trend", T.StringType()),
        T.StructField("is_open", T.BooleanType()),
        T.StructField("trust_data", T.BooleanType()),
        T.StructField("source_ts", T.TimestampType()),
        T.StructField("source_ts_raw", T.StringType()),
        T.StructField("http_status", T.IntegerType()),
        T.StructField("error", T.StringType()),
    ]
)

FETCH_SCHEMA = T.StructType(
    [
        T.StructField("fetch_id", T.StringType()),
        T.StructField("fetch_ts", T.TimestampType()),
        T.StructField("feed", T.StringType()),
        T.StructField("state", T.StringType()),
        T.StructField("kind", T.StringType()),
        T.StructField("url", T.StringType()),
        T.StructField("http_status", T.IntegerType()),
        T.StructField("elapsed_ms", T.IntegerType()),
        T.StructField("bytes", T.IntegerType()),
        T.StructField("n_rows", T.IntegerType()),
        T.StructField("error", T.StringType()),
        T.StructField("raw_payload", T.StringType()),
    ]
)

# The poller's site columns, plus `coord_flag` (why a site's coordinates are doubtful, else NULL).
SITE_SCHEMA = T.StructType(
    [
        T.StructField("site_id", T.StringType()),
        T.StructField("feed", T.StringType()),
        T.StructField("state", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("highway", T.StringType()),
        T.StructField("direction", T.StringType()),
        T.StructField("reference_post", T.StringType()),
        T.StructField("exit_id", T.StringType()),
        T.StructField("lat", T.DoubleType()),
        T.StructField("lon", T.DoubleType()),
        T.StructField("city", T.StringType()),
        T.StructField("county", T.StringType()),
        T.StructField("capacity", T.IntegerType()),
        T.StructField("ownership", T.StringType()),
        T.StructField("amenities", T.ArrayType(T.StringType())),
        T.StructField("source_ts", T.TimestampType()),
        T.StructField("url", T.StringType()),
        T.StructField("coord_flag", T.StringType()),
        T.StructField("first_seen", T.TimestampType()),
        T.StructField("last_seen", T.TimestampType()),
    ]
)


def _frame(spark, rows, schema):
    return spark.createDataFrame([tuple(r.get(f.name) for f in schema.fields) for r in rows], schema)


def _exists(spark, table):
    return spark.catalog.tableExists(table)


def poll_once(
    spark, snapshots_table, sites_table, fetches_table=None, force_static=False, _get=None, now=None, run_id=None
):
    """One poll: fetch every feed, append the snapshot rows, merge the static sites. Returns the snapshot row count.

    Static files are fetched when `force_static`, in the first five minutes of an hour, or when the sites table is
    missing or empty. `fetches_table` (optional) keeps one row per fetch with the raw payload.
    """
    now = now or utcnow()
    run_id = run_id or uuid.uuid4().hex[:12]
    have_sites = _exists(spark, sites_table) and not spark.table(sites_table).limit(1).isEmpty()
    do_static = force_static or now.minute < 5 or not have_sites
    fetches = fetch_all(_get, include_static=do_static)
    parsed = parse_fetches(fetches)
    new_sites = parse_sites(fetches, parsed)
    known = [r.asDict() for r in spark.table(sites_table).collect()] if have_sites else []
    snaps = parse_snapshots(fetches, known + new_sites, run_id, now, parsed)  # this run's static rows win
    _frame(spark, snaps, SNAPSHOT_SCHEMA).write.mode("append").saveAsTable(snapshots_table)
    if fetches_table:
        _frame(spark, fetch_rows(fetches, run_id, now, parsed), FETCH_SCHEMA).write.mode("append").saveAsTable(
            fetches_table
        )
    if new_sites:
        merged = {s["site_id"]: s for s in known}
        for s in new_sites:
            old = merged.get(s["site_id"], {})
            merged[s["site_id"]] = dict(s, first_seen=old.get("first_seen") or now, last_seen=now)
        # the table is read (collected) above, so overwriting it here is safe
        _frame(spark, list(merged.values()), SITE_SCHEMA).write.mode("overwrite").saveAsTable(sites_table)
    ok = sum(1 for p in parsed if not p["error"])
    print(
        f"tpims poll {run_id}: {ok}/{len(fetches)} fetches ok, {len(snaps)} snapshot rows, {len(new_sites)} static sites"
    )
    for p in parsed:
        f = p["fetch"]
        print(
            f"  {f['feed']:9s} {f['kind']:8s} http={f['http_status']} rows={p['n_rows']} {f['elapsed_ms']}ms err={p['error']}"
        )
    return len(snaps)


def grab(spark, n_polls, every_s, snapshots_table, sites_table, _get=None, _sleep=time.sleep):
    """A short sample: `n_polls` polls `every_s` seconds apart, appended to `snapshots_table`.

    The sites table is filled on the first poll. Returns the number of snapshot rows appended. A short grab is
    enough to fit an hour-of-week shape; it does not replace a long poll (`jobs/tpims_poll.py`).
    """
    total = 0
    for i in range(n_polls):
        if i:
            _sleep(every_s)
        n = poll_once(spark, snapshots_table, sites_table, _get=_get)
        total += n
        print(f"grab {i + 1}/{n_polls}: {n} snapshot rows ({total} so far)")
    return total
