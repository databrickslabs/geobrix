"""The 3DEP flight of each site, its window, and the time of each LiDAR point.

USGS 3DEP lists every lidar collection (a work unit) in its index service, layer 8: the dates, the quality level (QL) and
the method. The public `usgs-lidar-public` bucket holds a subset as Entwine Point Tiles (EPT), one project per folder; the
`resources.geojson` file of the usgs-lidar repository lists them. `flights_for` reads the index, `ept_projects` the
resources file, and `pick_flight` takes the best flight that has an EPT: the best quality level, then the newest.

GPS time: 3DEP points carry adjusted standard GPS time (GPS seconds less 1e9), whatever the LAS header flag says. UTC is
`1980-01-06 + (gps_time + 1e9) s - the GPS-UTC leap seconds of that date` (18 from 2017-01-01).
"""
import datetime as _dt
import json
import math
import re

GPS_EPOCH_UNIX = 315964800          # 1980-01-06T00:00:00Z in Unix seconds
GPS_ADJUST = 1e9                    # adjusted standard GPS time = GPS time - 1e9

# GPS - UTC, in seconds, from each date on (IERS bulletins; none added since 2017-01-01)
LEAP_SECONDS = (
    ("1981-07-01", 1), ("1982-07-01", 2), ("1983-07-01", 3), ("1985-07-01", 4), ("1988-01-01", 5), ("1990-01-01", 6),
    ("1991-01-01", 7), ("1992-07-01", 8), ("1993-07-01", 9), ("1994-07-01", 10), ("1996-01-01", 11), ("1997-07-01", 12),
    ("1999-01-01", 13), ("2006-01-01", 14), ("2009-01-01", 15), ("2012-07-01", 16), ("2015-07-01", 17), ("2017-01-01", 18),
)

LOCAL_TZ = "America/Chicago"        # pass times are given in Chicago time (CDT in summer, CST in winter)
CELL_M = 0.5                        # the raster grid of the series' LiDAR work


def leap_seconds(utc_date):
    """GPS - UTC in seconds on a date (`YYYY-MM-DD` or a date)."""
    d = str(utc_date)[:10]
    n = 0
    for start, leap in LEAP_SECONDS:
        if d >= start:
            n = leap
    return n


def _adjusted_gps_at(date_text, leap):
    """The adjusted GPS time at 00:00 UTC of a date, in the GPS scale of that date."""
    unix = _dt.datetime.fromisoformat(date_text).replace(tzinfo=_dt.timezone.utc).timestamp()
    return unix - GPS_EPOCH_UNIX + leap - GPS_ADJUST


def leap_sql(col):
    """A SQL expression that gives the leap seconds of the adjusted GPS time in `col`, from `LEAP_SECONDS`."""
    whens = " ".join(f"WHEN {col} >= {_adjusted_gps_at(d, leap):.0f} THEN {leap}" for d, leap in reversed(LEAP_SECONDS))
    return f"(CASE {whens} ELSE 0 END)"


def gpstime_utc_sql(col, leap_col_or_value):
    """A SQL expression for the UTC TIMESTAMP of adjusted GPS time `col`, less the leap seconds given (a column or a number)."""
    return f"timestamp_seconds({col} + 1e9 + {GPS_EPOCH_UNIX} - {leap_col_or_value})"


def split_passes_sql(time_col, gap_s=600, source="site_points", key="site_id"):
    """SQL that gives each whole second of points of `source` its pass: a new pass starts after a gap over `gap_s` seconds.

    The rows are `(key, sec, n, pass_id)`, `pass_id` from 1 within each `key`. Working on whole seconds, not points, keeps
    the window small: a pass of half a minute is about 30 rows. Join the points back on `(key, floor(time_col))`.
    """
    return f"""
SELECT {key}, sec, n, CAST(sum(CASE WHEN gap IS NULL OR gap > {gap_s} THEN 1 ELSE 0 END)
       OVER (PARTITION BY {key} ORDER BY sec ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS INT) AS pass_id
FROM (SELECT {key}, sec, n, sec - lag(sec) OVER (PARTITION BY {key} ORDER BY sec) AS gap
      FROM (SELECT {key}, CAST(floor({time_col}) AS BIGINT) AS sec, count(*) AS n FROM {source} GROUP BY ALL))
""".strip()


def ql_rank(ql):
    """The rank of a quality level (`QL 1`, `QL1`): its number, lower is denser; 9 when there is none."""
    m = re.search(r"QL\s*(\d)", str(ql or ""), re.I)
    return int(m.group(1)) if m else 9


def _date(v):
    """An index date (epoch milliseconds, or text) as `YYYY-MM-DD`; None stays None."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return _dt.datetime.fromtimestamp(v / 1000.0, tz=_dt.timezone.utc).date().isoformat()
    return str(v)[:10]


def _read(obj):
    if isinstance(obj, dict):
        return obj
    with open(obj) as fh:
        return json.load(fh)


def load_index(index_geojson):
    """The index features as `(properties, shapely geometry)` pairs, built once so many sites can be looked up."""
    import shapely

    return [(f["properties"], shapely.geometry.shape(f["geometry"])) for f in _read(index_geojson)["features"] if f.get("geometry")]


def flights_for(index_geojson, site_bbox):
    """The flights of the 3DEP index whose footprint meets `site_bbox` (west, south, east, north in degrees).

    `index_geojson` is the layer-8 GeoJSON (a path or a dict) or what `load_index` returns. Each flight is a dict:
    `workunit`, `project`, `collect_start`, `collect_end` (`YYYY-MM-DD`), `ql` (`QL1`) and `p_method`.
    """
    import shapely

    feats = index_geojson if isinstance(index_geojson, list) else load_index(index_geojson)
    box = shapely.box(*site_bbox)
    out = []
    for p, g in feats:
        if g.intersects(box):
            r = ql_rank(p.get("ql"))
            out.append({"workunit": p.get("workunit"), "project": p.get("project"), "collect_start": _date(p.get("collect_start")),
                        "collect_end": _date(p.get("collect_end")), "ql": f"QL{r}" if r < 9 else p.get("ql"), "p_method": p.get("p_method")})
    return sorted(out, key=lambda f: (f["collect_end"] or "", f["workunit"] or ""))


def ept_projects(resources_geojson):
    """The EPT projects of the usgs-lidar resources file: `{name: base URL}` (the URL of `ept.json` less the file name)."""
    return {f["properties"]["name"]: re.sub(r"/ept\.json$", "", f["properties"]["url"]) for f in _read(resources_geojson)["features"]}


def ept_name_for(workunit, ept):
    """The EPT project of a work unit: the same name, else `USGS_LPC_<workunit>_LAS_<year>` (the newest year); None if none."""
    if not workunit:
        return None
    if workunit in ept:
        return workunit
    pat = re.compile(rf"^USGS_LPC_{re.escape(workunit)}_LAS_(\d{{4}})$")
    found = sorted((m.group(1), n) for n in ept for m in [pat.match(n)] if m)
    return found[-1][1] if found else None


def pick_flight(flights, ept):
    """The flight to read: the best quality level among the flights that have an EPT project, then the newest.

    Returns the flight dict with `ept` (the project name) and `ept_url` added, or None when no flight has an EPT.
    """
    best = None
    for f in flights:
        name = ept_name_for(f.get("workunit"), ept)
        if name is None:
            continue
        key = (ql_rank(f.get("ql")), -_ordinal(f.get("collect_end")))
        if best is None or key < best[0]:
            best = (key, dict(f, ept=name, ept_url=ept[name]))
    return best[1] if best else None


def _ordinal(d):
    return _dt.date.fromisoformat(d).toordinal() if d else 0


def window(cx, cy, lot_bounds=None, margin_m=10.0, cell_m=CELL_M):
    """The square LiDAR window of a site in its UTM zone: 150 m each side of the site point, or 250 m for a bigger lot.

    `lot_bounds` is `(xmin, ymin, xmax, ymax)` of the lot prior in the same zone. The window is 300 m across unless the lot
    reaches farther than 140 m from the point (150 m less `margin_m`), then 500 m; `lot_clipped` says the lot reaches past
    even that. The corner is snapped to the `cell_m` grid, so the rasters of a site line up with their cells.
    """
    need = 0.0
    if lot_bounds is not None:
        x0, y0, x1, y1 = lot_bounds
        need = max(cx - x0, x1 - cx, cy - y0, y1 - cy) + margin_m
    half = 150 if need <= 150 else 250
    xmin = math.floor((cx - half) / cell_m) * cell_m
    ymin = math.floor((cy - half) / cell_m) * cell_m
    n = int(round(2 * half / cell_m))
    return {"half_m": half, "xmin": xmin, "ymin": ymin, "xmax": xmin + n * cell_m, "ymax": ymin + n * cell_m, "width": n, "height": n,
            "lot_clipped": need > 250}


def local_minute(utc):
    """A UTC time (text or datetime) as Chicago time to the minute with its zone, for example `2017-04-17 02:39 CDT`."""
    from zoneinfo import ZoneInfo

    t = utc if isinstance(utc, _dt.datetime) else _dt.datetime.fromisoformat(str(utc).replace("Z", "+00:00"))
    if t.tzinfo is None:
        t = t.replace(tzinfo=_dt.timezone.utc)
    return t.astimezone(ZoneInfo(LOCAL_TZ)).strftime("%Y-%m-%d %H:%M %Z")
