"""CMAP travel demand model data (conformity analysis c26q2): the zip of one analysis year and what is in it.

Source: Chicago Metropolitan Agency for Planning (CMAP). Credit "Source: CMAP" (`attribution.CMAP`).

One zip per analysis year, about 3.2 GB, whose members are themselves zips stored inside it (read in place, never
unpacked as a whole):

* `trips_c26q2_<scenario>.zip`: dense zone-by-zone CSV matrices, `mf4` to `mf7` the B-plate, light, medium and heavy truck
  vehicle trips, `mf8`/`mf9` the auto and truck points of entry (the data user guide lists the rest).
* `highwayshp_c26q2_<scenario>.zip`: the daily assigned highway links as a shapefile (`emme_links.shp`, NAD27 / Illinois
  East). Truck volumes by class are the `@avbqv`, `@avlqv`, `@avmqv`, `@avhqv` fields (vehicle equivalents). Which truck
  classes a link allows is its `MODES` field (the Emme mode codes: `T` general truck, `b` B-plate, `l` light, `m`
  medium, `h` heavy truck); this analysis has no separate truck-restriction file.
* `data_user_guide.html`: the field lists and the time-of-day factors (`tod_factors`).

The traffic analysis zones themselves (`zone17`, the matrix row and column ids) are `layers.CMAP_ZONES17`.
"""

import html
import os
import re
import zipfile

from . import bulk

ITEM_C26Q2 = "a7c835db805e4b54852120fd90aca80a"  # the ArcGIS item "Travel Demand Model Data (c26q2)"
BASE = "https://stargishub01.blob.core.windows.net/cmap-arcgis-hub01-blob/Data/Conformity%20Analysis/TBM%20Inputs%20and%20Outputs/c26q2"
GUIDE_URL = f"{BASE}/data_user_guide.html"

# analysis year -> scenario number (the data user guide's table, read 2026-12-29)
SCENARIOS = {2019: 100, 2026: 200, 2030: 300, 2035: 500, 2040: 600, 2050: 800}

# the classes of the guide's daily time-of-day table, in its row order
TOD_CLASSES = (
    "Auto point-of-entry",
    "Airport auto point-of-entry",
    "B-plate truck",
    "Light truck",
    "Medium truck",
    "Heavy truck",
    "Truck point-of-entry",
)


def zip_url(scenario, year):
    """The download URL of one analysis year: `zip_url(200, 2026)` ends in `c26q2_200_2026.zip`."""
    if SCENARIOS.get(year) != scenario:
        raise ValueError(f"scenario {scenario} is not the analysis year {year}; the c26q2 pairs are {SCENARIOS}")
    return f"{BASE}/c26q2_{scenario}_{year}.zip"


def fetch(url, out_path, _get=None, _head=None):
    """Stream the zip to `out_path` in 64 MB ranges; a partial `.part` file is resumed; the size is checked against HEAD."""
    return bulk.fetch(url, out_path, _get=_get, _head=_head, chunk_bytes=64 * 1024 * 1024)


def _zipfile():
    """The zip module to use: `zipfile_deflate64` when installed (the guide and a few CSVs of the CMAP zip are Deflate64), else the standard one."""
    try:
        import zipfile_deflate64

        return zipfile_deflate64
    except ImportError:
        return zipfile


def _nested(zip_path, nested_name):
    """The member zip `nested_name` of the outer zip, opened in place (a stored member is read without copying it)."""
    zf = _zipfile()
    outer = zf.ZipFile(zip_path)
    return outer, zf.ZipFile(outer.open(nested_name))


def nested_names(zip_path):
    """The member names of the outer zip."""
    with zipfile.ZipFile(zip_path) as z:
        return z.namelist()


def _find(names, prefix):
    hits = [n for n in names if n.startswith(prefix) and n.endswith(".zip")]
    if len(hits) != 1:
        raise FileNotFoundError(f"expected one member zip starting {prefix!r}, found {hits} in {names}")
    return hits[0]


def read_trip_table(zip_path, name):
    """One trip matrix as a DataFrame: rows are origin zones, columns destination zones, values trips.

    `name` is the matrix file, `"mf7"` or `"mf7.csv"` (heavy truck trips), or `"hbo_auto"`. The index is `o_zone` and
    the columns `d_zone`, both integers. A full matrix is about 3,600 by 3,600 values.
    """
    import pandas as pd

    fname = name if name.endswith(".csv") else name + ".csv"
    outer, inner = _nested(zip_path, _find(nested_names(zip_path), "trips_"))
    with outer, inner, inner.open(fname) as f:
        df = pd.read_csv(f, index_col=0)
    df.index = df.index.astype("int64")
    df.index.name = "o_zone"
    df.columns = df.columns.astype("int64")
    df.columns.name = "d_zone"
    return df


def to_long(df, min_value=0.0):
    """A matrix as rows `(o_zone, d_zone, trips)` for the cells above `min_value`."""
    s = df.stack()
    s.name = "trips"
    return s[s > min_value].reset_index()


def tod_factors(zip_path):
    """The daily truck and external time-of-day factors of the data user guide: `{class: [TOD1 .. TOD8 shares]}`.

    The classes are `TOD_CLASSES`. Each list has eight shares that sum to about 1.
    """
    with _zipfile().ZipFile(zip_path) as z:
        try:
            guide = z.read("data_user_guide.html").decode("utf-8", "replace")
        except NotImplementedError:
            raise NotImplementedError(
                "the data user guide is stored with Deflate64, which Python's zipfile cannot read. "
                "Fix: pip install zipfile-deflate64, then run this again."
            ) from None
    text = html.unescape(re.sub(r"<[^>]+>", " ", re.sub(r"(?is)<(script|style).*?</\1>", "", guide)))
    text = re.sub(r"\s+", " ", text)
    start = text.lower().find("time-of-day conversion")
    if start < 0:
        raise ValueError("the data user guide has no time-of-day conversion table")
    block = text[start:]
    out = {}
    num = r"((?:\d*\.\d+\s+){8})"
    for cls in TOD_CLASSES:
        m = re.search(rf"(?<![\w-]){re.escape(cls)}\s+{num}", block)
        if not m:
            raise ValueError(f"no time-of-day factors for {cls!r} in the data user guide")
        out[cls] = [float(x) for x in m.group(1).split()]
    return out


def extract_nested(zip_path, prefix, out_dir):
    """Unpack the one member zip whose name starts with `prefix` (`"highwayshp_c"`) into `out_dir`. Returns the file paths."""
    os.makedirs(out_dir, exist_ok=True)
    outer, inner = _nested(zip_path, _find(nested_names(zip_path), prefix))
    with outer, inner:
        inner.extractall(out_dir)
        return [os.path.join(out_dir, n) for n in inner.namelist()]


def highway_shapefile(zip_path, out_dir):
    """Unpack the daily highway links and return the `.shp` path (read it with `shapefile_gbx`, CRS NAD27 / Illinois East)."""
    names = [p for p in extract_nested(zip_path, "highwayshp_c", out_dir) if p.endswith("emme_links.shp")]
    if not names:
        raise FileNotFoundError("the daily highway zip has no emme_links.shp")
    return names[0]


def heavy_truck_ok(modes):
    """True when a link's `MODES` allows the heavy-truck class (`h`). `ASHThmlb` does, `ASHTlb` and `ASH` do not."""
    return "h" in (modes or "")


def truck_classes(modes):
    """The truck classes a link's `MODES` allows, from `b` (B-plate), `l` (light), `m` (medium), `h` (heavy)."""
    return frozenset(c for c in "blmh" if c in (modes or ""))


def poe_locations(links, first=3633, last=3649, end="zone"):
    """The points of entry (the external zones `first` to `last`) as `(zone, lon, lat)` rows from the daily links (a GeoDataFrame).

    An external zone has no polygon; it exists as the end of a centroid connector. The connector's `INODE` (or `JNODE`) is
    the zone id and the line's end at that node is the zone's position. The links are in NAD27 / Illinois East; the result is lon/lat.
    With `end="road"` the position is the other end of the connector, the road node where the external station meets the
    network (a connector can be several kilometres long, so the two ends differ).
    """
    import geopandas as gpd
    import pandas as pd

    rows = []
    for r in links[links["INODE"].between(first, last) | links["JNODE"].between(first, last)].itertuples():
        start = first <= r.INODE <= last
        coords = list(r.geometry.coords)
        at_start = start if end == "zone" else not start
        x, y = coords[0 if at_start else -1][:2]
        rows.append((int(r.INODE if start else r.JNODE), x, y))
    pts = pd.DataFrame(rows, columns=["zone", "x", "y"]).drop_duplicates("zone")
    g = gpd.GeoDataFrame(pts, geometry=gpd.points_from_xy(pts.x, pts.y), crs=links.crs).to_crs(4326)
    return pd.DataFrame({"zone": g["zone"].to_numpy(), "lon": g.geometry.x.to_numpy(), "lat": g.geometry.y.to_numpy()}).sort_values("zone").reset_index(drop=True)
