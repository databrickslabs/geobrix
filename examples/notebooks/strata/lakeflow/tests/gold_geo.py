"""Host stand-ins for the product functions the gold functions call, and a small fixture world around the Texas-New Mexico line.

Open-source Spark has none of the `st_*` and `h3_*` functions the gold SQL uses, so each is a shapely or h3 function registered under
`h_<name>` (the name `serving/_gold.py` writes into a host body). Geometry is WKB (BINARY) everywhere and the coordinates of a
geometry that went through `h_st_transform` are in the target CRS, as the product's are.

The fixture world (`build_world`): wells on both sides of the line at longitude -103.064 north of 32 degrees, a pipeline and a road
across it, one federal polygon that is whole (a rectangle) and one that was cut into H3 cells (the "monster": a big ring-and-hole
polygon with its cells in `monster_chips`), two HUC-12 watersheds, five gauges, the two preset areas, and the `tiles` view of a
few tiles.
"""

import json
import math
import os
import sys
import tempfile
from pathlib import Path

import h3
import numpy as np
import pandas as pd
import shapely
from pyproj import Transformer
from pyspark import cloudpickle
from pyspark.sql.functions import pandas_udf, udtf
from pyspark.sql.types import ArrayType, BinaryType, BooleanType, DoubleType, LongType, StringType, StructField, StructType

cloudpickle.register_pickle_by_value(sys.modules[__name__])

# the stand-ins that a test wants to count append a line here: the Python workers cannot share memory with the test
CALL_LOG = os.path.join(tempfile.mkdtemp(prefix="gold_geo_"), "calls.log")


def _note(kind, detail=""):
    with open(CALL_LOG, "a") as f:
        f.write(f"{kind}\t{detail}\n")


def reset_calls():
    open(CALL_LOG, "w").close()


def calls(kind):
    """The `detail` of each call of a kind since `reset_calls`."""
    if not os.path.exists(CALL_LOG):
        return []
    return [line.rstrip("\n").split("\t", 1)[1] for line in open(CALL_LOG) if line.startswith(kind + "\t")]


EARTH_RADIUS_M = 6371008.8
# the native pixel size and the read cap of the stand-in slope raster (the real cap is 64 MiB of decoded float32)
NATIVE_RES_M = 10.0
READ_CAP_BYTES = 64 * 1024 * 1024
LINE_LON = -103.064  # the Texas-New Mexico line north of 32 degrees (west of it is New Mexico)
# the preset areas of the gold functions
PRESETS = {
    "hero": "POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))",
    "escarpment": "POLYGON((-103.86 31.88, -103.82 31.88, -103.82 31.92, -103.86 31.92, -103.86 31.88))",
}
# the footprint of the stand-in raster: an area outside it gets zeros from the stand-in raster function, as the real one does
RASTER_BOX = (-103.90, 31.8, -103.45, 32.2)
RASTER_VALUE = 42.0  # what the stand-in function gives every metric for an area it covers
PRESET_VALUE = 7.0  # what the preset table holds for every metric
METRICS = [
    ("slope_gt_10pct_acres", "acre"),
    ("disturbed_acres", "acre"),
    ("mean_slope_pct", "pct"),
    ("min_elevation_m", "m"),
    ("max_elevation_m", "m"),
    ("mean_elevation_m", "m"),
]

_TO_5070 = Transformer.from_crs("EPSG:4326", "EPSG:5070", always_xy=True)


def _geom(b):
    return None if b is None else shapely.from_wkb(bytes(b))


def _wkb(g):
    return None if g is None else shapely.to_wkb(g)


def parse_aoi(wkt):
    """The area as a valid geometry (None for NULL, unparseable or empty text), as `st_makevalid(try_to_geometry(...))`."""
    if wkt is None or not str(wkt).strip():
        return None
    try:
        g = shapely.from_wkt(wkt)
    except Exception:  # noqa: BLE001 - invalid WKT is NULL, as try_to_geometry gives
        return None
    return shapely.make_valid(g)


def to_5070(g):
    if g is None:
        return None
    return shapely.transform(g, lambda xy: np.column_stack(_TO_5070.transform(xy[:, 0], xy[:, 1])))


def haversine_m(lon1, lat1, lon2, lat2):
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(a))


# --- the stand-in functions ----------------------------------------------------------------------------------------------


def _aoi(wkt):
    return _wkb(parse_aoi(wkt))


def _transform(b, srid):
    g = _geom(b)
    return None if g is None else _wkb(to_5070(g))


def _area(b):
    g = _geom(b)
    return None if g is None else float(g.area)


def _length(b):
    g = _geom(b)
    return None if g is None else float(g.length)


def _intersects(a, b):
    ga, gb = _geom(a), _geom(b)
    return None if ga is None or gb is None else bool(shapely.intersects(ga, gb))


def _intersection(a, b):
    _note("intersection")
    ga, gb = _geom(a), _geom(b)
    return None if ga is None or gb is None else _wkb(shapely.intersection(ga, gb))


def _difference(a, b):
    ga, gb = _geom(a), _geom(b)
    return None if ga is None or gb is None else _wkb(shapely.difference(ga, gb))


def _envelope(b):
    g = _geom(b)
    return None if g is None else _wkb(shapely.envelope(g))


def _fromfile(file, driver, geom, crs, res):
    """The stand-in for `gbx_rst_fromfile` on a raster of NATIVE_RES_M: it refuses a window over the read cap, as the real one does.

    The real function serves a request between two overviews from the finer one, so the size it reads at is the native size times
    the largest power of two that does not pass the request.
    """
    g = _geom(geom)
    if g is None:
        return None
    effective = NATIVE_RES_M * 2.0 ** math.floor(math.log2(max(res, NATIVE_RES_M) / NATIVE_RES_M))
    box_m2 = to_5070(shapely.envelope(g)).area
    nbytes = box_m2 / effective**2 * 4
    _note("fromfile", f"{effective:g}")
    if nbytes > READ_CAP_BYTES:
        raise ValueError(f"gbx_rst_fromfile: the window is {int(nbytes)} bytes decoded, over the {READ_CAP_BYTES}-byte cap")
    return f"{file}|{effective:g}"


def _identity(b, *rest):
    return b


def _point(lon, lat, srid=4326):
    return None if lon is None or lat is None else _wkb(shapely.Point(lon, lat))


def _x(b):
    g = _geom(b)
    return None if g is None else float(g.x)


def _y(b):
    g = _geom(b)
    return None if g is None else float(g.y)


def _distancesphere(a, b):
    ga, gb = _geom(a), _geom(b)
    return None if ga is None or gb is None else haversine_m(ga.x, ga.y, gb.x, gb.y)


def _longlatash3(lon, lat, res):
    return None if lon is None or lat is None else h3.str_to_int(h3.latlng_to_cell(lat, lon, res))


def _kring(cell, k):
    return None if cell is None or k is None else [h3.str_to_int(c) for c in h3.grid_disk(h3.int_to_str(cell), k)]


_CHIPS = ArrayType(StructType([StructField("cellid", LongType()), StructField("core", BooleanType()), StructField("chip", BinaryType())]))


def tessellate(b, res):
    """The chips of a polygon in H3 cells: a cell whose polygon is within it is core (the whole cell), the rest are clipped."""
    if b is None:
        return None
    geom = shapely.from_wkb(bytes(b))
    polys = list(geom.geoms) if hasattr(geom, "geoms") else [geom]
    cells = set()
    for p in polys:
        if p.geom_type != "Polygon":
            continue
        for c in h3.geo_to_cells(p.__geo_interface__, res):
            cells.update(h3.grid_disk(c, 1))
    out = []
    for c in sorted(cells):
        cell = shapely.Polygon([(lng, lat) for lat, lng in h3.cell_to_boundary(c)])
        if cell.within(geom):
            out.append((h3.str_to_int(c), True, shapely.to_wkb(cell)))
            continue
        chip = shapely.intersection(cell, geom)
        if not chip.is_empty and chip.area > 0:
            out.append((h3.str_to_int(c), False, shapely.to_wkb(chip)))
    return out


@pandas_udf(BinaryType())
def _union_agg(s: pd.Series) -> bytes:
    geoms = [shapely.from_wkb(bytes(b)) for b in s if b is not None]
    return shapely.to_wkb(shapely.union_all(geoms)) if geoms else None


@udtf(returnType="metric string, value double, unit string")
class _RasterStats:
    """The stand-in for `aoi_raster_stats`: every metric RASTER_VALUE for an area that meets the raster, else 0; 0 for NULL."""

    def eval(self, wkt):
        _note("raster_stats", "NULL" if wkt is None else wkt)
        g = parse_aoi(wkt)
        hit = g is not None and shapely.intersects(g, shapely.box(*RASTER_BOX))
        for name, unit in METRICS:
            yield name, RASTER_VALUE if hit else 0.0, unit


def _preset_of(wkt):
    """The name of the preset area whose polygon equals the given one (None when it is none of them), as `st_equals` finds it."""
    g = parse_aoi(wkt)
    if g is None:
        return None
    for name, text in PRESETS.items():
        if shapely.equals(g, shapely.from_wkt(text)):
            return name
    return None


def register(spark, slopes=None):
    """Register every stand-in under `h_<name>`. `slopes` is `{(lon, lat): percent grade}` of the stand-in slope raster."""
    slopes = dict(slopes or {})

    def sample(tile, geom, crs=None):
        g = _geom(geom)
        if tile is None or g is None:
            return None
        return [slopes.get((round(g.x, 5), round(g.y, 5)))]

    def samplepoints(tile, geoms, crs=None):
        # element i is `sample` of point i, as gbx_rst_samplepoints is gbx_rst_sample of each point
        if tile is None or geoms is None:
            return None
        _note("samplepoints", str(len(geoms)))
        return [sample(tile, g, crs) for g in geoms]

    # merging the scalar subqueries of the body trips over a Python aggregate (UnevaluableAggregateFunc): leave that rule out
    spark.conf.set("spark.sql.optimizer.excludedRules", "org.apache.spark.sql.catalyst.optimizer.MergeScalarSubqueries,org.apache.spark.sql.catalyst.optimizer.MergeSubplans")
    u = spark.udf.register
    u("h_aoi", _aoi, BinaryType())
    u("h_preset_of", _preset_of, StringType())
    u("h_st_transform", _transform, BinaryType())
    u("h_st_area", _area, DoubleType())
    u("h_st_length", _length, DoubleType())
    u("h_st_intersects", _intersects, BooleanType())
    u("h_st_intersection", _intersection, BinaryType())
    u("h_st_difference", _difference, BinaryType())
    u("h_st_envelope", _envelope, BinaryType())
    u("h_gbx_rst_fromfile", _fromfile, StringType())
    u("h_gbx_rst_sample", sample, ArrayType(DoubleType()))
    u("h_gbx_rst_samplepoints", samplepoints, ArrayType(ArrayType(DoubleType())))
    u("h_st_asbinary", _identity, BinaryType())
    u("h_st_geomfromwkb", _identity, BinaryType())
    u("h_st_point", _point, BinaryType())
    u("h_st_x", _x, DoubleType())
    u("h_st_y", _y, DoubleType())
    u("h_st_distancesphere", _distancesphere, DoubleType())
    u("h_h3_longlatash3", _longlatash3, LongType())
    u("h_h3_kring", _kring, ArrayType(LongType()))
    u("h_h3_tessellateaswkb", tessellate, _CHIPS)
    u("h_st_union_agg", _union_agg)
    spark.udtf.register("h_raster_stats", _RasterStats)


# --- the world -----------------------------------------------------------------------------------------------------------

# one feature the pipeline cut into cells: a ring (a square with a square hole), about 0.5 degrees across
MONSTER_FEATURE = "fl-monster"
MONSTER_RING = shapely.Polygon(
    [(-103.30, 32.05), (-102.80, 32.05), (-102.80, 32.45), (-103.30, 32.45)],
    [[(-103.12, 32.18), (-102.95, 32.18), (-102.95, 32.32), (-103.12, 32.32)]],
)
# features that overlap the two above: a second cut one over the south strip of the ring, a whole one over its north strip, and
# another whole one over that
MONSTER2_FEATURE = "fl-monster2"
MONSTER2_BOX = shapely.box(-103.25, 32.08, -103.0, 32.16)
WHOLE2_FEATURE = "fl-whole2"
WHOLE2_BOX = shapely.box(-103.2, 32.34, -102.95, 32.44)
WHOLE3_FEATURE = "fl-whole3"
WHOLE3_BOX = shapely.box(-103.1, 32.40, -102.9, 32.50)
WHOLE_FEATURE = "fl-whole"
WHOLE_BOX = shapely.box(-103.65, 31.9, -103.5, 32.0)

# state and university trust land: the New Mexico State Trust holds two overlapping features (one dissolved), the Permanent School Fund and University Lands one each;
# none of them touches the federal features above, so the public land share is the federal share plus the trust share
NM_TRUST_BOX = shapely.box(-103.45, 32.46, -103.30, 32.60)
NM_TRUST_OVERLAP_BOX = shapely.box(-103.40, 32.50, -103.25, 32.62)
TX_PSF_BOX = shapely.box(-103.0, 32.55, -102.8, 32.70)
UL_BOX = shapely.box(-103.2, 32.52, -103.05, 32.62)
TX_FEDERAL_BOX = shapely.box(-103.45, 32.62, -103.3, 32.69)
# mineral estate of the Permanent School Fund (surface sold): it lies over the same ground as the school land surface tract (a tract is one or the other in the data, a box here
# is just a place), so the minerals share must not enter the public land share
TX_MINERALS_BOX = shapely.box(-103.0, 32.47, -102.85, 32.54)
TRUST_AOI = "POLYGON((-103.5 32.45, -102.75 32.45, -102.75 32.70, -103.5 32.70, -103.5 32.45))"

CROSS_LINE_AOI = "POLYGON((-103.20 32.10, -102.95 32.10, -102.95 32.40, -103.20 32.40, -103.20 32.10))"
INSIDE_MONSTER_AOI = "POLYGON((-103.28 32.07, -103.20 32.07, -103.20 32.15, -103.28 32.15, -103.28 32.07))"
WHOLE_AOI = "POLYGON((-103.62 31.92, -103.55 31.92, -103.55 31.98, -103.62 31.98, -103.62 31.92))"
OUTSIDE_AOI = "POLYGON((10 10, 10 11, 11 11, 11 10, 10 10))"
BOWTIE_AOI = "POLYGON((-103.5 31.5, -103.0 32.0, -103.0 31.5, -103.5 32.0, -103.5 31.5))"

STATUSES = ["Active", "Permitted", "Shut-in", "Plugged", "Dry Hole", "Cancelled"]


class World:
    """The fixture rows as Python lists (so a test can compute an oracle from them) and the temp views over them."""

    def __init__(self):
        rng = np.random.default_rng(8)
        self.wells = []
        # a grid of wells across the line, 0.02 degrees apart; the state follows the line; the status cycles
        i = 0
        for lon in np.arange(-103.40, -102.80, 0.02):
            for lat in np.arange(32.02, 32.46, 0.02):
                state = "NM" if lon < LINE_LON else "TX"
                self.wells.append((f"{state}-{i}", state, None if state == "TX" else f"op{i % 3}", STATUSES[i % len(STATUSES)], "Oil", float(lon), float(lat)))
                i += 1
        # some wells far from the line, near the whole federal feature, and one with a status outside the vocabulary
        for lon in np.arange(-103.70, -103.45, 0.03):
            for lat in np.arange(31.85, 32.05, 0.03):
                self.wells.append((f"TX-{i}", "TX", None, STATUSES[i % len(STATUSES)], "Gas", float(lon), float(lat)))
                i += 1
        self.wells.append((f"TX-{i}", "TX", None, "Orphaned", "Oil", -103.58, 31.95))
        # wells with a known slope: just under, at and just over 10 percent in Draw A (one falling and one rising gauge), a steep one
        # in Draw B, one in no HUC-12, one on the line between the two draws, and one with no slope (outside the raster)
        self.slopes = {}
        for well_id, state, lon, lat, slope in [
            ("SL-a-999", "NM", -103.33, 32.0, 9.99),
            ("SL-a-1000", "NM", -103.32, 32.0, 10.0),
            ("SL-a-1001", "NM", -103.31, 32.0, 10.01),
            ("SL-b-steep", "TX", -102.80, 32.45, 30.0),
            ("SL-none", "TX", -103.60, 32.08, 15.0),
            ("SL-line", "NM", -103.10, 32.105, 12.0),
            ("SL-nodata", "NM", -103.09, 32.05, None),
        ]:
            self.wells.append((well_id, state, "slope-op", "Active", "Oil", lon, lat))
            self.slopes[(round(lon, 5), round(lat, 5))] = slope
        self.pipelines = [
            ("pl-1", "Acme Pipe", shapely.LineString([(-103.40, 32.20), (-102.90, 32.20)])),
            ("pl-2", "Beta Gas", shapely.LineString([(-103.30, 32.10), (-103.10, 32.40)])),
            ("pl-3", None, shapely.LineString([(-103.60, 31.95), (-103.50, 31.95)])),
        ]
        self.roads = [
            ("rd-1", shapely.LineString([(-103.40, 32.15), (-102.90, 32.15)])),
            ("rd-2", shapely.LineString([(-103.10, 32.0), (-103.10, 32.5)])),
        ]
        self.federal = [
            (WHOLE_FEATURE, WHOLE_BOX),
            (MONSTER_FEATURE, MONSTER_RING),
            (MONSTER2_FEATURE, MONSTER2_BOX),
            (WHOLE2_FEATURE, WHOLE2_BOX),
            (WHOLE3_FEATURE, WHOLE3_BOX),
        ]
        self.trust = [
            ("nm-trust-1", "NM State Trust", NM_TRUST_BOX),
            ("nm-trust-2", "NM State Trust", NM_TRUST_OVERLAP_BOX),
            ("psf-1", "TX PSF (GLO)", TX_PSF_BOX),
            ("ul-1", "University Lands", UL_BOX),
            ("fl-tx-1", "BLM", TX_FEDERAL_BOX),
            ("min-1", "TX PSF minerals (surface sold)", TX_MINERALS_BOX),
        ]
        self.chips = [(MONSTER_FEATURE, cell, core, chip) for cell, core, chip in tessellate(shapely.to_wkb(MONSTER_RING), 8)]
        self.chips += [(MONSTER2_FEATURE, cell, core, chip) for cell, core, chip in tessellate(shapely.to_wkb(MONSTER2_BOX), 8)]
        # a chip row with no feature id, far from everything: it must not hide the whole features from the screening
        self.chips.append((None, h3.str_to_int(h3.latlng_to_cell(35.0, -110.0, 8)), True, shapely.to_wkb(shapely.box(-110.01, 34.99, -109.99, 35.01))))
        self.watersheds = [
            ("w-a", 12, "130700000001", "Draw A", shapely.box(-103.45, 31.95, -103.10, 32.30)),
            ("w-b", 12, "130700000002", "Draw B", shapely.box(-103.10, 32.0, -102.75, 32.5)),
            ("w-c", 8, "13070000", "Higher level", shapely.box(-104.0, 31.0, -102.0, 33.0)),
        ]
        self.gauges = [
            ("G1", "falling", -103.3, 32.2),  # in Draw A
            ("G2", "rising", -103.25, 32.1),  # in Draw A
            ("G3", "falling", -102.9, 32.3),  # in Draw B
            ("G4", "flat", -102.85, 32.05),  # in Draw B
            ("G5", None, -104.5, 31.5),  # in no HUC-12
        ]
        self.rng = rng

    def register_views(self, spark):
        register(spark, self.slopes)

        def view(name, rows, schema):
            spark.createDataFrame(rows, schema).createOrReplaceTempView(name)

        view("wells", [(w[0], w[1], w[2], w[3], w[4], _wkb(shapely.Point(w[5], w[6]))) for w in self.wells],
             "well_id string, state string, operator string, status string, well_type string, geom binary")
        h = [(w[0], w[1], w[2], w[3], w[4], h3.str_to_int(h3.latlng_to_cell(w[6], w[5], 9)), _wkb(shapely.Point(w[5], w[6]))) for w in self.wells]
        view("wells_h3", h, "well_id string, state string, operator string, status string, well_type string, h3 long, geom binary")
        view("silver_pipelines", [(p[0], p[1], _wkb(p[2])) for p in self.pipelines], "feature_id string, operator string, geom binary")
        view("silver_roads", [(r[0], _wkb(r[1])) for r in self.roads], "feature_id string, geom binary")
        view("silver_federal_land", [(f[0], _wkb(f[1])) for f in self.federal], "feature_id string, geom binary")
        # silver_public_land: the federal features as BLM rows, and the trust ones
        def asset(t):
            return "strata.padus_tx" if t[0].startswith("fl-tx") else "strata." + t[0].split("-")[0]

        view(
            "silver_public_land",
            [("strata.federal_land", f[0], "BLM", _wkb(f[1])) for f in self.federal] + [(asset(t), t[0], t[1], _wkb(t[2])) for t in self.trust],
            "asset_id string, feature_id string, owner_class string, geom binary",
        )
        view("monster_chips", [(c[0], c[1], c[2], _wkb(c[3]) if not isinstance(c[3], bytes) else c[3]) for c in self.chips], "feature_id string, cell long, core boolean, chip binary")
        view("silver_watersheds", [(w[0], w[1], w[2], w[3], _wkb(w[4])) for w in self.watersheds], "feature_id string, huc_level int, huc string, name string, geom binary")
        view("gauges_latest", [(g[0], None, 1.0, g[1], _wkb(shapely.Point(g[2], g[3]))) for g in self.gauges],
             "gauge_id string, ts timestamp, value double, trend string, geom binary")
        # the slope of each well, sampled once (a null for a well outside the raster)
        view("wells_slope", [(w[0], self.slopes.get((round(w[5], 5), round(w[6], 5)))) for w in self.wells], "well_id string, slope_pct double")
        # the slope raster: one row, a FILE in the real table (a path here)
        view("rasters", [("slope", "slope.cog", NATIVE_RES_M, _wkb(shapely.box(-104.0, 31.0, -102.0, 33.0)), "slope_pct_10m")],
             "kind string, file string, res_m double, footprint binary, name string")
        preset = [(n, m, PRESET_VALUE, u) for n in ("hero", "escarpment") for m, u in METRICS]
        view("aoi_raster_stats_preset", preset, "aoi_name string, metric string, value double, unit string")

    def register_tiles(self, spark, rows):
        """The `tiles` view of `rows`: `(tileset, tile_id, z, x, y, tile bytes, tile_type)`."""
        spark.createDataFrame(rows, "tileset string, tile_id long, z int, x int, y int, tile binary, tile_type string").createOrReplaceTempView("tiles")


def tile_id_cases():
    """The tile ids of the app's fixture (values from the GeoBrix kernel), as `(z, x, y, id)`."""
    path = Path(__file__).resolve().parents[5] / "examples" / "apps" / "strata" / "fixtures" / "tile_ids.json"
    return [(c["z"], c["x"], c["y"], int(c["id"])) for c in json.loads(path.read_text())]
