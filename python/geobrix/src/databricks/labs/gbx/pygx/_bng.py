"""Pure-Python British National Grid (BNG) core for the pygx light tier.

A faithful port of the heavy ``com.databricks.labs.gbx.gridx.grid.BNG`` Scala
object (gridx/grid/BNG.scala). No PyPI BNG library exists; this module reproduces
the codec, cell geometry, neighborhood walks, polyfill, and tessellation EXACTLY
so light and heavy share bit-identical cell ids and cell sets.

Coordinates are EPSG:27700 eastings/northings. Cell ids are STRING in the public
surface (``format``/``parse`` round-trip a Long digit-id internally). Geometry is
emitted as plain WKB (NO SRID) and WKT, matching heavy ``JTS.toWKB``/``toWKT``
(BNG does NOT stamp an SRID, unlike quadbin which is EWKB SRID 4326).

Mosaic-lineage bug status (validated against this port):
  * mosaic#434 (fixed upstream in mosaic#580): 100km NE/NW/SE/SW cells are res 1,
    not quadrant resolutions. Carried here by the digit-length + trailing-quadrant
    logic in ``get_resolution_from_digits``/``format`` (a 100km id is 6 digits,
    trailing quadrant-digit 0).
  * mosaic#423: grid-aligned polygons must not emit POINT/LINESTRING chips. Carried
    here by the input-dimension filter on border chips in ``tessellate``.
"""

import functools
import math
import re
from typing import Any

import numpy as np
from shapely import contains_xy as _contains_xy
from shapely import equals_exact as _equals_exact
from shapely import get_coordinates as _get_coordinates
from shapely import get_dimensions as _get_dimensions
from shapely import get_srid as _get_srid
from shapely import get_type_id as _get_type_id
from shapely import intersection as _intersection
from shapely import is_empty as _is_empty
from shapely import polygons as _polygons
from shapely import prepare as _prepare
from shapely import set_srid as _set_srid
from shapely import to_wkb as _to_wkb
from shapely import union_all as _union_all
from shapely.geometry import Point as _Point
from shapely.geometry import Polygon as _Polygon
from shapely.geometry import mapping as _mapping

from . import _dilate
from ._geom import jvm_rect, parse_geom, write_ewkb

CRS_ID = 27700
NAME = "BNG"

QUADRANTS = ["", "SW", "NW", "NE", "SE"]

RESOLUTION_MAP = {
    "500km": -1,
    "100km": 1,
    "50km": -2,
    "10km": 2,
    "5km": -3,
    "1km": 3,
    "500m": -4,
    "100m": 4,
    "50m": -5,
    "10m": 5,
    "5m": -6,
    "1m": 6,
}
SIZE_MAP = {
    "500km": 500000,
    "100km": 100000,
    "50km": 50000,
    "10km": 10000,
    "5km": 5000,
    "1km": 1000,
    "500m": 500,
    "100m": 100,
    "50m": 50,
    "10m": 10,
    "5m": 5,
    "1m": 1,
}
RESOLUTIONS = {1, -1, 2, -2, 3, -3, 4, -4, 5, -5, 6, -6}

LETTER_MAP = [
    ["SV", "SW", "SX", "SY", "SZ", "TV", "TW", "TX"],
    ["SQ", "SR", "SS", "ST", "SU", "TQ", "TR", "TS"],
    ["SL", "SM", "SN", "SO", "SP", "TL", "TM", "TN"],
    ["SF", "SG", "SH", "SJ", "SK", "TF", "TG", "TH"],
    ["SA", "SB", "SC", "SD", "SE", "TA", "TB", "TC"],
    ["NV", "NW", "NX", "NY", "NZ", "OV", "OW", "OX"],
    ["NQ", "NR", "NS", "NT", "NU", "OQ", "OR", "OS"],
    ["NL", "NM", "NN", "NO", "NP", "OL", "OM", "ON"],
    ["NF", "NG", "NH", "NJ", "NK", "OF", "OG", "OH"],
    ["NA", "NB", "NC", "ND", "NE", "OA", "OB", "OC"],
    ["HV", "HW", "HX", "HY", "HZ", "JV", "JW", "JX"],
    ["HQ", "HR", "HS", "HT", "HU", "JQ", "JR", "JS"],
    ["HL", "HM", "HN", "HO", "HP", "JL", "JM", "JN"],
    ["HF", "HG", "HH", "HJ", "HK", "JF", "JG", "JH"],
]


def get_resolution(res: Any) -> int:
    """Resolution Int. Overloads BNG.getResolution(Any) and BNG.getResolution(Seq[Int]).

    - A list/tuple of digits dispatches to ``get_resolution_from_digits`` (the
      Scala ``getResolution(Seq[Int])`` overload: resolution implied by digit
      length + trailing quadrant marker).
    - An Int index passes through if in RESOLUTIONS; a resolutionMap string key
      maps to its index. NEVER accepts metres-as-Int (e.g. 1000).
    """
    if isinstance(res, (list, tuple)):
        return get_resolution_from_digits(res)
    if isinstance(res, bool):
        raise ValueError(f"BNG resolution not supported; found {res!r}")
    if isinstance(res, int):
        if res in RESOLUTIONS:
            return res
        raise ValueError(
            f"BNG resolution index must be one of {sorted(RESOLUTIONS)} "
            f"(1=100km..6=1m, negatives=quadrants); got {res}. "
            "Metres-as-Int (e.g. 1000) is NOT a resolution."
        )
    if isinstance(res, str) and res in RESOLUTION_MAP:
        return RESOLUTION_MAP[res]
    if isinstance(res, str) and re.fullmatch(r"-?[0-9]+(\.0+)?", res):
        # A SQL STRING parameter receives an INT literal as its digit string (a DOUBLE one as "3.0").
        return get_resolution(int(res.split(".")[0]))
    raise ValueError(f"BNG resolution not supported; found {res!r}")


def get_edge_size(resolution: int) -> int:
    """Edge size (metres) for an Int resolution (BNG.getEdgeSize(Int))."""
    res_str = get_resolution_str(resolution)
    return SIZE_MAP[res_str]


def get_resolution_str(resolution: int) -> str:
    for k, v in RESOLUTION_MAP.items():
        if v == resolution:
            return k
    return ""


def cell_digits(cell_id: int) -> list:
    """Cell id Long -> list of decimal digits (BNG.cellDigits).

    A negative id can arise from an out-of-GB coordinate (the encoder runs before
    ``is_valid``); take the digits of its magnitude so ``is_valid`` can reject it
    via its len/bounds checks instead of crashing on the ``-`` sign.
    """
    return [int(c) for c in str(abs(int(cell_id)))]


def _safe_digit_index(digit_slice, max_idx: int) -> int:
    s = "".join(str(d) for d in digit_slice)
    n = 0 if s == "" else int(s)
    return max(0, min(max_idx, n))


def get_resolution_from_digits(digits) -> int:
    """BNG.getResolution(Seq[Int]) — resolution implied by digit length + quadrant."""
    if len(digits) < 6:
        return -1  # 500km
    quadrant = digits[-1]
    k = (len(digits) - 6) // 2
    return -(k + 2) if quadrant > 0 else k + 1


def get_x(digits, edge_size: int) -> int:
    n = len(digits)
    if (
        n < 6
    ):  # a 500 km square: 1(##)(##) holds the 100 km letter indices of its south-west corner
        return int("".join(str(d) for d in digits[1:3])) * 100000
    k = (n - 6) // 2
    x_digits = digits[1:3] + digits[5 : 5 + k]
    quadrant = digits[-1]
    edge_adj = 2 * edge_size if quadrant > 0 else edge_size
    x_offset = edge_size if quadrant in (3, 4) else 0
    return int("".join(str(d) for d in x_digits)) * edge_adj + x_offset


def get_y(digits, edge_size: int) -> int:
    n = len(digits)
    if n < 6:
        return int("".join(str(d) for d in digits[3:5])) * 100000
    k = (n - 6) // 2
    y_digits = digits[3:5] + digits[5 + k : 5 + 2 * k]
    quadrant = digits[-1]
    edge_adj = 2 * edge_size if quadrant > 0 else edge_size
    y_offset = edge_size if quadrant in (2, 3) else 0
    return int("".join(str(d) for d in y_digits)) * edge_adj + y_offset


def _get_quadrant_core(resolution, eastings, northings, divisor):
    """Numpy-polymorphic quadrant (0 for res >= -1; 1/2/4/3 for res < -1).

    ``eastings``/``northings`` are int64 (scalar or array). Mirrors the scalar
    ``get_quadrant`` if-chain order via nested ``np.where``.
    """
    if resolution >= -1:
        return eastings * 0  # int64 zeros, scalar or array
    e_q = eastings / divisor
    n_q = northings / divisor
    e_dec = e_q - np.floor(e_q)
    n_dec = n_q - np.floor(n_q)
    q = np.where(
        (e_dec < 0.5) & (n_dec < 0.5),
        1,
        np.where(e_dec < 0.5, 2, np.where(n_dec < 0.5, 4, 3)),
    )
    return q.astype(np.int64)


def get_quadrant(
    resolution: int, eastings: float, northings: float, divisor: float
) -> int:
    """Scalar wrapper over :func:`_get_quadrant_core` (unchanged public behavior)."""
    return int(_get_quadrant_core(resolution, eastings, northings, divisor))


def _encode_core(e_letter, n_letter, e_bin, n_bin, quadrant, n_positions, resolution):
    """Pack the BNG digit-id in int64 (scalar or array). Bit-exact with the
    original pure-integer ``encode`` (the res==-1 ``/100`` is always exactly
    divisible, so integer ``//100`` matches ``int(float/100)``)."""
    id_placeholder = 10 ** (5 + 2 * n_positions - 2)
    e_letter_shift = 10 ** (3 + 2 * n_positions - 2)
    n_letter_shift = 10 ** (1 + 2 * n_positions - 2)
    e_shift = 10**n_positions
    n_shift = 10
    if resolution == -1:
        # a 500 km square: the 100 km letter indices of its south-west corner, 1(##)(##); S, T, N, O, H, J
        val = 10000 + (e_letter // 5) * 5 * 100 + (n_letter // 5) * 5
    else:
        val = (
            id_placeholder
            + e_letter * e_letter_shift
            + n_letter * n_letter_shift
            + e_bin * e_shift
            + n_bin * n_shift
            + quadrant
        )
    return val


def encode(e_letter, n_letter, e_bin, n_bin, quadrant, n_positions, resolution) -> int:
    """Scalar wrapper over :func:`_encode_core` (unchanged public behavior)."""
    return int(
        _encode_core(
            e_letter, n_letter, e_bin, n_bin, quadrant, n_positions, resolution
        )
    )


def _point_to_cell_id_core(e, n, resolution: int):
    """Numpy-polymorphic BNG encoder core (int64 result; scalar or array).

    Mirrors the scalar ``point_to_cell_id`` EXACTLY, incl. truncation semantics:
    letter indices use ``int(e_int/100000)`` (truncate toward zero -> ``np.trunc``);
    bins use ``math.floor(.../divisor)`` (floor -> ``np.floor``). These differ for
    negative (out-of-GB) coords, which the encoder sees (encode runs before is_valid).
    """
    e_int = np.trunc(e).astype(np.int64)
    n_int = np.trunc(n).astype(np.int64)
    # int(e_int/100000): float division then truncate toward zero (NOT floor-div).
    e_letter = np.trunc(e_int / 100000).astype(np.int64)
    n_letter = np.trunc(n_int / 100000).astype(np.int64)
    if resolution < 0:
        divisor = 10 ** (6 - abs(resolution) + 1)
    else:
        divisor = 10 ** (6 - resolution)
    quadrant = _get_quadrant_core(resolution, e_int, n_int, divisor)
    n_positions = abs(resolution) if resolution >= -1 else abs(resolution) - 1
    # math.floor((e_int % 100000) / divisor): float division then floor.
    e_bin = np.floor((e_int % 100000) / divisor).astype(np.int64)
    n_bin = np.floor((n_int % 100000) / divisor).astype(np.int64)
    return _encode_core(
        e_letter, n_letter, e_bin, n_bin, quadrant, n_positions, resolution
    )


def point_to_cell_id(eastings: float, northings: float, resolution: int) -> int:
    """Scalar wrapper over :func:`_point_to_cell_id_core` (unchanged behavior)."""
    if not (math.isfinite(eastings) and math.isfinite(northings)):
        raise ValueError("Non-finite (NaN or infinite) coordinates are not supported.")
    return int(_point_to_cell_id_core(float(eastings), float(northings), resolution))


def point_to_cell_id_vec(e: np.ndarray, n: np.ndarray, resolution: int) -> np.ndarray:
    """Vectorized BNG encoder: array of int64 cell ids from EPSG:27700 (e, n).

    Shares :func:`_point_to_cell_id_core` with the scalar ``point_to_cell_id``, so
    the two forms cannot drift. Fed clean (post-mask) coords, so no NaN guard.
    """
    e = np.asarray(e, dtype="float64")
    n = np.asarray(n, dtype="float64")
    return _point_to_cell_id_core(e, n, resolution).astype(np.int64)


_MAX_X_IDX, _MAX_Y_IDX = len(LETTER_MAP) - 1, len(LETTER_MAP[0]) - 1


def format(cell_id: int) -> str:
    # String slices of the id's digits: the same digit logic as `cell_digits` + `get_x`/`get_y`, without a list of
    # ints per cell (this runs once per emitted cell, so it is the hot loop of every cell-listing function).
    s = str(abs(int(cell_id)))
    x_idx = int(s[3:5] or 0)
    y_idx = int(s[1:3] or 0)
    if x_idx > _MAX_X_IDX:
        x_idx = _MAX_X_IDX
    if y_idx > _MAX_Y_IDX:
        y_idx = _MAX_Y_IDX
    prefix = LETTER_MAP[x_idx][y_idx]
    if len(s) < 6:
        return prefix[0]
    q_idx = int(s[-1])
    quadrant = QUADRANTS[q_idx] if q_idx < 5 else QUADRANTS[4]
    coords = s[5:-1]
    # k = len // 2, so both halves are exactly k digits long (a trailing odd digit is dropped, as in heavy)
    k = len(coords) // 2
    return prefix + coords[:k] + coords[k : 2 * k] + quadrant


def parse_safe(cell_id: str):
    """Bad-DATA-tolerant parse: a malformed BNG cell string (unrecognised prefix or
    non-digit body) returns None rather than raising StopIteration/ValueError, so one
    bad cell id in a column degrades to NULL instead of killing the stage."""
    try:
        return parse(cell_id)
    except (
        Exception
    ):  # noqa: BLE001 — StopIteration (bad prefix) or ValueError (bad body)
        return None


# prefix -> (e_letter, n_letter): the first LETTER_MAP row that holds it, and its column
_PREFIX_POS: dict = {}
for _n_letter, _row in enumerate(LETTER_MAP):
    for _e_letter, _prefix in enumerate(_row):
        _PREFIX_POS.setdefault(_prefix, (_e_letter, _n_letter))


def parse(cell_id: str) -> int:
    prefix = cell_id[:2] if len(cell_id) >= 2 else f"{cell_id}V"
    pos = _PREFIX_POS.get(prefix)
    if pos is None:
        raise StopIteration  # an unrecognised prefix, as the row search it replaces
    e_letter, n_letter = pos
    if len(cell_id) == 1:
        return encode(e_letter, n_letter, 0, 0, 0, 1, -1)
    suffix = cell_id[-2:]
    quadrant = (
        QUADRANTS.index(suffix) if (suffix in QUADRANTS and len(cell_id) > 2) else 0
    )
    bin_digits = cell_id[2:-2] if quadrant > 0 else cell_id[2:]
    if not bin_digits:
        return encode(e_letter, n_letter, 0, 0, quadrant, 1, -2)
    half = len(bin_digits) // 2
    # Scala: dropRight(len/2) keeps the LEFT half, drop(len/2) keeps the RIGHT half.
    e_bin = int(bin_digits[: len(bin_digits) - half] or "0")
    n_bin = int(bin_digits[half:] or "0")
    n_positions = half + 1
    resolution = (n_positions + 1) if quadrant == 0 else -n_positions
    return encode(e_letter, n_letter, e_bin, n_bin, quadrant, n_positions, resolution)


def area(cell_id: int) -> float:
    """Cell area in square KILOMETRES (BNG.area): (edgeSize/1000)^2."""
    resolution = get_resolution_from_digits(cell_digits(cell_id))
    edge = float(get_edge_size(resolution))
    return (edge / 1000.0) ** 2


def distance(cell_id: int, cell_id2: int) -> int:
    """Manhattan grid distance in edge-size units (BNG.distance)."""
    d1, d2 = cell_digits(cell_id), cell_digits(cell_id2)
    edge = get_edge_size(
        min(get_resolution_from_digits(d1), get_resolution_from_digits(d2))
    )
    x1, x2 = get_x(d1, edge), get_x(d2, edge)
    y1, y2 = get_y(d1, edge), get_y(d2, edge)
    return abs(x1 - x2) // edge + abs(y1 - y2) // edge


def euclidean_distance(cell_id: int, cell_id2: int) -> int:
    """Chebyshev (max of dx, dy) grid distance in edge-size units.

    Mirrors BNG.euclideanDistance: along a diagonal the distance is 1 where
    Manhattan would be 2.
    """
    d1, d2 = cell_digits(cell_id), cell_digits(cell_id2)
    edge = get_edge_size(
        min(get_resolution_from_digits(d1), get_resolution_from_digits(d2))
    )
    x1, x2 = get_x(d1, edge), get_x(d2, edge)
    y1, y2 = get_y(d1, edge), get_y(d2, edge)
    return max(abs(x1 - x2), abs(y1 - y2)) // edge


def point_as_cell(eastings: float, northings: float, resolution) -> str:
    """EPSG:27700 (eastings, northings) -> STRING cellid (BNG_EastNorthAsBNG core)."""
    res = get_resolution(resolution)
    return format(point_to_cell_id(float(eastings), float(northings), res))


# east_north_as_bng is an alias of point_as_cell at the coordinate level; the SQL
# split (pointascell takes a POINT geom, eastnorthasbng takes scalar e/n) happens
# in functions.py. Both call this.
east_north_as_bng = point_as_cell


# ---------------------------------------------------------------------------
# cell -> geometry (BNG.cellIdToGeometry / aswkb / aswkt / centroid)
#
# Heavy emits PLAIN WKB (no SRID) via JTS.toWKB and plain WKT via JTS.toWKT.
# BNG does NOT stamp an SRID (unlike quadbin, which is EWKB SRID 4326), so the
# cell polygon is built with the JVM's ring (``jvm_rect``) and serialized WITHOUT include_srid.
# ---------------------------------------------------------------------------


def cell_id_to_geometry(cell_id: int):
    """Closed BNG cell polygon (shapely), NO SRID (BNG.cellIdToGeometry).

    The ring is (x,y),(x+e,y),(x+e,y+e),(x,y+e),(x,y) from getX/getY/getEdgeSize
    in EPSG:27700 eastings/northings.
    """
    digits = cell_digits(cell_id)
    resolution = get_resolution_from_digits(digits)
    edge = get_edge_size(resolution)
    x = get_x(digits, edge)
    y = get_y(digits, edge)
    return jvm_rect(x, y, x + edge, y + edge)


def cell_aswkb(cell_id: int) -> bytes:
    """Cell polygon as plain WKB (no SRID; heavy uses toWKB, not toEWKB)."""
    return write_ewkb(cell_id_to_geometry(cell_id), include_srid=False)


def cell_aswkt(cell_id: int) -> str:
    """Cell polygon as WKT text (BNG.asWKT)."""
    return cell_id_to_geometry(cell_id).wkt


def cell_centroid(cell_id: int) -> bytes:
    """Cell centre as plain WKB POINT (no SRID)."""
    return write_ewkb(cell_id_to_geometry(cell_id).centroid, include_srid=False)


def _loop_points(x: int, y: int, edge: int, k: int):
    """``(eastings, northings)`` float64 arrays of the hollow square at radius ``k`` around a cell whose origin is
    ``(x, y)``: the four corners, then the left, right, top and bottom edge runs (the Scala ``until ... by edgeSize``
    runs, exclusive at the far end like ``range``)."""
    xmin, xmax = x - k * edge, x + k * edge
    ymin, ymax = y - k * edge, y + k * edge
    ys = range(ymin + edge, ymax, edge)
    xs = range(xmin + edge, xmax, edge)
    e = [xmin, xmin, xmax, xmax, *([xmin] * len(ys)), *([xmax] * len(ys)), *xs, *xs]
    n = [ymin, ymax, ymax, ymin, *ys, *ys, *([ymax] * len(xs)), *([ymin] * len(xs))]
    return np.array(e, dtype=np.float64), np.array(n, dtype=np.float64)


def _cell_origin(cell_id: int):
    """``(resolution, edge, x, y)`` of a Long cell id (its digits' resolution, edge size and south-west corner).

    The same digit logic as ``get_resolution_from_digits`` + ``get_x``/``get_y`` over the id's decimal string (a
    negative id takes the digits of its magnitude), without a list of ints per call.
    """
    s = str(abs(int(cell_id)))
    n = len(s)
    if (
        n < 6
    ):  # a 500 km square: 1(##)(##) holds the 100 km letter indices of its south-west corner
        return -1, get_edge_size(-1), int(s[1:3]) * 100000, int(s[3:5]) * 100000
    quadrant = int(s[-1])
    k = (n - 6) // 2
    resolution = -(k + 2) if quadrant > 0 else k + 1
    edge = get_edge_size(resolution)
    edge_adj = 2 * edge if quadrant > 0 else edge
    x_offset = edge if quadrant in (3, 4) else 0
    y_offset = edge if quadrant in (2, 3) else 0
    x = int(s[1:3] + s[5 : 5 + k]) * edge_adj + x_offset
    y = int(s[3:5] + s[5 + k : 5 + 2 * k]) * edge_adj + y_offset
    return resolution, edge, x, y


def _ids_at(e: np.ndarray, n: np.ndarray, resolution: int) -> list:
    """Long cell ids of integer-valued float64 (e, n) points, in order: one encoder call for the whole batch (the
    same core the scalar ``point_to_cell_id`` runs, so the ids are identical; every point is finite).
    """
    return _point_to_cell_id_core(e, n, resolution).tolist()


# The cells of a ring around a cell, in units of the cell edge, as indexes into the two axes of the square: a cell at
# offset (dx, dy) takes the easting from axis position dx + K and the northing from dy + K (K = the largest offset).
# The offsets depend only on k, so they are made once (a very large k is made per call and not kept).
_RING_CACHE_MAX_K = 64


class _RingShape:
    __slots__ = ("size", "ie", "in_", "ie_l", "in_l", "axis")

    def __init__(self, offsets_e, offsets_n, K):
        self.size = 2 * K + 1
        self.ie = np.array(offsets_e, dtype=np.int64) + K
        self.in_ = np.array(offsets_n, dtype=np.int64) + K
        self.ie_l = self.ie.tolist()
        self.in_l = self.in_.tolist()
        self.axis = np.arange(-K, K + 1, dtype=np.float64)


def _make_ring_shape(k: int, ring: bool) -> _RingShape:
    if ring:  # the loops 1..k (the cell itself is the caller's)
        loops = [_loop_points(0, 0, 1, j) for j in range(1, k + 1)]
        oe = [v for lp in loops for v in lp[0].tolist()]
        on = [v for lp in loops for v in lp[1].tolist()]
        K = max(k, 0)
    else:  # the loop at k
        e, n = _loop_points(0, 0, 1, k)
        oe, on = e.tolist(), n.tolist()
        K = abs(k)
    return _RingShape([int(v) for v in oe], [int(v) for v in on], K)


@functools.lru_cache(maxsize=64)
def _cached_ring_shape(k: int, ring: bool) -> _RingShape:
    return _make_ring_shape(k, ring)


def _ring_shape(k: int, ring: bool) -> _RingShape:
    if abs(k) <= _RING_CACHE_MAX_K:
        return _cached_ring_shape(k, ring)
    return _make_ring_shape(k, ring)


_MAX_EXACT = 2**40  # origins well inside float64's exact integers


def _ring_axes(resolution: int, edge: int, x: int, y: int, shape: _RingShape):
    """``(letters, bins)`` int64 arrays of the easting axis then the northing axis of a ring around the cell at
    ``(x, y)``: the 100 km letter index and the in-square bin of each axis position, by the encoder's own
    operations. Only for a resolution above 0 (no quadrant), where an id is a sum of an easting part and a
    northing part."""
    m = shape.size
    c = np.empty(2 * m, dtype=np.float64)
    np.multiply(shape.axis, edge, out=c[:m])
    c[m:] = c[:m]
    c[:m] += x
    c[m:] += y
    c_int = np.trunc(c).astype(np.int64)
    letters = np.trunc(c_int / 100000).astype(np.int64)
    divisor = 10 ** (6 - resolution)
    bins = np.floor((c_int % 100000) / divisor).astype(np.int64)
    return letters, bins


def _ring_ids(resolution: int, edge: int, x: int, y: int, shape: _RingShape) -> list:
    """Long ids of the ring cells (:func:`k_ring`/:func:`k_loop` order) for a resolution above 0, from the two axes
    instead of an encoder call per point: the id is the placeholder + an easting part + a northing part.
    """
    letters, bins = _ring_axes(resolution, edge, x, y, shape)
    m = shape.size
    n_positions = resolution
    e_part = letters[:m] * 10 ** (1 + 2 * n_positions) + bins[:m] * 10**n_positions
    n_part = letters[m:] * 10 ** (2 * n_positions - 1) + bins[m:] * 10
    ids = e_part[shape.ie] + n_part[shape.in_] + 10 ** (2 * n_positions + 3)
    return ids.tolist()


def _ring_ids_generic(origin, k: int, ring: bool) -> list:
    resolution, edge, x, y = origin
    if ring:
        loops = [_loop_points(x, y, edge, j) for j in range(1, k + 1)]
        e = np.concatenate([lp[0] for lp in loops])
        n = np.concatenate([lp[1] for lp in loops])
    else:
        e, n = _loop_points(x, y, edge, k)
    return _ids_at(e, n, resolution)


def k_loop(cell_id: int, k: int) -> list:
    """Hollow square ring of Long cell ids at radius k (BNG.kLoop).

    Walks the four corners plus the interior edge runs of the square at
    distance ``k * edgeSize`` around the cell centre, mapping each point back
    to a cell id. Mirrors the Scala ``until ... by edgeSize`` (exclusive upper
    bound) edge runs; the points are encoded in one pass.
    """
    origin = _cell_origin(cell_id)
    resolution, edge, x, y = origin
    if resolution > 0 and abs(x) < _MAX_EXACT and abs(y) < _MAX_EXACT:
        return _ring_ids(resolution, edge, x, y, _ring_shape(k, False))
    return _ring_ids_generic(origin, k, False)


def k_ring(cell_id: int, n: int) -> list:
    """Center + all k-loops 1..n of Long cell ids (BNG.kRing)."""
    origin = _cell_origin(cell_id)  # (an unreadable id raises here, whatever n is)
    if n < 1:
        return [cell_id]
    resolution, edge, x, y = origin
    if resolution > 0 and abs(x) < _MAX_EXACT and abs(y) < _MAX_EXACT:
        return [cell_id] + _ring_ids(resolution, edge, x, y, _ring_shape(n, True))
    return [cell_id] + _ring_ids_generic(origin, n, True)


def _ring_strs(cell_id: int, n: int, ring: bool) -> list:
    """The cell id strings of :func:`k_ring` (``ring``) or :func:`k_loop` around a Long cell id: what
    ``[format(c) for c in k_ring(cell_id, n)]`` gives. For a resolution above 0 whose ring stays on the letter grid,
    each string is built straight from the two axes (letters + the zero-padded bins) instead of an id and a slice.
    """
    origin = _cell_origin(cell_id)  # (an unreadable id raises here, whatever n is)
    if ring and n < 1:
        return [format(cell_id)]
    resolution, edge, x, y = origin
    if resolution > 0 and abs(x) < _MAX_EXACT and abs(y) < _MAX_EXACT:
        shape = _ring_shape(n, ring)
        letters, bins = _ring_axes(resolution, edge, x, y, shape)
        m = shape.size
        lt, bn = letters.tolist(), bins.tolist()
        width = resolution - 1
        if (
            min(lt) >= 0
            and max(lt[:m]) < len(LETTER_MAP[0])
            and max(lt[m:]) < len(LETTER_MAP)
            and min(bn) >= 0
            and max(bn) < 10**width
        ):
            if width:
                es = [str(b).zfill(width) for b in bn[:m]]
                ns = [str(b).zfill(width) for b in bn[m:]]
            else:
                es = ns = [""] * m
            # LETTER_MAP is indexed [northing letter][easting letter]
            rows = [LETTER_MAP[v] for v in lt[m:]]
            el = lt[:m]
            out = [
                rows[j][el[i]] + es[i] + ns[j] for i, j in zip(shape.ie_l, shape.in_l)
            ]
            return [format(cell_id)] + out if ring else out
    ids = k_ring(cell_id, n) if ring else k_loop(cell_id, n)
    return [format(c) for c in ids]


def k_ring_strs(cell_id: int, n: int) -> list:
    """Cell id strings of :func:`k_ring` for a Long cell id."""
    return _ring_strs(cell_id, n, True)


def k_loop_strs(cell_id: int, k: int) -> list:
    """Cell id strings of :func:`k_loop` for a Long cell id."""
    return _ring_strs(cell_id, k, False)


def k_ring_str(cell_id_str: str, n: int) -> list:
    """String-id wrapper over :func:`k_ring` (parse -> walk -> format)."""
    return k_ring_strs(parse(cell_id_str), int(n))


def k_loop_str(cell_id_str: str, k: int) -> list:
    """String-id wrapper over :func:`k_loop` (parse -> walk -> format)."""
    return k_loop_strs(parse(cell_id_str), int(k))


# ---------------------------------------------------------------------------
# coverage (BNG.polyfill)
#
# Centroid-membership BFS flood-fill. Mirrors BNG.polyfill (gridx/grid/BNG.scala
# line 207): seed the queue with the cell ids of EVERY geometry coordinate plus
# the centroid's coordinate(s), then BFS over kLoop(.,1) neighbours, INCLUDING a
# cell iff its own centroid is ``contains``-ed by the input geometry. Neighbours
# are enqueued only from cells that are themselves contained, exactly as heavy --
# a contained cell seeds the expansion of its 8 neighbours; an excluded cell is a
# dead end. The membership test is centroid-in-geometry (NOT intersects), which
# matches H3/quadbin and is what gives exact cell-set parity with the heavy tier.
# ---------------------------------------------------------------------------


def _seed_coords(geometry) -> list:
    """All vertex coords across any geometry type (mirrors getCoordinates).

    Walks the GeoJSON coordinate tree so Point/Line/Polygon/Multi*/Geometry
    collections all yield their flat list of (x, y) vertices, matching the
    Scala ``geometry.getCoordinates`` used to seed the BFS.
    """
    pts: list = []

    def _walk(obj):
        if isinstance(obj, (list, tuple)):
            if obj and isinstance(obj[0], (int, float)):
                pts.append((obj[0], obj[1]))
            else:
                for o in obj:
                    _walk(o)

    if geometry.geom_type == "GeometryCollection":
        for part in geometry.geoms:
            _walk(_mapping(part).get("coordinates", []))
    else:
        _walk(_mapping(geometry).get("coordinates", []))
    return pts


def _polyfill_scalar(geometry, resolution: int) -> list:
    """One cell at a time: the reference walk of :func:`polyfill`, kept for the degenerate 500km resolution (-1),
    whose ids do not follow the digit layout the batched walk reads."""
    if geometry is None or geometry.is_empty:
        return []

    centroid = geometry.centroid
    seeds = _seed_coords(geometry) + [(centroid.x, centroid.y)]
    queue = [point_to_cell_id(px, py, resolution) for (px, py) in seeds]

    visited: set = set()
    out: list = []
    while queue:
        current = queue.pop(0)
        if current in visited:
            continue
        visited.add(current)
        # Skip out-of-GB / malformed seed cells (e.g. a raster reprojected to
        # 27700 whose coords fall outside the BNG envelope): they have no valid
        # geometry to test or walk, so the fill simply yields nothing for them.
        if not is_valid(current):
            continue
        center = cell_id_to_geometry(current).centroid
        if geometry.contains(_Point(center.x, center.y)):
            out.append(current)
            for nb in k_loop(current, 1):
                if nb not in visited:
                    queue.append(nb)
    return out


def _seed_coords_array(geometry) -> np.ndarray:
    """:func:`_seed_coords` as an ``(n, 2)`` float array, in the same order. A collection contributes its direct
    members' vertices; a collection nested in a collection contributes none (it has no ``coordinates``).
    """
    if geometry.geom_type == "GeometryCollection":
        parts = [
            _get_coordinates(part)
            for part in geometry.geoms
            if part.geom_type != "GeometryCollection"
        ]
        return np.concatenate(parts) if parts else np.empty((0, 2))
    return _get_coordinates(geometry)


class _ForeignResolution(Exception):
    """A valid id whose digits say a resolution other than the walk's: only the one-cell-at-a-time walk, which reads
    every id at its own digits' resolution, gives what it gives."""


def _origin_valid(ids: np.ndarray, resolution: int, strict: bool = False):
    """``(x, y, valid)`` arrays for Long ids made at ``resolution``: the cell origins and :func:`is_valid`.

    The array walk needs the id's digit count to be the layout's. An id past it (a coordinate far outside the
    grid, or one so negative its digits are not the layout's) goes through the scalar :func:`is_valid`/``get_x``/
    ``get_y``, so every id gives what the scalar functions give. (The scalar functions read the digits of the id's
    magnitude, and so does the array one, so a negative id with the layout's digit count agrees as it is.) With
    ``strict``, such an id that is valid at a resolution other than ``resolution`` raises :class:`_ForeignResolution`:
    the walk would build its square and neighbours at ``resolution``, the scalar walk at the id's own.
    """
    ab = np.abs(ids)
    n_positions = abs(resolution) if resolution >= -1 else abs(resolution) - 1
    ndigits = 4 + 2 * n_positions
    x, y, valid = _xy_valid_vec(ab, resolution)
    layout = (ab >= 10 ** (ndigits - 1)) & (ab < 10**ndigits)
    for i in () if layout.all() else np.flatnonzero(~layout):
        c = int(ids[i])
        valid[i] = is_valid(c)
        if valid[i]:
            own, _, x[i], y[i] = _cell_origin(c)
            if strict and own != resolution:
                raise _ForeignResolution
    return x, y, valid


def _cell_polygons(x: np.ndarray, y: np.ndarray, edge: int) -> np.ndarray:
    """The cell squares as shapely polygons, in one call: the ring :func:`cell_id_to_geometry` makes (south-west
    corner first, counter-clockwise, closed), so a centroid or a vertex-order test gives the same answer.
    """
    ring = np.empty((x.size, 5, 2), dtype=np.float64)
    ring[:, 0, 0] = ring[:, 3, 0] = ring[:, 4, 0] = x
    ring[:, 1, 0] = ring[:, 2, 0] = x + edge
    ring[:, 0, 1] = ring[:, 1, 1] = ring[:, 4, 1] = y
    ring[:, 2, 1] = ring[:, 3, 1] = y + edge
    return _polygons(ring)


def polyfill(geometry, resolution: int) -> list:
    """Long cell ids whose centroid is contained by the geometry (BNG.polyfill).

    Centroid-membership BFS flood-fill seeded from every vertex coordinate plus
    the geometry centroid. Returns Long cell ids (the ``*_str`` wrapper formats).

    The flood runs one frontier at a time: the cells of a frontier are tested together (the centres and the
    ``contains`` test as array calls), and the neighbours of the cells that pass form the next frontier. A frontier
    keeps the first occurrence of each cell in queue order, which is exactly the order a one-cell-at-a-time queue
    visits them, so the ids come out in the same order as :func:`_polyfill_scalar`.
    """
    return _polyfill_walks([geometry], resolution)[0]


def _polyfill_walks(geometries, resolution: int, prepare: bool = False) -> list:
    """:func:`polyfill` of each geometry, floods run side by side: at every step the frontiers of all the floods go
    through one origin/validity pass, one centre computation and one neighbour encode (array calls whose fixed cost
    is paid once, not once per flood), while each flood keeps its own visited set, its own ``contains`` test and
    its own order, so each result is exactly what :func:`polyfill` of that geometry alone returns.

    A cell's centre is its south-west corner + half an edge: the square's centroid, which GEOS computes to those
    same floats (checked over millions of cells), so the squares are not built to take it. ``prepare`` prepares the
    geometries for the ``contains`` test (the caller's own temporaries only).
    """
    outs = [[] for _ in geometries]
    live = [i for i, g in enumerate(geometries) if g is not None and not g.is_empty]
    if not live:
        return outs
    if resolution == -1:
        for i in live:
            outs[i] = _polyfill_scalar(geometries[i], resolution)
        return outs

    fronts = _flood_seeds([geometries[i] for i in live], resolution)
    if prepare:
        for i in live:
            _prepare(geometries[i])

    edge = get_edge_size(resolution)
    half = edge / 2.0
    # the offsets of a cell's k_loop(., 1), in its order: the four corners, then left, right, up, down
    dx = np.array([-1, -1, 1, 1, -1, 1, 0, 0], dtype=np.int64) * edge
    dy = np.array([-1, 1, 1, -1, 0, 0, 1, -1], dtype=np.int64) * edge
    visited = [set() for _ in live]
    while any(fronts):
        deduped = []
        for f, seen in zip(fronts, visited):
            # the first occurrence of each cell, in queue order, that is not already visited
            f = [c for c in dict.fromkeys(f) if c not in seen]
            seen.update(f)
            deduped.append(f)
        counts = [len(f) for f in deduped]
        if not any(counts):
            break
        frontier = np.array([c for f in deduped for c in f], dtype=np.int64)
        # out-of-GB / malformed cells (e.g. a raster reprojected to 27700 outside the BNG envelope) have no
        # geometry to test or walk: the fill yields nothing for them
        try:
            x, y, valid = _origin_valid(frontier, resolution, strict=True)
        except _ForeignResolution:
            return _polyfill_walks_scalar(geometries, live, resolution, outs)
        if not valid.all():
            counts = _counts_of(valid, counts)
            frontier, x, y = frontier[valid], x[valid], y[valid]
        if not frontier.size:
            break
        cx, cy = x + half, y + half
        inside = np.empty(frontier.size, dtype=bool)
        pos = 0
        for j, n in zip(live, counts):
            if n:
                inside[pos : pos + n] = _contains_xy(
                    geometries[j], cx[pos : pos + n], cy[pos : pos + n]
                )
            pos += n
        found = frontier[inside].tolist()
        counts = _counts_of(inside, counts)
        pos = 0
        for j, n in zip(live, counts):
            outs[j].extend(found[pos : pos + n])
            pos += n
        if not found:
            break
        x, y = x[inside], y[inside]
        nxt = _point_to_cell_id_core(
            (x[:, None] + dx).ravel().astype(np.float64),
            (y[:, None] + dy).ravel().astype(np.float64),
            resolution,
        ).tolist()
        fronts, pos = [], 0
        for n in counts:
            fronts.append(nxt[pos * 8 : (pos + n) * 8])
            pos += n
    return outs


def _flood_seeds(geometries, resolution: int) -> list:
    """The seed cell ids of each geometry's flood (every vertex, then the centroid), as lists, from one encoder
    call for all of them."""
    seed_cols = []
    for g in geometries:
        centroid = g.centroid
        seeds = np.vstack([_seed_coords_array(g), [[centroid.x, centroid.y]]])
        if not np.isfinite(seeds).all():
            raise ValueError(
                "Non-finite (NaN or infinite) coordinates are not supported."
            )
        seed_cols.append(seeds)
    all_seeds = np.vstack(seed_cols)
    ids = _point_to_cell_id_core(all_seeds[:, 0], all_seeds[:, 1], resolution).tolist()
    out, pos = [], 0
    for c in seed_cols:
        out.append(ids[pos : pos + len(c)])
        pos += len(c)
    return out


def _counts_of(mask: np.ndarray, counts: list) -> list:
    """How many of each consecutive segment (of the given lengths) of ``mask`` are set."""
    out, pos = [], 0
    for n in counts:
        out.append(int(mask[pos : pos + n].sum()))
        pos += n
    return out


def _polyfill_walks_scalar(geometries, live, resolution: int, outs) -> list:
    for i in live:
        outs[i] = _polyfill_scalar(geometries[i], resolution)
    return outs


def polyfill_str(geom, resolution) -> list:
    """String-id wrapper over :func:`polyfill` (parse geom -> walk -> format).

    ``geom`` is any WKB/EWKB/WKT/EWKT input (via ``parse_geom``); ``resolution``
    is a BNG Int index or resolutionMap string key.
    """
    res = get_resolution(resolution)
    parsed = parse_geom(geom)
    return [format(c) for c in polyfill(parsed, res)]


# ---------------------------------------------------------------------------
# tessellation (BNG.tessellate)
#
# Splits the input geometry into per-cell chips, each a (Long cellid, core,
# chip) tuple. Mirrors BNG.tessellate and BNG.borderChips (gridx/grid/BNG.scala):
#   * radius = edgeSize * sqrt(2) / 2  (half the cell diagonal -> no blind spots)
#   * carved = geometry.buffer(-radius); polyfill(carved) -> CORE cells (fully
#     inside, chip == None unless keep_core_geom). A GeometryCollection is carved
#     (and its border found) from the union of its polygonal leaves, see
#     _polygonal_part: it has no boundary and no single erosion of its own.
#   * border = polyfill(borderGeometry) minus core, where borderGeometry is a
#     1%-grown, simplified buffer of either the geometry (if carved is empty) or
#     its boundary; each border cell's chip is cell_geom.intersection(geometry)
#     (a GeometryCollection clip has its boundary fragments removed leaf by leaf,
#     like heavy's collection-aware JTS.difference -- see _clean_chip_geometry).
#     A border chip is PROMOTED to core only when it matches the whole cell via
#     vertex-order-sensitive equals_exact(cell_geom, 0.1) -- mirroring heavy JTS
#     equalsExact, which (like shapely) rejects a renormalized grid-aligned ring,
#     so grid-aligned full cells STAY border.
#   * mosaic#423 fix: keep only chips matching the input dimension, allowing
#     Polygon/MultiPolygon transitions while dropping boundary-only points/lines.
# ---------------------------------------------------------------------------


# Tolerance (metres) for promoting a near-full border chip to a core cell --
# matches heavy BNG.borderChips's equalsExact(cellGeom, 0.1).
_FULL_CELL_TOL = 0.1


def _clean_chip_geometry(intersect, cell_boundary):
    """Remove boundary fragments from mixed clips, then compact the members.

    Shapely accepts collection difference, but can retain boundary-only points
    when subtracting from the collection as a whole. Subtract from each leaf
    instead, matching the heavyweight collection-aware difference. Ordinary
    clips are unchanged, preserving vertex order for core-cell promotion.
    """
    if intersect.geom_type != "GeometryCollection":
        return intersect

    def cleaned_members(geometry):
        if geometry.geom_type == "GeometryCollection":
            for member in geometry.geoms:
                yield from cleaned_members(member)
        else:
            adjusted = geometry.difference(cell_boundary)
            if not adjusted.is_empty:
                yield adjusted

    return _set_srid(_union_all(list(cleaned_members(intersect))), _get_srid(intersect))


def _polygonal_part(geometry):
    """The polygonal part of ``geometry``, used to carve and bound a tessellation.

    A GeometryCollection has no boundary (shapely returns ``None``) and no single
    erosion: eroding its members one by one would leave a seam of non-core cells
    where two polygons share an edge. So it is carved as the union of its polygonal
    leaves, at any nesting depth; the lines and points it holds still reach the chips
    through the per-cell clip. Any other geometry is returned as is, and a collection
    with no polygon gives an empty polygon. Mirrors heavy ``BNG.polygonalPart``.
    """
    if geometry.geom_type != "GeometryCollection":
        return geometry
    polygons = []

    def collect(member):
        if member.geom_type == "GeometryCollection":
            for part in member.geoms:
                collect(part)
        elif member.geom_type in ("Polygon", "MultiPolygon"):
            polygons.append(member)

    collect(geometry)
    return _union_all(polygons) if polygons else _Polygon()


def get_buffer_radius(resolution: int) -> float:
    """Optimal polyfill buffer radius (BNG.getBufferRadius): edgeSize*sqrt(2)/2.

    Half the cell diagonal -- buffering by this avoids polyfill blind spots near
    the geometry boundary.
    """
    return get_edge_size(resolution) * math.sqrt(2) / 2.0


def tessellate(geometry, resolution: int, keep_core_geom: bool = False) -> list:
    """Split ``geometry`` into per-cell chips (BNG.tessellate).

    Returns a list of ``(Long cellid, core: bool, chip: shapely|None)``. ``core``
    cells are fully inside the geometry (chip ``None`` unless ``keep_core_geom``);
    border cells carry the clipped intersection. The ``*_str`` wrapper formats the
    id and emits plain WKB (no SRID).
    """
    if geometry is None or geometry.is_empty:
        return []

    input_dimension = _get_dimensions(geometry)
    radius = get_buffer_radius(resolution)
    polygonal = _polygonal_part(geometry)
    carved = polygonal.buffer(-radius)

    # 1% grow ensures the union of carved + border has no holes inside the
    # original area; simplify by 1% of the radius (matches JTS.simplify).
    if carved.is_empty:
        border_geom = geometry.buffer(radius * 1.01).simplify(0.01 * radius)
    else:
        border_geom = polygonal.boundary.buffer(radius * 1.01).simplify(0.01 * radius)

    # the carved and the border geometry flood side by side (see :func:`_polyfill_walks`)
    carved_cells, border_cells = _polyfill_walks(
        [carved, border_geom], resolution, prepare=True
    )
    core_set = set(carved_cells)
    border = [c for c in border_cells if c not in core_set]

    # The cells' squares are made in one array call and clipped in one, where the walk used to build and clip
    # one cell at a time. The chips come out in the same order: core cells (set order), then border cells.
    chips = []
    core_cells = list(core_set)
    core_geoms = _cells_as_polygons(core_cells, resolution) if keep_core_geom else None
    for i, cell in enumerate(core_cells):
        chips.append((cell, True, core_geoms[i] if keep_core_geom else None))
    if border:
        cell_geoms = _cells_as_polygons(border, resolution)
        intersects = _intersection(cell_geoms, geometry)
        keep = ~_is_empty(intersects)
        for i in np.flatnonzero(keep & (_get_type_id(intersects) == 7)):
            # a GeometryCollection clip: its boundary fragments come out leaf by leaf
            intersects[i] = _clean_chip_geometry(intersects[i], cell_geoms[i].boundary)
        keep &= ~_is_empty(intersects)
        # Heavy promotes a border cell to core iff the clipped chip is the whole
        # cell per JTS ``adjusted.equalsExact(cellGeom, 0.1)`` (BNG.borderChips).
        # JTS ``equalsExact`` is vertex-ORDER sensitive: when the polygon-vs-cell
        # intersection renormalizes the clipped ring's start vertex / winding
        # (which it does for grid-aligned cells whose edges sit ON the cell
        # boundary), equalsExact returns False and heavy KEEPS the cell as border.
        # shapely's ``equals_exact`` shares that vertex-order sensitivity, so it is
        # the faithful mirror. An earlier order-INSENSITIVE near-containment check
        # over-promoted those grid-aligned full cells to core, shrinking the border
        # set and so under-expanding the geometry k-ring/k-loop (heavy expands the
        # kept-border cells) -- a light-vs-heavy parity break on grid-aligned
        # polygons. Match heavy exactly. (BNG coords are integer metres.)
        is_core = _equals_exact(intersects, cell_geoms, _FULL_CELL_TOL)
        for i in np.flatnonzero(keep):
            if is_core[i]:
                chips.append(
                    (border[i], True, cell_geoms[i] if keep_core_geom else None)
                )
            else:
                chips.append((border[i], False, intersects[i]))

    # Match heavy's dimension filter: a Polygon may clip into a MultiPolygon,
    # and a MultiPolygon into a Polygon. Boundary-only points/lines still drop.
    has = [i for i, ch in enumerate(chips) if ch[2] is not None]
    if not has:
        return chips
    geoms = np.empty(len(has), dtype=object)
    for j, i in enumerate(has):
        geoms[j] = chips[i][2]
    dropped = {i for i, d in zip(has, _get_dimensions(geoms)) if d != input_dimension}
    return [ch for i, ch in enumerate(chips) if i not in dropped]


def _cells_as_polygons(cells: list, resolution: int) -> np.ndarray:
    """Object array of the squares of valid Long ``cells`` (see :func:`cell_id_to_geometry`), one array call."""
    if (
        resolution == -1
    ):  # the degenerate 500km ids do not follow the digit layout the array walk reads
        out = np.empty(len(cells), dtype=object)
        for i, c in enumerate(cells):
            out[i] = cell_id_to_geometry(c)
        return out
    ids = np.array(cells, dtype=np.int64)
    x, y, _ = _origin_valid(ids, resolution)
    return _cell_polygons(x, y, get_edge_size(resolution))


def tessellate_str(geom, resolution, keep_core_geom: bool = False) -> list:
    """String-id wrapper over :func:`tessellate`.

    ``geom`` is any WKB/EWKB/WKT/EWKT input (via ``parse_geom``); ``resolution``
    is a BNG Int index or resolutionMap string key. Returns
    ``(cellid: str, core: bool, chip: WKB bytes | None)`` -- chip WKB has NO SRID
    (heavy ``JTS.toWKB``).
    """
    res = get_resolution(resolution)
    parsed = parse_geom(geom)
    chips = tessellate(parsed, res, keep_core_geom)
    has = [i for i, ch in enumerate(chips) if ch[2] is not None]
    geoms = np.empty(len(has), dtype=object)
    for j, i in enumerate(has):
        geoms[j] = chips[i][2]
    wkb = _to_wkb(geoms) if has else ()
    wkbs = [None] * len(chips)
    for i, w in zip(has, wkb):
        wkbs[i] = w
    return [(format(c), core, wkbs[i]) for i, (c, core, _) in enumerate(chips)]


# ---------------------------------------------------------------------------
# geometry-centric neighborhood (BNG.geometryKRing / geometryKLoop)
#
# Cover the geometry with chips (getChips), then expand the BORDER chips by a
# cell k_ring/k_loop. Core cells (fully inside) are kept as-is for k-ring; for
# k-loop they form part of the inner n-ring that is subtracted to hollow out the
# result. All emitted ids are filtered by ``is_valid`` (in-bounds + indexable),
# mirroring the heavy ``.filter(BNG.isValid)`` on both walks (BNG.scala L635/645).
# ---------------------------------------------------------------------------


def is_valid(cell_id: int) -> bool:
    """Whether a Long cell id is in-bounds + indexable (BNG.isValid, BNG.scala L305).

    EPSG:27700 origin coords must satisfy 0<=x<=700000, 0<=y<=1300000, and the
    letter-grid indices must fall within the LETTER_MAP dimensions.
    """
    digits = cell_digits(cell_id)
    if len(digits) < 4:
        # Malformed id (e.g. extreme-negative-easting res=-1 encode output):
        # not a valid BNG cell.
        return False
    x_letter = int("".join(str(d) for d in digits[3:5]))
    y_letter = int("".join(str(d) for d in digits[1:3]))
    resolution = get_resolution_from_digits(digits)
    edge = get_edge_size(resolution)
    x = get_x(digits, edge)
    y = get_y(digits, edge)
    return (
        0 <= x <= 700000
        and 0 <= y <= 1300000
        and x_letter < len(LETTER_MAP)
        and y_letter < len(LETTER_MAP[0])
    )


def is_valid_vec(cell_ids: np.ndarray, resolution: int) -> np.ndarray:
    """Vectorized :func:`is_valid` for a single-resolution batch of Long ids.

    Equivalent to ``[is_valid(int(c)) for c in cell_ids]`` when every id was
    produced at ``resolution`` (see :func:`_xy_valid_vec` for the digit layout).
    """
    cell_ids = np.asarray(cell_ids, dtype=np.int64)
    if cell_ids.size == 0:
        return np.zeros(0, dtype=bool)

    # res -1 (500km) is a DEGENERATE 4-digit id (encode divides by 100) and its
    # get_x/get_y math has k=-1 -- the generic array formula does NOT apply.
    # 500km cells never arise at raster-tile scale, so keep parity via the scalar
    # path for this one resolution (still correct; not the hot case).
    if resolution == -1:
        return np.array(
            [is_valid(int(c)) for c in cell_ids], dtype=bool
        )  # vectorscan: ok (res -1 degenerate, non-hot)
    return _xy_valid_vec(cell_ids, resolution)[2]


def _xy_valid_vec(cell_ids: np.ndarray, resolution: int):
    """``(x, y, valid)`` of a single-resolution batch of Long ids: the cell origins (``get_x``/``get_y``) and
    :func:`is_valid`, as arrays. :func:`is_valid_vec` returns the last of the three.

    Equivalent to ``[is_valid(int(c)) for c in cell_ids]`` when every id was
    produced at ``resolution`` (not -1: see :func:`is_valid_vec`). Extracts digit slices by integer arithmetic
    (fixed digit layout per resolution), reproducing ``get_x``/``get_y`` and the
    bounds/index checks on arrays.

    The digit layout (most-significant first) at a given resolution:

    - ``digits[0]``        : leading ``1`` placeholder
    - ``digits[1:3]``      : easting 100km letter index (``y_letter`` in :func:`is_valid`)
    - ``digits[3:5]``      : northing 100km letter index (``x_letter`` in :func:`is_valid`)
    - ``digits[5:5+k]``    : easting sub-cell bins
    - ``digits[5+k:5+2k]`` : northing sub-cell bins
    - ``digits[-1]``       : quadrant (0 for positive resolutions)

    where ``k = (ndigits - 6) // 2`` and ``ndigits = 4 + 2 * n_positions``.
    """
    cell_ids = np.asarray(cell_ids, dtype=np.int64)
    if cell_ids.size == 0:
        z = np.zeros(0, dtype=np.int64)
        return z, z, np.zeros(0, dtype=bool)

    # For all other resolutions the digit count is fixed by the encode layout:
    #   ndigits = 4 + 2*n_positions  (leading placeholder '1' + letter + coord fields).
    n_positions = abs(resolution) if resolution >= -1 else abs(resolution) - 1
    ndigits = 4 + 2 * n_positions

    def field(first, count):
        """The decimal digits ``[first, first + count)`` (0 = MSB) of every id, as a number: the same value as
        building it digit by digit, since a floor-division by a power of ten composes.
        """
        return (cell_ids // (10 ** (ndigits - first - count))) % (10**count)

    k = (ndigits - 6) // 2
    edge = get_edge_size(resolution)

    # Easting 100km letter index: digits[1:3] (called y_letter in is_valid).
    east_100km = field(1, 2)
    # Northing 100km letter index: digits[3:5] (called x_letter in is_valid).
    north_100km = field(3, 2)

    quadrant = field(ndigits - 1, 1)
    # Easting value (reproduces get_x): east_100km base + digits[5:5+k].
    east_base = east_100km * 10**k + field(5, k) if k else east_100km
    # Northing value (reproduces get_y): north_100km base + digits[5+k:5+2k].
    north_base = north_100km * 10**k + field(5 + k, k) if k else north_100km
    if quadrant.any():
        edge_adj = np.where(quadrant > 0, 2 * edge, edge)
        x_offset = np.where((quadrant == 3) | (quadrant == 4), edge, 0)
        y_offset = np.where((quadrant == 2) | (quadrant == 3), edge, 0)
        easting = east_base * edge_adj + x_offset
        northing = north_base * edge_adj + y_offset
    else:  # every id is a whole cell of its resolution (what the encoder makes above resolution 0)
        easting = east_base * edge
        northing = north_base * edge

    # Reproduces is_valid bounds check:
    #   0 <= x (=easting=get_x) <= 700000
    #   0 <= y (=northing=get_y) <= 1300000
    #   x_letter (north_100km) < len(LETTER_MAP) = 14
    #   y_letter (east_100km)  < len(LETTER_MAP[0]) = 8
    # (read as unsigned, a negative value is past either bound: one test for "0 <= v <= bound"; the letter
    # indexes are digit fields, never negative)
    valid = (
        (easting.view(np.uint64) <= 700000)
        & (northing.view(np.uint64) <= 1300000)
        & (north_100km < len(LETTER_MAP))
        & (east_100km < len(LETTER_MAP[0]))
    )
    return easting, northing, valid


def get_chips(geometry, resolution: int, keep_core_geom: bool = False) -> list:
    """Per-cell chips covering ``geometry`` (BNG.getChips, BNG.scala L648).

    Dispatched on geometry type:
      * Point          -> single border chip at the point's cell (core False).
      * MultiPoint     -> one border chip per point.
      * Line/MultiLine -> ``_line_fill`` (BFS walk along each line).
      * else (Polygon/MultiPolygon/...) -> ``tessellate``.

    Returns ``(Long cellid, core: bool, chip: shapely|None)`` tuples. For Point
    inputs the chip is the point only when ``keep_core_geom`` (matches heavy
    ``pointChip``); line chips always carry the clipped line segment.
    """
    gt = geometry.geom_type
    if gt == "Point":
        return _point_chip(geometry, resolution, keep_core_geom)
    if gt == "MultiPoint":
        return _multi_point_chips(geometry, resolution, keep_core_geom)
    if gt in ("LineString", "MultiLineString"):
        return _line_fill(geometry, resolution)
    return list(tessellate(geometry, resolution, keep_core_geom))


def _point_chip(geometry, resolution: int, keep_core_geom: bool) -> list:
    """Single non-core chip at the point's cell (BNG.pointChip, BNG.scala L662)."""
    chip = geometry if keep_core_geom else None
    return [(point_to_cell_id(geometry.x, geometry.y, resolution), False, chip)]


def _multi_point_chips(geometry, resolution: int, keep_core_geom: bool) -> list:
    """One ``_point_chip`` per sub-point (BNG.multiPointChips, BNG.scala L673)."""
    out: list = []
    for p in geometry.geoms:
        out += _point_chip(p, resolution, keep_core_geom)
    return out


def _line_fill(geometry, resolution: int) -> list:
    """Decompose each line into per-cell chips (BNG.lineFill, BNG.scala L682)."""
    lines = [geometry] if geometry.geom_type == "LineString" else list(geometry.geoms)
    out: list = []
    for line in lines:
        out += _line_decompose(line, resolution)
    return out


def _line_decompose(line, resolution: int) -> list:
    """BFS walk along a LineString yielding ``(cellid, False, segment)`` chips.

    Faithful port of ``BNG.lineDecompose`` (BNG.scala L698): start at the line's
    start-point cell; for each queued cell, intersect the line with the cell
    polygon and -- if non-empty -- emit the segment chip and enqueue the cell's
    unseen ``k_ring(.,1)`` neighbours. The ``traversed.size == 1`` special case
    re-seeds the walk when the very first cell's intersection is empty (the start
    point lies exactly on a cell boundary).
    """
    start = line.coords[0]
    start_cell = point_to_cell_id(start[0], start[1], resolution)
    queue = [start_cell]
    traversed: set = set()
    chips: list = []
    while queue:
        traversed |= set(queue)
        next_queue: list = []
        for current in queue:
            cell_geom = cell_id_to_geometry(current)
            seg = line.intersection(cell_geom)
            if not seg.is_empty:
                chips.append((current, False, seg))
                for nb in k_ring(current, 1):
                    if nb not in traversed and nb not in next_queue:
                        next_queue.append(nb)
            elif len(traversed) == 1:
                for nb in k_ring(current, 1):
                    if nb not in traversed and nb not in next_queue:
                        next_queue.append(nb)
        queue = next_queue
    return chips


def _bng_cell_geom(cellid):
    """Shapely polygon of a BNG cell — adapts :func:`cell_id_to_geometry` for the
    dilation engine's ``cell_geom_fn`` interface."""
    return cell_id_to_geometry(cellid)


def classify_bng(geometry, resolution):
    """Classify geometry against BNG cells using the shared dilation engine.

    Wraps :func:`_dilate.classify` with BNG's centroid-membership polyfill and
    cell-square geometry builder.

    For non-polygon geometries (points, lines), BNG's centroid-BFS polyfill
    returns nothing (centroid-containment: a point/line contains no cell centroid
    in the 2D-area sense).  The ``point_to_cell_fn`` hook is passed so that the
    engine can fall back to sampling coordinates along the geometry and mapping
    each to its BNG cell, enabling dimension-aware coverage classification.
    """
    return _dilate.classify(
        geometry,
        resolution,
        polyfill_fn=lambda g, r: polyfill(g, r),
        cell_geom_fn=_bng_cell_geom,
        point_to_cell_fn=lambda x, y: point_to_cell_id(x, y, resolution),
    )


def _bng_hooks(resolution: int) -> tuple:
    """Build the (point_to_cell_fn, cell_geom_fn, neighbors_fn, cell_step) hooks tuple
    for BNG at the given resolution.

    cell_step = edge size in metres (density guard).
    """
    res = int(resolution)
    cell_step = float(get_edge_size(res))
    return (
        lambda x, y: point_to_cell_id(x, y, res),
        _bng_cell_geom,
        lambda c: k_loop(c, 1),
        cell_step,
    )


def geometry_k_ring(
    geometry,
    resolution: int,
    k: int,
    mode: str = _dilate.DEFAULT_MODE,
    coverage: str = _dilate.DEFAULT_COVERAGE,
) -> set:
    """k-ring of cell ids covering ``geometry`` (BNG.geometryKRing, BNG.scala L639).

    All polygon geom-aware modes (boundary-out, boundary-in, boundary-in-ignore-holes,
    hole-in, hole-out, hole-out-ignore-geom) route through the lazy O(perimeter) seed
    path for Polygon/MultiPolygon inputs.  Line, point, and GeometryCollection inputs
    fall back to the full O(area) classify + geom_expand path.  ``coverage`` ∈
    {"coveras","polyfill","core"} selects the belongs-to basis.
    """
    if mode in _dilate._LAZY_MODES and geometry.geom_type in (
        "Polygon",
        "MultiPolygon",
    ):
        return {
            c
            for c in _dilate.geom_expand_lazy(
                "ring",
                int(k),
                mode,
                geometry,
                int(resolution),
                _bng_hooks(int(resolution)),
                coverage,
            )
            if is_valid(c)
        }
    cls = classify_bng(geometry, resolution)
    return {
        c
        for c in _dilate.geom_expand(
            "ring", int(k), mode, cls, lambda c: k_loop(c, 1), coverage
        )
        if is_valid(c)
    }


def geometry_k_loop(
    geometry,
    resolution: int,
    k: int,
    mode: str = _dilate.DEFAULT_MODE,
    coverage: str = _dilate.DEFAULT_COVERAGE,
) -> set:
    """Hollow k-loop of cell ids around ``geometry`` (BNG.geometryKLoop, L619).

    All polygon geom-aware modes (boundary-out, boundary-in, boundary-in-ignore-holes,
    hole-in, hole-out, hole-out-ignore-geom) route through the lazy O(perimeter) seed
    path for Polygon/MultiPolygon inputs.  Line, point, and GeometryCollection inputs
    fall back to the full O(area) classify + geom_expand path.  ``coverage`` selects
    the belongs-to basis.
    """
    if mode in _dilate._LAZY_MODES and geometry.geom_type in (
        "Polygon",
        "MultiPolygon",
    ):
        return {
            c
            for c in _dilate.geom_expand_lazy(
                "loop",
                int(k),
                mode,
                geometry,
                int(resolution),
                _bng_hooks(int(resolution)),
                coverage,
            )
            if is_valid(c)
        }
    cls = classify_bng(geometry, resolution)
    return {
        c
        for c in _dilate.geom_expand(
            "loop", int(k), mode, cls, lambda c: k_loop(c, 1), coverage
        )
        if is_valid(c)
    }


def geometry_k_ring_str(
    geom,
    resolution,
    k,
    mode: str = _dilate.DEFAULT_MODE,
    coverage: str = _dilate.DEFAULT_COVERAGE,
) -> list:
    """String-id wrapper over :func:`geometry_k_ring` (parse geom -> walk -> format)."""
    res = get_resolution(resolution)
    return [
        format(c)
        for c in geometry_k_ring(parse_geom(geom), res, int(k), mode, coverage)
    ]


def geometry_k_loop_str(
    geom,
    resolution,
    k,
    mode: str = _dilate.DEFAULT_MODE,
    coverage: str = _dilate.DEFAULT_COVERAGE,
) -> list:
    """String-id wrapper over :func:`geometry_k_loop` (parse geom -> walk -> format)."""
    res = get_resolution(resolution)
    return [
        format(c)
        for c in geometry_k_loop(parse_geom(geom), res, int(k), mode, coverage)
    ]


# ---------------------------------------------------------------------------
# chip-pair ops (BNG_CellUnion / BNG_CellIntersection expressions)
#
# Operate on chip structs ``(cellid, core, chip)`` -- the tessellate/getChips
# output -- NOT on cell-id arrays like quadbin. Faithful port of the heavy
# eval order in BNG_CellUnion.evalLong/evalString and
# BNG_CellIntersection.evalLong/evalString (BNG_CellUnion.scala L37-63 /
# BNG_CellIntersection.scala L37-63), which is IDENTICAL for union and
# intersection:
#   1. ``if (chip1.core) return chip1``  -- LEFT core early-exit, FIRST
#   2. ``if (chip2.core) return chip2``  -- RIGHT core early-exit, SECOND
#   3. else execute*: different cell ids -> (left cellid, left core, empty)
#                     else -> left.union(right) / left.intersection(right)
# The core-flag check happens BEFORE the cellid-equality check, so a CORE chip
# with a mismatched cellid returns that core chip (NOT an empty polygon). The
# geometric-op result reuses the LEFT chip's core flag (chip1._2). Chip geometry
# is plain (no SRID); the *_str wrappers emit plain WKB.
# ---------------------------------------------------------------------------


def _empty_polygon():
    """Empty Polygon, mirroring heavy ``JTS.emptyPolygon`` (no SRID)."""
    from shapely.geometry import Polygon as _Polygon

    return _Polygon()


def cell_union(left, right):
    """Union two chips ``(cellid, core, shapely)`` (BNG_CellUnion eval order).

    Core-flag early-exit FIRST (left core -> left; right core -> right), then the
    cellid check (different ids -> empty polygon), then the geometric union. A
    core chip with a mismatched cellid returns the core chip, matching heavy.
    """
    lc, lcore, lg = left
    rc, rcore, rg = right
    if lcore:
        return left
    if rcore:
        return right
    if lc != rc:
        return (lc, lcore, _empty_polygon())
    return (lc, lcore, lg.union(rg))


def cell_intersection(left, right):
    """Intersect two chips ``(cellid, core, shapely)`` (BNG_CellIntersection).

    IDENTICAL eval order to :func:`cell_union` (heavy union/intersection share it):
    core-flag early-exit FIRST (left core -> left; right core -> right), then the
    cellid check (different ids -> empty polygon), then the geometric intersection.
    """
    lc, lcore, lg = left
    rc, rcore, rg = right
    if lcore:
        return left
    if rcore:
        return right
    if lc != rc:
        return (lc, lcore, _empty_polygon())
    return (lc, lcore, lg.intersection(rg))
