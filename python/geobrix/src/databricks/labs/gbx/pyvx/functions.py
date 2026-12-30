"""pyvx light VectorX API — MVT, legacy-geometry, TIN, and CRS functions (Serverless-safe).

Covers the MVT aggregator/pyramid (gbx_st_asmvt, gbx_st_asmvt_pyramid), legacy
Mosaic-geometry decoding (gbx_st_legacyaswkb), constrained-Delaunay TIN
generators (gbx_st_triangulate, gbx_st_interpolateelevation{bbox,geom}), and
the CRS family (gbx_st_crs, gbx_st_setcrs, gbx_st_transformcrs).

Signatures mirror databricks.labs.gbx.vectorx.functions so light <-> heavy is a
one-line import swap. Register once with vx.register(spark), then use on columns.
"""

# Before the pyspark imports: one clear error when PySpark is missing.
from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split

from dataclasses import dataclass
from typing import Tuple, Union

import pandas as pd
from pyspark.sql import Column
from pyspark.sql import functions as f
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import BinaryType, BooleanType
from pyspark.sql.udtf import AnalyzeResult

# an array of geometries (a whole coverage, the features of an MVT layer) crosses as Arrow batches on Spark 4.1+
from databricks.labs.gbx._arrow_default import udtf
from databricks.labs.gbx._transport import tile_udf as _session_udf
from databricks.labs.gbx._transport import tile_udtf as _session_udtf

from . import _geojson, _legacy, _mvt, _tin

ColLike = Union[Column, str, bool, int, float, bytes]


def _col(x: ColLike) -> Union[Column, str]:
    if isinstance(x, Column) or isinstance(x, str):
        return x
    return f.lit(x)


# --- st_asmvt: grouped-aggregate pandas UDF -------------------------------------------------
# Type hints (pd.Series, pd.Series) -> bytes are detected as GROUPED_AGG (Series-to-Scalar)
# by PySpark 3+.  Each series element for a struct column arrives as a plain dict.


@pandas_udf(BinaryType())
def _asmvt_udf(
    geom: pd.Series,
    attrs: pd.Series,
    layer: pd.Series,
    attrs_json: pd.Series = None,
) -> bytes:
    """Grouped-agg: encode one group's features into a single MVT layer blob.

    ``attrs_json`` is ``to_json(attrs)`` (the Python API sends it). A TIMESTAMP and a TIMESTAMP_NTZ reach this UDF as the
    same naive pandas ``Timestamp``, in the session zone, which shows the hour a clock goes back twice; the JSON text
    carries each time's exact instant, so a time is exact in any session time zone.
    """
    layer_name = "layer"
    if layer is not None and len(layer) > 0 and layer.iloc[0] is not None:
        layer_name = str(layer.iloc[0])
    # Pass each geom (WKB/EWKB bytes or WKT/EWKT str) through untouched; encode_layer
    # routes it through the shared _geom.parse_geom contract. Empty/None geoms are
    # dropped there (parse_geom -> None / is_empty), so no per-encoding length check here.
    from ._props import aggregate_times

    jsons = [None] * len(geom) if attrs_json is None else list(attrs_json)
    feats = [
        {"geometry": g, "properties": aggregate_times(a, j)}
        for g, a, j in zip(geom, attrs, jsons)
        if g is not None
    ]
    return _mvt.encode_layer(feats, layer_name=layer_name)


@pandas_udf(BooleanType())
def _coverageisvalid_udf(geom: pd.Series, gap_width: pd.Series = None) -> bool:
    """Grouped-agg: is this group's polygon set a valid coverage?"""
    from . import _coverage as _cov

    gw = 0.0
    if gap_width is not None and len(gap_width) > 0 and gap_width.iloc[0] is not None:
        gw = float(gap_width.iloc[0])
    return _cov.coverage_is_valid_agg(list(geom), gw)


@pandas_udf(BinaryType())
def _coverageinvalidedges_udf(geom: pd.Series, gap_width: pd.Series = None) -> bytes:
    """Grouped-agg: union of this coverage's invalid edges (EWKB; empty when clean)."""
    from . import _coverage as _cov

    gw = 0.0
    if gap_width is not None and len(gap_width) > 0 and gap_width.iloc[0] is not None:
        gw = float(gap_width.iloc[0])
    return _cov.coverage_invalid_edges_agg(list(geom), gw)


# --- the array twins of the three aggregates: one scalar over a collected array -------------------------------------
# gbx_st_asmvt_array, gbx_st_coverageisvalid_array and gbx_st_coverageinvalidedges_array take the group as one ARRAY
# (collect_list), so a Unity Catalog query can call them; a session registers the same names with the same answers. The
# members are WKB or EWKB bytes, WKT or EWKT text, or native GEOMETRY / GEOGRAPHY values (each is read by the shared
# parser), and the attributes of a feature are JSON text (a struct of any fields has no UC type).
def _array_coverage(geoms, gap_width, kernel: str, fn: str):
    """One coverage answer over an array: a wrong ``gap_width`` raises with a Fix, a member that is no geometry at
    all (an int, say) raises, and a member that is unreadable WKB or no polygon is NULL, as on Unity Catalog (the same
    ``forms._gap_width``)."""
    from shapely.errors import ShapelyError

    from databricks.labs.gbx._geom import geom_to_ewkb
    from databricks.labs.gbx.uc import forms

    from . import _coverage as _cov

    if geoms is None:
        return None
    gw = forms._gap_width(fn, gap_width)
    # a member that is no geometry at all raises (GeometryInputError is a ValueError, so parse it outside the ``try``)
    members = [geom_to_ewkb(g) for g in geoms if g is not None]
    try:
        return getattr(_cov, kernel)(members, gw)
    except (MemoryError, RecursionError, ImportError):
        raise
    except (ValueError, ShapelyError):
        return None


@_session_udf(returns=BooleanType(), tiles=())
def _coverageisvalid_array_udf(geoms, gap_width=None):
    return _array_coverage(
        geoms, gap_width, "coverage_is_valid_agg", "gbx_st_coverageisvalid_array"
    )


@_session_udf(returns=BinaryType(), tiles=())
def _coverageinvalidedges_array_udf(geoms, gap_width=None):
    return _array_coverage(
        geoms,
        gap_width,
        "coverage_invalid_edges_agg",
        "gbx_st_coverageinvalidedges_array",
    )


@_session_udf(returns=BinaryType(), tiles=())
def _asmvt_array_udf(features, layer_name, extent=None):
    from databricks.labs.gbx._geom import geom_to_wkb
    from databricks.labs.gbx.uc import forms

    fn = "gbx_st_asmvt_array"
    if features is None or layer_name is None:
        return None
    ext = forms._extent(fn, extent)
    feats = [
        {"geometry": geom_to_wkb(r["geom"]), "properties": forms._attrs(fn, r["attrs"])}
        for r in features
        if r is not None and r["geom"] is not None
    ]
    return _mvt.encode_layer(feats, str(layer_name), ext)


def _legacyaswkb_impl(geom):
    """Scalar: decode a legacy Mosaic struct row to ISO WKB (Z + holes)."""
    return _legacy.legacy_to_wkb(geom)


# --- st_asmvt_pyramid: Python UDTF ----------------------------------------------------------
# Returns one (z, x, y, mvt_bytes) row per tile the input feature intersects.
# Defined before use so the helper is available when the @udtf decorator runs at import.


def _mvt_tile_return():
    from ._serde import TILE_SCHEMA

    return TILE_SCHEMA


@dataclass
class PyramidAnalyzeResult(AnalyzeResult):
    """The tile schema, plus the attrs fields that are TIMESTAMP (a naive wall clock in the worker's zone)."""

    timestamp_fields: Tuple[str, ...] = ()


def _timestamp_fields(attrs_struct) -> Tuple[str, ...]:
    from pyspark.sql.types import StructType, TimestampType

    if not isinstance(attrs_struct, StructType):
        return ()
    return tuple(
        fld.name
        for fld in attrs_struct.fields
        if isinstance(fld.dataType, TimestampType)
    )


# the pickled row UDTF (``useArrow=False``: a newer Spark turns Arrow on by default), with no Arrow form: the Arrow one hands a TIMESTAMP over as a naive datetime that has lost which
# pass of the hour a clock goes back it was (Spark 4.2: ``fold`` is always 0; Spark 4.0: the session-zone wall clock)
@udtf(returnType=None, useArrow=False)
class _AsMvtPyramidUDTF:
    """One row per tile of a feature. ``analyze`` reads the attrs field types (the engine hands a TIMESTAMP and a
    TIMESTAMP_NTZ over as the same naive datetime), so a TIMESTAMP is read as the wall clock of the worker's zone
    (``fold`` says which pass of a repeated hour) and a TIMESTAMP_NTZ as UTC, under any session or worker time zone.
    Both passes of the hour a clock goes back are kept.
    """

    def __init__(self, analyze_result=None):
        self._ts = frozenset(getattr(analyze_result, "timestamp_fields", ()))

    @staticmethod
    def analyze(geom, attrs, min_z, max_z, layer_name=None, extent=None):
        return PyramidAnalyzeResult(
            schema=_mvt_tile_return(),
            timestamp_fields=_timestamp_fields(attrs.dataType),
        )

    def eval(self, geom, attrs, min_z: int, max_z: int, layer_name=None, extent=None):
        if (
            min_z is None or max_z is None
        ):  # a NULL required argument: no rows, as explode(NULL)
            return
        ln = "layer" if layer_name is None else str(layer_name)
        ex = _mvt.DEFAULT_EXTENT if extent is None else int(extent)
        if self._ts:
            from ._props import timestamps_as_instants

            attrs = timestamps_as_instants(attrs, self._ts)
        # Yield incrementally — never build the full list (fan-out OOM guard).
        for z, x, y, blob in _mvt.pyramid_tiles(
            geom, attrs, int(min_z), int(max_z), ln, ex
        ):
            yield (z, x, y, blob)


# --- st_asgeojson_pyramid: Python UDTF ------------------------------------------------------
# One (z, x, y, bytes) row per tile, the bytes a UTF-8 GeoJSON FeatureCollection. Time properties are read exactly as
# the MVT pyramid reads them: the same analyze() result, the pickled transport only, the same ``_props`` helper.


def _geojson_tile_return():
    from ._serde import GEOJSON_TILE_SCHEMA

    return GEOJSON_TILE_SCHEMA


# the pickled row UDTF with no Arrow form, for the reason ``_AsMvtPyramidUDTF`` has none (the Arrow one loses which
# pass of a repeated hour a TIMESTAMP was)
@udtf(returnType=None, useArrow=False)
class _AsGeojsonPyramidUDTF:
    """One GeoJSON FeatureCollection row per tile of a feature. ``analyze`` reads the attrs field types, so a TIMESTAMP
    is read as the wall clock of the worker's zone (``fold`` says which pass of a repeated hour) and a TIMESTAMP_NTZ as
    UTC, under any session or worker time zone, and each becomes epoch milliseconds.
    """

    def __init__(self, analyze_result=None):
        self._ts = frozenset(getattr(analyze_result, "timestamp_fields", ()))

    @staticmethod
    def analyze(geom, attrs, min_z, max_z, buffer=None):
        return PyramidAnalyzeResult(
            schema=_geojson_tile_return(),
            timestamp_fields=_timestamp_fields(attrs.dataType),
        )

    def eval(self, geom, attrs, min_z: int, max_z: int, buffer=None):
        if min_z is None or max_z is None:  # a NULL required argument: no rows
            return
        buf = _geojson.DEFAULT_BUFFER if buffer is None else int(buffer)
        if self._ts:
            from ._props import timestamps_as_instants

            attrs = timestamps_as_instants(attrs, self._ts)
        yield from _geojson.pyramid_tiles(geom, attrs, int(min_z), int(max_z), buf)


# --- st_triangulate: Delaunay TIN UDTF ------------------------------------------------------
# Returns one 2D-WKB triangle (Polygon) per row.  Constrained mode (default) uses scipy +
# Sloan recovery; conforming mode is JTS's conforming Delaunay (pyvx/_conforming.py).


_geoms_from_array = _tin.geoms_from_array
_all_xyz = _tin.all_xyz
_validate_mode = _tin.validate_mode


# The default of a TIN table function's ``mode``: Spark passes an argument left out as nothing and a NULL as None, so
# this tells the two apart (a NULL gives no rows, as for any NULL argument; left out is 'constrained'). A str, compared
# by value, so a copy made by pickling the class still matches.
_MODE_LEFT_OUT = "\x00gbx:mode-left-out"


def _mode_arg(mode):
    """The ``mode`` of a TIN table function: ``'constrained'`` when left out, None for a NULL, else the word checked."""
    if mode == _MODE_LEFT_OUT:
        return "constrained"
    if mode is not None:
        _validate_mode(mode)
    return mode


def _triangulate_schema():
    from ._serde import TRIANGLE_SCHEMA

    return TRIANGLE_SCHEMA


@_session_udtf(returnType=_triangulate_schema())
class _TriangulateUDTF:
    def eval(
        self,
        points,
        breaklines,
        merge_tolerance,
        snap_tolerance,
        split_point_finder,
        mode=_MODE_LEFT_OUT,
    ):
        mode = _mode_arg(mode)
        if (
            merge_tolerance is None
            or snap_tolerance is None
            or split_point_finder is None
            or mode is None
        ):
            return  # a NULL argument: no rows, as explode(NULL)
        for blob in _tin.triangle_wkbs(
            points,
            breaklines,
            merge_tolerance,
            snap_tolerance,
            mode,
            split_point_finder,
        ):
            yield (blob,)


# --- st_subdivide: split a geometry into parts of at most max_vertices vertices -----------------------
# One (part, geom) row per part, numbered from 1 in the kernel's deterministic order; EWKB with the input SRID.


def _subdivide_schema():
    from ._serde import SUBDIVIDE_SCHEMA

    return SUBDIVIDE_SCHEMA


# geometry rows, not tiles: the pickled row UDTF, with no Arrow form
@udtf(returnType=_subdivide_schema())
class _SubdivideUDTF:
    def eval(self, geom, max_vertices=None, grid_size=None):
        from ._geom import parse_geom
        from ._subdivide import check_args, part_blobs

        # the arguments are checked first: a bad literal raises even for a NULL geometry
        mv, gs = check_args(max_vertices, grid_size)
        # an unreadable geometry raises, as in the other st_* functions
        g = parse_geom(geom)
        if g is None or g.is_empty:
            return  # a NULL or empty geometry: no rows, as explode(NULL)
        yield from part_blobs(g, mv, gs)


# --- st_interpolateelevation{bbox,geom}: barycentric Z over the TIN ---------------------------
# One POINT Z WKB row per in-hull grid cell center (column-major); outside-hull cells dropped.


def _elevation_schema():
    from ._serde import ELEVATION_SCHEMA

    return ELEVATION_SCHEMA


def _emit_elevation(points, breaklines, mt, st, spf, mode, cell_iter, srid):
    if mt is None or st is None or spf is None or mode is None:
        return  # a NULL argument: no rows, as explode(NULL)
    for blob in _tin.elevation_wkbs(
        points, breaklines, mt, st, cell_iter, srid, mode=mode, split_point_finder=spf
    ):
        yield (blob,)


@_session_udtf(returnType=_elevation_schema())
class _InterpElevBBoxUDTF:
    def eval(
        self,
        points,
        breaklines,
        merge_tolerance,
        snap_tolerance,
        split_point_finder,
        xmin,
        ymin,
        xmax,
        ymax,
        width_px,
        height_px,
        srid,
        mode=_MODE_LEFT_OUT,
    ):
        mode = _mode_arg(mode)
        if None in (xmin, ymin, xmax, ymax, width_px, height_px, srid):
            return  # a NULL required argument: no rows, as explode(NULL)
        yield from _emit_elevation(
            points,
            breaklines,
            merge_tolerance,
            snap_tolerance,
            split_point_finder,
            mode,
            _tin.grid_bbox(
                float(xmin),
                float(ymin),
                float(xmax),
                float(ymax),
                int(width_px),
                int(height_px),
            ),
            int(srid),
        )


@_session_udtf(returnType=_elevation_schema())
class _InterpElevGeomUDTF:
    def eval(
        self,
        points,
        breaklines,
        merge_tolerance,
        snap_tolerance,
        split_point_finder,
        grid_origin,
        grid_cols,
        grid_rows,
        cell_size_x,
        cell_size_y,
        mode=_MODE_LEFT_OUT,
    ):
        mode = _mode_arg(mode)
        from shapely import get_srid

        from ._geom import parse_geom

        if None in (grid_origin, grid_cols, grid_rows, cell_size_x, cell_size_y):
            return  # a NULL required argument: no rows, as explode(NULL)
        og = parse_geom(grid_origin)
        ox, oy = (og.x, og.y) if og is not None else (0.0, 0.0)
        srid = get_srid(og) if og is not None else 0
        yield from _emit_elevation(
            points,
            breaklines,
            merge_tolerance,
            snap_tolerance,
            split_point_finder,
            mode,
            _tin.grid_geom(
                ox,
                oy,
                int(grid_cols),
                int(grid_rows),
                float(cell_size_x),
                float(cell_size_y),
            ),
            int(srid),
        )


def _light_st_asmvt(geom: ColLike, attrs: ColLike, layer_name: ColLike) -> Column:
    """Aggregator: encode a group of features into an MVT protobuf blob (BINARY).

    geom: per-row geometry (WKB, EWKB, WKT, or EWKT) in tile-local coordinates.
    attrs:    per-row attribute struct (native-typed in the output tile).
    layer_name: constant MVT layer name (plain str -> literal).

    Sends ``to_json(attrs)`` as the UDF's fourth argument, as the Python API does, so a TIMESTAMP is exact.
    """
    from databricks.labs.gbx._api import _attrs_json

    if isinstance(layer_name, str):
        layer_name = f.lit(layer_name)
    return _asmvt_udf(
        _col(geom), _col(attrs), _col(layer_name), _attrs_json(_col(attrs))
    )


def _light_st_coverageisvalid(geom: ColLike, gap_width: float = 0.0) -> Column:
    """Column (grouped-agg): valid-coverage boolean over the grouped polygon set."""
    return _coverageisvalid_udf(_col(geom), f.lit(gap_width))


def _light_st_coverageinvalidedges(geom: ColLike, gap_width: float = 0.0) -> Column:
    """Column (grouped-agg): union of the coverage's invalid edges (BINARY)."""
    return _coverageinvalidedges_udf(_col(geom), f.lit(gap_width))


def __getattr__(name):
    """A removed public name: say where it went (no alias keeps working)."""
    from databricks.labs.gbx import _moved

    return _moved.removed_name(__name__, name)
