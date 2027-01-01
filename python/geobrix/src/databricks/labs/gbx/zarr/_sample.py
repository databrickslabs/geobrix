"""``gbx_zarr_sample``: the values of a Zarr store at a DataFrame of points.

Each point is mapped to the cell of the store's latitude/longitude (or projected x/y) grid
that is nearest to it, and the result is one row per point and per selected position of
the other dimensions (time, level), carrying the point's own columns:

1. **Map.** The geometry is read as ``rst_sample`` reads it (``_geom.parse_geom``: WKB,
   EWKB, WKT or EWKT; an embedded SRID wins over ``crs``) and moved to the store's CRS
   (``core.crs``). The nearest cell along each axis is found on the coordinate arrays; a
   point beyond the first or last cell by more than half a step, and a missing or empty
   geometry, has no cell and samples NULL. A global longitude axis wraps.
2. **Group.** Points are grouped by the inner chunk of the grid they fall in. One unit of
   work is one spatial chunk with every selected position of the other dimensions, and it
   ships the manifest rows of exactly the objects it reads.
3. **Read.** A unit reads the cells of its points (``_engine.read_points``): a plain store
   through a vectorized index, a manifest store by decoding only the chunks that hold a
   cell. A unit whose points need a tenth or more of the cells of the box around them reads
   that box once and gathers from it instead (``_unit_boxes``), which measured faster. Missing
   data is masked as ``gbx_zarr_read`` masks it (``_read._table_values``).

The work runs where it is cheapest:

- Up to ``_POINT_LIMIT`` points are collected to the driver, which maps them. When the chunks
  they lie in decode to no more than ``_DRIVER_BYTES`` and the answer is small, the driver reads
  and returns ``spark.createDataFrame(rows, schema)``: a Spark job has a fixed cost that dwarfs
  a few chunk reads.
- Otherwise the points go through Spark, partitioned and sorted by chunk so a chunk is read
  once, in a ``mapInArrow`` whose closure carries the units. A chunk with many steps is cut
  along the first of the other dimensions (time) into slabs of whole chunks, each its own
  unit, so a store with few spatial chunks still fills the task slots (``_split_steps``). The driver's own mapping is
  sent as columns; more than ``_POINT_LIMIT`` points are never collected: an executor
  ``mapInArrow`` maps them (the coordinate arrays travel in its closure) and a first pass
  over the geometry column alone tells the driver which chunks to plan.
"""

from __future__ import annotations

import contextlib
import dataclasses
import functools
import logging
import math
import re
from collections.abc import Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import numpy as np
import pyarrow as pa

from databricks.labs.gbx.pyrx.core.budget import ZARR_READ_UNIT_TARGET, read_unit_bytes
from databricks.labs.gbx.zarr import _at
from databricks.labs.gbx.zarr._access import bounded_closure
from databricks.labs.gbx.zarr._meta import _check_mask_flag
from databricks.labs.gbx.zarr._plan import Unit, boxes_of, keys_of_boxes, rows_for_boxes
from databricks.labs.gbx.zarr._read import (
    _BATCH_SHARE,
    _READ_THREADS,
    _TABLE_ARROW,
    ValidTime,
    _arrow_column,
    _budget_bytes,
    _check_valid_name,
    _choose_variables,
    _coordinate_of,
    _cube_selection,
    _grid_mapping_attrs,
    _label_spans,
    _open_source,
    _resolve_axes,
    _Source,
    _Span,
    _spark_type,
    _table_columns,
    _table_values,
    _task_slots,
    _TaskConfig,
    _typed_coordinates,
    _UnitReader,
    _valid_us,
    check_access,
    check_version_args,
    classify_source,
    plain_direct_error,
    resolve_level,
    source_access,
    store_version,
)
from databricks.labs.gbx.zarr._select import AxisSel, _axis_of, touched_chunks
from databricks.labs.gbx.zarr._tiles import (
    _grid_crs,
    _is_geographic,
    _spatial_dims,
    check_grid_crs,
)
from databricks.labs.gbx.zarr.errors import ZarrError, ZarrGridMismatch, ZarrUnsupported

__all__ = ["gbx_zarr_sample"]

_LOG = logging.getLogger(__name__)

_POINT_LIMIT = 100_000  # points the driver collects and maps itself
# decoded bytes of chunks a driver-side job may read: under one task's worth of work
_DRIVER_BYTES = ZARR_READ_UNIT_TARGET
_DRIVER_ROWS = (
    1_000_000  # rows the driver may build (a driver job is small in rows too)
)
_MAX_PARTITIONS = 512  # partitions of the Spark stage: its chunks are spread over them
# at_cols: rows (or weighted cells) a task takes before the units are spread over more tasks. A task also holds 4 x this
# many rows of one unit to read it once (``_whole_units``); past that the unit is cut and opened once for each piece,
# with no seam row at all. So a one-chunk shape whose unit has more than 80,000 cell rows (20,000 bilinear points)
# reads it twice: that is the cap, not a bug (3 such units show 6 opens).
_ROWS_A_TASK = 20_000
_HELD_SHARE = 8  # at_cols: the rows held to stitch a unit are at most this part of the budget (twice that with the copy)
_SPREAD = (
    64  # unmapped points are spread over this many pseudo-chunks, so none is skewed
)
_CELL_BYTES = 64  # working bytes per sampled cell: indices, values and Arrow columns
# working bytes per cell of the bilinear fold above the read (the float64 values, a mask and the two folded fields),
# MEASURED with tracemalloc at 1e6 cells: 22.1 B for ``MEAN_STATE`` and 34.5 B for all six fields
_FOLD_BYTES = 24
# A unit whose points need at least this share of the cells of the box around them reads the
# box once and gathers (see _unit_boxes). MEASURED on the ERA5 cube on Serverless (one 90 x 90
# chunk, 744 steps): the box was faster from 12% of the cells up (2x there, 4x at 25%), the
# point reads at 1% (by 0.07 s).
_DENSE = 0.1
_BOX_SHARE = 2  # a dense unit's boxes hold at most this fraction of the decoded budget
_UID, _ROW, _COL = "__gbx_uid", "__gbx_r", "__gbx_c"
_KEY, _KEY2, _WGT, _STEP, _SOLO = (
    "__gbx_k",
    "__gbx_k2",
    "__gbx_w",
    "__gbx_s",
    "__gbx_solo",
)  # bilinear: the point's two key halves, a cell's weight, a step, whether all a point's cells share a chunk
_N = "__gbx_n"  # bilinear, many points: how many identical rows a folded row stands for
_INTERNAL = (_UID, _ROW, _COL, _KEY, _KEY2, _WGT, _STEP, _SOLO, _N)
_RESERVED = "__gbx_"  # the prefix of every column the sample adds to its own stages


def _carried(name: str) -> bool:
    """Whether a column of a stage is one of the points' own (it is carried to the output), or ``_N``, the count of
    identical rows a folded row stands for (carried to the end, where it is expanded).
    """
    return name == _N or not name.startswith(_RESERVED)


_METHODS = ("nearest", "bilinear")
_NUMERIC = (
    "byte",
    "short",
    "int",
    "long",
    "float",
    "double",
    "decimal",
)  # kinds bilinear can blend
_PERIOD = 360.0
_EDGE_RTOL = 1e-9  # slack, as a fraction of the step, at the first and last cell


# --- the grid: points to cells --------------------------------------------------------


@dataclass(frozen=True)
class _AxisMap:
    """One grid axis: its labels, and how a coordinate finds its nearest cell."""

    labels: np.ndarray  # float64, in array order, monotonic
    origin: (
        float | None
    )  # the first label of a global longitude axis (it wraps), else None
    flipped: bool = (
        False  # a wrapping axis stored east to west: its cells are found on the labels reversed
    )

    def nearest(self, v: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """``(index, ok)``: the nearest cell of each coordinate, and whether it is inside the
        axis (the cells are intervals centred on their labels, as the pixels of a raster
        are). One rule for a tie, on every axis however it is stored or wrapped: it goes to the
        cell stored first (the lowest index), as ``argmin`` does and as ``gbx_zarr_read``'s ``sel``
        does. A wrapping axis has no outside."""
        v = np.asarray(v, dtype=np.float64)
        finite = np.isfinite(v)
        v = np.where(finite, v, 0.0)
        n = self.labels.size
        if self.origin is not None:
            lab = self.labels[::-1] if self.flipped else self.labels
            v = self.origin + (v - self.origin) % _PERIOD
            at = np.searchsorted(lab, v)
            left, right = (at - 1) % n, at % n
            d_left = _circular(v - lab[left])
            d_right = _circular(lab[right] - v)
            at_left, at_right = (
                (n - 1 - left, n - 1 - right) if self.flipped else (left, right)
            )  # stored indices
            index = np.where(
                d_right < d_left,
                at_right,
                np.where(d_left < d_right, at_left, np.minimum(at_left, at_right)),
            )
            return index, finite
        if n == 1:
            return np.zeros(v.shape, np.int64), finite & (v == self.labels[0])
        ascending = self.labels[0] <= self.labels[-1]
        num = self.labels if ascending else self.labels[::-1]
        at = np.searchsorted(num, v)
        left, right = np.clip(at - 1, 0, n - 1), np.clip(at, 0, n - 1)
        d_left, d_right = np.abs(v - num[left]), np.abs(num[right] - v)
        if ascending:
            index = np.where(d_right < d_left, right, left)
        else:  # the lower array index is the higher label
            index = n - 1 - np.where(d_left < d_right, left, right)
        lo, hi, slack = _edges(num)
        return index, finite & (v >= lo - slack) & (v <= hi + slack)

    def bilinear(
        self, v: np.ndarray
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """``(a, b, t, ok)``: the two cells of each coordinate and the weight ``t`` of ``b`` (``a`` weighs ``1 - t``).

        A coordinate between two centres takes them; within half a cell beyond the first or last centre it takes
        that centre alone (the edge clamp), and further it is not ``ok`` (the bounds ``nearest`` uses). A wrapping
        axis takes the last and the first centre across its seam. A weight of 0 or 1 puts both cells on the one that
        counts, so a point on a centre reads one cell, in one chunk, and not four. since: 0.6.2.
        """
        v = np.asarray(v, dtype=np.float64)
        finite = np.isfinite(v)
        v = np.where(finite, v, 0.0)
        n = self.labels.size
        if self.origin is not None:
            lab = self.labels[::-1] if self.flipped else self.labels
            v = self.origin + (v - self.origin) % _PERIOD
            a = np.clip(np.searchsorted(lab, v, side="right") - 1, 0, n - 1)
            b = (a + 1) % n
            span = np.append(lab, lab[0] + _PERIOD)[a + 1] - lab[a]
            t = np.divide(v - lab[a], span, out=np.zeros(v.shape), where=span > 0)
            ok = finite
            if self.flipped:  # back to positions in the stored order
                a, b = n - 1 - a, n - 1 - b
        elif n == 1:
            a = b = np.zeros(v.shape, np.int64)
            t, ok = np.zeros(v.shape), finite & (v == self.labels[0])
        else:
            ascending = self.labels[0] <= self.labels[-1]
            num = self.labels if ascending else self.labels[::-1]
            lo, hi, slack = _edges(num)
            ok = finite & (v >= lo - slack) & (v <= hi + slack)
            lower = np.clip(np.searchsorted(num, v, side="right") - 1, 0, n - 2)
            gap = num[lower + 1] - num[lower]
            t = np.divide(v - num[lower], gap, out=np.zeros(v.shape), where=gap > 0)
            a, b = (lower, lower + 1) if ascending else (n - 1 - lower, n - 2 - lower)
        t = np.clip(t, 0.0, 1.0)
        b = np.where(t == 0.0, a, b)
        a = np.where(t == 1.0, b, a)
        return a.astype(np.int64), b.astype(np.int64), t, ok


def _edges(num: np.ndarray) -> tuple[float, float, float]:
    """``(lo, hi, slack)``: the outer edges of the cells of the ascending centres ``num`` (half a step beyond the
    first and last) and the slack that keeps a point on an edge inside."""
    lo = num[0] - (num[1] - num[0]) / 2.0
    hi = num[-1] + (num[-1] - num[-2]) / 2.0
    return lo, hi, _EDGE_RTOL * max(num[1] - num[0], num[-1] - num[-2])


def _circular(delta: np.ndarray) -> np.ndarray:
    d = np.abs(delta) % _PERIOD
    return np.minimum(d, _PERIOD - d)


def _axis_map(array: str, dim: str, coord: np.ndarray, attrs: dict | None) -> _AxisMap:
    axis = _axis_of(dim, np.asarray(coord), attrs)
    num = np.asarray(axis.num, dtype=np.float64)
    if axis.kind not in "fi" or num.size == 0 or not np.isfinite(num).all():
        raise ZarrUnsupported(
            f"dimension {dim!r} of array {array!r} has coordinates that are not a list "
            "of finite numbers, so its cells have no position",
            fix="sample a store whose latitude/longitude (or y/x) labels are numbers",
        )
    if num.size > 1 and axis.direction == 0:
        raise ZarrUnsupported(
            f"the {dim!r} coordinates of array {array!r} neither rise nor fall, so the "
            "nearest cell of a point is not defined",
            fix="sample a store whose latitude/longitude (or y/x) labels are monotonic",
        )
    period = axis.period
    if period is not None:
        return _AxisMap(num, period[0])
    if axis.lon_like and axis.direction == -1 and num.size > 1 and axis.kind in "fi":
        # an axis stored east to west that goes round the circle wraps as the pyramid's does (``_tms.goes_round``)
        from databricks.labs.gbx.zarr._tms import goes_round

        step = abs(float(np.median(np.diff(num))))
        if -360.0 <= float(num[-1]) <= 360.0 and goes_round(num[::-1], step):
            return _AxisMap(num, float(num[-1]), True)
    return _AxisMap(num, None)


def _parse(values) -> np.ndarray:
    """The geometries of ``values`` as an object array (``None`` for a missing one)."""
    from databricks.labs.gbx._geom import parse_geom

    out = np.empty(len(values), dtype=object)
    for i, v in enumerate(values):
        out[i] = parse_geom(v)
    return out


# A refusal a task raises is marked in its own message, so the driver recognises it however a session formats the error
# text around it (classic, Connect, Databricks): the mark, not the traceback's shape, says "this is an argument refusal".
_MARK_OPEN, _MARK_CLOSE = "[[gbx:refusal]] ", " [[/gbx:refusal]]"
_MARKED = re.compile(r"\[\[gbx:refusal\]\] (.*?) \[\[/gbx:refusal\]\]", re.DOTALL)


def _marks_refusals(run):
    """Wrap the ``mapInArrow`` function ``run`` (a generator function) so that an argument refusal it raises, a
    ``ValueError`` that ends in ``Fix:``, leaves it marked (``_MARK_OPEN`` ... ``_MARK_CLOSE`` around its message) for
    ``_refusals_as_value_errors``. Any other error (a ``ZarrError``, a ``RuntimeError``, a ``ValueError`` that is not a
    refusal) leaves as it is. since: 0.6.2."""

    @functools.wraps(run)
    def wrapped(batches):
        try:
            yield from run(batches)
        except ValueError as e:
            if "Fix:" in str(e) and _MARK_OPEN not in str(e):
                raise ValueError(f"{_MARK_OPEN}{e}{_MARK_CLOSE}") from e
            raise

    return wrapped


@contextlib.contextmanager
def _refusals_as_value_errors():
    """Run a Spark action whose tasks check the caller's arguments (a point, zone or line of the wrong type, a CRS that
    cannot be read; the tasks are wrapped by ``_marks_refusals``): a refusal a task raises reaches the driver wrapped
    in a Spark error, and is raised again as the ``ValueError`` it was, with its message and its ``Fix:`` line, and the
    Spark error chained as its cause (the stage, the task and the traceback stay available). Only a marked refusal
    is one: a ``ZarrError``, a chained error that ended the task after a refusal, and every other error pass
    unchanged, whatever their text quotes. since: 0.6.2."""
    try:
        yield
    except ValueError:
        raise
    except (
        Exception
    ) as e:  # noqa: BLE001 - the Spark wrapper types differ by session (classic, Connect)
        text = str(e)
        found = list(_MARKED.finditer(text))
        if not found:
            raise
        raise ValueError(found[-1].group(1)) from e


def _resolve(srid, crs):
    from databricks.labs.gbx.core.crs import resolve_crs

    try:
        return resolve_crs(srid if crs is None else crs)
    except Exception as e:  # noqa: BLE001 - whatever the resolver raises is one refusal
        raise ValueError(
            f"cannot read the CRS {srid if crs is None else crs!r} ({type(e).__name__}: "
            f"{e}). Fix: use an EPSG or ESRI code, a CRS string or WKT."
        ) from None


def _move(transformer, x: np.ndarray, y: np.ndarray):
    """``transformer`` over arrays of coordinates (pyproj warns on a one-element array)."""
    if x.size == 1:
        return transformer.transform(float(x[0]), float(y[0]))
    return transformer.transform(x, y)


@dataclass(frozen=True)
class _Grid:
    """The spatial grid of the store and how its chunks number: all a task needs to map."""

    y: _AxisMap
    x: _AxisMap
    crs: str  # the canonical CRS of the grid
    chunks: tuple[int, int]  # the reference array's inner chunk (y, x)
    n_chunks_x: int

    def points(self, values, crs) -> tuple[np.ndarray, np.ndarray]:
        """``(x, y)`` of each geometry in the CRS of the grid; NaN where there is no point.

        An embedded SRID wins over ``crs``; a geometry with neither is taken to be in the
        grid's CRS already.
        """
        import shapely

        from databricks.labs.gbx.core.crs import crs_equal, get_transformer

        geoms = _parse(values)
        geoms[shapely.is_empty(geoms)] = None  # an empty point has no x or y
        kinds = shapely.get_type_id(geoms)  # -1 for a missing geometry
        wrong = (kinds >= 0) & (kinds != 0)
        if wrong.any():
            seen = shapely.get_type_id(geoms[wrong][:1])[0]
            raise ValueError(
                f"gbx_zarr_sample takes POINT geometries; got geometry type {seen}. "
                "Fix: pass points (use a centroid for other shapes)."
            )
        x, y = shapely.get_x(geoms), shapely.get_y(geoms)
        srid = shapely.get_srid(geoms)
        fallback = None if crs is None else _resolve(None, crs)
        dst = _resolve(None, self.crs)
        ok = np.isfinite(x) & np.isfinite(y)
        for s in np.unique(srid[ok]):
            src = _resolve(int(s), None) if s > 0 else fallback
            if src is None or crs_equal(src, dst):
                continue
            here = ok & (srid == s)
            x[here], y[here] = _move(get_transformer(src, dst), x[here], y[here])
        return x, y

    def map(self, values, crs) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """``(uid, row, col)`` per geometry: the grid cell of the nearest cell and the number
        of the chunk it lies in. A point with no cell has a negative ``uid``, spread over
        ``_SPREAD`` values so that no partition gets all of them."""
        x, y = self.points(values, crs)
        row, ok_y = self.y.nearest(y)
        col, ok_x = self.x.nearest(x)
        ok = ok_y & ok_x & np.isfinite(x) & np.isfinite(y)
        uid = (row // self.chunks[0]) * self.n_chunks_x + (col // self.chunks[1])
        uid = np.where(ok, uid, -1 - np.arange(len(uid)) % _SPREAD).astype(np.int64)
        return (
            uid,
            np.where(ok, row, 0).astype(np.int32),
            np.where(ok, col, 0).astype(np.int32),
        )

    def bilinear(self, values, crs):
        """The ``Weighted`` cells of each geometry for a bilinear read: four rows a point (``key`` the point's
        position in ``values``), the weights the product of the two axes' (``1 - t`` and ``t``).

        A point beyond half a cell outside the grid, and a missing or empty geometry, have rows with no cell: a
        negative ``uid`` (spread over ``_SPREAD`` values as in ``map``) and weight 0, so they read nothing. since: 0.6.2.
        """
        from databricks.labs.gbx.zarr._weighted import Weighted

        x, y = self.points(values, crs)
        ya, yb, ty, ok_y = self.y.bilinear(y)
        xa, xb, tx, ok_x = self.x.bilinear(x)
        ok = np.repeat(ok_y & ok_x & np.isfinite(x) & np.isfinite(y), 4)
        row = np.stack([ya, ya, yb, yb], axis=1).ravel()
        col = np.stack([xa, xb, xa, xb], axis=1).ravel()
        weight = np.stack(
            [(1 - ty) * (1 - tx), (1 - ty) * tx, ty * (1 - tx), ty * tx], axis=1
        ).ravel()
        uid = (row // self.chunks[0]) * self.n_chunks_x + (col // self.chunks[1])
        key = np.repeat(np.arange(len(x), dtype=np.int64), 4)
        # a point with no cell has the one pseudo-chunk on all four rows, so it is finished with its own rows
        uid = np.where(ok, uid, -1 - key % _SPREAD).astype(np.int64)
        return Weighted(
            key=key,
            row=np.where(ok, row, 0).astype(np.int32),
            col=np.where(ok, col, 0).astype(np.int32),
            weight=np.where(ok, weight, 0.0),
            uid=uid,
        )


# --- the plan -------------------------------------------------------------------------


@dataclass
class _SampleConfig:
    """What the driver and the tasks need besides the units; it travels in a closure."""

    read: _TaskConfig  # how a unit opens its arrays
    grid: _Grid
    variables: tuple[str, ...]
    ypos: int  # positions of the grid's y and x among the dimensions of the arrays
    xpos: int
    other: tuple[int, ...]  # positions of the other dimensions
    steps: (
        np.ndarray
    )  # (len(other), n_steps): the selected positions, one column per row
    dim_columns: tuple[tuple[str, str], ...]  # (name, kind) of each other dimension
    dim_paths: tuple[str | None, ...]  # the coordinate array of each
    spans: dict[str, _Span]  # the labels of each, over the selection
    var_columns: tuple[tuple[str, str], ...]  # (name, kind) of each variable
    batch_cells: int  # cells a batch holds
    crs: object  # the caller's crs, for points without an SRID
    box_bytes: int = (
        0  # decoded bytes a dense unit's boxes may hold (0: never read boxes)
    )
    # (first, last + 1) columns of ``steps`` each time slab of a chunk reads; () is one slab, all
    slabs: tuple[tuple[int, int], ...] = ()
    # the valid_time column: its place among dim_columns, and the positions among ``other`` of the init and
    # lead dimensions that make it (``None``: no column)
    valid_at: int | None = None
    valid_pos: tuple[int, int] | None = None
    # the at_cols dimensions (``other`` leaves them out, ``steps`` does not expand them) and their output columns
    at: _at.AtPlan | None = None
    at_columns: tuple[
        tuple[str, str], ...
    ] = ()  # (name, kind), in the order of ``at.dims``
    method: str = "nearest"  # the spatial method: "nearest" or "bilinear"
    parts: int | None = (
        None  # partitions of the Spark stage (``None``: a partition a unit, up to _MAX_PARTITIONS)
    )

    @property
    def n_at(self) -> int:
        """Units along the ``at_cols`` dimensions: a unit key is ``chunk * n_at + the at chunk`` (1 with no at_cols)."""
        return 1 if self.at is None else self.at.n

    @property
    def n_slabs(self) -> int:
        return max(1, len(self.slabs))

    def slab(self, key: int) -> "_SampleConfig":
        """The config of the unit numbered ``key`` (``chunk * n_slabs + slab``): ``steps`` cut to
        its slab. A one-slab config is its own."""
        if self.n_slabs == 1:
            return self
        a, b = self.slabs[int(key) % self.n_slabs]
        return dataclasses.replace(self, steps=self.steps[:, a:b], slabs=())

    @property
    def n_steps(self) -> int:
        return int(self.steps.shape[1])

    @property
    def columns(self) -> tuple[tuple[str, str], ...]:
        return self.dim_columns + self.at_columns + self.var_columns

    @property
    def extra_schema(self) -> pa.Schema:
        return pa.schema([(n, _TABLE_ARROW[k]) for n, k in self.columns])


def _plan_sample(
    src: _Source,
    names,
    sel,
    crs,
    flag,
    grid_crs=None,
    level=None,
    isel=None,
    valid: ValidTime | None = None,
    at_args: tuple | None = None,
) -> _SampleConfig:
    """The plan of a sample of ``names``. ``at_args`` is ``(at_cols, at_method, at_tolerance, sel, schema)`` as the
    caller gave them (``sel`` the caller's own, before it was normalised; ``schema`` that of the points) when rows are
    read at their own labels."""
    arrays = src.arrays
    ref = arrays[names[0]]
    if any((arrays[v].dims, arrays[v].shape) != (ref.dims, ref.shape) for v in names):
        shown = "; ".join(f"{v}{arrays[v].dims}={arrays[v].shape}" for v in names)
        raise ZarrGridMismatch(
            f"the variables must be on the same grid, but they differ: {shown}",
            fix="sample variables with the same dimensions, or sample them separately",
        )
    paths = [_coordinate_of(d, names[0], src) for d in ref.dims]
    attrs = {d: arrays[c].attrs for d, c in zip(ref.dims, paths) if c in arrays}
    try:
        ypos, xpos = _spatial_dims(ref, attrs)
    except ZarrUnsupported as e:
        raise ZarrUnsupported(
            e.message, fix="name the dimensions latitude/longitude or y/x"
        ) from None
    ydim, xdim = ref.dims[ypos], ref.dims[xpos]
    if any(d in (ydim, xdim) for d in (sel or {})):
        raise ValueError(
            f"sel selects {[d for d in (ydim, xdim) if d in (sel or {})]}, which the points "
            "choose. Fix: select only the other dimensions (time, level) with sel."
        )

    dim_coords, stored, coords, axes = _resolve_axes(src, names, sel, isel, True, flag)
    labels = {}
    for pos, dim in ((ypos, ydim), (xpos, xdim)):
        path = dim_coords[names[0]][pos]
        if path not in coords:
            raise ZarrUnsupported(
                f"dimension {dim!r} of array {names[0]!r} has no coordinate array that "
                "GeoBrix can read, so its cells have no position",
                fix="add a coordinate array for it",
            )
        labels[dim] = coords[path]
    mapping = _grid_mapping_attrs(src, ref)
    grid = _Grid(
        _axis_map(ref.name, ydim, labels[ydim], attrs.get(ydim)),
        _axis_map(ref.name, xdim, labels[xdim], attrs.get(xdim)),
        _grid_crs(
            ref,
            mapping,
            _is_geographic(ydim, attrs.get(ydim))
            and _is_geographic(xdim, attrs.get(xdim)),
            override=grid_crs,
        ),
        (ref.chunks[ypos], ref.chunks[xpos]),
        -(-ref.shape[xpos] // ref.chunks[xpos]),
    )

    typed = _typed_coordinates(stored, arrays, True, flag)
    columns = _table_columns(names, arrays, dim_coords, typed, True, flag, level)
    other = tuple(p for p in range(len(ref.dims)) if p not in (ypos, xpos))
    at_plan, at_columns = None, ()
    if at_args is not None:
        at_plan = _build_at(
            ref, dim_coords[names[0]], typed, columns, ypos, xpos, at_args
        )
        at_columns = tuple((d.dim, d.out_kind) for d in at_plan.dims)
        taken = {d.dim for d in at_plan.dims}
        if valid is not None and {valid.init, valid.lead} & taken:
            raise ValueError(
                f"valid_time needs init and lead to be dimensions the points leave in, but at_cols reads "
                f"{sorted({valid.init, valid.lead} & taken)} at the rows' own labels. "
                "Fix: select init and lead with sel, or drop valid_time."
            )
        other = tuple(p for p in other if ref.dims[p] not in taken)
    valid_pos = None
    if valid is not None:
        if any(ref.dims.index(d) not in other for d in (valid.init, valid.lead)):
            raise ValueError(
                f"valid_time needs init and lead to be dimensions the points leave in, but {valid.init!r} or "
                f"{valid.lead!r} is a latitude/longitude dimension. Fix: drop valid_time."
            )
        valid_pos = tuple(
            other.index(ref.dims.index(d)) for d in (valid.init, valid.lead)
        )
    ndim = len(ref.dims)
    positions = [
        np.concatenate([np.arange(a, b) for a, b in axes[names[0]][p].ranges] or [[]])
        for p in other
    ]
    steps = (
        np.stack([g.reshape(-1) for g in np.meshgrid(*positions, indexing="ij")])
        if other
        else np.zeros((0, 1), dtype=np.int64)
    ).astype(np.int64)
    if valid is not None and valid.lo is not None:
        # a valid time picked by sel is a property of the step, not the point: drop the other steps here
        us, gone = _valid_us(
            *(coords[dim_coords[names[0]][other[k]]][steps[k]] for k in valid_pos)
        )
        steps = steps[:, ~gone & (us >= valid.lo) & (us <= valid.hi)]
    spans = _label_spans(typed, names, dim_coords, axes)
    dim_paths = tuple(dim_coords[names[0]][p] for p in other)
    dim_columns = tuple(columns[p] for p in other)
    valid_at = None
    if valid is not None and valid.column:
        # the table read's name check, and its place: right after the later of init and lead
        _check_valid_name(columns)
        valid_at = max(valid_pos) + 1
        dim_columns = (
            *dim_columns[:valid_at],
            ("valid_time", "timestamp"),
            *dim_columns[valid_at:],
        )

    read_arrays = {v: arrays[v] for v in names}
    budget = _budget_bytes()
    read = _TaskConfig(
        kind=src.kind,
        output="table",
        root=src.root,
        base_root=src.base_root,
        docs={
            k: raw
            for k, raw in src.metas.items()
            if k.rpartition("/")[0] in read_arrays
        },
        arrays=read_arrays,
        axes={v: tuple(a) for v, a in axes.items()},
        coords={},
        labels={},
        dim_coords=dim_coords,
        variables=tuple(names),
        decode=True,
        flag=flag,
        batch_bytes=max(1, budget // _BATCH_SHARE),
    )
    return _SampleConfig(
        read=read,
        grid=grid,
        variables=tuple(names),
        ypos=ypos,
        xpos=xpos,
        other=other,
        steps=steps,
        dim_columns=dim_columns,
        dim_paths=dim_paths,
        spans={
            p: spans[p]
            for p in (*dim_paths, *(d.path for d in (at_plan.dims if at_plan else ())))
            if p in spans
        },
        var_columns=tuple(columns[ndim:]),
        batch_cells=max(1, read.batch_bytes // _CELL_BYTES),
        crs=crs,
        box_bytes=max(1, budget // _BOX_SHARE),
        valid_at=valid_at,
        valid_pos=valid_pos if valid_at is not None else None,
        at=at_plan,
        at_columns=at_columns,
    )


def _build_at(ref, paths, typed, columns, ypos, xpos, at_args) -> _at.AtPlan:
    """The ``AtPlan`` of ``at_cols``: each dimension's labels as numbers (microseconds, the numbers, or a text label's
    index), and what the sampler needs to place a row among its chunks."""
    at_cols, at_method, at_tolerance, user_sel, schema = at_args
    ndim = len(ref.dims)
    open_ = [p for p in range(ndim) if p not in (ypos, xpos)]
    kinds = {ref.dims[p]: columns[p][1] for p in open_}
    cols, methods, tols = _at.check_at(
        at_cols,
        at_method,
        at_tolerance,
        user_sel,
        [ref.dims[p] for p in open_],
        kinds,
        schema,
    )
    dims = []
    for dim in sorted(cols, key=ref.dims.index):
        p = ref.dims.index(dim)
        kind, path = kinds[dim], paths[p]
        names = None
        if path is None:  # no coordinate array: a cell is labelled by its position
            labels = np.arange(ref.shape[p], dtype=np.float64)
        elif path not in typed:
            raise ZarrUnsupported(
                f"dimension {dim!r} has no coordinate array that GeoBrix can read, so a row has no label to be read at",
                fix=f"select {dim!r} by position with isel, or add a coordinate array for it",
            )
        else:
            values, mask = typed[path]
            if mask is not None and bool(np.asarray(mask).any()):
                raise ZarrError(
                    f"dimension {dim!r} has missing labels, so a row's label cannot be placed among them.",
                    fix="write the missing labels, or select the steps you want with sel",
                )
            if kind == "string":
                names = np.asarray(values, dtype=object)
                if len(set(names.tolist())) != names.size:
                    raise ZarrError(
                        f"dimension {dim!r} has repeated labels, so one label does not name one step.",
                        fix="make the labels unique, or select the steps you want with isel",
                    )
                labels = np.arange(names.size, dtype=np.float64)
            elif kind in ("timestamp", "duration"):
                unit = "datetime64[us]" if kind == "timestamp" else "timedelta64[us]"
                us = np.asarray(values).astype(unit)
                if np.isnat(us).any():
                    raise ZarrError(
                        f"dimension {dim!r} has missing labels, so a row's label cannot be placed among them.",
                        fix="write the missing labels, or select the steps you want with sel",
                    )
                labels = us.astype(np.int64)
            else:  # numbers and booleans; a float32 label stays float32 (``exact`` compares in the stored dtype)
                labels = np.asarray(values)
                if labels.dtype.kind != "f" or labels.dtype.itemsize == 8:
                    labels = labels.astype(np.float64)
        method = methods[dim]
        chunk = int(ref.chunks[p])
        out_kind = (
            "double"
            if method == "linear" and kind not in ("timestamp", "duration")
            else kind
        )
        dims.append(
            _at.AtDim(
                dim=dim,
                col=cols[dim],
                pos=p,
                kind={
                    "timestamp": "time",
                    "duration": "duration",
                    "string": "text",
                    "boolean": "bool",
                }.get(kind, "number"),
                method=method,
                tolerance=tols[dim],
                labels=_at.Labels.of(labels, f"dimension {dim!r}"),
                chunk=chunk,
                n_chunks=-(-int(ref.shape[p]) // chunk),
                names=names,
                out_kind=out_kind,
                path=path,
            )
        )
    return _at.AtPlan(tuple(dims))


def _partitions(cfg, units, total: int, rows: int, slots: int) -> int:
    """Partitions of the Spark stage that reads ``units``: a partition a unit (at most ``_MAX_PARTITIONS``), except
    with ``at_cols``, where a unit is one hourly chunk and a few KiB. There a partition holds many units (a unit is
    still read once, whole, by the partition its number hashes to): as many as it takes for a task to hold the read
    unit target of bytes (``total`` decoded bytes over ``slots``) or ``_ROWS_A_TASK`` rows, whichever needs more.
    """
    most = max(1, min(len(units), _MAX_PARTITIONS))
    if cfg.at is None:
        return most
    by_bytes = (
        -(-total // read_unit_bytes(_budget_bytes(), total, slots)) if total else 1
    )
    by_rows = -(-int(rows) // _ROWS_A_TASK)
    return max(1, min(most, max(by_bytes, by_rows)))


def _split_steps(
    cfg: _SampleConfig, n_chunks: int, slots: int, budget: int
) -> tuple[int, tuple[tuple[int, int], ...]]:
    """``(total, slabs)``: the decoded bytes of the ``n_chunks`` spatial chunks a sample reads
    (every variable, every selected step), and how to cut the steps into slabs.

    A unit was a spatial chunk with every step, so a store with few spatial chunks (a county in
    one) was one task. The steps are cut along the first of the other dimensions at chunk
    boundaries, into as many slabs as it takes for the units to reach ``read_unit_bytes`` (the
    unit target, lowered to give each of ``slots`` a unit, under ``budget``). ``()`` is one slab.
    """
    arrays = cfg.read.arrays
    if not cfg.n_steps or not n_chunks:
        return 0, ()
    if (
        not cfg.other
    ):  # a store with no other dimension: one slab, but its bytes still count
        one = sum(
            math.prod(arrays[v].chunks) * arrays[v].itemsize for v in cfg.variables
        )
        return one * n_chunks, ()
    ref = arrays[cfg.variables[0]]
    first = cfg.other[0]
    group = cfg.steps[0] // max(1, ref.chunks[first])
    starts = np.concatenate([[0], np.flatnonzero(np.diff(group)) + 1])
    stops = np.concatenate([starts[1:], [cfg.n_steps]])
    other_chunks = {
        v: np.array([arrays[v].chunks[p] for p in cfg.other])[:, None]
        for v in cfg.variables
    }
    held = []  # decoded bytes of one spatial chunk over each group of steps
    for a, b in zip(starts, stops):
        n = 0
        for v in cfg.variables:
            touched = np.unique(cfg.steps[:, a:b] // other_chunks[v], axis=1)
            n += touched.shape[1] * math.prod(arrays[v].chunks) * arrays[v].itemsize
        held.append(n)
    total = int(sum(held)) * n_chunks
    want = -(-total // read_unit_bytes(budget, total, slots))
    count = min(len(held), max(1, -(-want // n_chunks)))
    if count == 1:
        return total, ()
    cum = np.cumsum(held)
    cuts = sorted(
        {
            min(len(held) - 1, int(np.searchsorted(cum, cum[-1] * k / count)) + 1)
            for k in range(1, count)
        }
        - {0, len(held)}
    )
    edges = [0, *cuts, len(held)]
    return total, tuple(
        (int(starts[i]), int(stops[j - 1] if j - 1 < len(stops) else cfg.n_steps))
        for i, j in zip(edges, edges[1:])
    )


def _ranges(positions: np.ndarray) -> tuple[tuple[int, int], ...]:
    """Half-open index ranges that cover the distinct ``positions``."""
    p = np.unique(positions)
    breaks = np.flatnonzero(np.diff(p) != 1) + 1
    return tuple(
        (int(p[a]), int(p[b - 1]) + 1) for a, b in zip([0, *breaks], [*breaks, len(p)])
    )


def _units(src: _Source, cfg: _SampleConfig, uids) -> dict[int, str]:
    """The unit of each chunk number in ``uids``, as JSON: the manifest rows of the objects
    it reads (none for a plain store). A unit is one spatial chunk of the first variable
    with the selected positions of the other dimensions: all of them, or those of one time
    slab (``cfg.slabs``); its key is ``chunk * cfg.n_slabs + slab``."""
    arrays = src.arrays
    ref = arrays[cfg.variables[0]]
    axes = list(cfg.read.axes[ref.name])
    wanted: dict[int, tuple[list, list]] = {}
    for uid in uids:
        spatial, at_unit = divmod(int(uid), cfg.n_at)
        cy, cx = divmod(spatial, cfg.grid.n_chunks_x)
        here = list(axes)
        for pos, c in ((cfg.ypos, cy), (cfg.xpos, cx)):
            lo = c * ref.chunks[pos]
            here[pos] = AxisSel(
                ref.dims[pos], ((lo, min(lo + ref.chunks[pos], ref.shape[pos])),), False
            )
        if (
            cfg.at is not None
        ):  # one chunk along each at_cols dimension: the unit reads that chunk's steps only
            for d, (lo, hi) in zip(cfg.at.dims, cfg.at.ranges(at_unit)):
                here[d.pos] = AxisSel(
                    ref.dims[d.pos], ((lo, min(hi, ref.shape[d.pos])),), False
                )
        for s in range(cfg.n_slabs):
            part = here
            if cfg.slabs:
                a, b = cfg.slabs[s]
                part = list(here)
                part[cfg.other[0]] = AxisSel(
                    ref.dims[cfg.other[0]],
                    _ranges(cfg.steps[0, a:b]),
                    False,
                )
            chunks = touched_chunks(part, ref.chunks)
            wanted[int(uid) * cfg.n_slabs + s] = (
                chunks,
                [b for c in chunks for b in boxes_of(ref, part, c)],
            )
    rows_of: dict[str, dict] = {}
    if src.kind == "table":
        # one manifest query for the variables that share their chunk keys (one grid);
        # each variable still gets exactly the rows its own query returned
        rows_of = src.rows_of(
            [
                (
                    arrays[v],
                    sorted(
                        {
                            k
                            for _, boxes in wanted.values()
                            for k in keys_of_boxes(arrays[v], boxes)
                        }
                    ),
                )
                for v in cfg.variables
            ]
        )
    return {
        uid: Unit(
            ref.name,
            tuple(chunks),
            tuple(
                r
                for v in cfg.variables
                for r in rows_for_boxes(arrays[v], boxes, rows_of.get(v, {}))
            ),
        ).to_json()
        for uid, (chunks, boxes) in wanted.items()
    }


# --- reading: points to rows ----------------------------------------------------------


def _positions(cfg: _SampleConfig, n_points: int, k: int) -> np.ndarray:
    """The ``k``-th other dimension's selected position at every row of ``n_points`` points."""
    return np.tile(cfg.steps[k], n_points)


def _dimension_columns(cfg: _SampleConfig, n_points: int) -> list[pa.Array]:
    out = []
    k = 0  # the other dimension this column is
    for j, (_, kind) in enumerate(cfg.dim_columns):
        if j == cfg.valid_at:  # init + lead, the valid time of the step
            ki, kl = cfg.valid_pos
            us, gone = _valid_us(
                *(
                    cfg.spans[cfg.dim_paths[q]].at(_positions(cfg, n_points, q))
                    for q in (ki, kl)
                )
            )
            out.append(pa.array(us, type=_TABLE_ARROW["timestamp"], mask=gone))
            continue
        path = cfg.dim_paths[k]
        pos, span = _positions(cfg, n_points, k), cfg.spans.get(path)
        out.append(
            _arrow_column(pos, kind)
            if span is None
            else _arrow_column(span.at(pos), kind, span.missing(pos))
        )
        k += 1
    return out


def _at_columns(cfg: _SampleConfig, at: np.ndarray, reps: int) -> list[pa.Array]:
    """The ``at_cols`` dimensions' columns of rows that read the stored positions ``at`` (``(n, k)``, ``-1`` for a row
    with no label, which is NULL), each row repeated ``reps`` times (the steps of the other dimensions).
    """
    out = []
    for j, (d, (_, kind)) in enumerate(zip(cfg.at.dims, cfg.at_columns)):
        pos = np.repeat(at[:, j], reps)
        none = pos < 0
        pos = np.where(none, 0, pos)
        span = cfg.spans.get(d.path)
        if span is None:
            out.append(_arrow_column(pos, kind, none))
        else:
            gone = span.missing(pos)
            out.append(
                _arrow_column(span.at(pos), kind, none if gone is None else none | gone)
            )
    return out


def _cells(
    cfg: _SampleConfig, meta, row: np.ndarray, col: np.ndarray, at=None
) -> list[np.ndarray]:
    """One coordinate array per axis of ``meta``: every selected step of every point (and, along an ``at_cols``
    dimension, the position each point reads, ``at``)."""
    n_points = row.size
    at_of = {} if cfg.at is None else {d.pos: j for j, d in enumerate(cfg.at.dims)}
    out = []
    for p in range(len(meta.dims)):
        if p == cfg.ypos:
            out.append(np.repeat(row, cfg.n_steps))
        elif p == cfg.xpos:
            out.append(np.repeat(col, cfg.n_steps))
        elif p in at_of:
            out.append(np.repeat(at[:, at_of[p]], cfg.n_steps))
        else:
            out.append(_positions(cfg, n_points, cfg.other.index(p)))
    return out


def _unit_boxes(cfg: _SampleConfig, reader: _UnitReader, pool, row, col, at=None):
    """``(boxes, lo)`` for a dense unit, else ``None``: decided once for the whole unit (all
    its points, however many batches they make). A unit is dense when its distinct points,
    at every selected step, need at least ``_DENSE`` of the cells of the box around them;
    its boxes (one per variable, read once) must also fit ``cfg.box_bytes``, and every chunk
    of the box along another dimension must hold a selected step (a box over a gap reads
    chunks the selection skips; a strided selection within chunks keeps the box). A batch then gathers its cells from the boxes instead of reading them
    point by point.

    MEASURED on the ERA5 cube (one 90 x 90 chunk, 744 steps, over a Volume, through
    ``_sample_points``): see the Zarr Reader's sampling section for the figures.
    """
    from databricks.labs.gbx.zarr._engine import read_box

    if not row.size or not cfg.n_steps or not cfg.box_bytes:
        return None  # nothing to read, or no step selected (an empty box)
    ndim = len(cfg.read.arrays[cfg.variables[0]].dims)
    lo, hi = [0] * ndim, [0] * ndim
    lo[cfg.ypos], hi[cfg.ypos] = int(row.min()), int(row.max()) + 1
    lo[cfg.xpos], hi[cfg.xpos] = int(col.min()), int(col.max()) + 1
    for k, p in enumerate(cfg.other):
        lo[p], hi[p] = int(cfg.steps[k].min()), int(cfg.steps[k].max()) + 1
        for v in cfg.variables:  # a chunk of the box with no selected step is a gap
            size = cfg.read.arrays[v].chunks[p]
            inside = np.unique(cfg.steps[k] // size).size
            if inside != (hi[p] - 1) // size - lo[p] // size + 1:
                return None  # the box would read chunks the selection skips
    if (
        at is not None
    ):  # the positions the rows read along their own labels (one chunk of each)
        for j, d in enumerate(cfg.at.dims):
            lo[d.pos], hi[d.pos] = int(at[:, j].min()), int(at[:, j].max()) + 1
    box_cells = math.prod(b - a for a, b in zip(lo, hi))
    if at is None:
        distinct = int(np.unique(row * (hi[cfg.xpos]) + col).size)
    else:
        distinct = int(np.unique(np.column_stack([row, col, at]), axis=0).shape[0])
    nbytes = box_cells * sum(
        np.dtype(cfg.read.arrays[v].dtype).itemsize for v in cfg.variables
    )
    if distinct * cfg.n_steps < _DENSE * box_cells or nbytes > cfg.box_bytes:
        return None
    box = tuple(slice(a, b) for a, b in zip(lo, hi))
    read = pool.map(lambda v: read_box(reader.array(v), box), cfg.variables)
    return dict(zip(cfg.variables, read)), lo


def _sampled(
    cfg: _SampleConfig, reader: _UnitReader, pool, row, col, dense=None, at=None
) -> pa.RecordBatch:
    from databricks.labs.gbx.zarr._engine import read_points

    def one(v: str):
        meta = cfg.read.arrays[v]
        cells = _cells(cfg, meta, row, col, at)
        if dense is None:
            stored = read_points(reader.array(v), cells)
        else:
            boxes, lo = dense
            stored = boxes[v][tuple(c - a for c, a in zip(cells, lo))]
        return _table_values(stored, meta, True, cfg.read.flag)

    read = list(pool.map(one, cfg.variables))
    columns = _dimension_columns(cfg, row.size)
    if cfg.at is not None:
        columns += _at_columns(cfg, at, cfg.n_steps)
    for (_, kind), (values, mask) in zip(cfg.var_columns, read):
        columns.append(_arrow_column(values, kind, mask))
    return pa.RecordBatch.from_arrays(columns, schema=cfg.extra_schema)


def _unsampled(cfg: _SampleConfig, n_points: int, at=None) -> pa.RecordBatch:
    """The columns of points that have no cell: their steps, and NULL for every variable."""
    columns = _dimension_columns(cfg, n_points)
    if cfg.at is not None:
        columns += _at_columns(cfg, at, cfg.n_steps)
    columns += [
        pa.nulls(n_points * cfg.n_steps, _TABLE_ARROW[k]) for _, k in cfg.var_columns
    ]
    return pa.RecordBatch.from_arrays(columns, schema=cfg.extra_schema)


def _cuts(keys: np.ndarray | None, size: int, per: int) -> Iterator[tuple[int, int]]:
    """``(lo, hi)`` slices of ``size`` rows, about ``per`` rows each. With ``keys`` (the key of each row, the rows of
    a key adjacent) a slice never ends inside a key, so a key lies whole in one batch (a key longer than ``per``
    makes a longer one). Without, plain steps of ``per``."""
    if keys is None or size == 0:
        for lo in range(0, size, per):
            yield lo, min(lo + per, size)
        return
    edges = np.append(np.flatnonzero(keys[1:] != keys[:-1]) + 1, size)
    lo = 0
    while lo < size:
        i = int(np.searchsorted(edges, lo + per, side="right")) - 1
        hi = (
            int(edges[i])
            if i >= 0 and edges[i] > lo
            else int(edges[np.searchsorted(edges, lo, side="right")])
        )
        yield lo, hi
        lo = hi


def _sample_points(
    cfg: _SampleConfig,
    units: Mapping[int, str],
    uid: np.ndarray,
    row: np.ndarray,
    col: np.ndarray,
    engine: str,
    keys: np.ndarray | None = None,
    at: np.ndarray | None = None,
) -> Iterator[tuple[np.ndarray, pa.RecordBatch]]:
    """``(point, columns)`` pairs: ``point`` indexes the arguments, once per output row, and
    ``columns`` are those rows' dimension and variable columns (``cfg.extra_schema``).

    A point's rows are consecutive and in step order; points of one chunk come together and
    the chunk is opened once. A batch holds at most ``cfg.batch_cells`` cells. ``keys`` (since 0.6.2; one
    per argument row, the rows of a key adjacent among those of a chunk) keeps a key whole in one batch:
    the weighted core finishes a key in its task only when all its cells arrive together. ``at`` (since 0.6.2;
    ``(n, k)`` int64, one column per ``cfg.at`` dimension) is the stored position each argument row reads along its
    ``at_cols`` dimensions, ``-1`` for a row with no label: its column is NULL.
    """
    uid = np.asarray(uid, dtype=np.int64)
    at = None if at is None else np.asarray(at, dtype=np.int64).reshape(len(uid), -1)
    row, col = np.asarray(row, dtype=np.int64), np.asarray(col, dtype=np.int64)
    keys = None if keys is None else np.asarray(keys)
    lost = np.flatnonzero(uid < 0)
    per_lost = max(1, cfg.batch_cells // max(1, cfg.n_steps * len(cfg.variables)))
    for lo, hi in _cuts(None if keys is None else keys[lost], lost.size, per_lost):
        part = lost[lo:hi]
        yield np.repeat(part, cfg.n_steps), _unsampled(
            cfg, part.size, None if at is None else at[part]
        )
    have = np.flatnonzero(uid >= 0)
    if not have.size:
        return
    have = have[np.argsort(uid[have], kind="stable")]
    cuts = np.flatnonzero(np.diff(uid[have])) + 1
    with ThreadPoolExecutor(
        max_workers=max(1, min(_READ_THREADS, len(cfg.variables)))
    ) as pool:
        for group in np.split(have, cuts):
            unit = units.get(int(uid[group[0]]))
            if unit is None:
                raise ZarrError(
                    "the points changed between planning the sample and reading it: a "
                    "point lies in a chunk the plan did not include",
                    fix="make points_df deterministic (write it to a table first), "
                    "then sample that",
                )
            here = cfg.slab(uid[group[0]])  # the steps of this unit's slab
            per_batch = max(
                1, here.batch_cells // max(1, here.n_steps * len(here.variables))
            )
            reader = _UnitReader(here.read, Unit.from_json(unit), engine)
            try:
                for name in here.variables:
                    reader.array(name)  # open before the threads start
                dense = _unit_boxes(
                    here,
                    reader,
                    pool,
                    row[group],
                    col[group],
                    None if at is None else at[group],
                )
                for lo, hi in _cuts(
                    None if keys is None else keys[group], group.size, per_batch
                ):
                    part = group[lo:hi]
                    yield np.repeat(part, here.n_steps), _sampled(
                        here,
                        reader,
                        pool,
                        row[part],
                        col[part],
                        dense,
                        None if at is None else at[part],
                    )
                del dense
            finally:
                reader.close()


# --- rows read at their own labels (at_cols) ----------------------------------------------


def _at_t(j: int) -> str:
    return f"__gbx_t{j}"  # a point's wanted label along at dimension j, as a number (microseconds, a number, text)


def _at_a(j: int) -> str:
    return f"__gbx_a{j}"  # the stored position a cell row reads along at dimension j


def _at_o(j: int) -> str:
    return (
        f"__gbx_o{j}"  # the label a point's rows show for at dimension j (final type)
    )


def _wanted(d: _at.AtDim, values) -> tuple[np.ndarray, np.ndarray]:
    """``(values, present)``: a column of wanted labels (an Arrow array, or a list of Python values) as numbers that
    ``_at.positions`` takes; a NULL is not present. A text label becomes its index, or is not present if the store
    has no such label."""
    if isinstance(values, pa.ChunkedArray):
        values = values.combine_chunks()
    if not isinstance(values, pa.Array):
        kind = {
            "time": pa.int64(),
            "duration": pa.int64(),
            "number": pa.float64(),
            "bool": pa.float64(),
            "text": pa.string(),
        }[d.kind]
        values = pa.array(list(values), type=kind)
    present = ~values.is_null().to_numpy(zero_copy_only=False)
    if d.kind == "text":
        look = {n: i for i, n in enumerate(d.names.tolist())}
        index = np.array(
            [-1 if v is None else look.get(v, -1) for v in values.to_pylist()],
            dtype=np.int64,
        )
        return index.astype(np.float64), present & (index >= 0)
    return values.fill_null(0).to_numpy(zero_copy_only=False), present


def _at_rows(cfg: _SampleConfig, columns) -> _at.AtRows:
    """The positions each point reads along its ``at_cols`` dimensions (``columns``: the wanted labels, one per dim)."""
    return cfg.at.positions([_wanted(d, c) for d, c in zip(cfg.at.dims, columns)])


def _map_at(cfg: _SampleConfig, geoms, columns, crs):
    """``(uid, row, col, at)`` per point for a read that passes values through (``nearest`` in space, no ``linear``):
    ``Grid.map``'s, with the unit number along the at dimensions in ``uid`` (``chunk * n_at + at chunk``) and ``at``
    the stored position each point reads (``-1`` where it has none). A point with no label has no cell.
    """
    uid, row, col = cfg.grid.map(geoms, crs)
    if cfg.at is None:
        return uid, row, col, None
    rows = _at_rows(cfg, columns)
    ok = (uid >= 0) & rows.ok
    lost = -1 - np.arange(uid.size) % _SPREAD
    unit = uid * cfg.n_at + cfg.at.chunk_of(rows.i0)
    at = np.where(rows.ok[:, None], rows.i0, -1)
    return np.where(ok, unit, lost).astype(np.int64), row, col, at


def _at_labels(cfg: _SampleConfig, rows: _at.AtRows, columns) -> list[pa.Array]:
    """The label column of each at dimension, one value per point: the label read (``nearest``, ``previous``,
    ``exact``) or the point's own (``linear``); NULL where the point has no label."""
    base = _at_columns(cfg, np.where(rows.ok[:, None], rows.i0, -1), 1)
    out = []
    for j, (d, col) in enumerate(zip(cfg.at.dims, base)):
        if d.linear:
            values, present = _wanted(d, columns[j])
            gone = ~(rows.ok & present)
            unit = {"time": "datetime64[us]", "duration": "timedelta64[us]"}.get(d.kind)
            col = _arrow_column(
                values.astype(unit) if unit else values, d.out_kind, gone
            )
        out.append(col)
    return out


def _solo_flags(key: np.ndarray, uid: np.ndarray) -> np.ndarray:
    """Per row: whether all the rows of its key (adjacent) lie in one unit, so the task that reads them can finish the key."""
    if not key.size:
        return np.zeros(0, bool)
    starts = np.flatnonzero(np.concatenate([[True], key[1:] != key[:-1]]))
    counts = np.diff(np.append(starts, key.size))
    differ = (uid != np.repeat(uid[starts], counts)).astype(np.int64)
    return np.repeat(np.add.reduceat(differ, starts) == 0, counts)


def _cell_rows(cfg: _SampleConfig, geoms, columns, crs):
    """``(Weighted, labels)`` for a read that blends cells: each point's weighted cells, grouped by point. Bilinear
    in space is four cells a point, ``nearest`` one; along an ``at_cols`` dimension read ``linear`` a point has a row
    group for each step it blends (up to two a linear dimension), the weights the products of the two. A point with
    no cell, or no label, has one group with no cell and weight 0 (it reads nothing and is finished as NULL).
    ``labels`` are the label columns (``_at_labels``), or ``None`` with no ``at_cols``.
    """
    from databricks.labs.gbx.zarr._weighted import Weighted

    if cfg.method == "bilinear":
        base, m = cfg.grid.bilinear(geoms, crs), 4
    else:
        uid, row, col = cfg.grid.map(geoms, crs)
        n = uid.size
        base, m = Weighted(np.arange(n, dtype=np.int64), row, col, np.ones(n), uid), 1
    if cfg.at is None:
        return base, None
    n = base.key.size // m
    rows = _at_rows(cfg, columns)
    point, pos, weight = cfg.at.combinations(rows)
    absent = np.flatnonzero(
        ~np.isin(np.arange(n), point)
    )  # no label: one group that reads nothing
    point = np.concatenate([point, absent])
    pos = np.vstack([pos, np.zeros((absent.size, pos.shape[1]), np.int64)])
    weight = np.concatenate([weight, np.zeros(absent.size)])
    fake = np.concatenate(
        [np.zeros(point.size - absent.size, bool), np.ones(absent.size, bool)]
    )
    order = np.argsort(point, kind="stable")
    point, pos, weight, fake = point[order], pos[order], weight[order], fake[order]
    at_of = np.repeat(np.arange(point.size), m)
    cell = (
        point[:, None] * m + np.arange(m)
    ).ravel()  # the point's spatial rows, once for each group
    sp_uid = base.uid[cell]
    lost = (sp_uid < 0) | fake[at_of]
    keys = np.repeat(point, m)
    at = pos[at_of]
    uid = np.where(
        lost, -1 - keys % _SPREAD, sp_uid * cfg.n_at + cfg.at.chunk_of(at)
    ).astype(np.int64)
    cells = Weighted(
        keys,
        np.where(lost, 0, base.row[cell]).astype(np.int32),
        np.where(lost, 0, base.col[cell]).astype(np.int32),
        np.where(lost, 0.0, base.weight[cell] * weight[at_of]),
        uid,
        at,
    )
    return cells, _at_labels(cfg, rows, columns)


def _with_at_keys(df, cfg: _SampleConfig):
    """``df`` with each point's wanted label along each at dimension as a number in ``__gbx_t<j>``.

    A time is its instant in microseconds, and a ``TIMESTAMP_NTZ`` is made an instant as Spark's
    ``CAST(ntz AS TIMESTAMP)`` makes it, through ``spark.sql.session.timeZone`` (so a wall clock in a zone with
    clock changes follows Spark's own rule: a time that does not exist moves on, one that occurs twice is the first).
    A duration is its microseconds, a number a DOUBLE, a boolean 0 or 1, and text is as it is.
    """
    from pyspark.sql import functions as F

    epoch = F.expr("TIMESTAMP_NTZ'1970-01-01 00:00:00'")
    for j, d in enumerate(cfg.at.dims):
        c = _q(d.col)
        if d.kind == "time":
            expr = F.unix_micros(c.cast("timestamp"))
        elif d.kind == "duration":
            expr = F.timestamp_diff("MICROSECOND", epoch, epoch + c)
        elif d.kind == "text":
            expr = c.cast("string")
        else:
            expr = c.cast("double")
        df = df.withColumn(_at_t(j), expr)
    return df


def _at_wanted_of(cfg: _SampleConfig, get) -> list | None:
    """The wanted-label columns of a batch or of collected rows (``get(name)`` gives a column), or ``None``."""
    return None if cfg.at is None else [get(_at_t(j)) for j in range(len(cfg.at.dims))]


# --- the Spark stages -----------------------------------------------------------------


def _map_fields(cfg: _SampleConfig):
    """The columns ``_map_task`` adds: the chunk number, the cell, and each at dimension's position."""
    from pyspark.sql import types as T

    return [
        (_UID, T.LongType()),
        (_ROW, T.IntegerType()),
        (_COL, T.IntegerType()),
        *((_at_a(j), T.LongType()) for j in range(len(cfg.at.dims) if cfg.at else 0)),
    ]


def _map_task(cfg: _SampleConfig, geom_col: str):
    """The ``mapInArrow`` function that adds the chunk number and cell of each point (and, with ``at_cols``, the
    position it reads along each at dimension)."""
    crs = cfg.crs

    @_marks_refusals
    def run(batches):
        for batch in batches:
            uid, row, col, at = _map_at(
                cfg,
                batch.column(geom_col).to_pylist(),
                _at_wanted_of(cfg, batch.column),
                crs,
            )
            fields = [(_UID, pa.int64()), (_ROW, pa.int32()), (_COL, pa.int32())]
            arrays = [pa.array(uid), pa.array(row), pa.array(col)]
            if at is not None:
                fields += [(_at_a(j), pa.int64()) for j in range(at.shape[1])]
                arrays += [pa.array(at[:, j]) for j in range(at.shape[1])]
            yield pa.RecordBatch.from_arrays(
                [*batch.columns, *arrays],
                schema=pa.schema([*batch.schema, *fields]),
            )

    return run


def _sample_task(cfg: _SampleConfig, units: dict[int, str]):
    """The ``mapInArrow`` function that samples the points of a partition sorted by chunk."""

    def run(batches):
        for batch in _whole_units(cfg, batches):
            carry = batch.select([n for n in batch.schema.names if _carried(n)])
            at = (
                None
                if cfg.at is None
                else np.column_stack(
                    [
                        batch.column(_at_a(j)).to_numpy(zero_copy_only=False)
                        for j in range(len(cfg.at.dims))
                    ]
                )
            )
            for point, extra in _sample_points(
                cfg,
                units,
                batch.column(_UID).to_numpy(zero_copy_only=False),
                batch.column(_ROW).to_numpy(zero_copy_only=False),
                batch.column(_COL).to_numpy(zero_copy_only=False),
                "zarr",
                at=at,
            ):
                taken = carry.take(pa.array(point))
                yield pa.RecordBatch.from_arrays(
                    [*taken.columns, *extra.columns],
                    schema=pa.schema([*carry.schema, *extra.schema]),
                )

    return run


def _spark_schema(points_df, cfg: _SampleConfig):
    from pyspark.sql import types as T

    return T.StructType(
        [
            *points_df.schema.fields,
            *(T.StructField(n, _spark_type(k), True) for n, k in cfg.columns),
        ]
    )


def _fan_out(df, n_slabs: int):
    """``df`` with each point that has a cell once per time slab, its ``_UID`` the unit's key
    (``chunk * n_slabs + slab``). A point with no cell (a negative ``_UID``) stays one row.
    """
    if n_slabs == 1:
        return df
    from pyspark.sql import functions as F

    slab = "__gbx_slab"
    return (
        df.withColumn(
            slab,
            F.explode(
                F.when(
                    F.col(_UID) >= 0, F.sequence(F.lit(0), F.lit(n_slabs - 1))
                ).otherwise(F.array(F.lit(0)))
            ),
        )
        .withColumn(
            _UID,
            F.when(
                F.col(_UID) >= 0, F.col(_UID) * F.lit(n_slabs) + F.col(slab)
            ).otherwise(F.col(_UID)),
        )
        .drop(slab)
    )


def _through_spark(df, cfg, units, schema):
    """``df`` (points with ``_UID``, ``_ROW``, ``_COL``) sampled in tasks, one chunk's points
    together: hashed over at most ``_MAX_PARTITIONS`` partitions and sorted within each.
    """
    parts = cfg.parts or max(1, min(len(units), _MAX_PARTITIONS))
    df = _fan_out(df, cfg.n_slabs)
    task, _ = bounded_closure(
        df.sparkSession,
        cfg.read.access,
        lambda a: _sample_task(
            dataclasses.replace(cfg, read=dataclasses.replace(cfg.read, access=a)),
            units,
        ),
    )
    return (
        df.repartition(parts, _UID).sortWithinPartitions(_UID).mapInArrow(task, schema)
    )


# --- bilinear: weighted cells folded to one value a point and step -----------------------


def _check_bilinear(src, cfg: _SampleConfig, what: str = "bilinear") -> _SampleConfig:
    """``cfg`` for a sample that blends cells (``what``: ``"bilinear"`` in space, or ``"linear"`` along an at
    dimension): every variable's column is ``DOUBLE``, and a batch is smaller by the fold's working memory. A variable
    with CF ``flag_values`` (categories) or a column that is not a number is refused: blending them is meaningless.
    """
    use = (
        "method='nearest'"
        if what == "bilinear"
        else "at_method='nearest', 'previous' or 'exact'"
    )
    way = "bilinear" if what == "bilinear" else "at_method='linear'"
    for name, kind in cfg.var_columns:
        if "flag_values" in (src.arrays[name].attrs or {}):
            raise ZarrUnsupported(
                f"{name} has CF flag_values (categories), which {way} would blend.",
                fix=f"use {use} for categorical variables",
            )
        if kind not in _NUMERIC:
            raise ZarrUnsupported(
                f"{name} holds {kind} values, which {way} cannot blend.",
                fix=f"use {use}, or leave it out of variables",
            )
    return dataclasses.replace(
        cfg,
        var_columns=tuple((name, "double") for name, _ in cfg.var_columns),
        batch_cells=max(
            1, cfg.batch_cells * _CELL_BYTES // (_CELL_BYTES + _FOLD_BYTES)
        ),
    )


def _cell_fields(cfg: _SampleConfig | None = None):
    from pyspark.sql import types as T

    at = () if cfg is None or cfg.at is None else cfg.at.dims
    return [
        (_WGT, T.DoubleType()),
        (_UID, T.LongType()),
        (_ROW, T.IntegerType()),
        (_COL, T.IntegerType()),
        (_SOLO, T.BooleanType()),
        *((_at_a(j), T.LongType()) for j in range(len(at))),
        *((_at_o(j), _spark_type(d.out_kind)) for j, d in enumerate(at)),
    ]


def _weights_task(cfg: _SampleConfig, geom_col: str):
    """The ``mapInArrow`` function that turns each point into its weighted cells (four for ``bilinear``, one for
    ``nearest``, each repeated for the steps a ``linear`` ``at_cols`` dimension blends): the point's columns once for
    each cell (``_KEY`` and ``_KEY2``, when it has them, identify the point), then ``_WGT``, ``_UID``, ``_ROW``,
    ``_COL`` and ``_SOLO`` (all cells of the point lie in one unit, or it has none: the task that reads it can finish
    it); with ``at_cols``, the position each cell reads (``_at_a``) and the label the point shows (``_at_o``).
    """
    crs = cfg.crs

    @_marks_refusals
    def run(batches):
        for batch in batches:
            w, labels = _cell_rows(
                cfg,
                batch.column(geom_col).to_pylist(),
                _at_wanted_of(cfg, batch.column),
                crs,
            )
            taken = batch.take(pa.array(w.key))
            columns = [
                pa.array(w.weight),
                pa.array(w.uid),
                pa.array(w.row),
                pa.array(w.col),
                pa.array(_solo_flags(w.key, w.uid)),
            ]
            fields = [
                (_WGT, pa.float64()),
                (_UID, pa.int64()),
                (_ROW, pa.int32()),
                (_COL, pa.int32()),
                (_SOLO, pa.bool_()),
            ]
            if labels is not None:
                for j in range(len(labels)):
                    columns.append(pa.array(w.at[:, j]))
                    fields.append((_at_a(j), pa.int64()))
                key = pa.array(w.key)
                for j, lab in enumerate(labels):
                    columns.append(lab.take(key))
                    fields.append((_at_o(j), lab.type))
            yield pa.RecordBatch.from_arrays(
                [*taken.columns, *columns],
                schema=pa.schema([*taken.schema, *fields]),
            )

    return run


def _state_names(cfg: _SampleConfig) -> list[tuple[str, str, str]]:
    """``(variable, field, column)`` of every partial-state column a seam point ships: the fields a mean needs."""
    from databricks.labs.gbx.zarr._weighted import MEAN_STATE

    return [
        (name, f, f"__gbx_p{j}_{f}")
        for j, name in enumerate(cfg.variables)
        for f in MEAN_STATE
    ]


def _dense_keys(batch):
    """``(points, first, ids)`` of a batch of weighted cells: the distinct ``(_KEY, _KEY2)`` pairs, the first row of
    each, and each row's number among them (the dense key the weighted core takes)."""
    pair = np.column_stack(
        [
            batch.column(_KEY).to_numpy(zero_copy_only=False),
            batch.column(_KEY2).to_numpy(zero_copy_only=False),
        ]
    )
    points, first, ids = np.unique(pair, axis=0, return_index=True, return_inverse=True)
    return points, first, np.asarray(ids).reshape(-1).astype(np.int64)


def _cells_of(cfg: _SampleConfig, batch, ids):
    from databricks.labs.gbx.zarr._weighted import Weighted

    def col(n):
        return batch.column(n).to_numpy(zero_copy_only=False)

    at = (
        None
        if cfg.at is None
        else np.column_stack([col(_at_a(j)) for j in range(len(cfg.at.dims))])
    )
    return Weighted(ids, col(_ROW), col(_COL), col(_WGT), col(_UID), at)


def _at_outs(cfg: _SampleConfig, batch, rows: pa.Array) -> list[pa.Array]:
    """The at dimensions' label columns of the output rows whose point is at ``rows`` of ``batch`` (the label of the
    point each cell row of ``batch`` carries as ``__gbx_o<j>``)."""
    return [
        batch.column(_at_o(j)).take(rows)
        for j in range(len(cfg.at.dims) if cfg.at else 0)
    ]


def _carry_of(batch):
    return batch.select([n for n in batch.schema.names if _carried(n)])


def _held_bytes() -> int:
    """The bytes a task may hold of one unit while it waits for the rest of it (``_HELD_SHARE`` of the budget)."""
    return max(1, _budget_bytes() // _HELD_SHARE)


def _stitched(
    batches,
    keys=(_UID, _KEY, _KEY2),
    limit: int | None = None,
    safe=(),
    share: int | None = None,
):
    """``batches`` (rows sorted by ``keys``) re-cut so that no group of rows with one ``keys`` value is split: the
    trailing group of a batch waits for the next one. A point is finished from all its rows at once (``keys`` the unit,
    the point's key and its second key), and with ``at_cols`` a unit is read once whole (``keys`` just the unit). A group
    that grows to ``limit`` rows, or to ``share`` bytes (the rows held, weighed as the batch is: a wide payload column
    reaches it in far fewer rows), is no longer held whole (one very large unit must not pile up in memory): it is cut
    at the ``safe`` keys instead (``()``: anywhere), the groups a consumer cannot take in pieces.
    """
    held = None
    for batch in batches:
        if held is not None:
            batch = pa.concat_batches([held, batch])
            held = None
        if not batch.num_rows:
            continue
        cut = _group_start(batch, keys)
        waiting = batch.num_rows - cut
        too_big = (limit is not None and waiting >= limit) or (
            share is not None and waiting * (batch.nbytes / batch.num_rows) >= share
        )
        if too_big:
            cut = _group_start(batch, safe) if safe else batch.num_rows
        held = batch.slice(cut)
        if cut:
            yield batch.slice(0, cut)
    if held is not None and held.num_rows:
        yield held


def _group_start(batch, keys) -> int:
    """The row where the last group of ``keys`` values of ``batch`` starts (0: the whole batch is one group)."""
    same = np.ones(batch.num_rows, bool)
    for n in keys:
        col = batch.column(n)
        same &= col.to_numpy(zero_copy_only=False) == col[-1].as_py()
    other = np.flatnonzero(~same)
    return int(other[-1]) + 1 if other.size else 0


def _whole_units(cfg: _SampleConfig, batches):
    """``batches`` as a task of ``cfg`` takes them: re-cut at unit boundaries, so a unit is not opened once for each
    batch it straddles. A partition can hold many units (with ``at_cols``, a few KiB each) and a unit can hold more
    rows than an Arrow batch (10,000 by default). A unit is cut only past ``4 * _ROWS_A_TASK`` rows or the held share
    of the budget, and is then opened once for each piece.
    """
    return _stitched(
        batches, (_UID,), 4 * _ROWS_A_TASK, share=_held_bytes()
    )  # a sample task takes its rows in any pieces


def _solo_task(cfg: _SampleConfig, units: dict[int, str]):
    """The ``mapInArrow`` function for points whose cells lie in one chunk (or none): it reads their cells and
    returns the finished rows (the point's columns, the dimension columns of the step, the blended values), so
    nothing about them is shuffled again."""
    from databricks.labs.gbx.zarr._weighted import MEAN_STATE, finish, sample_weighted

    def run(batches):
        dims = _dimension_columns(cfg, 1)  # one row per selected step
        for batch in _stitched(
            batches,
            (_UID,),
            4 * _ROWS_A_TASK,
            (_UID, _KEY, _KEY2),
            share=_held_bytes(),
        ):  # a point is never split
            carry = _carry_of(batch)
            _, first, ids = _dense_keys(batch)
            for keys, steps, state in sample_weighted(
                cfg, _cells_of(cfg, batch, ids), None, units, "zarr", MEAN_STATE
            ):
                n = steps.size
                at_row = pa.array(np.repeat(first[keys], n))
                taken = carry.take(at_row)
                step = np.tile(steps, keys.size)
                values = []
                for v, (_, kind) in zip(cfg.variables, cfg.var_columns):
                    mean = finish(state[v], "mean").reshape(-1)
                    values.append(_arrow_column(mean, kind, np.isnan(mean)))
                yield pa.RecordBatch.from_arrays(
                    [
                        *taken.columns,
                        *(d.take(pa.array(step)) for d in dims),
                        *_at_outs(cfg, batch, at_row),
                        *values,
                    ],
                    schema=pa.schema(
                        [
                            *taken.schema,
                            *((n_, _TABLE_ARROW[k]) for n_, k in cfg.dim_columns),
                            *((n_, _TABLE_ARROW[k]) for n_, k in cfg.at_columns),
                            *((n_, _TABLE_ARROW[k]) for n_, k in cfg.var_columns),
                        ]
                    ),
                )

    return run


def _seam_task(cfg: _SampleConfig, units: dict[int, str]):
    """The ``mapInArrow`` function for points whose cells lie in several chunks: it reads the cells of its unit and
    emits the partial state per ``(point, step)``: the point's columns, ``_KEY``, ``_KEY2``, ``_STEP``, the
    dimension columns of the step, then the state columns. A point has a row from each unit it touches;
    ``groupBy`` merges them."""
    from databricks.labs.gbx.zarr._weighted import MEAN_STATE, sample_weighted

    names = _state_names(cfg)

    def run(batches):
        dims = _dimension_columns(cfg, 1)
        for batch in _whole_units(cfg, batches):
            carry = _carry_of(batch)
            points, first, ids = _dense_keys(batch)
            for keys, steps, state in sample_weighted(
                cfg, _cells_of(cfg, batch, ids), None, units, "zarr", MEAN_STATE
            ):
                n = steps.size
                at_row = pa.array(np.repeat(first[keys], n))
                taken = carry.take(at_row)
                step = np.tile(steps, keys.size)
                columns = [
                    *taken.columns,
                    pa.array(np.repeat(points[keys, 0], n)),
                    pa.array(np.repeat(points[keys, 1], n)),
                    pa.array(step.astype(np.int32)),
                    *(d.take(pa.array(step)) for d in dims),
                    *_at_outs(cfg, batch, at_row),
                    *(pa.array(state[v][f].reshape(-1)) for v, f, _ in names),
                ]
                yield pa.RecordBatch.from_arrays(
                    columns,
                    schema=pa.schema(
                        [
                            *taken.schema,
                            (_KEY, pa.int64()),
                            (_KEY2, pa.int64()),
                            (_STEP, pa.int32()),
                            *((n_, _TABLE_ARROW[k]) for n_, k in cfg.dim_columns),
                            *((n_, _TABLE_ARROW[k]) for n_, k in cfg.at_columns),
                            *((c, pa.float64()) for _, _, c in names),
                        ]
                    ),
                )

    return run


def _q(name: str):
    from pyspark.sql import functions as F

    return F.col("`" + name.replace("`", "``") + "`")


def _merge_seam(states, cfg: _SampleConfig, carry, schema):
    """The seam points' partial states (``_seam_task``'s rows) summed per ``(point, step)``, then ``mean`` is
    ``sum_wv / sum_w``: NULL where no neighbour had data. Only points whose cells lie in several chunks get here.
    """
    from pyspark.sql import functions as F

    by = {(v, f): c for v, f, c in _state_names(cfg)}
    keep = [f.name for f in carry] + [n for n, _ in cfg.dim_columns + cfg.at_columns]
    agg = [F.first(_q(n)).alias(n) for n in keep]
    for v in cfg.variables:
        agg += [F.sum(_q(by[v, f])).alias(by[v, f]) for f in ("sum_wv", "sum_w")]
    merged = states.groupBy(_KEY, _KEY2, _STEP).agg(*agg)
    values = [
        F.when(_q(by[v, "sum_w"]) > 0, _q(by[v, "sum_wv"]) / _q(by[v, "sum_w"]))
        .cast("double")
        .alias(out)
        for v, (out, _) in zip(cfg.variables, cfg.var_columns)
    ]
    return merged.select(*[_q(n) for n in keep], *values).select(
        *[_q(f.name) for f in schema.fields]
    )


_SEAMED = "__gbx_seamed"  # the row goes to the merge branch: it is a seam row, or its unit is merged whole
# Spark's default size of a value, by type name (PySpark types carry no ``defaultSize``); 8 for any other type.
# A string, a binary, an array, a map or a struct is often far wider: ``_carry_widths`` measures those on the rows seen.
_SIZES = {
    "boolean": 1,
    "byte": 1,
    "short": 2,
    "integer": 4,
    "float": 4,
    "date": 4,
    "string": 20,
    "binary": 20,
}


_WIDTH_ROWS = 256  # rows of the sample that ``_carry_widths`` measures
_FIXED = frozenset(
    {
        "boolean",
        "byte",
        "short",
        "integer",
        "long",
        "float",
        "double",
        "date",
        "timestamp",
        "timestamp_ntz",
    }
)  # types whose default size is their size


def _value_bytes(v) -> int:
    """About the bytes of one value: a string by its characters, a binary by its length, a number 8, and a nested value
    (list, dict, ``Row``) by its parts plus 8 for each. Cheap and a little low, never a guess from the type alone.
    """
    if v is None:
        return 0
    if isinstance(v, (str, bytes, bytearray, memoryview)):
        return len(v)
    if isinstance(v, (list, tuple)):  # a ``Row`` is a tuple
        return 8 + sum(8 + _value_bytes(x) for x in v)
    if isinstance(v, dict):
        return 8 + sum(16 + _value_bytes(k) + _value_bytes(x) for k, x in v.items())
    return 16 if type(v).__name__ == "Decimal" else 8


def _carry_widths(rows, fields) -> dict[str, int]:
    """The bytes of each wide column of ``fields``, measured on the ``rows`` seen (tuples in the order of ``fields``):
    the mean over at most ``_WIDTH_ROWS`` of them, spread over the list. Only a column wider than its default
    (``_SIZES``) is returned, so the result only ever raises a weight. A column of a fixed width, or no rows, gives
    nothing, and the defaults stand. ``_merge_limit`` weighs a state row with these.
    """
    if not rows:
        return {}
    step = max(1, len(rows) // _WIDTH_ROWS)
    seen = rows[::step][:_WIDTH_ROWS]
    out = {}
    for i, f in enumerate(fields):
        kind = f.dataType.typeName()
        if kind in _FIXED:
            continue
        mean = int(np.ceil(sum(_value_bytes(r[i]) for r in seen) / len(seen)))
        if mean > _SIZES.get(kind, 8):
            out[f.name] = mean
    return out


def _unit_bytes(cfg: _SampleConfig) -> int:
    """The decoded bytes one unit reads: a spatial chunk of each variable over the unit's steps (and its chunk of each
    ``at_cols`` dimension). From the store's metadata; a lower bound where a unit reads whole chunks along time.
    """
    steps = -(-cfg.n_steps // cfg.n_slabs)
    if cfg.at is not None:
        for lo, hi in cfg.at.ranges(0):
            steps *= max(1, hi - lo)
    total = 0
    for v in cfg.variables:
        a = cfg.read.arrays[v]
        total += (
            a.chunks[cfg.ypos] * a.chunks[cfg.xpos] * steps * np.dtype(a.dtype).itemsize
        )
    return int(total)


def _merge_limit(
    cfg: _SampleConfig, state_schema, cells_a_state: int = 4, widths=None
) -> int:
    """The solo cell rows a unit with seam rows may send to the merge, so that the unit is read once.

    The merge saves the unit's second read, about ``_unit_bytes`` decoded. It costs the unit's solo points as state
    rows: ``solo cell rows / cells_a_state`` points (4 cells a bilinear point, 1 a nearest one or a zone's piece),
    times the unit's steps, times the bytes of a state row (Spark's default sizes of ``state_schema``, ``_SIZES``, and for a wide carried
    column its measured ``widths``, ``_carry_widths``).
    A unit goes to the merge when that cost is at most the read; otherwise its solo rows finish in their task, and
    the unit is read by both branches, as before the merge existed. 0: no unit is ever worth merging.
    """
    steps = max(1, -(-cfg.n_steps // cfg.n_slabs))
    widths = widths or {}
    row = max(
        1,
        sum(
            widths.get(f.name, _SIZES.get(f.dataType.typeName(), 8))
            for f in state_schema.fields
        ),
    )
    return int(_unit_bytes(cfg) * cells_a_state // (steps * row))


def _merged_units(counts, limit: int) -> list[int]:
    """The units whose solo rows go to the merge with their seam rows, so that each is read once: a unit with a seam
    row and at most ``limit`` solo rows (``_merge_limit``). ``counts`` is ``(unit, solo rows, seam rows)`` for each
    unit, before the time slabs (a unit's slabs hold the same rows, so they are merged or not together).
    """
    return sorted(int(u) for u, solo, seam in counts if seam > 0 and solo <= limit)


def _unit_counts(uid: np.ndarray, solo: np.ndarray) -> list[tuple[int, int, int]]:
    """``(unit, solo rows, seam rows)`` of the rows with a cell (``uid >= 0``), for ``_merged_units``."""
    has = uid >= 0
    units, at = np.unique(uid[has], return_inverse=True)
    n_solo = np.bincount(at, weights=solo[has].astype(np.int64), minlength=units.size)
    n_all = np.bincount(at, minlength=units.size)
    return [(int(u), int(a), int(b - a)) for u, a, b in zip(units, n_solo, n_all)]


def _no_seams(cfg: _SampleConfig) -> bool:
    """Whether no point can span two units: one spatial chunk, and at most one chunk along the ``at_cols``."""
    a = cfg.read.arrays[cfg.variables[0]]
    one = all(a.shape[p] <= a.chunks[p] for p in (cfg.ypos, cfg.xpos))
    return one and (cfg.at is None or cfg.at.n == 1)


def _branch_rows(shuffled, cfg: _SampleConfig, limit: int):
    """``(rows, to_merge, sorted)``: the rows of ``shuffled`` (partitioned by ``_UID``) and the condition that sends a
    row to the merge branch, not the solo one. For a route that learns a unit's solo and seam rows only in its tasks
    (zonal: a zone's pieces are cut there); the bilinear route knows them before the shuffle (``_merged_units``).

    A row goes to the merge when it is a seam row, or when its unit has a seam row and at most ``limit`` solo rows
    (``_merge_limit``): that unit is then read once, by the merge branch. Any other unit is read by each branch that
    has rows of it. When no unit can be merged (``limit`` 0, or a grid where no point spans two units), the condition
    is the row's own, with no window, as it was before. Otherwise the rows are sorted by unit and point first, so the
    window (over the unit, whose rows one partition holds) adds no sort and no exchange (``sorted`` True).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    if limit < 1 or _no_seams(cfg):
        return shuffled, ~F.col(_SOLO), False
    solo = F.col(_SOLO).cast("int")
    unit = Window.partitionBy(_UID)
    rows = shuffled.sortWithinPartitions(_UID, _KEY, _KEY2).withColumn(
        _SEAMED,
        ~F.col(_SOLO)
        | ((F.sum(1 - solo).over(unit) > 0) & (F.sum(solo).over(unit) <= limit)),
    )
    return rows, F.col(_SEAMED), True


def _bilinear_through_spark(
    df, cfg: _SampleConfig, units: dict[int, str], schema, counts=(), widths=None
):
    """``df`` (the weighted cells of the points: their columns, ``_KEY``, ``_KEY2``, ``_WGT``, ``_UID``, ``_ROW``,
    ``_COL``, ``_SOLO``, and ``_N`` when identical rows were folded) read in tasks, a unit's cells together (the
    partitioning of ``_through_spark``, sorted by unit then point). A point whose cells lie in one chunk is finished
    in its task. A point across chunks sends its partial states to one ``groupBy`` (spec 3.5.2), and the two results
    are one frame.

    The cells are shuffled once, to both branches: the parse, the projection and the weights run once, not once a
    branch. A unit that holds both kinds of rows would be read by both branches. It goes to the merge whole instead,
    and is read once, when shuffling its solo points costs less than its read (``_merge_limit``). The route knows
    each unit's solo and seam rows before the shuffle (``counts``, from its mapping pass), so ``_merged_units`` picks
    those units on the driver and their rows are marked not solo: the plan is the same as with no merged unit, with
    no window. A task holds a unit's rows together, so a unit is opened once in a task unless its rows pass the held
    limit (``_stitched``). A folded row (``_N`` identical rows) is read once and its finished rows are repeated
    ``_N`` times at the end. ``widths`` is the measured bytes of the wide carried columns (``_carry_widths``).
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    carry = [f for f in df.schema.fields if _carried(f.name)]
    parts = cfg.parts or max(1, min(len(units), _MAX_PARTITIONS))
    names = _state_names(cfg)
    state_schema = T.StructType(
        [
            *carry,
            T.StructField(_KEY, T.LongType()),
            T.StructField(_KEY2, T.LongType()),
            T.StructField(_STEP, T.IntegerType()),
            *(
                T.StructField(n, _spark_type(k), True)
                for n, k in cfg.dim_columns + cfg.at_columns
            ),
            *(T.StructField(c, T.DoubleType()) for _, _, c in names),
        ]
    )
    merged = _merged_units(
        counts,
        _merge_limit(cfg, state_schema, 4 if cfg.method == "bilinear" else 1, widths),
    )
    if (
        merged
    ):  # their solo rows go to the merge too; before the fan-out a unit is its chunk (with at_cols, its chunk pair)
        df = df.withColumn(_SOLO, F.col(_SOLO) & ~F.col(_UID).isin(merged))
    shuffled = _fan_out(df, cfg.n_slabs).repartition(parts, _UID)

    def read(kind, task, out_schema):
        # The optimizer moves a filter on a plain column below the exchange, which would give each branch its own
        # exchange (and its own run of the parse and weights). A condition that is not deterministic as a whole stays
        # above it, so the one exchange is reused by both. It is always true (a partition id is never negative).
        kept = F.when(F.spark_partition_id() >= 0, kind)
        closure, _ = bounded_closure(
            df.sparkSession,
            cfg.read.access,
            lambda a: task(
                dataclasses.replace(cfg, read=dataclasses.replace(cfg.read, access=a)),
                units,
            ),
        )
        return (
            shuffled.where(kept)
            .sortWithinPartitions(_UID, _KEY, _KEY2)
            .mapInArrow(closure, out_schema)
        )

    solo_schema = T.StructType(
        [
            *carry,
            *(f for f in schema.fields if f.name not in {c.name for c in carry}),
        ]
    )
    solo = read(F.col(_SOLO), _solo_task, solo_schema)
    seam = _merge_seam(
        read(~F.col(_SOLO), _seam_task, state_schema), cfg, carry, solo_schema
    )
    out = solo.unionByName(seam)
    if _N not in df.columns:
        return out
    # a folded row stands for _N identical rows: each has the finished rows of the one that was read
    copy = "__gbx_copy"
    return out.withColumn(
        copy, F.explode(F.sequence(F.lit(1), F.col(_N).cast("int")))
    ).select(*[_q(f.name) for f in schema.fields])


def _bilinear_on_driver(spark, rows, cfg, units, w, schema, labels=None):
    from databricks.labs.gbx.zarr._weighted import (
        MEAN_STATE,
        empty_state,
        finish,
        sample_weighted,
        scatter,
    )

    n_points = len(rows)
    state = {v: empty_state(n_points, cfg.n_steps, MEAN_STATE) for v in cfg.variables}
    for keys, steps, part in sample_weighted(
        cfg, w, n_points, units, "auto", MEAN_STATE
    ):
        for v in cfg.variables:
            scatter(state[v], keys, steps, part[v])
    columns = []
    for v in cfg.variables:
        mean = finish(state[v], "mean")
        values = mean.astype(object)
        values[np.isnan(mean)] = None  # no neighbour had data: NULL
        columns.append(values)
    if cfg.dim_columns:
        dims = pa.RecordBatch.from_arrays(
            _dimension_columns(cfg, 1),
            schema=pa.schema([(n, _TABLE_ARROW[k]) for n, k in cfg.dim_columns]),
        ).to_pylist()
        dim_values = [tuple(d.values()) for d in dims]
    else:  # a store with no other dimension: one step, no dimension column
        dim_values = [()] * cfg.n_steps
    at_values = [lab.to_pylist() for lab in labels or ()]
    n = len(schema.fields) - len(
        cfg.columns
    )  # the points' own columns (rows may trail internal ones)
    out = []
    for i, row in enumerate(rows):
        at = tuple(a[i] for a in at_values)
        for s in range(cfg.n_steps):
            out.append((*row[:n], *dim_values[s], *at, *(c[i, s] for c in columns)))
    return spark.createDataFrame(out, schema)


def _check_key_col(points_df, rows, key_col) -> None:
    """Refuse a ``key_col`` that two points share: it would merge their cells."""
    from pyspark.sql import functions as F

    if rows is not None:
        values = [r[key_col] for r in rows]
        dup = len(set(map(repr, values))) != len(values)
    else:
        dup = bool(
            points_df.groupBy(_q(key_col))
            .count()
            .where(F.col("count") > 1)
            .limit(1)
            .collect()
        )
    if dup:
        raise ValueError(
            f"key_col {key_col!r} is not unique, so points that share a value would be merged. "
            "Fix: pass a column that holds a different value in every row, or drop key_col to key points by their content."
        )


def _has_map(dtype) -> bool:
    from pyspark.sql import types as T

    if isinstance(dtype, T.MapType):
        return True
    if isinstance(dtype, T.ArrayType):
        return _has_map(dtype.elementType)
    if isinstance(dtype, T.StructType):
        return any(_has_map(f.dataType) for f in dtype.fields)
    return False


def _unhashable(dtype) -> bool:
    """Whether Spark cannot hash a value of ``dtype`` even in canonical form (a VARIANT, at any depth)."""
    from pyspark.sql import types as T

    if type(dtype).__name__ == "VariantType":
        return True
    if isinstance(dtype, T.MapType):
        return _unhashable(dtype.keyType) or _unhashable(dtype.valueType)
    if isinstance(dtype, T.ArrayType):
        return _unhashable(dtype.elementType)
    if isinstance(dtype, T.StructType):
        return any(_unhashable(f.dataType) for f in dtype.fields)
    return False


def _canonical(col, dtype):
    """``col`` in a form Spark can hash and that depends on the value alone: a MAP (which ``xxhash64`` refuses, at any
    depth in a STRUCT, an ARRAY or another MAP) becomes its entries as an ARRAY of ``(key, value)`` STRUCTs sorted by
    key, so two maps that differ only in the order they were built hash alike. A column with no map is as it is.
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    if not _has_map(dtype):
        return col
    if isinstance(dtype, T.MapType):
        entries = F.transform(
            F.map_entries(col),
            lambda e: F.struct(
                _canonical(e["key"], dtype.keyType).alias("key"),
                _canonical(e["value"], dtype.valueType).alias("value"),
            ),
        )
        return F.array_sort(entries)
    if isinstance(dtype, T.ArrayType):
        return F.transform(col, lambda x: _canonical(x, dtype.elementType))
    # a STRUCT: rebuilt from its canonical fields, with its own nullness kept (a NULL struct is not a struct of NULLs)
    return F.struct(
        col.isNull().alias("__null"),
        *[_canonical(col[f.name], f.dataType).alias(f.name) for f in dtype.fields],
    )


def _keyed(points_df, key_col):
    """``points_df`` with the point's key in ``_KEY`` and ``_KEY2``: two xxhash64 of the row's content (128 bits, so
    a collision among 1e9 points is not a concern).

    Identical rows are folded into one with a count in ``_N``: the copies of a row are different points, each gets its
    own output rows, but they are read once and the rows repeated at the end, so a row that is repeated millions of
    times costs one row, not a partition. (A rank among the copies would make one task sort them all.) The fold is
    by the hash, so values that hash alike (``0.0`` and ``-0.0``) fold together. A ``key_col`` replaces the content
    (its values are unique: ``_check_key_col``), and nothing is folded. A MAP, at any depth, is hashed as its sorted
    entries (``_canonical``). Nothing depends on the order or partitioning of ``points_df``: a recomputed task, a
    re-read or a shuffle of the same rows gives the same keys and counts.
    """
    from pyspark.sql import functions as F

    if key_col is not None:
        content = [_q(key_col)]
    else:
        for f in points_df.schema.fields:
            if _unhashable(f.dataType):
                raise ValueError(
                    f"column {f.name!r} is {f.dataType.simpleString()}, which Spark cannot hash, so a point cannot "
                    "be keyed by its row. Fix: pass key_col=<a column with a different value in every row>, or "
                    "drop the column."
                )
        content = [_canonical(_q(f.name), f.dataType) for f in points_df.schema.fields]
    out = points_df.withColumn(_KEY, F.xxhash64(F.lit(1), *content)).withColumn(
        _KEY2, F.xxhash64(F.lit(2), *content)
    )
    if key_col is not None:
        return out
    fields = points_df.schema.fields
    return (
        out.groupBy(_KEY, _KEY2)
        .agg(
            *[F.first(_q(f.name)).alias(f.name) for f in fields],
            F.count(F.lit(1)).alias(_N),
        )
        .select(*[_q(f.name) for f in fields], _KEY, _KEY2, _N)
    )


def _sample_bilinear(spark, points_df, geom_col, src, cfg, schema, key_col=None):
    """The weighted sample for ``cfg`` (``method="bilinear"``, or ``at_method="linear"``): the same three routes as
    ``nearest`` (driver, tasks with the driver's mapping, tasks with executors' mapping), over the weighted cells of
    each point (four for bilinear, one for nearest; each once per step an at dimension blends).
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    rows = points_df.limit(_POINT_LIMIT + 1).collect()
    large = len(rows) > _POINT_LIMIT
    if key_col is not None:
        _check_key_col(points_df, None if large else rows, key_col)
    keyed = T.StructType(
        [
            *points_df.schema.fields,
            T.StructField(_KEY, T.LongType()),
            T.StructField(_KEY2, T.LongType()),
        ]
    )
    cells = T.StructType(
        [*keyed.fields, *(T.StructField(n, t) for n, t in _cell_fields(cfg))]
    )
    add_cells = _weights_task(cfg, geom_col)
    if large:
        # more points than the driver collects: executors map them and a first pass over the geometry column
        # alone plans the chunks. A point's key is a hash of its row, so a recomputed or reordered ``points_df``
        # keys every point as before
        wanted = [_at_t(j) for j in range(len(cfg.at.dims) if cfg.at else 0)]
        geoms = points_df.select(geom_col, *wanted)
        geom_cells = T.StructType(
            [
                *geoms.schema.fields,
                *(T.StructField(n, t) for n, t in _cell_fields(cfg)),
            ]
        )
        with _refusals_as_value_errors():
            found = (
                geoms.mapInArrow(add_cells, geom_cells)
                .where(F.col(_UID) >= 0)
                .groupBy(_UID)
                .agg(
                    F.count("*").alias("count"),
                    F.sum(F.col(_SOLO).cast("long")).alias("solo"),
                )
                .collect()
            )
        chunks = sorted(r[_UID] for r in found)
        counts = [(r[_UID], r["solo"], r["count"] - r["solo"]) for r in found]
        slots = _task_slots(spark)
        total, slabs = _split_steps(cfg, len(chunks), slots, _budget_bytes())
        cfg = dataclasses.replace(cfg, slabs=slabs)
        units = _units(src, cfg, chunks)
        cfg = dataclasses.replace(
            cfg,
            parts=_partitions(
                cfg, units, total, sum(r["count"] for r in found) * cfg.n_slabs, slots
            ),
        )
        keyed_df = _keyed(
            points_df, key_col
        )  # raises for a column it cannot hash, before any task runs
        large_cells = T.StructType(
            [
                *keyed_df.schema.fields,
                *(T.StructField(n, t) for n, t in _cell_fields(cfg)),
            ]
        )
        return _bilinear_through_spark(
            keyed_df.mapInArrow(add_cells, large_cells),
            cfg,
            units,
            schema,
            counts,
            _carry_widths(rows, points_df.schema.fields),
        )
    w, labels = _cell_rows(
        cfg,
        [r[geom_col] for r in rows],
        _at_wanted_of(cfg, lambda n: [r[n] for r in rows]),
        cfg.crs,
    )
    chunks = np.unique(w.uid[w.uid >= 0])
    total, slabs = _split_steps(cfg, len(chunks), _task_slots(spark), _budget_bytes())
    if total <= _DRIVER_BYTES and len(rows) * cfg.n_steps <= _DRIVER_ROWS:
        units = _units(src, cfg, chunks)
        return _bilinear_on_driver(spark, rows, cfg, units, w, schema, labels)
    cfg = dataclasses.replace(cfg, slabs=slabs)
    units = _units(src, cfg, chunks)
    cfg = dataclasses.replace(
        cfg,
        parts=_partitions(
            cfg, units, total, w.key.size * cfg.n_slabs, _task_slots(spark)
        ),
    )
    numbered = spark.createDataFrame([(*r, i, 0) for i, r in enumerate(rows)], keyed)
    return _bilinear_through_spark(
        numbered.mapInArrow(add_cells, cells),
        cfg,
        units,
        schema,
        _unit_counts(w.uid, _solo_flags(w.key, w.uid)),
        _carry_widths(rows, points_df.schema.fields),
    )


def gbx_zarr_sample(
    spark,
    points_df,
    source: str,
    *,
    geom_col: str = "geom",
    crs=None,
    variables=None,
    sel=None,
    method: str = "nearest",
    version_as_of=None,
    timestamp_as_of=None,
    access: str = "auto",
    use_zarr_fill_value_as_mask: bool | None = None,
    level=None,
    resolution=None,
    grid_crs=None,
    valid_time=False,
    key_col: str | None = None,
    at_cols: dict | None = None,
    at_method: str | dict = "nearest",
    at_tolerance: dict | None = None,
    version_col: str | None = None,
):
    """Sample a Zarr store at the points of a DataFrame.

    ``points_df`` has a POINT geometry column ``geom_col`` (WKB, EWKB, WKT or EWKT, as
    ``rst_sample`` reads it). ``source`` is the manifest table of a managed or registered
    store or the path of a plain store (``version_as_of`` / ``timestamp_as_of`` pin a table
    read, as in ``gbx_zarr_read``). ``crs`` is the CRS of points that carry no SRID of their
    own (an EWKB/EWKT SRID wins); a point with neither is taken to be in the store's CRS.
    Points are moved to the store's CRS and read at the nearest cell, or blended from the four around them
    (``method="bilinear"``).

    The result has every column of ``points_df``, then a column per dimension of the store
    other than latitude/longitude (``x``/``y``) that ``sel`` leaves in (time as
    ``TIMESTAMP``), then a column per variable, typed as in ``gbx_zarr_read(output="table")``.
    A point is repeated for each selected position of those dimensions, so a time series
    is one point's rows. ``sel`` selects those dimensions by label (as in ``gbx_zarr_read``);
    the points choose the location. ``variables`` defaults to every gridded variable, which
    must share a grid. A point outside the grid (further than half a cell beyond its first or
    last cell), a missing or empty geometry, and a cell equal to the array's fill value or
    ``_FillValue`` / ``missing_value`` (where ``use_zarr_fill_value_as_mask`` applies, as in
    ``gbx_zarr_read``) all give ``NULL``. A point that is not a POINT raises ``ValueError``.

    ``level``, ``resolution`` and ``grid_crs`` (since 0.6.2) are as in ``gbx_zarr_read``: a store
    with GeoZarr multiscales is sampled at its finest level unless one is named, and ``grid_crs``
    gives the CRS of a grid whose store has no ``grid_mapping`` (a store whose ``grid_mapping`` names
    another CRS raises ``ValueError``).

    ``valid_time`` (since 0.6.2) adds a ``valid_time`` column (``TIMESTAMP``: init + lead) of a forecast
    cube, beside its init and lead columns, and ``sel={"valid_time": ...}`` keeps the steps whose valid
    time is the nearest to a time, or in an inclusive slice of times: both as in ``gbx_zarr_read``.

    ``method`` (since 0.6.2 a choice) is ``"nearest"`` (the default: each point reads the cell it lies in, and a
    variable keeps its type) or ``"bilinear"``: each point reads the four cell centres around it, weighted by
    the usual bilinear weights in the store's CRS (a global longitude wraps across its seam). A point within half a
    cell beyond the outermost centres takes the edge cell; further out it is ``NULL``. A neighbour with no data
    (NULL, a masked cell) is dropped and the other weights are renormalised to one; with none left the value is
    ``NULL``. Every numeric variable comes out ``DOUBLE``. A variable with CF ``flag_values`` (categories) raises
    ``ZarrUnsupported``: sample it with ``"nearest"``. Any other ``method`` raises ``ValueError``.
    Written as a Delta table, the sample is the time-series table that SQL reads.

    ``key_col`` (since 0.6.2, ``method="bilinear"`` only) names a column that holds a different value in every
    row. Above 100,000 points a bilinear sample keys each point by a hash of its whole row, so a recomputed,
    re-read or reordered ``points_df`` gives the same result, and copies of one row each get their rows; with
    ``key_col`` the key is that column instead (cheaper on wide rows), and a column with a repeated value raises
    ``ValueError``. The names ``__gbx_*`` are reserved: a ``points_df`` column that starts with them raises
    ``ValueError``.
    ``at_cols`` (since 0.6.2) reads each row at its own label along dimensions that ``sel`` leaves alone: a dict of
    dimension to the ``points_df`` column that holds the label, such as ``{"time": "obs_time"}`` (a moving point, a
    track, a station's observations). A row is read at that label and is **not** repeated for the dimension, so a
    track of N fixes is N rows, and the dimension's column holds the label read (the store's, not the row's: see
    ``linear``). Any dimension but latitude and longitude may be named, and the column is typed to match: a time
    dimension takes a ``TIMESTAMP`` or ``TIMESTAMP_NTZ``, a duration dimension (a forecast lead) an ``INTERVAL DAY TO
    SECOND``, a level or other number a numeric column, a boolean dimension a ``BOOLEAN`` and a text dimension a
    ``STRING``. A ``TIMESTAMP`` is its instant. A ``TIMESTAMP_NTZ`` is read as Spark and Databricks SQL read
    ``CAST(ntz AS TIMESTAMP)``, through ``spark.sql.session.timeZone``, clock changes included: a wall clock that does
    not exist (spring forward) moves on by the gap, and one that occurs twice (fall back) is its first occurrence. (A
    Python ``datetime`` given to ``sel`` is a store label, not a column, and a time without a zone there is UTC.)
    ``at_cols`` and ``sel`` may not both name a dimension.

    ``at_method`` (since 0.6.2) is a method, or a dict of dimension to method, for how a label is placed among the
    store's: ``"nearest"`` (the default; an equal distance goes to the label stored first, as ``sel`` and the spatial
    ``nearest`` take it), ``"previous"`` (the label at or before: an exact label is read as itself), ``"linear"`` (the
    two labels either side, blended by distance; in time and in space together the weights multiply, and a variable
    comes out ``DOUBLE``; the label column is the row's own label) or ``"exact"`` (the label itself, compared in the
    labels' own dtype). A label outside the store's range is read by ``nearest`` as the end label on either side, and
    by ``previous`` as the last label after the range and ``NULL`` before it, unless ``at_tolerance`` refuses it;
    ``linear`` and ``exact`` give ``NULL`` there. ``linear`` needs an order and a
    distance, so it takes time, duration and number dimensions; ``previous`` takes those and not text or boolean
    dimensions (``ValueError``), which take ``exact`` and ``nearest`` (an equal label). With ``linear``, a step that has
    no data (``NaN``, a masked cell) is dropped and the other weights are renormalised to one, as they are for
    ``bilinear``: with both steps empty the value is ``NULL``.

    ``at_tolerance`` (since 0.6.2) is a dict of dimension to the furthest a label may lie from the one read: a time or
    duration as an ISO 8601 duration (``"PT1H"``, ``"P1D"``; a day is 24 hours, and a period of months is refused), a
    number as a number. A row with no label in reach (or a ``NULL`` label) has ``NULL`` for the dimension and for
    every variable. Above 100,000 rows ``points_df`` is read more than once, so it must be deterministic. Refusals
    are a ``ValueError`` that ends in ``Fix:``; a store with repeated or missing labels along an ``at_cols``
    dimension raises ``ZarrError``.

    The sample of a track is the vessel-hour exposure table a SQL warehouse reads: write it with
    ``df.write.clusterBy("mmsi", "obs_time").saveAsTable(...)`` and ask SQL which vessels spent how many hours where
    the variable passes a threshold (for example ships in seas over 6 m, from wave height sampled with
    ``at_method="linear"``, ``method="bilinear"`` and ``version_col``).

    ``version_col`` (since 0.6.2) names a ``BIGINT`` column, added after the variables, that holds the snapshot
    version of the table the sample read (what ``version_as_of`` pinned, or the latest): the version a result
    came from. It is ``NULL`` for a plain-path store, which has no versions. Without it the result has no such column.

    ``access`` is ``"auto"``, ``"fuse"`` or ``"direct"``, as in ``gbx_zarr_read`` (direct
    storage access with Unity Catalog credentials where they can be had). A plain-path store
    is read through its path (FUSE only), so ``"direct"`` raises for it: register the store
    to use direct access.

    Direct access sends short-lived (at most one hour), Volume-scoped credentials to the
    executors. Under memory pressure Spark may write task data, those credentials included,
    to the local disk of the executors and of the driver: turn on local-disk encryption on
    clusters that use direct access. ``access="auto"`` is direct access on dedicated
    compute, where Unity Catalog can issue the credentials, so this applies to the default
    too; ``access="fuse"`` sends no credentials.

    Up to 100,000 points are collected to the driver; if the chunks they lie in are small (a
    few MiB decoded) and the answer is small the driver reads them and returns the result, with
    no Spark job. Otherwise Spark reads each chunk once for all its points, and cuts a chunk
    with many time steps into several tasks so the work fills the available slots. Row order is not
    defined. ``points_df`` is read more than once when it has more than 100,000 points, so
    it must be deterministic.
    """
    if method not in _METHODS:
        raise ValueError(
            f"method={method!r} is not a sampling method. "
            "Fix: pass method='nearest' or method='bilinear'."
        )
    if at_cols is None and (at_method != "nearest" or at_tolerance is not None):
        raise ValueError(
            "at_method and at_tolerance say how at_cols labels are read, and at_cols is not set. "
            "Fix: pass at_cols={<dimension>: <column>}, or drop them."
        )
    check_access(access)
    if access == "direct" and classify_source(source) == "path":
        raise plain_direct_error(source)  # a plain store has no files to reach directly
    check_version_args(version_as_of, timestamp_as_of)
    _check_mask_flag(use_zarr_fill_value_as_mask)
    if geom_col not in points_df.columns:
        raise ValueError(
            f"points_df has no column {geom_col!r} (it has {points_df.columns}). "
            "Fix: pass geom_col=<the geometry column>."
        )
    if key_col is not None and key_col not in points_df.columns:
        raise ValueError(
            f"key_col {key_col!r} is not a column of points_df (it has {points_df.columns}). "
            "Fix: pass key_col=<a column with a different value in every row>, or drop it."
        )
    from pyspark.sql import types as T

    if not isinstance(
        points_df.schema[geom_col].dataType, (T.BinaryType, T.StringType)
    ):
        raise ValueError(
            f"column {geom_col!r} is {points_df.schema[geom_col].dataType.simpleString()}, "
            "not a geometry. Fix: pass WKB/EWKB (BINARY) or WKT/EWKT (STRING) points."
        )
    if crs is not None:
        _resolve(None, crs)
    src, cfg, weighted = _plan_points(
        spark, points_df, source, crs=crs, variables=variables, sel=sel, method=method,
        version_as_of=version_as_of, timestamp_as_of=timestamp_as_of, access=access,
        use_zarr_fill_value_as_mask=use_zarr_fill_value_as_mask, level=level, resolution=resolution,
        grid_crs=grid_crs, valid_time=valid_time, key_col=key_col, at_cols=at_cols, at_method=at_method,
        at_tolerance=at_tolerance,
    )  # fmt: skip
    return _sample_planned(
        spark, points_df, geom_col, src, cfg, weighted, key_col, version_col
    )


def _plan_points(
    spark,
    points_df,
    source,
    *,
    crs,
    variables,
    sel,
    method,
    version_as_of,
    timestamp_as_of,
    access,
    use_zarr_fill_value_as_mask,
    level,
    resolution,
    grid_crs,
    valid_time,
    key_col,
    at_cols,
    at_method,
    at_tolerance,
):
    """``(src, cfg, weighted)``: the source opened and the sample planned (the grid, the dimensions, the variables, the
    ``at_cols`` plan against the schema of ``points_df``), as ``gbx_zarr_sample`` and ``gbx_zarr_sample_lines`` need it.
    ``weighted`` says whether the points are read through weighted cells (bilinear, or a ``linear`` ``at_cols``).
    """
    grid_crs = check_grid_crs(grid_crs)

    kind = classify_source(source)
    src = _open_source(spark, source, kind, version_as_of, timestamp_as_of)
    chosen = resolve_level(src, level, resolution)
    names = _choose_variables(variables, src, level=chosen)
    user_sel = sel
    sel, isel, valid = _cube_selection(
        src,
        names,
        sel,
        None,
        "table",
        True,
        use_zarr_fill_value_as_mask,
        grid_crs=grid_crs,
        valid_time=valid_time,
    )
    cfg = _plan_sample(
        src,
        names,
        sel,
        crs,
        use_zarr_fill_value_as_mask,
        grid_crs,
        chosen,
        isel=isel,
        valid=valid,
        at_args=(
            None
            if at_cols is None
            else (at_cols, at_method, at_tolerance, user_sel, points_df.schema)
        ),
    )
    weighted = method == "bilinear" or (cfg.at is not None and cfg.at.weighted)
    if key_col is not None and not weighted:
        raise ValueError(
            "key_col is used by a weighted sample only (method='bilinear', or an at_method='linear'): it keys a "
            "point's cells. Fix: drop key_col, or pass method='bilinear'."
        )
    if weighted:
        cfg = _check_bilinear(
            src, cfg, "bilinear" if method == "bilinear" else "linear"
        )
    cfg = dataclasses.replace(
        cfg,
        method=method,
        read=dataclasses.replace(cfg.read, access=source_access(spark, src, access)),
    )
    return src, cfg, weighted


def _sample_planned(
    spark,
    points_df,
    geom_col,
    src,
    cfg,
    weighted,
    key_col,
    version_col,
    what="points_df",
):
    """The sample of ``points_df`` under the plan ``cfg`` of ``src`` (``what`` names the frame in a refusal)."""
    if version_col is not None and not (
        isinstance(version_col, str) and version_col.strip()
    ):
        raise ValueError(
            f"version_col={version_col!r} is not a column name. Fix: pass a name such as version_col='zarr_version'."
        )
    taken = [n for n, _ in cfg.columns] + ([version_col] if version_col else [])
    clash = sorted(
        {n for n in taken if n in {*points_df.columns, *_INTERNAL}}
        | ({version_col} & {n for n, _ in cfg.columns})
    )
    work = _with_at_keys(points_df, cfg) if cfg.at is not None else points_df
    used = sorted(c for c in points_df.columns if c.startswith(_RESERVED))
    if used:
        raise ValueError(
            f"{what} has column(s) {used}, whose names are reserved: the sample uses the prefix "
            f"{_RESERVED!r} for its own columns. Fix: rename them in {what}."
        )
    if clash:
        raise ValueError(
            f"{what} already has column(s) {clash}, which the sample adds. "
            f"Fix: rename them in {what}, or sample other variables."
        )
    schema = _spark_schema(points_df, cfg)
    if version_col:
        version = store_version(src)
    if cfg.n_steps == 0:
        out = spark.createDataFrame([], schema)
    elif weighted:
        out = _sample_bilinear(spark, work, geom_col, src, cfg, schema, key_col)
    else:
        out = _sample_nearest(spark, work, geom_col, src, cfg, schema)
    if version_col:
        from pyspark.sql import functions as F

        out = out.withColumn(version_col, F.lit(version).cast("bigint"))
    return out


def _sample_nearest(spark, work, geom_col, src, cfg, schema):
    """The sample that passes values through (``method="nearest"``, no ``at_method="linear"``): ``work`` is
    ``points_df`` with each point's at labels as numbers (``_with_at_keys``), or ``points_df`` itself.
    """
    from pyspark.sql import types as T

    rows = work.limit(_POINT_LIMIT + 1).collect()
    if len(rows) > _POINT_LIMIT:
        return _sample_large(spark, work, geom_col, src, cfg, schema)
    uid, row, col, at = _map_at(
        cfg,
        [r[geom_col] for r in rows],
        _at_wanted_of(cfg, lambda n: [r[n] for r in rows]),
        cfg.crs,
    )
    chunks = np.unique(uid[uid >= 0])
    total, slabs = _split_steps(cfg, len(chunks), _task_slots(spark), _budget_bytes())
    if total <= _DRIVER_BYTES and len(rows) * cfg.n_steps <= _DRIVER_ROWS:
        units = _units(src, cfg, chunks)
        return _sample_on_driver(spark, rows, cfg, units, (uid, row, col, at), schema)
    cfg = dataclasses.replace(cfg, slabs=slabs)
    units = _units(src, cfg, chunks)
    cfg = dataclasses.replace(
        cfg,
        parts=_partitions(
            cfg, units, total, len(rows) * cfg.n_slabs, _task_slots(spark)
        ),
    )
    fields = _map_fields(cfg)
    extra = [] if at is None else [[int(v) for v in a] for a in at]
    mapped = spark.createDataFrame(
        [
            (*r, int(u), int(a), int(b), *(e for e in (extra[i] if extra else ())))
            for i, (r, u, a, b) in enumerate(zip(rows, uid, row, col))
        ],
        T.StructType([*work.schema.fields, *(T.StructField(n, t) for n, t in fields)]),
    )
    return _through_spark(mapped, cfg, units, schema)


def _sample_on_driver(spark, rows, cfg, units, mapped, schema):
    """``mapped`` is ``(uid, row, col, at)``; ``rows`` are the collected rows of ``points_df``, which may carry
    trailing internal columns (``__gbx_t<j>``) that the output drops."""
    out = []
    n = len(schema.fields) - len(cfg.columns)  # the points' own columns
    uid, row, col, at = mapped
    for point, extra in _sample_points(cfg, units, uid, row, col, "auto", at=at):
        for i, values in zip(point.tolist(), extra.to_pylist()):
            out.append((i, (*rows[i][:n], *values.values())))
    out.sort(key=lambda item: item[0])  # stable: a point's rows stay in step order
    return spark.createDataFrame([values for _, values in out], schema)


def _sample_large(spark, points_df, geom_col, src, cfg, schema):
    """More points than the driver collects: executors map them, and the driver plans the
    chunks from a first pass over the geometry column alone (and the label columns, with ``at_cols``).
    """
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    fields = _map_fields(cfg)
    add_cells = _map_task(cfg, geom_col)

    def mapped_schema(df):
        return T.StructType(
            [*df.schema.fields, *(T.StructField(n, t) for n, t in fields)]
        )

    wanted = [_at_t(j) for j in range(len(cfg.at.dims) if cfg.at else 0)]
    geoms = points_df.select(geom_col, *wanted)
    with _refusals_as_value_errors():
        found = (
            geoms.mapInArrow(add_cells, mapped_schema(geoms))
            .where(F.col(_UID) >= 0)
            .groupBy(_UID)
            .count()
            .collect()
        )
    chunks = sorted(r[_UID] for r in found)
    slots = _task_slots(points_df.sparkSession)
    total, slabs = _split_steps(cfg, len(chunks), slots, _budget_bytes())
    cfg = dataclasses.replace(cfg, slabs=slabs)
    units = _units(src, cfg, chunks)
    cfg = dataclasses.replace(
        cfg,
        parts=_partitions(
            cfg, units, total, sum(r["count"] for r in found) * cfg.n_slabs, slots
        ),
    )
    mapped = points_df.mapInArrow(add_cells, mapped_schema(points_df))
    return _through_spark(mapped, cfg, units, schema)
