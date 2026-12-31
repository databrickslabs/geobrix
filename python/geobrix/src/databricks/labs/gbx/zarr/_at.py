"""Per-row labels to positions and weights: the planning half of ``gbx_zarr_sample(at_cols=...)``.

A moving point (a ship, a drifting buoy, a field's harvest date) is read at its own label along a dimension, not at
every step of it. ``positions`` turns each row's wanted label into the stored positions to read and the weights that
blend them; ``check_at`` is the argument check; ``AtDim`` and ``AtPlan`` carry one dimension's labels and the plan the
sampler needs (the unit a row belongs to, the positions it reads).

The methods, for a row that wants label ``t`` of the sorted labels ``s``:

- ``nearest``: the label closest to ``t``; a tie goes to the label stored first (the lowest stored index), as ``sel`` and
  the spatial ``nearest`` take it: the lower label on an axis stored upwards, the higher on one stored downwards (a
  pressure level). Before the first label or after the last it is that end label, unless ``at_tolerance`` refuses it.
- ``previous``: the last label at or before ``t``. A label equal to ``t`` wins (at or before). Before the first label
  there is none, so the row is not ok.
- ``exact``: the label equal to ``t``, else the row is not ok. The comparison is in the labels' own dtype, so a
  ``float32`` label matches the ``DOUBLE`` that was rounded from it.
- ``linear``: the two labels either side of ``t``, weighted by distance (``w1`` is the weight of the later one). A ``t``
  outside the first and last label is not ok. The label of the output row is ``t`` itself.

``at_tolerance`` is the largest gap from ``t`` to the label read (to the nearer of the two for ``linear``); a row beyond
it is not ok, which is NULL in the output as a point outside the grid is, never an error.

since: 0.6.2

RUST-REVISIT: NO CANDIDATE (the numpy form of the label search and the weights). The label search is one
``searchsorted`` over the labels of a batch and the weights are a few vector operations: the kernel is about 0.01% of
a local sample (MEASURED, 20,000 rows; the register's moving-point row records the numbers and the script).
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass, field

import numpy as np

from databricks.labs.gbx.zarr.errors import ZarrError

__all__ = ["AT_METHODS", "AtDim", "AtPlan", "Labels", "check_at", "positions"]

AT_METHODS = ("nearest", "previous", "linear", "exact")


# --- labels and positions ----------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Labels:
    """The labels of one dimension, sorted once: ``order`` maps a sorted index back to the stored position."""

    sorted: np.ndarray
    order: np.ndarray

    @staticmethod
    def of(labels: np.ndarray, name: str = "the dimension") -> "Labels":
        """Sort ``labels`` (stored order, any direction). Repeated or missing labels are refused: a label would no
        longer name one step."""
        labels = np.asarray(labels)
        if labels.dtype.kind == "f" and np.isnan(labels).any():
            raise ZarrError(
                f"{name} has missing labels, so a row's label cannot be placed among them.",
                fix="select the dimension's steps with sel, or write the missing labels",
            )
        order = np.argsort(labels, kind="stable")
        s = labels[order]
        if s.size > 1 and bool((s[1:] == s[:-1]).any()):
            raise ZarrError(
                f"{name} has repeated labels, so one label does not name one step.",
                fix="make the labels unique, or select the steps you want with sel or isel",
            )
        return Labels(s, order)


def positions(
    labels,
    wanted: np.ndarray,
    method: str,
    tolerance,
    valid: np.ndarray | None = None,
) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """``(i0, i1, w1, ok)`` for each wanted label: the stored positions to read, the weight of ``i1`` (0 when one
    step), and whether the row has a label at all.

    ``labels`` is the dimension's labels in stored order (or a prepared ``Labels``), as numbers: microseconds for
    time, the numbers for a numeric dimension, the label indices for text. ``wanted`` is in the same form. A row that
    is not ok has valid positions (so a caller may gather), but its values are not to be used. ``valid`` marks the rows
    whose wanted label is present; a NaN of a float ``wanted`` is missing too.
    """
    if method not in AT_METHODS:
        raise ValueError(
            f"at_method={method!r} is not a method. Fix: use one of {', '.join(AT_METHODS)}."
        )
    lab = labels if isinstance(labels, Labels) else Labels.of(labels)
    s, order = lab.sorted, lab.order
    wanted = np.asarray(wanted)
    present = np.ones(wanted.shape, bool) if valid is None else np.asarray(valid, bool)
    if wanted.dtype.kind == "f":
        present = present & ~np.isnan(wanted)
    if (
        method == "exact" and s.dtype.kind == "f" and wanted.dtype.kind == "f"
    ):  # equal in the labels' dtype: float32 labels, a DOUBLE wanted
        wanted = wanted.astype(s.dtype)
    zero = np.zeros(wanted.shape)
    if s.size == 0:
        none = np.zeros(wanted.shape, np.int64)
        return none, none, zero, np.zeros(wanted.shape, bool)
    j = np.searchsorted(s, wanted, side="right")  # the first label above the wanted one
    prev = np.clip(j - 1, 0, s.size - 1)
    nxt = np.clip(j, 0, s.size - 1)
    if method == "previous":
        i0, i1, w1 = prev, prev, zero
        ok = j > 0
    elif method == "exact":
        i0, i1, w1 = prev, prev, zero
        ok = (j > 0) & (s[prev] == wanted)
    elif method == "nearest":
        before, after = np.abs(wanted - s[prev]), np.abs(s[nxt] - wanted)
        first = np.where(
            order[prev] <= order[nxt], prev, nxt
        )  # a tie: the label stored first
        i0 = np.where(before < after, prev, np.where(after < before, nxt, first))
        i1, w1 = i0, zero
        ok = np.ones(wanted.shape, bool)
    else:  # linear
        ok = (wanted >= s[0]) & (wanted <= s[-1])
        i0 = prev
        i1 = np.where(s[prev] == wanted, prev, nxt)
        span = (s[i1] - s[i0]).astype(np.float64)
        w1 = np.where(
            span > 0,
            (wanted - s[i0]).astype(np.float64) / np.where(span > 0, span, 1.0),
            0.0,
        )
    if tolerance is not None:
        gap = np.minimum(np.abs(wanted - s[i0]), np.abs(wanted - s[i1]))
        ok = ok & (gap <= tolerance)
    return order[i0], order[i1], w1, ok & present


# --- the argument check ------------------------------------------------------------------------------------------


def _type_name(dt) -> str:
    return dt.simpleString().upper()


def _tolerance(dim: str, kind: str, value):
    """One dimension's ``at_tolerance`` as microseconds (time, duration) or a float (numbers)."""
    from databricks.labs.gbx.tiles._time import parse_duration, parse_period

    if kind in ("timestamp", "duration"):
        if isinstance(value, bool) or isinstance(value, (int, float)):
            what = "a time dimension" if kind == "timestamp" else "a duration dimension"
            raise ValueError(
                f"at_tolerance for {dim!r} is {value!r}, and {dim} is {what}. "
                "Fix: pass an ISO 8601 duration such as 'PT1H' or 'P1D'."
            )
        try:
            if isinstance(value, _dt.timedelta):
                micros = parse_duration(value)
                if micros <= 0:
                    raise ValueError(
                        "a tolerance of zero allows no label but an equal one"
                    )
                return micros
            period = parse_period(value)
        except ValueError as e:
            why = str(e).split(" Fix:")[0].rstrip(".")
            raise ValueError(
                f"at_tolerance for {dim!r}: {why}. Fix: pass an ISO 8601 duration such as 'PT1H' or 'P1D'."
            ) from None
        if period.months:
            raise ValueError(
                f"at_tolerance for {dim!r} is {period.iso()}, in calendar months, which have no fixed length. "
                "Fix: pass days or hours, such as 'P30D' or 'PT720H'."
            )
        return int(period.micros)
    if isinstance(value, bool) or not isinstance(
        value, (int, float, np.integer, np.floating)
    ):
        raise ValueError(
            f"at_tolerance for {dim!r} is {value!r}, and {dim} holds numbers. Fix: pass a number."
        )
    value = float(value)
    if not np.isfinite(value) or value < 0:
        raise ValueError(
            f"at_tolerance for {dim!r} is {value!r}. Fix: pass a finite number of zero or more."
        )
    return value


def _check_column(dim: str, col, kind: str, fields: dict) -> None:
    """Refuse a column that cannot hold the labels of ``dim`` (a table column of ``kind``)."""
    from pyspark.sql import types as T

    if not isinstance(col, str):
        raise ValueError(
            f"at_cols[{dim!r}] is {col!r}, not a column name. Fix: pass the name of a column of points_df."
        )
    if col not in fields:
        raise ValueError(
            f"at_cols[{dim!r}] names column {col!r}, which points_df does not have (it has {list(fields)}). "
            "Fix: pass the column that holds each row's label."
        )
    have = fields[col]
    if kind == "timestamp":
        good = isinstance(have, (T.TimestampType, T.TimestampNTZType))
        what, fix = "a time dimension", f"cast it, e.g. to_timestamp({col})"
    elif kind == "string":
        good = isinstance(have, T.StringType)
        what, fix = (
            "a dimension of text labels",
            f"cast it to STRING, e.g. CAST({col} AS STRING)",
        )
    elif kind == "duration":
        good = isinstance(have, T.DayTimeIntervalType)
        what, fix = (
            "a duration dimension (a lead time)",
            f"cast it, e.g. to INTERVAL DAY TO SECOND (INTERVAL '6' HOUR) for {col}",
        )
    elif kind == "boolean":
        good = isinstance(have, T.BooleanType)
        what, fix = "a boolean dimension", f"cast it, e.g. CAST({col} AS BOOLEAN)"
    else:
        good = isinstance(have, T.NumericType) and not isinstance(have, T.DecimalType)
        what, fix = "a numeric dimension", f"cast it, e.g. CAST({col} AS DOUBLE)"
    if not good:
        raise ValueError(
            f"{col} is {_type_name(have)}, and {dim} is {what}. Fix: {fix}."
        )


def _check_methods(at_method, at_cols, kinds) -> dict:
    if at_method is None:
        at_method = "nearest"
    if isinstance(at_method, str):
        methods = {d: at_method for d in at_cols}
    elif isinstance(at_method, dict):
        extra = [d for d in at_method if d not in at_cols]
        if extra:
            raise ValueError(
                f"at_method names {extra}, which at_cols does not. Fix: name only the dimensions in at_cols."
            )
        methods = {d: at_method.get(d, "nearest") for d in at_cols}
    else:
        raise ValueError(
            "at_method is a method name or a dict of dimension to method. "
            f"Fix: pass one of {', '.join(AT_METHODS)}."
        )
    for dim, m in methods.items():
        if m not in AT_METHODS:
            raise ValueError(
                f"at_method={m!r} is not a method. Fix: use one of {', '.join(AT_METHODS)}."
            )
        if kinds[dim] == "string":
            if m in ("linear", "previous"):
                raise ValueError(
                    f"at_method={m!r} needs an order, and {dim} has text labels. "
                    "Fix: use at_method='exact' or 'nearest'."
                )
            methods[dim] = "exact"
        elif kinds[dim] == "boolean" and m in ("linear", "previous"):
            raise ValueError(
                f"at_method={m!r} needs an order, and {dim} holds booleans. "
                "Fix: use at_method='exact' or 'nearest'."
            )
    return methods


def _check_tolerances(at_tolerance, at_cols, kinds) -> dict:
    tol = {d: None for d in at_cols}
    if at_tolerance is None:
        return tol
    if not isinstance(at_tolerance, dict):
        raise ValueError(
            "at_tolerance is a dict of dimension to the largest gap, such as {'time': 'PT1H'}. "
            "Fix: pass the dimensions and their tolerances."
        )
    extra = [d for d in at_tolerance if d not in at_cols]
    if extra:
        raise ValueError(
            f"at_tolerance names {extra}, which at_cols does not. Fix: name only the dimensions in at_cols."
        )
    for dim, value in at_tolerance.items():
        if kinds[dim] in ("string", "boolean"):
            what = "text labels have" if kinds[dim] == "string" else "booleans have"
            raise ValueError(
                f"at_tolerance for {dim!r}: {what} no distance. Fix: drop it; the label must be equal."
            )
        tol[dim] = _tolerance(dim, kinds[dim], value)
    return tol


def check_at(at_cols, at_method, at_tolerance, sel, dims, kinds, df_schema):
    """``(cols, methods, tolerances)`` per dimension: the normalised ``at_cols``, ``at_method`` and ``at_tolerance``.

    ``dims`` are the dimensions a row may be read along (the store's others than latitude and longitude), ``kinds``
    the table-column kind of each (``timestamp``, ``double``, ``string``, ...), ``sel`` the caller's ``sel`` and
    ``df_schema`` the schema of the points. Every refusal is a ``ValueError`` ending in a ``Fix:``. A text dimension
    takes ``exact`` only (a label is equal or it is not), so ``nearest`` reads as ``exact`` there; ``previous`` and
    ``linear`` have no order to use and are refused. A boolean dimension takes ``exact`` and ``nearest`` and no
    tolerance. A duration dimension (a lead time) takes all four, the tolerance an ISO 8601 duration.
    """
    if not isinstance(at_cols, dict) or not at_cols:
        raise ValueError(
            "at_cols is a dict of dimension to column, such as {'time': 'obs_time'}. "
            "Fix: pass the dimensions and the columns that hold each row's label."
        )
    shown = ", ".join(repr(d) for d in dims) or "none"
    fields = {f.name: f.dataType for f in df_schema.fields}
    for dim, col in at_cols.items():
        if dim not in dims:
            raise ValueError(
                f"at_cols names {dim!r}, which is not a dimension the points leave open (it has {shown}). "
                "Fix: name one of those; the points choose latitude and longitude."
            )
        if dim in (sel or {}):
            raise ValueError(
                f"at_cols and sel both select {dim}. Fix: pick the dimension with one of them."
            )
        _check_column(dim, col, kinds[dim], fields)
    methods = _check_methods(at_method, at_cols, kinds)
    return dict(at_cols), methods, _check_tolerances(at_tolerance, at_cols, kinds)


# --- the plan the sampler carries --------------------------------------------------------------------------------


@dataclass
class AtDim:
    """One ``at_cols`` dimension, as a sampling task needs it (it travels in the task's closure)."""

    dim: str
    col: str  # the points_df column that holds each row's label
    pos: int  # the dimension's position among the arrays' dimensions
    kind: str  # "time" | "duration" | "number" | "text" | "bool"
    method: str
    tolerance: object  # microseconds, a float, or None
    labels: Labels  # the dimension's labels as numbers (microseconds for time, the numbers, the text's indices)
    chunk: int  # the reference array's chunk length along the dimension
    n_chunks: int
    names: np.ndarray | None = None  # text labels (an object array), else None
    out_kind: str = "timestamp"  # the column kind of the output
    path: str | None = (
        None  # the dimension's coordinate array (its labels are read from the span of that path)
    )

    @property
    def linear(self) -> bool:
        return self.method == "linear"


@dataclass
class AtRows:
    """Per point: for each at dimension the positions ``(i0, i1)``, the weight ``w1`` of ``i1``, and the point's ``ok``."""

    i0: np.ndarray  # (n_points, n_dims) int64
    i1: np.ndarray
    w1: np.ndarray  # (n_points, n_dims) float64
    ok: np.ndarray  # (n_points,) bool: every dimension has a label for this point


@dataclass
class AtPlan:
    """The ``at_cols`` dimensions of a sample, in the order of the arrays' dimensions."""

    dims: tuple[AtDim, ...]
    n: int = field(
        init=False
    )  # units along the at dimensions: the product of their chunk counts

    def __post_init__(self):
        self.n = int(np.prod([d.n_chunks for d in self.dims])) if self.dims else 1

    @property
    def weighted(self) -> bool:
        """Whether a row reads more than one step along some dimension (it blends them, so values are DOUBLE)."""
        return any(d.linear for d in self.dims)

    def positions(self, wanted: list[tuple[np.ndarray, np.ndarray]]) -> AtRows:
        """``AtRows`` of the rows whose label along dimension ``j`` is ``wanted[j] = (values, present)``."""
        n = len(wanted[0][0]) if wanted else 0
        shape = (n, len(self.dims))
        i0, i1 = np.zeros(shape, np.int64), np.zeros(shape, np.int64)
        w1, ok = np.zeros(shape), np.ones(n, bool)
        for j, (d, (values, present)) in enumerate(zip(self.dims, wanted)):
            a, b, w, o = positions(d.labels, values, d.method, d.tolerance, present)
            i0[:, j], i1[:, j], w1[:, j] = a, b, w
            ok &= o
        return AtRows(i0, i1, w1, ok)

    def chunk_of(self, pos: np.ndarray) -> np.ndarray:
        """The unit number along the at dimensions of the stored positions ``pos`` (``(n, n_dims)``)."""
        out = np.zeros(pos.shape[0], np.int64)
        for j, d in enumerate(self.dims):
            out = out * d.n_chunks + pos[:, j] // d.chunk
        return out

    def ranges(self, unit: int) -> list[tuple[int, int]]:
        """``(start, stop)`` along each at dimension of the chunks of unit number ``unit`` along the at dimensions."""
        out = []
        for d in reversed(self.dims):
            unit, c = divmod(int(unit), d.n_chunks)
            out.append((c * d.chunk, (c + 1) * d.chunk))
        return out[::-1]

    def combinations(self, rows: AtRows) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """``(point, pos, weight)`` of every step a point reads: ``2 ** n_linear`` at most a point, the product of the
        dimensions' weights (``1 - w1`` for the earlier step, ``w1`` for the later one). A step of weight 0 is
        dropped, so a dimension that is not ``linear`` (or a label on a step) contributes one step. The rows come
        grouped by point, in point order. A point that is not ok has no step."""
        n, k = rows.i0.shape
        choose = [
            np.array([False, True]) if d.linear else np.array([False])
            for d in self.dims
        ]
        points, poss, weights = [], [], []
        grid = np.stack(
            np.meshgrid(*[np.arange(c.size) for c in choose], indexing="ij"), axis=-1
        ).reshape(-1, k)
        for combo in grid:
            pos = np.empty((n, k), np.int64)
            w = np.ones(n)
            for j, c in enumerate(combo):
                later = choose[j][c]
                pos[:, j] = rows.i1[:, j] if later else rows.i0[:, j]
                w = w * (
                    rows.w1[:, j]
                    if later
                    else (1.0 - rows.w1[:, j] if self.dims[j].linear else 1.0)
                )
            keep = rows.ok & (w > 0)
            idx = np.flatnonzero(keep)
            points.append(idx)
            poss.append(pos[idx])
            weights.append(w[idx])
        point = np.concatenate(points)
        order = np.argsort(
            point, kind="stable"
        )  # grouped by point, the combinations of one point in order
        return (
            point[order],
            np.concatenate(poss)[order],
            np.concatenate(weights)[order],
        )
