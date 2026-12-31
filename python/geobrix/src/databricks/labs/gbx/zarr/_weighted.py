"""The weighted-cell core: rows of ``(key, row, col, weight)`` read from a Zarr grid and folded to one answer per key.

Every sampling form that reads more than one cell for an input row reduces to the same shape. A bilinear point is
four weighted cells, a polygon is the cells it touches, each weighted by its area share. The rows are planned into
units as points are (``uid``: the number of the chunk that holds ``(row, col)``), read by ``_sample._sample_points``
(one read per chunk, dense boxes, time slabs) and folded here:

- ``partials`` folds the values read for some rows into a *partial state* per ``(key, step)``: ``sum_wv``, ``sum_w``,
  ``sum_w_all``, ``min``, ``max`` and ``count``. A cell with no data (NaN) adds to ``sum_w_all`` only, so
  ``coverage`` says how much of a key's weight had data.
- ``merge`` combines partial states of the same shape: sums add, ``min`` and ``max`` reduce. It is associative and
  order independent (up to the rounding of float sums), so a key whose cells lie in several chunks, tasks or
  batches gives the one-pass answer however the rows were cut.
- ``finish`` turns a state into one statistic. Where a key has no data (``sum_w == 0``) the statistic is NaN, and the
  caller writes NULL.

``sample_weighted`` is the reader: it yields partial states per read batch, so a driver merges them in memory and a
Spark stage shuffles only the states of keys that span batches.

since: 0.6.2
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from dataclasses import dataclass

import numpy as np

__all__ = [
    "MEAN_STATE",
    "STATE",
    "STATS",
    "Weighted",
    "empty_state",
    "finish",
    "merge",
    "partials",
    "sample_weighted",
    "scatter",
]

STATE = ("sum_wv", "sum_w", "sum_w_all", "min", "max", "count")
MEAN_STATE = (
    "sum_wv",
    "sum_w",
)  # all a ``mean`` needs; a caller that wants only it folds only these
STATS = ("mean", "min", "max", "sum", "count", "coverage")
_SUMS = ("sum_wv", "sum_w", "sum_w_all", "count")


@dataclass
class Weighted:
    """Weighted cells: row ``i`` says that the input row ``key[i]`` reads grid cell ``(row[i], col[i])`` with
    ``weight[i]``. ``uid`` is the unit key ``_sample._sample_points`` groups by: the chunk number of the cell (with
    time slabs, ``chunk * n_slabs + slab``; along ``at_cols`` dimensions ``chunk * cfg.n_at + the at chunk``); negative
    for a row with no cell, which reads nothing. ``at`` is the position the row reads along each ``at_cols`` dimension.
    """

    key: np.ndarray  # int64: the input row each weighted cell belongs to
    row: np.ndarray  # int32 grid row
    col: np.ndarray  # int32 grid column
    weight: np.ndarray  # float64
    uid: np.ndarray  # int64 chunk number; negative = no cell
    # (n, k) int64: the stored position along each ``at_cols`` dimension this row reads (``cfg.at``), else None
    at: np.ndarray | None = None


def _bincount2(key: np.ndarray, m: np.ndarray, n: int) -> np.ndarray:
    """``out[k, s] = m[key == k, s].sum()``: one ``bincount`` over ``(key, step)``."""
    s = m.shape[1]
    flat = (key[:, None] * s + np.arange(s)).ravel()
    return np.bincount(flat, weights=m.ravel(), minlength=n * s).reshape(n, s)


def _reduce_at(
    ufunc, key: np.ndarray, m: np.ndarray, n: int, init: float
) -> np.ndarray:
    """``out[k, s] = ufunc.reduce(m[key == k, s])`` (``init`` for a key with no row): sort by key, one ``reduceat``."""
    out = np.full((n, m.shape[1]), init)
    if not key.size:
        return out
    order = np.argsort(key, kind="stable")
    ks = key[order]
    starts = np.flatnonzero(np.concatenate([[True], ks[1:] != ks[:-1]]))
    out[ks[starts]] = ufunc.reduceat(m[order], starts, axis=0)
    return out


# RUST-REVISIT: TRACK (low). The numpy fold (one flat bincount per field, reduceat for min/max) is about a fifth of
# a local sample, 15-26% (MEASURED against a no-op read floor; the register row "Bilinear weights, the weighted-cell fold and
# gather" records the numbers and the script that re-runs them). Rust can win only on that share.
def partials(
    values: np.ndarray, w: Weighted, n_keys: int, fields: tuple[str, ...] = STATE
) -> dict[str, np.ndarray]:
    """The partial state of ``values`` (``(n_rows, n_steps)``, NaN for no data) per key and step.

    ``w.key`` holds ``0 .. n_keys - 1``. Every array of the result is ``(n_keys, n_steps)`` float64: a state is a
    plain dict, so it ships as Arrow columns and merges with ``merge``. A row with weight 0 touches nothing
    (not ``count``, ``min`` or ``max``). ``fields`` (default all of ``STATE``) names the fields to fold:
    ``min`` and ``max`` cost most, and a caller that finishes only a ``mean`` passes ``MEAN_STATE``.
    """
    v = np.asarray(values, dtype=np.float64)
    if v.ndim == 1:
        v = v[:, None]
    key = np.asarray(w.key, dtype=np.int64)
    if v.shape[0] != key.size:
        raise ValueError(
            f"values has {v.shape[0]} rows but the weights have {key.size}. "
            "Fix: pass one row of values per weighted cell."
        )
    if key.size and (key.min() < 0 or key.max() >= n_keys):
        raise ValueError(
            f"a key lies outside 0..{n_keys - 1}. Fix: number the keys from 0 and pass n_keys as their count."
        )
    unknown = [f for f in fields if f not in STATE]
    if unknown:
        raise ValueError(
            f"unknown state field(s) {unknown}. Fix: use fields from {STATE}."
        )
    ok = ~np.isnan(v)
    ww = np.broadcast_to(np.asarray(w.weight, dtype=np.float64)[:, None], v.shape)
    live = ok & (ww > 0)
    fold = {
        "sum_wv": lambda: _bincount2(
            key, np.where(ok, ww * np.nan_to_num(v), 0.0), n_keys
        ),
        "sum_w": lambda: _bincount2(key, np.where(ok, ww, 0.0), n_keys),
        "sum_w_all": lambda: _bincount2(key, ww, n_keys),
        "min": lambda: _reduce_at(
            np.minimum, key, np.where(live, v, np.inf), n_keys, np.inf
        ),
        "max": lambda: _reduce_at(
            np.maximum, key, np.where(live, v, -np.inf), n_keys, -np.inf
        ),
        "count": lambda: _bincount2(key, live.astype(np.float64), n_keys),
    }
    return {f: fold[f]() for f in STATE if f in fields}


def merge(parts: list[Mapping[str, np.ndarray]]) -> dict[str, np.ndarray]:
    """One state from several of the same shape and fields: sums add, ``min`` of ``min``, ``max`` of ``max``."""
    if not parts:
        raise ValueError(
            "merge needs at least one state. Fix: pass the states of the parts to merge."
        )
    fields = [k for k in STATE if k in parts[0]]
    for p in parts[1:]:
        if [k for k in STATE if k in p] != fields:
            raise ValueError(
                f"merge got states with different fields ({fields} and {[k for k in STATE if k in p]}). "
                "Fix: fold every part with the same fields."
            )
    out = {k: np.array(parts[0][k], dtype=np.float64) for k in fields}
    for p in parts[1:]:
        for k in fields:
            out[k] = (
                np.minimum(out[k], p[k])
                if k == "min"
                else np.maximum(out[k], p[k]) if k == "max" else out[k] + p[k]
            )
    return out


_INIT = {
    "sum_wv": 0.0,
    "sum_w": 0.0,
    "sum_w_all": 0.0,
    "count": 0.0,
    "min": np.inf,
    "max": -np.inf,
}


def empty_state(
    n_keys: int, n_steps: int, fields: tuple[str, ...] = STATE
) -> dict[str, np.ndarray]:
    """The state of ``n_keys`` keys that have read nothing: the identity of ``merge``."""
    return {k: np.full((n_keys, n_steps), _INIT[k]) for k in STATE if k in fields}


def scatter(
    into: dict[str, np.ndarray],
    keys: np.ndarray,
    steps: np.ndarray,
    part: Mapping[str, np.ndarray],
) -> None:
    """Merge the state ``part`` of ``(keys, steps)`` (distinct each, as ``sample_weighted`` yields them) into the
    ``(n_keys, n_steps)`` state ``into``, in place: ``merge`` for a part that covers some of the keys and steps.
    """
    at = np.ix_(keys, steps)
    for k in into:
        if k == "min":
            into[k][at] = np.minimum(into[k][at], part[k])
        elif k == "max":
            into[k][at] = np.maximum(into[k][at], part[k])
        else:
            into[k][at] += part[k]


_NEEDS = {
    "mean": ("sum_wv", "sum_w"),
    "sum": ("sum_wv", "sum_w"),
    "min": ("min", "count", "sum_w"),
    "max": ("max", "count", "sum_w"),
    "count": ("count",),
    "coverage": ("sum_w", "sum_w_all"),
}


def finish(state: Mapping[str, np.ndarray], stat: str) -> np.ndarray:
    """One statistic of a state, ``(n_keys, n_steps)``.

    ``mean`` is ``sum_wv / sum_w``; ``sum`` is ``sum_wv``; ``min`` and ``max`` run over cells with data and weight;
    all are NaN where the key has no data (``sum_w == 0``). ``count`` is ``int64`` (0 where none). ``coverage`` is
    ``sum_w / sum_w_all``, the share of the key's weight that had data, in [0, 1]: 0 where all of it had none, NaN
    only where the key has no weight at all.
    """
    if stat not in STATS:
        raise ValueError(
            f"stat={stat!r} is not a statistic. Fix: use one of {', '.join(STATS)}."
        )
    missing = [f for f in _NEEDS[stat] if f not in state]
    if missing:
        raise ValueError(
            f"stat={stat!r} needs state field(s) {missing}, which were not folded. "
            f"Fix: fold with fields that include {list(_NEEDS[stat])}."
        )
    if stat == "count":
        return np.rint(np.asarray(state["count"])).astype(np.int64)
    sum_w = np.asarray(state["sum_w"])
    if stat == "coverage":
        total = np.asarray(state["sum_w_all"])
        share = np.divide(
            sum_w, total, out=np.full(total.shape, np.nan), where=total > 0
        )
        return np.clip(share, 0.0, 1.0)
    nodata = ~(sum_w > 0)
    if stat == "mean":
        out = np.divide(
            np.asarray(state["sum_wv"]),
            sum_w,
            out=np.full(sum_w.shape, np.nan),
            where=~nodata,
        )
    elif stat == "sum":
        out = np.array(state["sum_wv"], dtype=np.float64)
    else:
        out = np.array(state[stat], dtype=np.float64)
        out[np.asarray(state["count"]) == 0] = np.nan
    out[nodata] = np.nan
    return out


def _values_of(column, rows: int, steps: int) -> np.ndarray:
    """An Arrow column of one variable as ``(rows, steps)`` float64; NULL (a masked cell) is NaN."""
    import pyarrow as pa

    return (
        column.cast(pa.float64())
        .fill_null(np.nan)
        .to_numpy(zero_copy_only=False)
        .reshape(rows, steps)
    )


def sample_weighted(
    cfg,
    w: Weighted,
    n_keys: int | None,
    units: Mapping[int, str],
    engine: str,
    fields: tuple[str, ...] = STATE,
    second: np.ndarray | None = None,
    whole: bool = True,
) -> Iterator[tuple[np.ndarray, np.ndarray, dict[str, dict[str, np.ndarray]]]]:
    """Read the cells of ``w`` and fold each read batch to partial state.

    The rows go through ``_sample._sample_points`` (which groups them by ``w.uid``, opens each chunk once and gathers
    from a dense box when the cells are dense, and cuts its batches between keys, never inside one). It yields ``(keys, steps, state)`` per batch: ``keys`` the distinct
    ``w.key`` values of the batch (sorted), ``steps`` the columns of ``cfg.steps`` it read (a time slab, or all),
    and ``state[variable]`` the ``partials`` of that variable, ``(len(keys), len(steps))`` per field. A key whose
    cells lie in several batches (several chunks) appears in several yields: ``merge`` them (a driver scatters
    them into its arrays, a Spark stage groups them by ``(key, step)``).

    ``n_keys`` is the count of keys when they are ``0 .. n_keys - 1`` (checked), or ``None`` for any int64 keys
    (a Spark task sees the keys of its own partition only). ``fields`` is as in ``partials``. A row with no cell (negative ``uid``) reads nothing: its
    state is no data.

    ``second`` (since 0.6.2; one weight per row of ``w``) is folded as well: ``state[variable]["sum_fv"]`` is the
    ``sum_wv`` of the same values under that weight (a zone's ``sum`` weighs a cell by its covered share alone, while
    ``mean`` weighs it by area). ``whole=False`` (since 0.6.2) lets a read batch cut inside a key, which keeps a
    key of very many cells from becoming one huge batch; the pieces of a key merge as those of a key in several chunks
    do, so a caller that merges (every one but a task that finishes a key alone) can pass it.
    """
    from databricks.labs.gbx.zarr._sample import _sample_points

    key = np.asarray(w.key, dtype=np.int64)
    if n_keys is not None and key.size and (key.min() < 0 or key.max() >= n_keys):
        raise ValueError(
            f"a key lies outside 0..{n_keys - 1}. Fix: number the keys from 0 and pass n_keys as their count."
        )
    if second is not None:
        second = np.asarray(second, dtype=np.float64)
        if second.shape != key.shape:
            raise ValueError(
                f"second has {second.size} weights but w has {key.size} rows. "
                "Fix: pass one second weight per weighted cell."
            )
    uid = np.asarray(w.uid, dtype=np.int64)
    skip = len(cfg.dim_columns) + len(
        cfg.at_columns
    )  # the variable columns follow the dimension columns
    at = None if w.at is None else np.asarray(w.at, dtype=np.int64)
    for idx, extra in _sample_points(
        cfg, units, uid, w.row, w.col, engine, keys=key if whole else None, at=at
    ):
        first = int(uid[idx[0]])
        here, start = (cfg, 0) if first < 0 else (cfg.slab(first), 0)
        if first >= 0 and cfg.slabs:
            start = cfg.slabs[first % cfg.n_slabs][0]
        steps = np.arange(start, start + here.n_steps)
        rows = idx[:: here.n_steps]
        local_keys, inverse = np.unique(key[rows], return_inverse=True)
        part = Weighted(
            inverse.astype(np.int64),
            np.asarray(w.row)[rows],
            np.asarray(w.col)[rows],
            np.asarray(w.weight)[rows],
            uid[rows],
        )
        state = {}
        for j, name in enumerate(cfg.variables):
            values = _values_of(extra.column(skip + j), rows.size, here.n_steps)
            state[name] = partials(values, part, local_keys.size, fields)
            if second is not None:
                again = Weighted(part.key, part.row, part.col, second[rows], part.uid)
                state[name]["sum_fv"] = partials(
                    values, again, local_keys.size, ("sum_wv",)
                )["sum_wv"]
        yield local_keys, steps, state
