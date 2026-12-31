"""``zarr_gbx``: a read-only, session-free Spark DataSource for plain Zarr stores.

``spark.read.format("zarr_gbx").load(path)`` reads a vendor Zarr store (one that has no
GeoBrix manifest) like every other light reader: no table, no session, no JAR. A managed or
registered store needs its manifest, which a Python DataSource cannot read (it has no
session on Connect and Serverless), so those are read with ``gbx_zarr_read``.

The reader plans where ``gbx_zarr_read`` plans and decodes where it decodes (``_read``):
``partitions()`` opens the store on its bare path and returns one ``InputPartition`` per
work unit (chunk indices, no rows and no bytes); ``read(partition)`` decodes one unit into
Arrow batches. What every task shares with the planner (the arrays, the selection, the
labels) is not carried in the partitions, which would copy it once per unit. It rides in the reader
instead (since 0.6.2): Spark pickles the reader before ``partitions()`` runs, so the reader plans when it
is pickled (``__getstate__``), carries that state, and ``partitions()`` cuts its units from the same plan.
A task then reads from the planner's state and does not walk the store again: on Serverless, a fresh task
of a 270-array store took 9.3 s and about 190 MB to derive the plan, against a stat of what the plan read.
A state over ``_CARRY_MAX`` pickled bytes is not carried, and each Python worker derives it again from the
options, once per read (``_task_state``, keyed by a nonce the reader makes and every partition carries,
because Spark reuses Python workers and a later read of a changed store must not meet an earlier read's
plan). Each partition also carries a fingerprint of the planner's state: a worker that derives something
else, because the store changed since the plan, raises ``ZarrError`` rather than read cells
the plan did not count. A plain store has no snapshot; it is read as it is, and a worker that
serves a task from a carried or cached plan first takes again what the plan's decisions depend on (since
0.6.2): a stat of each metadata document it looked at (found or not) and of each coordinate chunk file it
read, and, for a plan of every variable, a listing of each group (``_register.ReadRecord``). A store
rewritten after the plan is derived again, or refused, and never read stale.

This module must not import ``databricks.labs.gbx.ds`` at module level: importing any ds
module runs ``ds/__init__``, and a worker unpickling the reader imports this module first
(the manager reaches this class by the manifest row's ``ref``, so nothing in ``ds`` imports it).

Options (camelCase, like the other ``*_gbx`` readers); every value is a string:

``variables``  comma list of arrays to read (default: every gridded variable).
``sel``        JSON, dimension to a label: ``{"latitude": [60, 50], "time": "2023-01-01T05"}``.
               A list of two is an inclusive slice; a scalar the nearest label; a list of
               any other length those labels.
``isel``       JSON, dimension to a position, with the same shapes (a list of two is a
               ``start:stop`` slice, stop excluded).
``output``     ``blocks`` (default), ``tiles`` or ``table`` (``gbx_zarr_read``'s outputs).
``virtualTiles``  ``true`` (default) or ``false``; ``output=tiles`` only.
``dimIndex``   ``dim=index,...``: pin dimensions to one position (NetCDF reader semantics).
``fanout``     ``dim,...``; ``output=tiles`` only. The dimensions to expand, one tile for each
               position.
``bandDim``    one dimension to stack as the bands of each tile; ``output=tiles`` only.
               ``fanout``, ``dimIndex`` and ``bandDim`` follow ``netcdf_gbx``: give any of them
               and every other non-spatial dimension that is not pinned, selected or stacked
               is read at index 0. Give none and every selected position of every such
               dimension is expanded, which is what ``gbx_zarr_read`` does.
``level``      a level of a store with GeoZarr multiscales (a tile-matrix pyramid: the zoom), since 0.6.2. Without
               ``level`` or ``resolution`` such a store reads its finest level. ``variables`` then names
               arrays of that level, as in ``gbx_zarr_read``.
``resolution`` a cell size in the pyramid's CRS units: the coarsest level whose cell is no larger, since 0.6.2.
               With ``level`` it is refused.
``bbox``       ``w,s,e,n``: the area to read, in ``bboxCrs``, since 0.6.2.
``bboxCrs``    the CRS of ``bbox`` (default ``EPSG:4326``), since 0.6.2.
``gridCrs``    the CRS of a grid whose store names none, since 0.6.2.
``validTime``  ``true`` or ``false`` (default): add the ``valid_time`` column to ``output=table`` of a cube with an
               init and a lead dimension, since 0.6.2.
``tileSize``   ``w,h`` (or one ``n``) in cells; ``output=tiles`` only. Default: one inner chunk.
               The largest tile a task may hold is 64 MiB decoded on Serverless and 256 MiB on
               classic, from the runtime (``GBX_STREAM_MAX_BYTES`` overrides it).
``access``     ``auto`` (default) or ``fuse``: the store is read through its path. ``direct``
               raises ``ZarrAccessUnavailable``: it needs credentials Unity Catalog vends to
               a session, and this reader has none.
``engine``     ``auto`` (default: tensorstore, or zarr-python for an array whose codecs tensorstore
               does not decode or where it is not installed), ``zarr`` or ``tensorstore``: how a
               task opens the arrays of a ``blocks`` or ``table`` read.

It defines no ``pushFilters``: on Serverless env 6 a reader that merely defines it fails
with ``DATA_SOURCE_PUSHDOWN_DISABLED``. Pruning is option-based (``sel``, ``isel``,
``variables``).
"""

from __future__ import annotations

import dataclasses
import functools
import hashlib
import re
import uuid
from dataclasses import dataclass
from typing import Iterator, Mapping, Sequence

from pyspark.sql.datasource import DataSource, DataSourceReader, InputPartition
from pyspark.sql.types import StructType

from databricks.labs.gbx.zarr.errors import ZarrError

# Nothing from databricks.labs.gbx.ds is imported at module level (see the module docstring).

__all__ = ["ZarrGbxDataSource", "ZarrGbxReader", "ZarrGbxOptions", "parse_options"]

_OUTPUTS = ("blocks", "tiles", "table")
_ENGINES = ("auto", "tensorstore", "zarr")


@dataclass(frozen=True)
class ZarrGbxOptions:
    """The options of a ``zarr_gbx`` read, parsed."""

    path: str
    variables: tuple[str, ...] | None
    sel: dict | None
    isel: dict | None  # as written; ``dim_index`` is separate
    dim_index: dict
    output: str
    virtual_tiles: bool
    fanout: tuple[str, ...] | None
    band_dim: str | None
    tile_size: tuple[int, int] | None
    engine: str
    level: str | None = None
    resolution: float | None = None
    bbox: tuple[float, float, float, float] | None = None
    bbox_crs: str = "EPSG:4326"
    grid_crs: str | None = None
    valid_time: bool = False


def _bad(message: str, fix: str) -> ValueError:
    return ValueError(f"zarr_gbx: {message} Fix: {fix}")


def _helper(parse, raw: str, name: str, fix: str):
    """``parse(raw)`` with the reader's name on its error: the NetCDF and raster helpers
    that parse ``dimIndex`` and ``tileSize`` name their own readers in theirs."""
    try:
        return parse(raw)
    except ValueError as e:
        text = str(e)
        for prefix in ("netcdf_gbx: ", "raster_gbx: "):
            text = text.removeprefix(prefix)
        raise _bad(f"{name} is not valid: {text.rstrip('.')}.", fix) from None


def _json(raw: str, name: str):
    import json

    try:
        value = json.loads(raw)
    except ValueError as e:
        raise _bad(
            f"{name} is not valid JSON ({e}).",
            f"write it like {name}='{{\"time\": [0, 24]}}'",
        ) from None
    if not isinstance(value, dict):
        raise _bad(
            f"{name} must be a JSON object of dimension to selection, got {raw[:40]!r}.",
            f"write it like {name}='{{\"time\": [0, 24]}}'",
        )
    return value


def _selector(name: str, dim: str, value):
    """One ``sel``/``isel`` value as ``gbx_zarr_read`` takes it: a list of two is a slice."""
    if isinstance(value, dict):
        raise _bad(
            f"{name}[{dim!r}] is an object; a selection is a number, a string or a list.",
            "give a value, [start, stop] or a list of values",
        )
    if isinstance(value, list):
        return slice(value[0], value[1]) if len(value) == 2 else list(value)
    return value


def _selection(raw: str | None, name: str) -> dict | None:
    if raw is None:
        return None
    return {d: _selector(name, d, v) for d, v in _json(raw, name).items()}


def _flag(value: str, name: str) -> bool:
    text = value.strip().lower()
    if text not in ("true", "false"):
        raise _bad(
            f"{name} must be true or false, got {value!r}.",
            f"pass {name}=true or false",
        )
    return text == "true"


def _choice(value: str, name: str, allowed: Sequence[str]) -> str:
    text = value.strip().lower()
    if text not in allowed:
        raise _bad(
            f"{name} must be one of {tuple(allowed)}, got {value!r}.",
            f"pass one of {', '.join(allowed)}",
        )
    return text


# The function parameters a refusal of ``_read`` or ``_tiles`` may still name, in this reader's option spelling. The
# refusals a user can reach have option-named messages made here (``tileSize``, ``validTime``, ``bboxCrs``); this
# is the net for the rest, and it replaces a whole token only: a variable called ``band_dim_x`` or quoted as
# ``'band_dim'`` is a name of the store's, and stays. ``tile_size`` has no entry: the reader refuses a ``tileSize`` in
# its own words before the shared code can name it.
_OPTION_NAMES = (
    ("bbox_crs", "bboxCrs"),
    ("grid_crs", "gridCrs"),
    ("band_dim", "bandDim"),
    ("virtual_tiles", "virtualTiles"),
)
_TOKENS = {
    name: re.compile(rf"(?<![\w'\"`]){re.escape(name)}(?![\w'\"`])")
    for name, _ in _OPTION_NAMES
}


def _in_options(e: ValueError) -> ValueError:
    """A ``ValueError`` of the shared planning code, worded for this reader's options (``bboxCrs``, not ``bbox_crs``)
    and prefixed ``zarr_gbx: `` like the reader's own refusals."""
    text = str(e).replace("bbox=(w, s, e, n)", "bbox=w,s,e,n")
    for name, option in _OPTION_NAMES:
        text = _TOKENS[name].sub(option, text)
    text = text.replace("drop valid_time=True", "drop validTime").replace(
        "valid_time=True", "validTime=true"
    )
    return ValueError(text if text.startswith("zarr_gbx: ") else f"zarr_gbx: {text}")


def _options_errors(fn):
    """``fn`` with the ``ValueError`` of the planning code (a bad argument) re-raised in the options' names."""

    @functools.wraps(fn)
    def run(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except ValueError as e:
            if str(e).startswith("zarr_gbx: ") and "Fix:" in str(e):
                raise
            raise _in_options(e) from None

    return run


def _bbox(raw: str | None):
    """``bbox`` ``w,s,e,n`` as four floats, checked as ``gbx_zarr_read`` checks it."""
    if raw is None:
        return None
    from databricks.labs.gbx.zarr._read import _check_bbox

    try:
        values = [float(v) for v in raw.split(",")]
    except ValueError:
        values = []
    if len(values) != 4:
        raise _bad(
            f"bbox is four numbers (west, south, east, north), comma-separated, got {raw!r}.",
            "write bbox=-91,28,-89,31",
        )
    try:
        return _check_bbox(values)
    except ValueError as e:
        raise _in_options(e) from None


def _canonical_crs(text: str) -> str:
    """``text`` as GeoBrix names the CRS it resolves to (an authority code, else WKT): the form the reader carries to
    its tasks, which then resolve nothing (``parse_options(resolved=True)``)."""
    from databricks.labs.gbx.core.crs import crs_to_exact_canonical, resolve_crs

    return crs_to_exact_canonical(resolve_crs(text)) or text


def _crs_option(text: str, name: str, example: str) -> None:
    """Refuse a CRS option GeoBrix cannot resolve, as the option is parsed (the CRS library is loaded only when a CRS
    option is given)."""
    from databricks.labs.gbx.core.crs import resolve_crs

    try:
        resolve_crs(text)
    except Exception as e:  # noqa: BLE001 - any failure to resolve is the same refusal
        raise _bad(
            f"{name} {text!r} is not a CRS GeoBrix can read ({str(e).split(' Fix:')[0].rstrip('.')}).",
            f"write it like {example}, or as WKT",
        ) from None


def _direct_error():
    """What ``access="direct"`` raises here: the error and ``Fix:`` of ``resolve_access``."""
    from databricks.labs.gbx.zarr._access import _unavailable

    return _unavailable(
        "direct storage access is not available to the zarr_gbx reader: it gets Unity "
        "Catalog volume credentials from a session, and a Python data source has none "
        "(gbx_zarr_read has one)"
    )


def _cube_options(get, output: str, resolved: bool):
    """``(level, resolution, bbox, bbox_crs, grid_crs, valid_time)`` of the options ``level``, ``resolution``,
    ``bbox``, ``bboxCrs``, ``gridCrs`` and ``validTime`` (since 0.6.2), each checked. ``resolved``: the CRS options are
    the driver's canonical ones, so they are not resolved again."""
    level = (get("level") or "").strip() or None
    resolution = None
    if (raw := get("resolution")) is not None:
        try:
            resolution = float(raw)
        except ValueError:
            resolution = None
        if resolution is None or not resolution > 0 or resolution == float("inf"):
            raise _bad(
                f"resolution must be a positive cell size, got {raw!r}.",
                "write resolution=0.25, in the CRS units of the pyramid",
            )
    if level is not None and resolution is not None:
        raise _bad("pass level or resolution, not both.", "drop one of them")
    bbox = _bbox(get("bbox"))
    bbox_crs = (get("bboxCrs") or "").strip() or None
    if bbox_crs is not None and bbox is None:
        raise _bad(
            "bboxCrs applies with bbox, and no bbox is given.",
            "add bbox=w,s,e,n, or drop bboxCrs",
        )
    if bbox_crs is not None and not resolved:
        _crs_option(bbox_crs, "bboxCrs", "bboxCrs=EPSG:3857")
    grid_crs = (get("gridCrs") or "").strip() or None
    if grid_crs is not None and not resolved:
        _crs_option(grid_crs, "gridCrs", "gridCrs=EPSG:5070")
    valid_time = _flag(get("validTime", "false"), "validTime")
    if valid_time and output != "table":
        raise _bad(
            f"validTime adds a column to output='table', and this read is output={output!r}.",
            "drop validTime, or use output=table",
        )
    return level, resolution, bbox, bbox_crs or "EPSG:4326", grid_crs, valid_time


def parse_options(
    options: Mapping[str, str], *, resolved: bool = False
) -> ZarrGbxOptions:
    """The parsed, checked options of a ``zarr_gbx`` read (names are case-insensitive).

    ``resolved`` is for options the driver has parsed and made canonical (``ZarrGbxReader``): the CRS options are not
    resolved again, so a task that reads them loads no CRS library to check them.

    Raises ``ValueError`` (its message ends with ``Fix:``) for an option that is not valid
    or that does not go with another, and ``ZarrAccessUnavailable`` for ``access="direct"``.
    """
    from databricks.labs.gbx.ds._options import (
        _as_tile_size,
        _option,
        _parse_dim_index,
        _parse_fanout,
    )

    def get(name: str, default: str | None = None) -> str | None:
        value = _option(options, name, None)
        return default if value is None else str(value)

    path = (get("path") or "").strip()
    if not path:
        raise _bad(
            "no store path.",
            "load the path of a Zarr store: spark.read.format('zarr_gbx').load(path)",
        )
    output = _choice(get("output", "blocks"), "output", _OUTPUTS)
    access = _choice(get("access", "auto"), "access", ("auto", "fuse", "direct"))
    if access == "direct":
        raise _direct_error()
    engine = _choice(get("engine", "auto"), "engine", _ENGINES)

    names = [n.strip() for n in (get("variables") or "").split(",") if n.strip()]
    sel, isel = _selection(get("sel"), "sel"), _selection(get("isel"), "isel")
    dim_index = (
        _helper(
            _parse_dim_index,
            get("dimIndex"),
            "dimIndex",
            "write dimIndex=time=2,level=1",
        )
        if get("dimIndex")
        else {}
    )
    fanout = tuple(_parse_fanout(get("fanout") or "")) or None
    band_dim = (get("bandDim") or "").strip() or None
    tile_size = (
        _helper(_as_tile_size, get("tileSize"), "tileSize", "write tileSize=256,256")
        if get("tileSize")
        else None
    )
    virtual_tiles = _flag(get("virtualTiles", "true"), "virtualTiles")
    level, resolution, bbox, bbox_crs, grid_crs, valid_time = _cube_options(
        get, output, resolved
    )

    for dim in dim_index:
        if dim in (sel or {}) or dim in (isel or {}):
            raise _bad(
                f"dimension {dim!r} is in dimIndex and also in sel or isel.",
                "select each dimension one way",
            )
    if set(dim_index) & set(fanout or ()):
        raise _bad(
            f"dimension(s) {sorted(set(dim_index) & set(fanout))} are in dimIndex and fanout: "
            "a dimension cannot be both pinned and expanded.",
            "remove them from one of the two",
        )
    if band_dim and (band_dim in dim_index or band_dim in (fanout or ())):
        raise _bad(
            f"bandDim={band_dim!r} is also in dimIndex or fanout: a dimension cannot be both "
            "stacked as bands and pinned or expanded.",
            "stack a dimension that is in neither",
        )
    if output != "tiles":
        given = {"fanout": fanout, "bandDim": band_dim, "tileSize": tile_size}
        for name, value in given.items():
            if value is not None:
                raise _bad(
                    f"{name} applies to output='tiles', and this read is output={output!r}.",
                    f"drop {name}",
                )
    elif engine != "auto":
        raise _bad(
            "engine applies to output='blocks' and 'table'; tiles are read by the tile engine.",
            "drop engine",
        )
    return ZarrGbxOptions(
        path=path,
        variables=tuple(names) or None,
        sel=sel,
        isel=isel,
        dim_index=dim_index,
        output=output,
        virtual_tiles=virtual_tiles,
        fanout=fanout,
        band_dim=band_dim,
        tile_size=tile_size,
        engine=engine,
        level=level,
        resolution=resolution,
        bbox=bbox,
        bbox_crs=bbox_crs,
        grid_crs=grid_crs,
        valid_time=valid_time,
    )


# --- planning ------------------------------------------------------------------------


def _non_spatial(src, name: str) -> tuple[str, ...]:
    """The dimensions of array ``name`` that are not its latitude and longitude (the ones
    a tile spans); none for an array that has no clear pair, which is not tiled."""
    from databricks.labs.gbx.zarr import _read, _tiles
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    meta = src.arrays[name]
    attrs = {}
    for dim in meta.dims:
        coord = _read._coordinate_of(dim, name, src)
        if coord in src.arrays:
            attrs[dim] = src.arrays[coord].attrs
    try:
        y, x = _tiles._spatial_dims(meta, attrs)
    except ZarrUnsupported:
        return ()
    return tuple(d for i, d in enumerate(meta.dims) if i not in (y, x))


def _cut(
    opts: ZarrGbxOptions, src, names: list[str]
) -> tuple[dict | None, dict | None]:
    """``(sel, isel)`` of the read: the options' own, plus ``dimIndex``, plus (when any of
    ``fanout``, ``dimIndex`` or ``bandDim`` is given, as in ``netcdf_gbx``) index 0 for each
    non-spatial dimension that nothing else names."""
    sel, isel = dict(opts.sel or {}), dict(opts.isel or {})
    isel.update(opts.dim_index)
    given = [
        *(opts.fanout or ()),
        *opts.dim_index,
        *([opts.band_dim] if opts.band_dim else []),
    ]
    if given:
        known = {d for n in names for d in src.arrays[n].dims}
        unknown = [d for d in dict.fromkeys(given) if d not in known]
        if unknown:
            raise _bad(
                f"fanout, dimIndex or bandDim names unknown dimension(s) {unknown}; "
                f"the variables have {sorted(known)}.",
                "name dimensions of the variables",
            )
        named = {*sel, *isel, *given}
        for n in names:
            isel.update({d: 0 for d in _non_spatial(src, n) if d not in named})
    return sel or None, isel or None


@_options_errors
def _open(opts: ZarrGbxOptions, record=None):
    """``(src, names, sel, isel, level, valid, grid_crs)`` of a read, as ``gbx_zarr_read`` resolves them: the level
    (``level``, ``resolution``, else the finest of a store with GeoZarr multiscales), the variables of that level,
    the selection with ``bbox`` cut into it, and the ``ValidTime`` of ``validTime`` or a ``sel`` on it.
    """
    from databricks.labs.gbx.zarr import _read

    grid_crs = None
    if opts.grid_crs is not None:
        from databricks.labs.gbx.zarr._tiles import check_grid_crs

        grid_crs = check_grid_crs(opts.grid_crs)
    src = _read._open_source(None, opts.path, "path", None, None, record)
    # a store with GeoZarr multiscales reads its finest level (since 0.6.2); a path in ``variables`` names another
    level = _read.resolve_level(src, opts.level, opts.resolution)
    names = _read._choose_variables(
        list(opts.variables) if opts.variables else None, src, level=level
    )
    sel, isel = _cut(opts, src, names)
    valid = None
    # the cube options are all absent from a plain read, whose tasks load no CRS library (``_cube_selection``
    # imports ``_tiles``, and with it pyproj): leave them out unless a read asks
    if (
        opts.bbox is not None
        or grid_crs is not None
        or opts.valid_time
        or "valid_time" in (sel or {})
    ):
        sel, isel, valid = _read._cube_selection(
            src,
            names,
            sel,
            isel,
            opts.output,
            True,
            None,
            bbox=opts.bbox,
            bbox_crs=opts.bbox_crs,
            grid_crs=grid_crs,
            valid_time=opts.valid_time,
        )
    return src, names, sel or None, isel or None, level, valid, grid_crs


@_options_errors
def _unit_plan(opts: ZarrGbxOptions, *, units: bool, record=None):
    """``(units, config)`` of a blocks or table read, as ``gbx_zarr_read`` plans it.

    ``record`` (a ``_register.ReadRecord``), when given, receives what the plan read from the store.
    """
    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._access import FUSE

    src, names, sel, isel, level, valid, _ = _open(opts, record)
    planned, cfg = _read._plan(
        None,
        src,
        names,
        sel,
        isel,
        opts.output,
        True,
        None,
        units=units,
        level=level,
        valid=valid,
    )
    return planned, dataclasses.replace(cfg, access=FUSE)


@_options_errors
def _tile_plans(opts: ZarrGbxOptions, cap: int, record=None):
    """The ``TilePlan`` of each variable, as ``gbx_zarr_read`` plans a tiles read.

    ``cap`` is the largest tile a task may hold, decided once by the planner (the driver's cap the
    registration carried, else ``session_free_stream_cap``) and handed to the workers with the partitions: it is baked
    into every tile, and a worker's own probe must not decide it. ``record`` is as in ``_unit_plan``.
    """
    from databricks.labs.gbx.zarr import _read

    src, names, sel, isel, _, _, grid_crs = _open(opts, record)
    if opts.tile_size not in (None, (256, 256)) and _read.tile_origins(src, names):
        raise _bad(
            "a tile-matrix level reads one tile per 256 x 256 chunk, which z, x and y name.",
            "drop tileSize",
        )
    return tuple(
        _read._plan_tile_set(
            None,
            src,
            names,
            opts.variables is not None,
            sel,
            isel,
            True,
            None,
            opts.band_dim,
            opts.tile_size,
            cap_bytes=cap,
            grid_crs=grid_crs,
        )
    )


def _tiles_have_xyz(opts: ZarrGbxOptions) -> bool:
    """Whether a tiles read of ``opts`` has the ``z``, ``x`` and ``y`` columns: its arrays are levels of a
    tile-matrix pyramid (``_read.tile_origins``). It opens the store's metadata and plans nothing else.
    """
    from databricks.labs.gbx.zarr import _read

    src, names, *_ = _open(opts)
    return _read.tile_origins(src, names) is not None


def _fingerprint(state) -> str:
    """A digest of what a plan took from the store: for a blocks or table read the metadata
    documents of the arrays, the selection along each axis and the labels it touches, for a
    tiles read each plan's geometry and slices. A store that has changed since the plan was
    made derives a different one."""
    h = hashlib.sha256()

    def put(*parts) -> None:
        h.update(repr(parts).encode())

    if isinstance(state, tuple):  # the TilePlans of a tiles read
        for p in state:
            put(p.array, p.spec, p.crs, p.gt, p.width, p.height, p.row_pieces)
            put(p.col_pieces, p.fan, p.band, p.xyz)
    else:  # the _TaskConfig of a blocks or table read
        put(state.output, state.variables, state.columns, state.dim_coords)
        put(sorted(state.docs.items()), state.axes)
        for spans in (state.coords, state.labels):
            for path, span in sorted(spans.items()):
                put(path, span.offset, span.values.dtype.str)
                if (
                    span.values.dtype.kind == "O"
                ):  # text labels: the bytes would be pointers
                    put(span.values.tolist())
                else:
                    h.update(span.values.tobytes())
                if span.mask is not None:
                    h.update(span.mask.tobytes())
    return h.hexdigest()[:16]


@dataclass(frozen=True)
class _State:
    shared: (
        object  # the _TaskConfig of a blocks or table read, or the tuple of TilePlans
    )
    fingerprint: str
    root: str = ""  # the plain store the plan was made from
    # what the plan read from it (``_register.ReadRecord.identity``)
    identity: tuple = ()


def _derive_state(key: tuple, cap: int | None) -> _State:
    """The plan of a read, and the identity of what it was made from (``_register.ReadRecord``): what the
    metadata walk and the coordinate reads took from the store, recorded as it was read (so no rewrite can fall
    between a read and its baseline), narrowed to the nodes the plan's decisions looked at.
    """
    from databricks.labs.gbx.zarr._register import ReadRecord, task_walk

    opts = parse_options(dict(key), resolved=True)
    record = ReadRecord()
    with task_walk():  # several tasks of a node may derive at once: walk narrower than the planner
        shared = (
            _tile_plans(opts, cap, record)
            if opts.output == "tiles"
            else _unit_plan(opts, units=False, record=record)[1]
        )
    return _State(shared, _fingerprint(shared), record.root, record.identity())


# The largest pickled state a reader carries to its tasks (``ZarrGbxReader.__getstate__``). A 270-array v2
# store's blocks plan pickles to about 300 KB; a larger one is derived by each worker instead.
_CARRY_MAX = 8 * 1024**2

# A carried state, handed to ``_task_state`` for the one call that fills its cache entry (``_current_state``).
_CARRIED: dict = {}


@functools.lru_cache(maxsize=4)
def _task_state(nonce: str, key: tuple, cap: int | None) -> _State:
    """What a task shares, derived from the options and cached per Python worker, so a
    worker that runs many units of one read plans once.

    ``nonce`` is what makes the cache per read: Spark reuses Python workers, and the next
    read of the same path and options (of a store that has since changed) must not be served
    this read's plan. It is not used in the body. ``key`` is the options as sorted
    ``(name, value)`` pairs; ``cap`` is the planner's tile cap (tiles reads).

    The state also keeps the identity of the documents it was derived from, so a later task on
    the same worker can tell that the store has been rewritten since (``_current_state``).
    A state the reader carried (``_CARRIED``) fills the entry without a walk of the store.
    """
    carried = _CARRIED.pop((nonce, key, cap), None)
    return carried if carried is not None else _derive_state(key, cap)


def _array_paths(rel: str):
    """The paths a store entry could belong to as an array: each of its parent paths (``g/v/.zarray`` is under
    ``g`` and ``g/v``), and itself (a listing of ``g/v``)."""
    parts = rel.split("/")
    return ["/".join(parts[:i]) for i in range(1, len(parts) + 1)]


def _scoped_identity(state: _State, reads) -> tuple:
    """The entries of ``state.identity`` a blocks task reading the arrays ``reads`` depends on: all of them but
    those under another variable the plan reads, which is not a coordinate of ``reads`` or named in their
    attributes (a ``grid_mapping``, ``coordinates`` or ``bounds``). A block holds the cells and attributes of its
    own array and the labels of its coordinates, so another variable's documents and chunks decide nothing in
    it. The group documents and listings, the coordinates, and anything not under a variable are kept: a
    variable added or removed, a relabelled axis, a rewritten group still reach every task. ``None`` (a tiles
    or table read, whose every task reads every variable) keeps every entry."""
    cfg = state.shared
    if reads is None or getattr(cfg, "output", None) != "blocks":
        return state.identity
    keep = set(reads)
    for name in reads:
        keep.update(c for c in cfg.dim_coords.get(name, ()) if c)
        meta = cfg.arrays.get(name)
        for value in (meta.attrs.values() if meta is not None else ()):
            if isinstance(value, str):
                keep.update(value.replace(",", " ").split())
    others = set(cfg.variables) - keep
    if not others:
        return state.identity
    return tuple(
        e for e in state.identity if not any(p in others for p in _array_paths(e[1]))
    )


def _current_state(
    nonce: str,
    key: tuple,
    cap: int | None,
    carried: _State | None = None,
    reads=None,
) -> _State:
    """``_task_state``, checked once per task: a state served from the worker's cache is only as
    old as the worker's first task of this read, which can be the length of the job. What it was
    derived from is taken again (a stat per document, path found absent or chunk file, a listing per
    group, issued together: ``_register.current_identity``); if anything differs, the state is
    derived again from the store as it is now, and the caller compares its fingerprint with the
    planner's, so a store that changed in a way the plan sees raises the guard error and one that
    was only touched reads on. A state derived by this call is fresh and is not checked. ``carried``, the
    planner's state the reader brought, fills an empty cache entry in place of a derivation, and is checked
    like a cached one: it is as old as the plan. ``reads``, the arrays a blocks task reads, limits the check to
    what they depend on (``_scoped_identity``): a 270-array store's plan has 554 entries, and a task of 16 of
    its arrays depends on about 50 of them.
    """
    misses = _task_state.cache_info().misses
    slot = (nonce, key, cap)
    if carried is not None:
        _CARRIED[slot] = carried
    try:
        state = _task_state(nonce, key, cap)
    finally:
        _CARRIED.pop(slot, None)
    derived = _task_state.cache_info().misses != misses and state is not carried
    if not derived and state.identity:
        from databricks.labs.gbx.zarr._register import current_identity

        identity = _scoped_identity(state, reads)
        if current_identity(state.root, identity) != identity:
            _task_state.cache_clear()
            state = _task_state(nonce, key, cap)
    return state


# --- the source ----------------------------------------------------------------------


class _Partition(InputPartition):
    """What a partition carries besides its work: the ``nonce`` of the read that planned it
    and the ``fingerprint`` of that plan (see ``_task_state``, ``_fingerprint``), and for
    tiles the planner's ``cap``. Paths, indices and these; never bytes."""

    def __init__(self, value, nonce: str, fingerprint: str, cap: int | None = None):
        super().__init__(value)
        self.nonce, self.fingerprint, self.cap = nonce, fingerprint, cap


class _UnitPartition(_Partition):
    """Work units read in turn, each the chunks of one array (``zarr._plan.Unit``): small units share a
    partition (``_pack_units``, since 0.6.2)."""

    def __init__(self, units, nonce: str, fingerprint: str):
        units = tuple(units)
        super().__init__(units, nonce, fingerprint)
        self.units = units


# The most units one partition reads (``_pack_units``). Each task pays a fixed cost before it reads: the check
# of the plan's identity (a stat per document the plan read, 554 for a 270-array store) and the task itself.
# Measured on Serverless env6, a 270-array store of one-unit arrays read as 270 tasks spent 14.7 s of a task's
# 16.7 s in that check, the tasks of a node contending for its stats.
_UNITS_PER_TASK = 16


# Units of one partition read at once (``_read_units``). Measured on Serverless env6, a unit of a small array
# spent about 0.55 s opening it and 0.25 s a chunk, waiting on the Volume: in turn, 16 of them took 17 s.
_UNIT_THREADS = 8


def _read_units(cfg, units, engine: str):
    """The batches of ``units`` in order, up to ``_UNIT_THREADS`` read at once. A partition holds more than one
    unit only when together they fit one unit's bytes (``_pack_units``), so holding their batches until their
    turn holds no more than one unit would."""
    from databricks.labs.gbx.zarr import _read

    if len(units) == 1:
        yield from _read._run_unit(cfg, units[0], engine)
        return
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(max_workers=min(_UNIT_THREADS, len(units))) as pool:
        for batches in pool.map(lambda u: list(_read._run_unit(cfg, u, engine)), units):
            yield from batches


def _unit_bytes(cfg, unit) -> int:
    """The decoded bytes ``unit`` reads: its chunks' cells inside the array, times the variables of a table."""
    from databricks.labs.gbx.zarr._plan import chunk_bytes

    meta = cfg.arrays[unit.array]
    one = sum(max(1, chunk_bytes(meta, c)) for c in unit.chunks)
    return one * (len(cfg.variables) if cfg.output == "table" else 1)


def _pack_units(units, cfg, most: int = _UNITS_PER_TASK) -> list[tuple]:
    """``units`` in groups, one per partition: neighbours in plan order, at most ``most`` of them and no more
    decoded bytes than one unit may hold (``read_unit_bytes``, as ``plan_units`` cut them). A unit that fills
    a partition alone stays alone, so a read of big arrays keeps one task per unit."""
    from databricks.labs.gbx.pyrx.core.budget import read_unit_bytes
    from databricks.labs.gbx.zarr import _read

    sizes = [_unit_bytes(cfg, u) for u in units]
    cap = read_unit_bytes(_read._budget_bytes(), sum(sizes), _read._task_slots(None))
    groups, group, held = [], [], 0
    for unit, size in zip(units, sizes):
        if group and (len(group) >= most or held + size > cap):
            groups.append(tuple(group))
            group, held = [], 0
        group.append(unit)
        held += size
    if group:
        groups.append(tuple(group))
    return groups


class _TilePartition(_Partition):
    """Tiles ``start`` to ``stop`` (exclusive) of the numbering that runs over the tiles of
    every variable in turn."""

    def __init__(self, start: int, stop: int, nonce: str, fingerprint: str, cap: int):
        super().__init__((start, stop), nonce, fingerprint, cap)
        self.start, self.stop = start, stop


class ZarrGbxReader(DataSourceReader):
    _units_per_task = _UNITS_PER_TASK  # see ``_pack_units``

    def __init__(self, options: Mapping[str, str]):
        key = tuple(sorted((str(k).lower(), str(v)) for k, v in dict(options).items()))
        parse_options(
            dict(key)
        )  # the checks, on the driver: the CRS options are resolved here, once
        # what a task is handed is canonical, so no task resolves a CRS only to check an option
        self._key = tuple(
            (
                k,
                (
                    _canonical_crs(v.strip())
                    if k in ("bboxcrs", "gridcrs") and v.strip()
                    else v
                ),
            )
            for k, v in key
        )
        self._opts = parse_options(dict(self._key), resolved=True)
        self._nonce = uuid.uuid4().hex  # one per read: Spark makes a reader for each
        self._carried = None  # the planner's state, in a task's copy of the reader (``__getstate__``)
        self._planned = None  # the planner's (partitions, state), on the planner only

    def _plan(self):
        """``(partitions, state)`` of this read, planned once: the walk of the store, the selection and
        labels, and the identity of what they were read from (``_register.ReadRecord``).
        """
        if self._planned is not None:
            return self._planned
        from databricks.labs.gbx.zarr._register import ReadRecord

        opts, nonce, record = self._opts, self._nonce, ReadRecord()
        if opts.output == "tiles":
            from databricks.labs.gbx.ds.file_gbx import session_free_stream_cap
            from databricks.labs.gbx.zarr import _read

            # the driver's stream cap, carried in by the registration (``carrying_source``): this planner may run
            # where the runtime cannot be told (a standard-access planner reads as Serverless)
            carried = getattr(self, "_gbx_read_cap", None)
            cap = carried if carried is not None else session_free_stream_cap()
            shared = _tile_plans(opts, cap, record)
            fingerprint = _fingerprint(shared)
            total = sum(p.n_tiles for p in shared)
            per_task = (
                _read._TILES_PER_TASK
                if opts.virtual_tiles
                else _read._MATERIALIZED_PER_TASK
            )
            parts = [
                _TilePartition(lo, min(lo + per_task, total), nonce, fingerprint, cap)
                for lo in range(0, total, per_task)
            ]
        else:
            units, shared = _unit_plan(opts, units=True, record=record)
            fingerprint = _fingerprint(shared)
            parts = [
                _UnitPartition(g, nonce, fingerprint)
                for g in _pack_units(units, shared, self._units_per_task)
            ]
        self._planned = (
            parts,
            _State(shared, fingerprint, record.root, record.identity()),
        )
        return self._planned

    def __getstate__(self) -> dict:
        """What a task's copy of the reader holds: the options, the nonce, and the planner's state when it
        pickles to at most ``_CARRY_MAX`` bytes. Spark pickles the reader before ``partitions()``, so the plan
        is made here and ``partitions()`` reuses it. A plan that fails is not carried; ``partitions()`` raises
        its error on the planner, where it reads as the user's."""
        import pickle

        state = dict(self.__dict__)
        state["_planned"] = None
        state["_carried"] = None
        try:
            planned = self._plan()[1]
        except Exception:  # noqa: BLE001 - partitions() plans again and raises it
            return state
        try:
            if (
                len(pickle.dumps(planned, protocol=pickle.HIGHEST_PROTOCOL))
                <= _CARRY_MAX
            ):
                state["_carried"] = planned
        except (
            Exception
        ):  # noqa: BLE001 - an unpicklable state is derived by each worker
            pass
        return state

    def partitions(self) -> Sequence[InputPartition]:
        return self._plan()[0]

    def read(self, partition) -> Iterator:
        from databricks.labs.gbx.ds import _listing

        if _listing.is_empty_plan(
            partition
        ):  # Spark hands one to a read that planned no partition
            return
        from databricks.labs.gbx.zarr import _read

        carried = getattr(self, "_carried", None)
        reads = (
            tuple(dict.fromkeys(u.array for u in partition.units))
            if isinstance(partition, _UnitPartition)
            else None
        )
        state = _current_state(
            partition.nonce, self._key, partition.cap, carried, reads
        )
        if state.fingerprint != partition.fingerprint:
            raise ZarrError(
                f"the Zarr store at {self._opts.path} changed between planning this read "
                "and reading it",
                fix="run the read again",
            )
        if isinstance(partition, _TilePartition):
            import pyarrow as pa

            from databricks.labs.gbx.zarr._access import FUSE

            ids = pa.array(range(partition.start, partition.stop), pa.int64())
            task = _read._tile_task(state.shared, self._opts.virtual_tiles, FUSE)
            yield from task([pa.record_batch({"id": ids})])
        else:
            # ``auto`` is tensorstore where it decodes the array's codecs (``open_plain_array``): measured on Serverless,
            # a fresh read task read a 16 MiB unit of 1 to 4096 chunks in less time with it than with zarr-python
            yield from _read_units(state.shared, partition.units, self._opts.engine)


class ZarrGbxDataSource(DataSource):
    """``spark.read.format("zarr_gbx")``: see the module docstring for the options."""

    @classmethod
    def name(cls) -> str:
        return "zarr_gbx"

    def schema(self) -> StructType | str:
        opts = parse_options(self.options)
        from databricks.labs.gbx.zarr import _read

        if opts.output == "tiles":
            return _read.tiles_struct(_tiles_have_xyz(opts))

        if opts.output == "blocks":
            return _read.BLOCKS_SCHEMA
        return _read._table_struct(_unit_plan(opts, units=False)[1])

    def reader(self, schema: StructType) -> DataSourceReader:
        return ZarrGbxReader(self.options)
