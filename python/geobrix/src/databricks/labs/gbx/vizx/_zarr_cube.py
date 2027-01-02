"""The notebook cube viewer: ``zarr_cube_layer`` and its MapLibre page (since 0.6.2).

A cube is values, not pictures. ``zarr_cube_layer`` reads the frames of one variable on the driver
(``gbx_zarr_read(output="blocks")``), puts them on Web Mercator, and ``plot_interactive`` embeds them in
the page as one float32 array. The browser colours the current frame through a colour table, so the
number under the cursor can be read, and a slider per dimension picks the frame. It is plain HTML and
script in the map's page, the pattern of ``pmtiles_series_layer``: no widget library, and the page
fetches nothing.

Notebook only. The viewer draws a map in a notebook cell; a warehouse has no notebook, so there is
nothing to call from SQL. A browser app reads the same store through its descriptor instead.

RUST-REVISIT: NO CANDIDATE. Python touches blocks and frames on the driver, never rows: one numpy copy
per block (about 1 ms per megabyte), one GDAL ``reproject`` over all frames (C), one ``nanpercentile``.
The colouring is the browser's.
"""

from __future__ import annotations

import base64
import html as _html
import math
import re
from dataclasses import dataclass, field

import numpy as np

# The page around the values: markup, script, colour table and legend. The frames come on top of it.
_PAGE_RESERVE = 64 * 1024
_MERCATOR_LAT = 85.0511
_LUT_SIZE = 256
_FRAME_ROW_PX = 30  # the height one slider row takes in the panel
_PEAK_FACTOR = 4  # driver peak, in times the float32 cells of a selection: measured 3.3-3.6x (see the register row)


@dataclass
class CubeFrames:
    """The frames of a cube view (since 0.6.2): what ``zarr_cube_layer`` holds in ``Layer.data``.

    ``frames`` is ``(n, ny, nx)`` float32 on a Web Mercator grid, north up, NaN where there is no value; frame
    ``k`` is the C-order position over the ``dims`` sliders (the last slider runs fastest). ``corners`` are
    the EPSG:4326 ``[lon, lat]`` of the upper-left, upper-right, lower-right and lower-left corner, the order
    a MapLibre image source takes. ``dims`` is one ``{"name", "role", "values"}`` per slider, the values as
    text. ``level`` is the pyramid level shown and ``embed_bytes`` the base64 size of the frames in the page.

    ``precision`` is how the page holds the values: ``"uint16"`` (the default) quantizes them between the
    frames' lowest and highest finite value, in steps of ``step`` from ``offset`` (code 0 means no value), and
    ``"float32"`` embeds them as they are (``step`` and ``offset`` are 0). A value read in the page is within
    ``step / 2`` of the stored one.

    ``crop`` says where the cut to the data box came from: ``"recorded"`` (the pyramid's own extent), ``"measured"``
    (the cells with values at its coarsest level, for a pyramid that records none) or ``""`` (no cut).
    ``total_frames`` is the frames of the selection before ``stride`` thinned them (0: not recorded).
    """

    frames: np.ndarray
    corners: list
    dims: list = field(default_factory=list)
    level: str = "0"
    embed_bytes: int = 0
    precision: str = "uint16"
    step: float = 0.0
    offset: float = 0.0
    crop: str = ""
    total_frames: int = 0
    stride: int = 1


_PRECISIONS = {"uint16": 2, "float32": 4}  # bytes a cell takes in the page
_NO_VALUE = 0  # the uint16 code of a cell with no value
_TOP_CODE = 65535  # codes 1..65535 hold values, so a range is cut in 65534 steps


def quantize(frames: np.ndarray) -> tuple[np.ndarray, float, float]:
    """``(codes, offset, step)``: ``frames`` as uint16 between their lowest and highest finite value (since 0.6.2).

    A value ``v`` is code ``round((v - offset) / step) + 1``, so a code ``c`` reads back as
    ``offset + (c - 1) * step`` within ``step / 2``; code 0 is a cell with no value (NaN or infinite). A
    constant field has ``step`` 0 and every value is code 1: nothing is divided by it.
    """
    finite = np.isfinite(frames)
    codes = np.full(frames.shape, _NO_VALUE, dtype=np.uint16)
    if not finite.any():
        return codes, 0.0, 0.0
    lo = float(np.min(frames, where=finite, initial=np.inf))
    hi = float(np.max(frames, where=finite, initial=-np.inf))
    step = (hi - lo) / (_TOP_CODE - 1) if hi > lo else 0.0
    for k in range(
        frames.shape[0]
    ):  # a frame at a time: no float64 copy of the whole cube
        ok = finite[k]
        if step > 0.0:
            scaled = np.rint((frames[k][ok].astype(np.float64) - lo) / step)
            codes[k][ok] = scaled.astype(np.uint16) + 1
        else:
            codes[k][ok] = 1
    return codes, lo, step


def dequantize(codes: np.ndarray, offset: float, step: float) -> np.ndarray:
    """The values of ``quantize``'s codes as float64, NaN where a code is 0 (since 0.6.2)."""
    out = offset + (codes.astype(np.float64) - 1.0) * step
    out[codes == _NO_VALUE] = np.nan
    return out


# --- the level ---------------------------------------------------------------------------------------


def pick_level(
    levels: list[tuple[str, tuple[int, int]]],
    n_frames: int,
    budget_bytes: int,
    bytes_per_cell: int = 4,
) -> str:
    """The finest level whose ``n_frames`` frames fit ``budget_bytes``, else the coarsest (since 0.6.2).

    ``levels`` is ``(name, (ny, nx))`` per level, in any order; a cell takes ``bytes_per_cell`` (4 for float32,
    2 for uint16).
    """
    by_size = sorted(levels, key=lambda lv: lv[1][0] * lv[1][1], reverse=True)
    for name, (ny, nx) in by_size:
        if n_frames * ny * nx * bytes_per_cell <= budget_bytes:
            return name
    return by_size[-1][0]


def _embed_budget_mb(max_embed_mb=None) -> float:
    """The embed budget of the page in MB: ``max_embed_mb`` if given, else the one a default ``plot_interactive``
    holds the page to, the cap-raised one (its ``set_cell_max_output="auto"`` raises the cell cap for a page
    over the default)."""
    from databricks.labs.gbx.vizx._maplibre import _resolve_embed_budget

    return _resolve_embed_budget(max_embed_mb, True)


def _frame_budget_bytes(budget_mb: float) -> int:
    """Raw float32 bytes of frames that fit a page of ``budget_mb`` once base64 and the page are counted."""
    from databricks.labs.gbx.vizx._maplibre import _BASE64_INFLATION

    return max(int((budget_mb * 1_048_576 - _PAGE_RESERVE) / _BASE64_INFLATION), 0)


# --- the layer ---------------------------------------------------------------------------------------


def _fix(message: str, fix: str) -> ValueError:
    return ValueError(f"zarr_cube_layer: {message} Fix: {fix}")


def _check_args(
    max_frames, vmin, vmax, dims, max_embed_mb=None, precision="uint16", stride=1
) -> None:
    if precision not in _PRECISIONS:
        raise _fix(
            f"precision must be 'uint16' or 'float32'; got {precision!r}.",
            "pass precision='uint16' (2 bytes a value, the default) or precision='float32' (exact values).",
        )
    if not isinstance(stride, int) or isinstance(stride, bool) or stride < 1:
        raise _fix(
            f"stride must be a whole number of at least 1; got {stride!r}.",
            "pass stride=1 for every frame, or stride=3 for every third.",
        )
    if max_embed_mb is not None and not (
        isinstance(max_embed_mb, (int, float))
        and not isinstance(max_embed_mb, bool)
        and max_embed_mb > 0
    ):
        raise _fix(
            f"max_embed_mb must be a number above 0; got {max_embed_mb!r}.",
            "pass max_embed_mb=6, or leave it unset for the budget plot_interactive uses.",
        )
    if max_frames is not None and (
        not isinstance(max_frames, int)
        or isinstance(max_frames, bool)
        or max_frames < 1
    ):
        raise _fix(
            f"max_frames must be a whole number of at least 1, or None; got {max_frames!r}.",
            "pass max_frames=48 to cap the frames, or leave it unset for as many as fit the embed budget.",
        )
    if vmin is not None and vmax is not None and not vmin < vmax:
        raise _fix(
            f"vmin must be below vmax; got vmin={vmin!r}, vmax={vmax!r}.",
            "pass a vmin that is lower than vmax, or leave both unset for the 2nd and 98th percentiles.",
        )
    if dims is not None and (
        isinstance(dims, str) or not all(isinstance(d, str) for d in dims)
    ):
        raise _fix(
            f"dims must be a list of dimension names; got {dims!r}.",
            "pass dims=['time'], or leave it unset for every dimension with more than one label.",
        )


def _session():
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def zarr_cube_layer(
    path,
    variable,
    *,
    level=None,
    sel=None,
    dims=None,
    max_frames=None,
    cmap="viridis",
    vmin=None,
    vmax=None,
    opacity=None,
    label=None,
    max_embed_mb=None,
    precision="uint16",
    stride=1,
    spark=None,
):
    """A Zarr cube as a map layer with a slider per dimension, for ``plot_interactive`` (since 0.6.2).

    ``path`` is a store ``gbx_zarr_read`` reads (a pyramid, a plain store, or a manifest table) and
    ``variable`` the array to draw. The frames are read on the driver, put on Web Mercator and embedded as
    float32 values: the browser colours them through ``cmap`` between ``vmin`` and ``vmax`` (default the
    2nd and 98th percentile over the frames), shows the value under the cursor, and picks the frame with
    one slider per dimension in ``dims``. The time axis (a ``time`` or ``init`` role) has a play button.

    A pyramid's levels are whole tiles and wider than its data, so every level is first cut to the data box (with
    one cell of margin): the extent the pyramid records (``gbx:cube`` ``extent``), no frame read for it; for a pyramid
    that records none, the cells with values at its coarsest level (read once; the audit line then says the box was
    measured). A region cut with ``sel=`` on the spatial dimensions is left as the caller cut it. The cut is in the fit
    check and in the read, and the page opens on the cut.

    ``level`` names a level of a pyramid. Unset, the finest level whose cut frames fit the embed budget at the
    ``stride`` and ``precision`` given is drawn, and the audit line says which level and how many frames. A Web Mercator level is placed as it
    is; a geographic or native level is warped to Web Mercator (nearest neighbour, so the values stay
    the store's). ``sel`` pins dimensions by label, as in ``gbx_zarr_read``. ``dims`` defaults to every
    dimension left with more than one label; a dimension with several labels and no slider is refused.
    The frame count is the product of the slider lengths. ``max_frames`` (since 0.6.2) caps it: unset (the default),
    the embed budget is the only cap, so as many frames play as fit it, and the audit line says how many of how many
    (``144 of 144 frames``, and the stride when one thins them); a number caps the frames below that, and a selection
    with more is refused with a Fix.

    ``precision`` (since 0.6.2) is how the page holds the values. The default ``"uint16"`` embeds two bytes a
    cell: the values are cut in 65,534 steps between the lowest and the highest in the frames (one code is kept
    for no value), the page shows the value read back and, beside it, the largest error, half a step (for example
    ``100110 ±0.0015``). ``"float32"`` embeds the stored values, twice the bytes. The colour scale, ``vmin`` and
    ``vmax``, is worked out on the stored values and is the same in both modes. The steps span the lowest to the
    highest value, not the colour scale, so one outlier far outside it (an unmasked fill value) makes the step
    coarse: the ``±`` in the hover says by how much, and ``precision="float32"`` or a ``sel=`` that leaves the outlier
    out keeps the values exact. An infinite value is drawn as no value, as NaN is, in both modes.

    ``stride`` (since 0.6.2) keeps every ``stride``-th frame of the time axis (the ``init`` dimension of a forecast
    cube, else ``time``: the one the play button runs), counting from the first one the selection leaves. The other
    frames are not read. Use it to play a long range inside the embed budget; it is refused when the cube has no
    time axis.

    ``max_embed_mb`` (since 0.6.2) is the size the page may have, as in ``pmtiles_series_layer``; unset, it is
    the budget a default ``plot_interactive`` uses (6 MB with the raised cell-output cap). The check is made
    before any cell is read, at the bytes of the chosen ``precision``: when more than one frame cannot fit even
    at the coarsest level, the call raises ``ValueError`` with a Fix (a ``stride`` that would fit, ``sel=``, or a
    higher ``max_embed_mb``): the budget caps the frames whatever ``max_frames`` says, and the error names how many
    frames fit. A single frame is never refused: if it is over the budget, ``plot_interactive`` draws it as a
    static map, and so does ``plot_static``. Pass the same ``max_embed_mb`` to ``plot_interactive``; a smaller one there draws the last
    frame as a static map instead. Above about 6 MB a page may exceed the cell-output cap of a Serverless notebook.

    The play button is on the cube's time axis: the ``init`` dimension of a forecast cube (the run), else the
    ``time`` one. A forecast cube's time axis is its run, as in the cube descriptor, so the lead has a slider only.
    Each change of frame repaints the map's image (one PNG encode, coalesced to one per animation frame), which
    is quick at the embed size and may feel slower when a slider is dragged over a level of about a million cells.

    ``plot_static`` draws a cube that is a single frame, and refuses a longer one with a Fix.

    Notebook only: the page embeds the data, draws in a notebook cell, and fetches nothing. Nothing of it
    runs in a SQL warehouse. Needs the ``[zarr]`` and ``[vizx]`` extras. Raises ``ValueError`` for an
    argument, and ``ZarrError`` for a store that cannot be drawn.

    Returns a ``Layer`` of kind ``"zarr_cube"`` whose ``data`` is a ``CubeFrames``.
    """
    from databricks.labs.gbx.vizx._layers import Layer
    from databricks.labs.gbx.zarr import _read as R

    _check_args(max_frames, vmin, vmax, dims, max_embed_mb, precision, stride)
    budget_mb = _embed_budget_mb(max_embed_mb)
    spark = spark if spark is not None else _session()
    src = R._open_source(spark, path, R.classify_source(str(path)), None, None)
    plan = _plan_read(
        spark,
        str(path),
        src,
        variable,
        level,
        sel,
        dims,
        max_frames,
        budget_mb,
        precision,
        stride,
    )
    frames = _read_frames(spark, str(path), variable, plan)
    frames, bounds = _on_web_mercator(frames, plan)
    # an infinite cell is a cell with no value, as NaN is: in the percentiles, in both precisions and in the page
    frames[np.isinf(frames)] = np.nan
    corners = _corners_of(bounds)
    if not np.isfinite(frames).any():
        raise _fix(
            f"{variable!r} has no values in this selection.",
            "pick another selection with sel=, or another variable.",
        )
    lo, hi = (
        float(x)
        for x in np.nanpercentile(frames, [2, 98])  # the shown range, not the extremes
    )
    given = vmin is not None or vmax is not None
    vmin = lo if vmin is None else float(vmin)
    vmax = hi if vmax is None else float(vmax)
    if given and not vmin < vmax:
        raise _fix(
            f"vmin must be below vmax; got vmin={vmin!r}, vmax={vmax!r}.",
            f"pass a vmin below {vmax:g} or a vmax above {vmin:g}.",
        )
    step = offset = 0.0
    if precision == "uint16":
        _, offset, step = quantize(frames)
    cube = CubeFrames(
        frames=frames,
        corners=corners,
        dims=plan["sliders"],
        level=plan["level"],
        embed_bytes=_b64_len(frames.size * _PRECISIONS[precision]),
        precision=precision,
        step=step,
        offset=offset,
        crop=plan["crop"],
        total_frames=plan["total_frames"],
        stride=plan["stride"],
    )
    out = Layer(
        "zarr_cube",
        cube,
        cmap=cmap,
        opacity=opacity,
        vmin=vmin,
        vmax=vmax,
        label=label or variable,
    )
    return out


def audit_label(layer) -> str:
    """``"<label> level <level>, <n> of <total> frames"``: what the audit line names the layer.

    ``total`` is the frames of the selection before a stride thinned them, so ``72 of 144 frames, stride 2`` says
    how many play and why not all; the size follows from the audit line itself (``= 3.4MB``).
    """
    cube = layer.data
    n = cube.frames.shape[0]
    count = f"{n} of {cube.total_frames}" if cube.total_frames else f"{n}"
    note = f", stride {cube.stride}" if cube.stride > 1 else ""
    if cube.crop == "measured":
        note += ", data box measured at the coarsest level"
    return f"{layer.label} level {cube.level}, {count} frames{note}"


def _b64_len(n_bytes: int) -> int:
    return int(math.ceil(n_bytes / 3.0) * 4)


# --- reading -----------------------------------------------------------------------------------------


def _array_geometry(src, path: str) -> dict:
    """The array at ``path``, the coordinate array of each dimension, and the positions of y and x."""
    from databricks.labs.gbx.zarr import _read as R
    from databricks.labs.gbx.zarr._tiles import _spatial_dims

    meta = src.arrays[path]
    coord_paths = tuple(R._coordinate_of(d, path, src) for d in meta.dims)
    coord_attrs = {
        d: src.arrays[c].attrs
        for d, c in zip(meta.dims, coord_paths)
        if c in src.arrays
    }
    yi, xi = _spatial_dims(meta, coord_attrs)
    return {
        "meta": meta,
        "coord_paths": coord_paths,
        "coord_attrs": coord_attrs,
        "yi": yi,
        "xi": xi,
    }


def _array_of(src, variable: str, level) -> str:
    """The path of ``variable`` at ``level`` (``ValueError`` for an unknown name, with its own Fix)."""
    from databricks.labs.gbx.zarr import _read as R

    return R._choose_variables([variable], src, level=level)[0]


def _level_shape(src, variable, lv, sel, isel, cut) -> tuple[int, int]:
    """``(ny, nx)`` of level ``lv`` under ``sel``: the level's own shape, or, when ``sel`` cuts the spatial
    axes, the cells the cut selects (a cut region is smaller than its level)."""
    from databricks.labs.gbx.zarr import _read as R

    path = _array_of(src, variable, lv)
    g = _array_geometry(src, path)
    if cut:
        sizes = [
            a.size for a in R._resolve_axes(src, [path], sel, isel, True, None)[3][path]
        ]
        return sizes[g["yi"]], sizes[g["xi"]]
    return g["meta"].shape[g["yi"]], g["meta"].shape[g["xi"]]


def _plural(n: int, word: str = "frame") -> str:
    return f"{n} {word}{'s' if n != 1 else ''}"


def _refuse_unfit(
    variable, n_frames, shape, budget_mb, where, precision, time_len, whole_len
) -> ValueError:
    """The refusal of frames (more than one) that cannot fit the embed budget, raised before any cell is read.

    ``time_len`` is the steps of the time axis left after any stride (0 if the cube has none) and ``whole_len``
    the steps before it: the refusal names the stride, counted over ``whole_len``, that would make them fit.
    """
    ny, nx = shape
    bpc = _PRECISIONS[precision]
    fit = _frame_budget_bytes(budget_mb) // max(ny * nx * bpc, 1)
    size = n_frames * ny * nx * bpc
    size_text = (
        f"{size / 1_048_576:,.1f} MiB" if size >= 104_858 else f"{size / 1024:,.1f} KiB"
    )
    message = (
        f"{_plural(n_frames)} of {variable!r} at {ny} x {nx} cells ({where}) are {size_text} as {precision}, "
        f"more than fits the {budget_mb:g} MB embed budget"
    )
    if fit < 1:
        return _fix(
            message + " (not even one frame fits).",
            "cut a region with sel= so a frame is smaller, or pass a higher max_embed_mb; one frame "
            "(pin every dimension with sel=, or pass a stride= that leaves one frame) is drawn as a static map "
            "by plot_static or plot_interactive.",
        )
    hints = []
    per = n_frames // time_len if time_len > 1 else 0
    if per and fit >= per:
        k = -(-whole_len // (fit // per))  # the smallest stride whose frames fit
        hints.append(f"pass stride={k} (one step of the time axis in {k})")
    hints.append(
        f"pin a dimension or cut a region with sel= (so that at most {_plural(fit)} are left)"
    )
    if precision == "float32":
        hints.append("use precision='uint16' (half the bytes)")
    hints.append("pass a higher max_embed_mb")
    return _fix(message + f" (at most {_plural(fit)} fit).", ", or ".join(hints) + ".")


def _play_dim(meta, sliders, roles):
    """The name of the time axis among the sliders (``init`` before ``time``: the one the play button runs), or ``None``."""
    for role in ("init", "time"):
        for i in sliders:
            if roles.get(meta.dims[i]) == role:
                return meta.dims[i]
    return None


def _crop_window(src, variable, lv, box):
    """``((row0, row1), (col0, col1))``: the cells of level ``lv`` that the box ``[minx, miny, maxx, maxy]`` (in the
    levels' CRS) touches, and one cell more on every side; ``None`` when the level has no labels to say, or the box
    lies outside it."""
    from databricks.labs.gbx.zarr import _read as R

    geo = _array_geometry(src, _array_of(src, variable, lv))
    paths = [geo["coord_paths"][geo["yi"]], geo["coord_paths"][geo["xi"]]]
    if None in paths:
        return None
    got = R._read_coordinates(src, paths)
    out = []
    for path, lo, hi in ((paths[0], box[1], box[3]), (paths[1], box[0], box[2])):
        labels = np.asarray(got[path], dtype="f8")
        n = labels.size
        if n < 2:
            return None
        half = abs(labels[-1] - labels[0]) / (n - 1) / 2.0
        inside = np.flatnonzero((labels >= lo - half) & (labels <= hi + half))
        if inside.size == 0:
            return None
        out.append((max(int(inside[0]) - 1, 0), min(int(inside[-1]) + 2, n)))
    return out[0], out[1]


def _data_box(spark, path, src, ms, variable, sel, isel, ydim, xdim):
    """``(box, how)``: the box ``[minx, miny, maxx, maxy]`` (in the levels' CRS) of the cells that hold data, and
    where it came from. ``"recorded"``: the pyramid's own ``gbx:cube`` extent, which costs no frame; one recorded in
    another CRS than the levels' is moved to theirs with its edges densified. ``"measured"``: for a pyramid that
    records none (or one whose box or CRS cannot be read), the cells with a value in the coarsest level's frames
    (``sel`` and the thinned time axis applied), read once and reduced a block at a time. ``(None, "")`` when
    neither gives a box.
    """
    from databricks.labs.gbx.zarr import _read as R
    from databricks.labs.gbx.zarr._geozarr import extent_box_in

    coarsest = max(ms.levels, key=lambda lv: ms.cells[lv])  # the largest cell
    apath = _array_of(src, variable, coarsest)
    geo = _array_geometry(src, apath)
    cube = R._root_attrs(src).get("gbx:cube")
    extent = cube.get("extent") if isinstance(cube, dict) else None
    if extent is not None:
        # the box in the levels' CRS: moved there, edges densified, when it is recorded in another
        try:
            level_crs = _grid_crs_of(src, geo)
        except Exception:  # noqa: BLE001 - a level whose CRS cannot be told is measured
            level_crs = None
        box = extent_box_in(extent, level_crs) if level_crs is not None else None
        if box is not None:
            return box, "recorded"
    yi, xi = geo["yi"], geo["xi"]
    paths = [geo["coord_paths"][yi], geo["coord_paths"][xi]]
    if None in paths:
        return None, ""
    labels = R._read_coordinates(src, paths)
    ys, xs = (np.asarray(labels[p], dtype="f8") for p in paths)
    if ys.size < 2 or xs.size < 2:
        return None, ""
    rows = cols = None
    frames = R.gbx_zarr_read(
        spark,
        path,
        level=coarsest,
        sel=sel,
        isel=isel,
        variables=[variable],
        output="blocks",
    )
    for row in frames.toLocalIterator():
        block = R.block_to_numpy(row)
        ok = np.isfinite(block).any(
            axis=tuple(d for d in range(block.ndim) if d not in (yi, xi))
        )
        r = np.flatnonzero(ok.any(axis=1 if yi < xi else 0)) + row["start"][yi]
        c = np.flatnonzero(ok.any(axis=0 if yi < xi else 1)) + row["start"][xi]
        if r.size:
            rows = (
                (r.min(), r.max())
                if rows is None
                else (min(rows[0], r.min()), max(rows[1], r.max()))
            )
            cols = (
                (c.min(), c.max())
                if cols is None
                else (min(cols[0], c.min()), max(cols[1], c.max()))
            )
    if rows is None:
        return None, ""
    hy, hx = (
        abs(ys[-1] - ys[0]) / (ys.size - 1) / 2,
        abs(xs[-1] - xs[0]) / (xs.size - 1) / 2,
    )
    ylo, yhi = sorted((ys[rows[0]], ys[rows[1]]))
    xlo, xhi = sorted((xs[cols[0]], xs[cols[1]]))
    return [xlo - hx, ylo - hy, xhi + hx, yhi + hy], "measured"


def _plan_read(
    spark,
    path,
    src,
    variable,
    level,
    sel,
    dims,
    max_frames,
    budget_mb,
    precision="uint16",
    stride=1,
) -> dict:
    """Everything the read needs, decided on the driver from documents and coordinates alone: the level, the
    selection per dimension (``stride`` applied to the time axis, so skipped frames are never read), the sliders
    and the frame count. Every refusal, the frame cap and the embed budget among them, is raised here, before
    any cell is read."""
    from databricks.labs.gbx.zarr import _read as R

    ms = R.multiscales_of(src)
    # an explicit level is checked now; otherwise it is picked below, once the frame count is known
    chosen = R.resolve_level(src, level, None) if level is not None else None
    finest = ms.finest if ms is not None else None
    probe_level = chosen if chosen is not None else finest
    probe = _array_of(src, variable, probe_level)
    geo = _array_geometry(src, probe)
    meta = geo["meta"]
    isel = None
    dim_coords, _, coords, axes = R._resolve_axes(src, [probe], sel, None, True, None)
    sizes = [a.size for a in axes[probe]]
    sliders, other = _slider_dims(geo, sizes, dims)
    roles = _roles(src, meta, geo, probe)
    time_dim = _play_dim(meta, sliders, roles)
    whole_len = sizes[meta.dims.index(time_dim)] if time_dim is not None else 0
    if stride > 1:
        if time_dim is None:
            raise _fix(
                f"stride={stride} thins the time axis, and {variable!r} has no time or init slider "
                "left to thin.",
                "drop stride, or leave a time or init dimension with more than one label in the selection.",
            )
        ti = meta.dims.index(time_dim)
        kept = [k for s0, e0 in axes[probe][ti].ranges for k in range(s0, e0)][::stride]
        # the thinned axis is given by position, so the others keep their labels and the rest is never read
        sel = {k: v for k, v in (sel or {}).items() if k != time_dim} or None
        isel = {time_dim: kept}
        dim_coords, _, coords, axes = R._resolve_axes(
            src, [probe], sel, isel, True, None
        )
        sizes = [a.size for a in axes[probe]]
        sliders, other = _slider_dims(geo, sizes, dims)
        time_dim = _play_dim(meta, sliders, roles)
    n_frames = (
        int(np.prod([sizes[i] for i in sliders], dtype=np.int64)) if sliders else 1
    )
    time_len = sizes[meta.dims.index(time_dim)] if time_dim is not None else 0
    # the frames of the selection before a stride thinned them
    per = n_frames // max(time_len, 1) if time_dim is not None else n_frames
    total_frames = per * whole_len if whole_len else n_frames
    names = [meta.dims[i] for i in sliders]
    if max_frames is not None and n_frames > max_frames:
        raise ValueError(
            f"zarr_cube_layer: the selection gives {n_frames} frames, more than max_frames={max_frames}. "
            "Fix: pass stride= to thin the time axis, pin a dimension with sel=, or raise max_frames within the embed budget."
        )
    frame_budget = _frame_budget_bytes(budget_mb)
    bpc = _PRECISIONS[precision]
    # more than one frame that cannot fit is refused; a single frame is drawn as a static map instead
    refuse = n_frames > 1
    crop_how = ""
    if ms is not None:
        ydim, xdim = meta.dims[geo["yi"]], meta.dims[geo["xi"]]
        user_cut = ydim in (sel or {}) or xdim in (sel or {})
        # the data box: the pyramid's recorded extent, else (an older pyramid, or another tool's) the cells
        # that hold values at its coarsest level; a region the caller cut is theirs, so it is not cropped
        box = None
        if not user_cut:
            box, crop_how = _data_box(
                spark, path, src, ms, variable, sel, isel, ydim, xdim
            )
        windows = {}
        time_isel = isel

        def level_isel(lv):
            """``isel`` of level ``lv``: the thinned time axis and, with a box, the cells the data covers."""
            win = _crop_window(src, variable, lv, box) if box is not None else None
            windows[lv] = win
            if win is None:
                return time_isel
            return {**(time_isel or {}), ydim: slice(*win[0]), xdim: slice(*win[1])}

        def shape_of(lv):
            iv = level_isel(lv)
            if windows[lv] is not None:
                return (
                    windows[lv][0][1] - windows[lv][0][0],
                    windows[lv][1][1] - windows[lv][1][0],
                ), iv
            return _level_shape(src, variable, lv, sel, iv, user_cut), iv

        if level is None:
            shapes = [(lv, shape_of(lv)[0]) for lv in ms.levels]
            # of equal size, the last: the pyramid lists its levels finest first
            coarsest = min(reversed(shapes), key=lambda x: x[1][0] * x[1][1])
            if (
                refuse
                and n_frames * coarsest[1][0] * coarsest[1][1] * bpc > frame_budget
            ):
                # nothing fits: refuse now, before one frame is read or warped
                raise _refuse_unfit(
                    variable,
                    n_frames,
                    coarsest[1],
                    budget_mb,
                    f"the coarsest level, {coarsest[0]}"
                    + (", cut to the data box" if crop_how else ""),
                    precision,
                    time_len,
                    whole_len,
                )
            chosen = pick_level(shapes, n_frames, frame_budget, bpc)
        else:
            shape, _ = shape_of(chosen)
            if refuse and n_frames * shape[0] * shape[1] * bpc > frame_budget:
                raise _refuse_unfit(
                    variable,
                    n_frames,
                    shape,
                    budget_mb,
                    f"level {chosen}" + (", cut to the data box" if crop_how else ""),
                    precision,
                    time_len,
                    whole_len,
                )
        isel = level_isel(chosen)
        probe = _array_of(src, variable, chosen)
        geo = _array_geometry(src, probe)
        meta = geo["meta"]
        dim_coords, _, coords, axes = R._resolve_axes(
            src, [probe], sel, isel, True, None
        )
        sizes = [a.size for a in axes[probe]]
    else:
        shape = (sizes[geo["yi"]], sizes[geo["xi"]])
        if refuse and n_frames * shape[0] * shape[1] * bpc > frame_budget:
            raise _refuse_unfit(
                variable,
                n_frames,
                shape,
                budget_mb,
                "the store's one level",
                precision,
                time_len,
                whole_len,
            )
    cells = int(np.prod(sizes, dtype=np.int64))
    # the read holds the blocks, the assembled array, the north-up copy and the warp's output at once
    held = cells * max(np.dtype(meta.dtype).itemsize, 4) * _PEAK_FACTOR
    if held > R._budget_bytes():
        from databricks.labs.gbx.zarr.errors import ZarrError

        raise ZarrError(
            f"the selection needs about {held / 1_048_576:,.0f} MiB of {variable!r} on the driver at its peak, "
            f"more than the {R._budget_bytes() / 1_048_576:,.0f} MiB it may hold",
            fix="pass a coarser level=, or cut the selection with sel= or stride=; build a pyramid with "
            "gbx_zarr_pyramid to draw a large cube",
        )
    return {
        "src": src,
        "variable": variable,
        "path": probe,
        "level": chosen if chosen is not None else "0",
        "read_level": chosen,
        "sel": sel,
        "isel": isel,
        "crop": crop_how,
        "total_frames": total_frames,
        "stride": stride,
        "geo": geo,
        "axes": axes[probe],
        "coords": coords,
        "dim_coords": dim_coords[probe],
        "sizes": sizes,
        "slider_ix": sliders,
        "other_ix": other,
        "n_frames": n_frames,
        "sliders": _slider_docs(
            meta, geo, axes[probe], coords, dim_coords[probe], sliders, roles
        ),
        "roles": roles,
        "names": names,
    }


def _slider_dims(geo: dict, sizes: list, dims) -> tuple[list, list]:
    """``(slider positions, other non-spatial positions)`` in the array's dimensions."""
    meta = geo["meta"]
    spatial = {geo["yi"], geo["xi"]}
    nonspatial = [i for i in range(len(meta.dims)) if i not in spatial]
    if dims is None:
        sliders = [i for i in nonspatial if sizes[i] > 1]
    else:
        unknown = [d for d in dims if d not in [meta.dims[i] for i in nonspatial]]
        if unknown:
            have = [meta.dims[i] for i in nonspatial]
            raise _fix(
                f"dims names {unknown!r}, which are not dimensions to slide (the cube has {have}).",
                "name only these dimensions, or leave dims unset.",
            )
        if len(set(dims)) != len(dims):
            raise _fix(
                f"dims repeats a dimension: {list(dims)!r}.",
                "name each dimension once.",
            )
        sliders = [meta.dims.index(d) for d in dims]
    loose = [meta.dims[i] for i in nonspatial if i not in sliders and sizes[i] > 1]
    if loose:
        raise _fix(
            f"{', '.join(loose)} {'has' if len(loose) == 1 else 'have'} more than one label and no slider.",
            "pin it with sel=, for example sel={'"
            + loose[0]
            + "': <label>}, or add it to dims=.",
        )
    return sliders, [i for i in nonspatial if i not in sliders]


def _roles(src, meta, geo: dict, path: str) -> dict:
    """The role of each non-spatial dimension: from the coordinate attributes, and from the pyramid's
    descriptor where it has one (it holds any ``roles=`` override the build was given).
    """
    from databricks.labs.gbx.zarr import _read as R
    from databricks.labs.gbx.zarr._meta import dimension_roles

    spatial = {geo["yi"], geo["xi"]}
    dims = [d for i, d in enumerate(meta.dims) if i not in spatial]
    coord_meta = {
        meta.dims[i]: src.arrays.get(geo["coord_paths"][i])
        for i in range(len(meta.dims))
        if i not in spatial
    }
    roles = dimension_roles(dims, coord_meta)
    cube = R._root_attrs(src).get("gbx:cube")
    for entry in (cube or {}).get("dimensions", []) if isinstance(cube, dict) else []:
        if isinstance(entry, dict) and entry.get("name") in roles and entry.get("role"):
            roles[entry["name"]] = entry["role"]
    return roles


def _text(value) -> str:
    """One label as the slider shows it: a time as ISO text, a lead as an ISO duration, a number plainly."""
    if isinstance(value, np.datetime64):
        text = np.datetime_as_string(value, unit="s")
        return text[:-3] if text.endswith(":00") else text
    if isinstance(value, np.timedelta64):
        from databricks.labs.gbx.tiles import _time

        micros = int(value.astype("timedelta64[us]").astype(np.int64))
        return _time.duration_iso(micros) if micros >= 0 else str(value)
    if isinstance(value, (float, np.floating)):
        return f"{float(value):g}"
    return str(value)


def _selected_labels(axis, values) -> list:
    """The labels of the selected cells of one dimension, in output order (the positions when it has none)."""
    parts = [
        (values[s:e] if values is not None else np.arange(s, e)) for s, e in axis.ranges
    ]
    return list(np.concatenate(parts)) if parts else []


def _slider_docs(meta, geo, axes, coords, coord_paths, sliders, roles) -> list:
    out = []
    for i in sliders:
        dim = meta.dims[i]
        values = coords.get(coord_paths[i]) if coord_paths[i] else None
        labels = [_text(v) for v in _selected_labels(axes[i], values)]
        out.append({"name": dim, "role": roles.get(dim, "dimension"), "values": labels})
    return out


def _read_frames(spark, path: str, variable: str, plan: dict) -> np.ndarray:
    """The selected cells as ``(n, ny, nx)`` float32 in stored orientation, flipped to north up."""
    from databricks.labs.gbx.zarr import _read as R
    from databricks.labs.gbx.zarr.errors import ZarrError

    geo, axes = plan["geo"], plan["axes"]
    meta = geo["meta"]
    rows = R.gbx_zarr_read(
        spark,
        path,
        level=plan["read_level"],
        sel=plan["sel"],
        isel=plan["isel"],
        variables=[variable],
        output="blocks",
    ).collect()
    # the output position of every stored index, along each dimension (a selection can be a list of runs)
    place = []
    for axis, n in zip(axes, meta.shape):
        p = np.full(n, -1, dtype=np.int64)
        at = 0
        for s, e in axis.ranges:
            p[s:e] = np.arange(at, at + (e - s))
            at += e - s
        place.append(p)
    full = np.full(plan["sizes"], np.nan, dtype=np.float32)
    while rows:
        row = rows.pop()  # each block is let go once it is in place
        box = []
        for d, (a, b) in enumerate(zip(row["start"], row["stop"])):
            o = int(place[d][a])
            if o < 0 or int(place[d][b - 1]) != o + (b - a) - 1:
                raise ZarrError(
                    f"a block of {variable!r} lies outside the selection along {meta.dims[d]!r}",
                    fix="read the store again; if it repeats, report it with the store's path",
                )
            box.append(slice(o, o + (b - a)))
        full[tuple(box)] = R.block_to_numpy(row)  # one numpy copy a block
        del row
    yi, xi = geo["yi"], geo["xi"]
    order = plan["slider_ix"] + plan["other_ix"] + [yi, xi]
    ny, nx = plan["sizes"][yi], plan["sizes"][xi]
    frames = np.transpose(full, order).reshape(plan["n_frames"], ny, nx)
    ys, xs = _spatial_labels(plan)
    if ys[0] < ys[-1]:
        frames = frames[:, ::-1, :]
    if xs[0] > xs[-1]:
        frames = frames[:, :, ::-1]
    return np.ascontiguousarray(frames)


def _spatial_labels(plan: dict):
    """The selected y and x labels (decoded), or ``ZarrUnsupported`` when a spatial axis has none."""
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    geo = plan["geo"]
    out = []
    for i in (geo["yi"], geo["xi"]):
        path = plan["dim_coords"][i]
        values = plan["coords"].get(path) if path else None
        if values is None:
            raise ZarrUnsupported(
                f"the {geo['meta'].dims[i]!r} axis of {plan['variable']!r} has no readable coordinate "
                "labels, so the cube cannot be placed on a map",
                fix="give the dimension a coordinate array, or read the store with gbx_zarr_read(output='blocks')",
            )
        out.append(np.asarray(_selected_labels(plan["axes"][i], values), dtype="f8"))
    return out[0], out[1]


# --- placement ---------------------------------------------------------------------------------------


def _grid_crs_text(plan: dict) -> str:
    """The CRS of the cube's grid: a tile-matrix pyramid's own, else the array's ``grid_mapping``, else
    EPSG:4326 for a latitude/longitude grid."""
    return _grid_crs_of(plan["src"], plan["geo"])


def _grid_crs_of(src, geo: dict) -> str:
    """``_grid_crs_text`` of the array ``geo`` describes (``_array_geometry``) in ``src``."""
    from databricks.labs.gbx.zarr import _read as R
    from databricks.labs.gbx.zarr._tiles import _grid_crs, _is_geographic

    tms = R._root_attrs(src).get("gbx:tms")
    tms_id = tms.get("id") if isinstance(tms, dict) else None
    if tms_id == "WebMercatorQuad":
        return "EPSG:3857"
    if tms_id == "WorldCRS84Quad":
        return "EPSG:4326"
    xdim = geo["meta"].dims[geo["xi"]]
    return _grid_crs(
        geo["meta"],
        R._grid_mapping_attrs(src, geo["meta"]),
        _is_geographic(xdim, geo["coord_attrs"].get(xdim)),
    )


def _on_web_mercator(frames: np.ndarray, plan: dict):
    """``(frames, (left, bottom, right, top))`` on Web Mercator: a level already there is placed by its
    labels; any other grid is warped by GDAL over every frame at once, to the same number of cells.
    """
    from databricks.labs.gbx.core.crs import crs_equal, resolve_crs
    from databricks.labs.gbx.zarr._tiles import affine_of
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    ys, xs = _spatial_labels(plan)
    gt = affine_of(ys, xs)
    ny, nx = frames.shape[1:]
    if gt is None:
        raise ZarrUnsupported(
            f"the {plan['variable']!r} grid is not regular with at least two cells along each axis, "
            "so it cannot be placed on a map",
            fix="select at least two cells along latitude and longitude, or resample the store onto a "
            "regular grid (gbx_zarr_pyramid)",
        )
    crs = resolve_crs(_grid_crs_text(plan))
    web = resolve_crs("EPSG:3857")
    left, top = gt[0], gt[3]
    right, bottom = left + nx * gt[1], top + ny * gt[5]
    if crs_equal(crs, web):
        return frames, (left, bottom, right, top)
    if crs.is_geographic:
        frames, (left, bottom, right, top) = _clip_poles(
            frames, (left, bottom, right, top), plan
        )
        ny, nx = frames.shape[1:]
    from rasterio import Affine
    from rasterio.warp import Resampling, calculate_default_transform, reproject

    dst_t, dst_w, dst_h = calculate_default_transform(
        crs,
        web,
        nx,
        ny,
        left,
        bottom,
        right,
        top,
        dst_width=nx,
        dst_height=ny,
    )
    out = np.full((frames.shape[0], dst_h, dst_w), np.nan, dtype=np.float32)
    reproject(
        source=frames,
        destination=out,
        src_transform=Affine(gt[1], 0.0, left, 0.0, gt[5], top),
        src_crs=crs,
        dst_transform=dst_t,
        dst_crs=web,
        src_nodata=np.nan,
        dst_nodata=np.nan,
        resampling=Resampling.nearest,
    )
    wl = dst_t.c
    wt = dst_t.f
    return out, (wl, wt + dst_t.e * dst_h, wl + dst_t.a * dst_w, wt)


def _clip_poles(frames, bounds, plan):
    """Rows beyond the latitudes Web Mercator covers are dropped before a geographic grid is warped."""
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    left, bottom, right, top = bounds
    ny, nx = frames.shape[1:]
    if right > 180.0 + 1e-6 or left < -180.0 - 1e-6:
        raise ZarrUnsupported(
            f"the {plan['variable']!r} longitudes run {left:g} to {right:g}, past the +-180 a map covers",
            fix="build a pyramid with gbx_zarr_pyramid (it rolls 0..360 into -180..180), or pin longitudes with sel=",
        )
    step = (top - bottom) / ny
    centres = top - step * (np.arange(ny) + 0.5)
    keep = np.flatnonzero(np.abs(centres) <= _MERCATOR_LAT)
    if keep.size == 0:
        raise ZarrUnsupported(
            f"{plan['variable']!r} lies wholly beyond latitude {_MERCATOR_LAT}, which Web Mercator does not cover",
            fix="pick a selection nearer the equator with sel=",
        )
    lo, hi = int(keep[0]), int(keep[-1]) + 1
    if lo == 0 and hi == ny:
        return frames, bounds
    return frames[:, lo:hi, :], (left, top - hi * step, right, top - lo * step)


def _corners_of(bounds) -> list:
    """Upper-left, upper-right, lower-right, lower-left as EPSG:4326 ``[lon, lat]`` (the image-source order)."""
    from databricks.labs.gbx.core.crs import get_transformer

    left, bottom, right, top = bounds
    lons, lats = get_transformer("EPSG:3857", "EPSG:4326").transform(
        [left, right, right, left], [top, top, bottom, bottom]
    )
    return [[float(lo), float(la)] for lo, la in zip(lons, lats)]


def _extent_3857(corners) -> tuple:
    """``(left, right, bottom, top)`` in Web Mercator metres of the corners (what the static map draws in)."""
    from databricks.labs.gbx.core.crs import get_transformer

    (w, n), _, (e, s), _ = corners
    xs, ys = get_transformer("EPSG:4326", "EPSG:3857").transform([w, e], [n, s])
    return (xs[0], xs[1], ys[1], ys[0])


# --- the page ----------------------------------------------------------------------------------------


def _colour_table(cmap: str) -> str:
    """The 256-entry colour table as base64 RGB bytes."""
    import matplotlib

    rgba = matplotlib.colormaps[cmap](np.linspace(0.0, 1.0, _LUT_SIZE))
    return base64.b64encode(
        (rgba[:, :3] * 255).round().astype(np.uint8).tobytes()
    ).decode("ascii")


def _blank_png() -> str:
    """A 1 x 1 transparent PNG as a data URL: the image source starts blank, and the script paints the frame."""
    import io

    from PIL import Image

    buf = io.BytesIO()
    Image.new("RGBA", (1, 1), (0, 0, 0, 0)).save(buf, format="PNG")
    return "data:image/png;base64," + base64.b64encode(buf.getvalue()).decode("ascii")


def cube_sources_layers(layer, idx: int) -> tuple:
    """``(sources, layers, embed_bytes, meta)`` of a cube for the MapLibre page.

    The source is an image the page's script repaints with each frame (``updateImage``); a canvas source is
    not used because a canvas texture is not drawn on every browser. ``meta`` carries what the script and the
    slider block need, under ``"cube"``.
    """
    import matplotlib
    import matplotlib.colors as mcolors

    from databricks.labs.gbx.vizx._maplibre import _GBX_EMPHASIS

    cube = layer.data
    n, ny, nx = cube.frames.shape
    sid = f"gbx{idx}"
    cm = matplotlib.colormaps[layer.cmap]
    legend = {
        "label": str(layer.label),
        "vmin": float(layer.vmin),
        "vmax": float(layer.vmax),
        "stops": [mcolors.to_hex(cm(i / 8.0)) for i in range(9)],
    }
    sources = {
        sid: {
            "type": "image",
            "url": _blank_png(),
            "coordinates": cube.corners,
            "_gbx_legend": legend,
        }
    }
    user_opacity = layer.opacity is not None
    lyr = {
        "id": f"{sid}-raster",
        "type": "raster",
        "source": sid,
        "paint": {
            "raster-opacity": layer.opacity if user_opacity else 1.0,
            "raster-fade-duration": 0,
        },
        _GBX_EMPHASIS: [] if user_opacity else ["raster-opacity"],
    }
    play = next(
        (
            j
            for role in ("init", "time")
            for j, d in enumerate(cube.dims)
            if d["role"] == role
        ),
        -1,
    )
    if cube.precision == "uint16":
        codes, offset, step = quantize(cube.frames)
        payload = base64.b64encode(
            np.ascontiguousarray(codes, dtype="<u2").tobytes()
        ).decode("ascii")
    else:
        offset = step = 0.0
        payload = base64.b64encode(
            np.ascontiguousarray(cube.frames, dtype="<f4").tobytes()
        ).decode("ascii")
    meta = {
        "cube": {
            "source": sid,
            "label": str(layer.label),
            "n": int(n),
            "ny": int(ny),
            "nx": int(nx),
            "corners": cube.corners,
            "vmin": float(layer.vmin),
            "vmax": float(layer.vmax),
            "lut": _colour_table(layer.cmap),
            "frames": payload,
            "precision": cube.precision,
            "offset": offset,
            "step": step,
            "dims": cube.dims,
            "play": play,
            "level": cube.level,
        }
    }
    return sources, [lyr], len(payload), meta


def cube_blocks(cubes: list, uid: str, first_top: int) -> tuple[str, str]:
    """The slider panel and readout of every cube on the map (HTML), then the script (JS).

    ``first_top`` is the pixel row the first panel starts at, below any series sliders. The script runs
    inside the map's scope (``map`` is its map); it paints each frame on a canvas of its own and hands the
    picture to the map's image source.
    """
    from databricks.labs.gbx.vizx._maplibre import _json_for_script

    blocks, scripts = [], []
    top = first_top
    for j, c in enumerate(cubes):
        key = f"{uid}_c{j}"
        rows = []
        for d, dim in enumerate(c["dims"]):
            play = (
                f'<button id="{key}_play" type="button">&#9654;</button>'
                if d == c["play"]
                else '<span style="display:inline-block;width:22px"></span>'
            )
            m = len(dim["values"])
            rows.append(
                '  <div style="display:flex;align-items:center;gap:6px;margin:2px 0">'
                f"{play}"
                f'<span style="min-width:48px">{_html.escape(str(dim["name"]))}</span>'
                f'<input type="range" id="{key}_s{d}" min="0" max="{max(m - 1, 0)}" value="0" step="1" '
                'style="width:200px;flex:1 1 60px;min-width:60px;vertical-align:middle">'
                f'<span id="{key}_l{d}" style="white-space:nowrap;min-width:90px">'
                f'{_html.escape(str(dim["values"][0])) if m else ""}</span></div>'
            )
        panel = (
            f'<div class="gbx-cube" style="position:absolute;top:{top}px;left:10px;z-index:2;'
            "max-width:calc(100% - 70px);box-sizing:border-box;background:rgba(255,255,255,.9);"
            'padding:4px 8px;font:12px sans-serif;border-radius:4px">\n'
            + "\n".join(rows)
            + "\n</div>"
            if rows
            else ""
        )
        readout = (
            f'<div id="{key}_val" style="position:absolute;bottom:38px;left:12px;z-index:2;display:none;'
            "background:rgba(255,255,255,.92);padding:3px 8px;font:12px sans-serif;border-radius:4px;"
            'pointer-events:none"></div>'
        )
        blocks.append(f"{panel}\n{readout}")
        top += _FRAME_ROW_PX * max(len(c["dims"]), 1) + 14
        spec = {k: v for k, v in c.items() if k != "frames"}
        # one pass: the text put in is never scanned for the other marker
        fill = {
            "__SPEC__": _json_for_script({**spec, "key": key}),
            "__FRAMES__": _json_for_script(c["frames"]),
        }
        scripts.append(
            re.sub("__SPEC__|__FRAMES__", lambda m: fill[m.group(0)], _CUBE_JS)
        )
    return "\n".join(blocks), "\n  ".join(scripts)


_CUBE_JS = """(function () {
    const C = __SPEC__;
    const bin = atob(__FRAMES__), u8 = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) u8[i] = bin.charCodeAt(i);
    // the values: uint16 codes (0 = no value) read back as offset + (code - 1) * step, or float32 as they are
    const Q = C.precision === "uint16";
    const F = Q ? new Uint16Array(u8.buffer) : new Float32Array(u8.buffer);
    const valueAt = (i) => { const c = F[i]; return Q ? (c === 0 ? NaN : C.offset + (c - 1) * C.step) : c; };
    const lb = atob(C.lut), lut = new Uint8Array(lb.length);
    for (let i = 0; i < lb.length; i++) lut[i] = lb.charCodeAt(i);
    const cv = document.createElement("canvas");
    cv.width = C.nx; cv.height = C.ny;
    const ctx = cv.getContext("2d");
    const img = ctx.createImageData(C.nx, C.ny), N = C.nx * C.ny;
    const sliders = C.dims.map((d, i) => document.getElementById(C.key + "_s" + i));
    const span = C.vmax > C.vmin ? C.vmax - C.vmin : 1;
    let cur = 0;
    function frame() {
      let k = 0;
      for (let d = 0; d < sliders.length; d++) k = k * C.dims[d].values.length + (+sliders[d].value);
      return k;
    }
    function draw() {
      cur = frame();
      const base = cur * N, px = img.data;
      for (let i = 0; i < N; i++) {
        const v = valueAt(base + i), o = 4 * i;
        if (!Number.isFinite(v)) { px[o + 3] = 0; continue; }
        let t = (v - C.vmin) / span;
        t = t < 0 ? 0 : (t > 1 ? 1 : t);
        const j = 3 * Math.round(t * 255);
        px[o] = lut[j]; px[o + 1] = lut[j + 1]; px[o + 2] = lut[j + 2]; px[o + 3] = 255;
      }
      ctx.putImageData(img, 0, 0);
      C.dims.forEach((d, i) => {
        document.getElementById(C.key + "_l" + i).textContent = d.values[+sliders[i].value];
      });
      push();
    }
    let queued = false;
    function send() {
      queued = false;
      try {
        const s = map.getSource(C.source);
        if (s && typeof s.updateImage === "function") {
          s.updateImage({url: cv.toDataURL(), coordinates: C.corners});
        }
      } catch (err) { /* the style is not loaded yet: the load handler sends the frame */ }
    }
    // a drag fires many input events: paint each, but encode and send the picture once per animation frame
    function push() {
      if (queued) return;
      queued = true;
      if (typeof requestAnimationFrame === "function") requestAnimationFrame(send); else send();
    }
    map.on("load", push);
    sliders.forEach((s) => s.addEventListener("input", draw));
    if (C.play >= 0) {
      let timer = null;
      const t = sliders[C.play], n = C.dims[C.play].values.length;
      document.getElementById(C.key + "_play").addEventListener("click", () => {
        if (timer) { clearInterval(timer); timer = null; return; }
        timer = setInterval(() => { t.value = (+t.value + 1) % n; draw(); }, 700);
      });
    }
    const rd = document.getElementById(C.key + "_val");
    const my = (lat) => Math.log(Math.tan(Math.PI / 4 + lat * Math.PI / 360));
    const w = C.corners[0][0], nl = C.corners[0][1], e = C.corners[2][0], sl = C.corners[2][1];
    const yn = my(nl), ys = my(sl);
    map.on("mousemove", (ev) => {
      const fx = (ev.lngLat.lng - w) / (e - w), fy = (yn - my(ev.lngLat.lat)) / (yn - ys);
      if (!(fx >= 0 && fx < 1 && fy >= 0 && fy < 1)) { rd.style.display = "none"; return; }
      const v = valueAt(cur * N + Math.floor(fy * C.ny) * C.nx + Math.floor(fx * C.nx));
      // a uint16 value is within half a step of the stored one: say so beside it
      rd.textContent = C.label + ": " + (Number.isFinite(v)
        ? Number(v.toPrecision(6)) + (Q ? " \\u00b1" + Number((C.step / 2).toPrecision(2)) : "")
        : "no data");
      rd.style.display = "block";
    });
    map.on("mouseout", () => { rd.style.display = "none"; });
    draw();
  })();"""


# --- the static fallback -------------------------------------------------------------------------------


def _frame_layer(layer, k: int):
    """Frame ``k`` of a cube, coloured, as a raster layer placed in Web Mercator metres."""
    import matplotlib

    from databricks.labs.gbx.vizx._layers import raster_layer

    cube = layer.data
    frame = cube.frames[k]
    span = layer.vmax - layer.vmin if layer.vmax > layer.vmin else 1.0
    unit = np.clip((frame - layer.vmin) / span, 0.0, 1.0)
    rgba = (matplotlib.colormaps[layer.cmap](np.nan_to_num(unit)) * 255).astype(
        np.uint8
    )
    rgba[~np.isfinite(frame), 3] = 0
    out = raster_layer(rgba, opacity=layer.opacity)
    out.extent = _extent_3857(cube.corners)
    return out


def decode_cube_for_static(layer, warn_msgs: list, max_embed_mb):
    """The static fallback of a cube: its last frame, coloured, as a raster layer placed in Web Mercator metres."""
    from databricks.labs.gbx.vizx._maplibre import _warn_static_fallback

    cube = layer.data
    n = cube.frames.shape[0]
    shown = (
        ", ".join(f"{d['name']}={d['values'][-1]}" for d in cube.dims)
        or "the only frame"
    )
    _warn_static_fallback(
        max_embed_mb,
        f"prepare_layers: the {n} frames of the cube (level {cube.level}) do not fit the embed budget "
        f"({max_embed_mb:g} MB); the static fallback shows the last one ({shown}) only. Fix: pin a "
        "dimension or cut a region with sel= so fewer frames are left, or pass a higher max_embed_mb to "
        "zarr_cube_layer and to plot_interactive.",
        warn_msgs,
    )
    return _frame_layer(layer, n - 1)


def cube_for_plot_static(layer):
    """What ``plot_static`` draws for a cube: its one frame. A longer cube is refused with a Fix."""
    n = layer.data.frames.shape[0]
    if n != 1:
        raise ValueError(
            f"plot_static: a zarr_cube layer of {n} frames has sliders, which a static map cannot show. "
            "Fix: use plot_interactive, or pin one frame with sel= in zarr_cube_layer."
        )
    return _frame_layer(layer, 0)
