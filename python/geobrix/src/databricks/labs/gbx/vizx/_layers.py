"""Layer model for the unified VizX viewers (vector / raster / grid / pmtiles / pmtiles_series / zarr_cube)."""

from dataclasses import dataclass
from typing import Any, Optional

_VALID = {
    "vector",
    "raster",
    "grid",
    "pmtiles",
    "pmtiles_series",
    "point_cloud",
    "zarr_cube",
}


@dataclass
class Layer:
    kind: str
    data: Any
    geom_col: Optional[str] = None
    cellid_col: Optional[str] = None
    column: Optional[str] = None
    grid_system: Optional[str] = None
    grid_conf: Optional[dict] = None
    cmap: str = "viridis"
    category_colors: Optional[dict] = None
    scale: str = "linear"
    opacity: Optional[float] = None
    color: Optional[str] = None
    width: Optional[float] = None
    fill: bool = True
    band: Optional[int] = None
    style: Optional[dict] = None
    vmin: Optional[float] = None
    vmax: Optional[float] = None
    simplify: Optional[dict] = None
    label: Optional[str] = None
    max_points: Optional[int] = None
    point_size: Optional[float] = None
    crs: Any = None
    # (left, right, bottom, top) in EPSG:3857 metres for an ndarray raster that is
    # georeferenced (a decoded PMTiles overview); None = pixel space, unplaceable.
    extent: Optional[tuple] = None
    # The Style this layer is drawn in (set by apply_style); None = the unstyled look.
    theme: Any = None
    # Edge colour of a styled polygon layer; None = the style's.
    edgecolor: Optional[str] = None
    # A pmtiles_series_layer's raster legend ({"label", "marks": [{"pos", "text", "color"}]}) and credit line.
    legend: Optional[dict] = None
    attribution: Optional[str] = None

    def __post_init__(self):
        if self.kind not in _VALID:
            raise ValueError(f"Layer.kind must be one of {_VALID}, got {self.kind!r}")


def vector_layer(
    data,
    *,
    geom_col=None,
    column=None,
    cmap="viridis",
    category_colors=None,
    scale="linear",
    fill=True,
    color=None,
    width=None,
    opacity=None,
    simplify=None,
    label=None,
    edgecolor=None,
):
    """A vector layer colored by ``column`` (through ``cmap``) or a single ``color``.

    ``category_colors`` (with ``column``) overrides ``cmap`` with an explicit
    ``{category_value: color}`` map, so each category renders in its own stable,
    meaningful color and the legend lists the present categories in the map's
    order -- e.g. a land-cover map reading ``{"vegetation": "green",
    "impervious": "gray", ...}`` instead of a colormap's arbitrary (alphabetical)
    assignment. Categories present in the data but absent from the map fall back
    to a neutral gray and are appended to the legend.

    ``edgecolor`` sets the edge of a polygon layer drawn with a ``style``; without one
    the edge is the layer color, or the style's edge for a layer colored by a column.
    """
    return Layer(
        "vector",
        data,
        geom_col=geom_col,
        column=column,
        cmap=cmap,
        category_colors=category_colors,
        scale=scale,
        fill=fill,
        color=color,
        width=width,
        opacity=opacity,
        simplify=simplify,
        label=label,
        edgecolor=edgecolor,
    )


def raster_layer(data, *, band=None, cmap="viridis", opacity=1.0, label=None):
    return Layer("raster", data, band=band, cmap=cmap, opacity=opacity, label=label)


def point_cloud_layer(
    data,
    *,
    column=None,
    cmap="viridis",
    category_colors=None,
    max_points=150_000,
    point_size=2.0,
    opacity=None,
    crs=None,
    label=None,
):
    """A LiDAR/point-cloud layer rendered as a decimated 2D scatter (static compositor).

    ``data`` is a LAS/LAZ file path (read via ``laspy``), a GeoDataFrame of Points
    (elevation from 3D geometry or a ``z`` column), or a pandas DataFrame with
    ``x``/``y``/``z`` columns. Points are colored by ``column`` if given, else by
    elevation ``z`` (a continuous ``cmap``); pass ``category_colors`` with a
    categorical ``column`` (e.g. classification) for explicit per-class colors and a
    discrete legend. Clouds larger than ``max_points`` are randomly decimated (seeded)
    so the render stays in memory. ``crs`` overrides the source CRS (the LAZ header /
    GeoDataFrame ``.crs``); points reproject to Web Mercator to compose over raster /
    vector layers, or draw in native coordinates when no CRS is known.

    Point-cloud layers render only in the static compositor (``plot_static``);
    interactive and 3D rendering are a planned follow-on.
    """
    return Layer(
        "point_cloud",
        data,
        column=column,
        cmap=cmap,
        category_colors=category_colors,
        max_points=max_points,
        point_size=point_size,
        opacity=opacity,
        crs=crs,
        label=label,
    )


def grid_layer(
    data,
    *,
    grid_system,
    cellid_col=None,
    column=None,
    cmap="viridis",
    scale="linear",
    opacity=0.7,
    grid_conf=None,
    label=None,
):
    """A grid (H3 / BNG / quadbin) layer, colored per cell by ``column`` through ``cmap``.

    ``scale`` controls the value→color mapping: ``"linear"`` (default) spreads color
    evenly across min..max; ``"quantile"`` spreads by percentile rank, so a skewed
    distribution (e.g. most cells holding a small count with a long tail) stays visually
    distinguishable instead of collapsing into one end of the colormap.
    """
    return Layer(
        "grid",
        data,
        grid_system=grid_system,
        cellid_col=cellid_col,
        column=column,
        cmap=cmap,
        scale=scale,
        opacity=opacity,
        grid_conf=grid_conf,
        label=label,
    )


def pmtiles_layer(
    data,
    *,
    column=None,
    cmap="viridis",
    vmin=None,
    vmax=None,
    style=None,
    simplify=None,
    label=None,
    opacity=None,
    color=None,
):
    """A PMTiles layer (raster or vector, auto-detected from the archive tile type).

    ``opacity`` sets raster-opacity (raster tiles) or fill-opacity (vector tiles);
    ``color`` sets the fill-color for vector tiles. Both default to None → the tier's
    standard defaults (raster-opacity 1.0; vector fill from ``emphasis``). Use a low
    ``opacity`` to make a PMTiles layer a muted underlay/context in a multi-layer overlay.

    A vector archive can be a choropleth: ``column`` names a numeric tile property and
    ``cmap`` the colormap that colours it between ``vmin`` and ``vmax`` (default: the 2nd
    to 98th percentile of the property, read from the archive at one zoom). ``label``
    titles the legend. ``column`` cannot combine with ``color``. A remote ``https://``
    archive has no bytes to read, so it needs both ``vmin`` and ``vmax``.

    ``style`` is refused: it never had an effect. Use ``column`` / ``cmap`` / ``vmin`` /
    ``vmax`` / ``color`` / ``opacity``.
    """
    if style is not None:
        raise ValueError(
            "pmtiles_layer: style= is not supported. Fix: colour a vector archive by a "
            "tile property with column=, cmap=, vmin= and vmax=, or set color= / "
            "opacity=."
        )
    if column is None:
        if vmin is not None or vmax is not None:
            raise ValueError(
                "pmtiles_layer: vmin= / vmax= set the range of a property colour ramp. "
                "Fix: pass column= (the tile property to colour by), or drop them."
            )
    else:
        if color is not None:
            raise ValueError(
                "pmtiles_layer: column= and color= both set the fill. Fix: pass one."
            )
        if vmin is not None and vmax is not None and not vmin < vmax:
            raise ValueError(
                f"pmtiles_layer: vmin must be below vmax; got vmin={vmin!r}, vmax={vmax!r}. "
                "Fix: pass a vmin that is lower than vmax."
            )
    return Layer(
        "pmtiles",
        data,
        column=column,
        cmap=cmap,
        vmin=vmin,
        vmax=vmax,
        simplify=simplify,
        label=label,
        opacity=opacity,
        color=color,
    )


def pmtiles_series_layer(
    root,
    *,
    steps=None,
    max_steps=24,
    column=None,
    cmap="viridis",
    vmin=None,
    vmax=None,
    opacity=None,
    color=None,
    label=None,
    legend_title=None,
    legend_stops=None,
):
    """A tile series (``series.json`` or ``tilejson.json`` with a ``time`` block) with a time slider.

    ``steps`` picks tokens or ISO values; unset, the latest ``max_steps`` steps. Each step is
    embedded like a ``pmtiles_layer``; the embed budget may show fewer, and the audit line says
    how many. ``plot_interactive`` draws one map with a slider, a play button and a step label
    (plain HTML, no widget library). The colour options are those of ``pmtiles_layer``; with
    ``column`` and no ``vmin`` / ``vmax``, one colour range covers every shown step.

    A raster series has no property to colour a legend from, so ``legend_stops`` draws one. It is a list
    of ``(value, "#hex")`` or ``(value, "#hex", "text")`` stops in ascending value order; the bar blends the
    colours, and each stop is labelled with its value (or its text) at the place that value falls on the bar.
    ``legend_title`` (default ``label``) names the quantity and its unit. The map shows one legend, whatever
    the number of steps. The root's ``attribution`` is the map's credit line. Since 0.6.2.
    """
    import json
    import os

    from databricks.labs.gbx.ds._listing import to_local_path

    if column is None:
        if vmin is not None or vmax is not None:
            raise ValueError(
                "pmtiles_series_layer: vmin= / vmax= set the range of a property colour ramp. "
                "Fix: pass column= (the tile property to colour by), or drop them."
            )
    else:
        if color is not None:
            raise ValueError(
                "pmtiles_series_layer: column= and color= both set the fill. Fix: pass one."
            )
        if vmin is not None and vmax is not None and not vmin < vmax:
            raise ValueError(
                f"pmtiles_series_layer: vmin must be below vmax; got vmin={vmin!r}, "
                f"vmax={vmax!r}. Fix: pass a vmin that is lower than vmax."
            )
    if legend_title is not None and legend_stops is None:
        raise ValueError(
            "pmtiles_series_layer: legend_title= names the legend that legend_stops= draws. "
            "Fix: pass legend_stops= as well, or drop legend_title="
        )
    legend = _series_legend(legend_title or label, legend_stops, column)
    if steps is not None and len(steps) == 0:
        raise ValueError(
            "pmtiles_series_layer: steps= is empty, so there is nothing to show. "
            "Fix: pass at least one token or value, or leave steps unset for the latest max_steps."
        )
    if steps is None and not (isinstance(max_steps, int) and max_steps >= 1):
        raise ValueError(
            f"pmtiles_series_layer: max_steps must be a whole number of at least 1; got {max_steps!r}. "
            "Fix: pass max_steps=24, or pick steps= by token."
        )
    base = to_local_path(str(root)).rstrip("/")
    doc_path = next(
        (
            os.path.join(base, n)
            for n in ("series.json", "tilejson.json")
            if os.path.isfile(os.path.join(base, n))
        ),
        None,
    )
    if doc_path is None:
        raise ValueError(
            f"pmtiles_series_layer: {base} has no series.json or tilejson.json. "
            "Fix: pass the root a series writer made"
        )
    with open(doc_path) as fh:
        doc = json.load(fh)
    t = doc.get("time") or {}
    pairs = list(zip(t.get("tokens", []), t.get("values", [])))
    if not pairs:
        raise ValueError(
            f"pmtiles_series_layer: {doc_path} has no time steps. "
            "Fix: write at least one step first"
        )
    if steps is None:
        chosen = pairs[-max_steps:]
    else:
        by = {
            **{tok: (tok, v) for tok, v in pairs},
            **{v: (tok, v) for tok, v in pairs},
        }
        missing = [s for s in steps if str(s) not in by]
        if missing:
            raise ValueError(
                f"pmtiles_series_layer: {', '.join(map(str, missing))} is not a step of {base}. "
                "Fix: pass tokens or values from the root's time block"
            )
        picked = {by[str(s)][0] for s in steps}
        chosen = [p for p in pairs if p[0] in picked]  # slider order is time order
    folder = os.path.basename(doc_path) == "tilejson.json"
    paths = [
        (
            tok,
            os.path.join(base, tok) if folder else os.path.join(base, f"{tok}.pmtiles"),
        )
        for tok, _ in chosen
    ]
    gone = [
        p for _, p in paths if not (os.path.isdir(p) if folder else os.path.isfile(p))
    ]
    if gone:
        raise ValueError(
            f"pmtiles_series_layer: step {gone[0]} is listed in the root but missing. "
            "Fix: rewrite the series root, or pass steps= that exist"
        )
    data = {
        "root": base,
        "folder": folder,
        "doc": doc,
        "steps": paths,
        "values": dict(chosen),
    }
    return Layer(
        "pmtiles_series",
        data,
        column=column,
        cmap=cmap,
        vmin=vmin,
        vmax=vmax,
        label=label,
        opacity=opacity,
        color=color,
        legend=legend,
        attribution=(str(doc["attribution"]) if doc.get("attribution") else None),
    )


def _series_legend(title, stops, column):
    """The legend descriptor of ``legend_stops`` (marks placed by value), or None; refuses a malformed set."""
    if stops is None:
        return None
    if column is not None:
        raise ValueError(
            "pmtiles_series_layer: legend_stops= draws a legend for a raster series, and column= already draws "
            "one for a vector series. Fix: drop legend_stops=, or drop column="
        )
    stops = list(stops)
    if len(stops) < 2:
        raise ValueError(
            "pmtiles_series_layer: legend_stops= needs at least two stops. "
            'Fix: pass [(low, "#hex"), (high, "#hex")] or more'
        )
    try:
        vals = [float(st[0]) for st in stops]
        colors = [str(st[1]) for st in stops]
        texts = [str(st[2]) if len(st) > 2 else f"{float(st[0]):g}" for st in stops]
    except (TypeError, ValueError, IndexError):
        raise ValueError(
            "pmtiles_series_layer: each legend stop is (value, color) or (value, color, text), "
            "with a number as value. "
            'Fix: pass stops like (1000, "#4678dc")'
        ) from None
    if any(b <= a for a, b in zip(vals, vals[1:])):
        raise ValueError(
            "pmtiles_series_layer: legend_stops= must run in ascending value order. "
            "Fix: sort the stops by value, without repeats"
        )
    lo, span = vals[0], vals[-1] - vals[0]
    return {
        "label": str(title) if title else "",
        "marks": [
            {"pos": (v - lo) / span, "text": t, "color": c}
            for v, t, c in zip(vals, texts, colors)
        ],
    }


def choropleth_layer(
    data,
    column,
    *,
    style="light",
    hue=None,
    scale="quantile",
    geom_col=None,
    opacity=None,
    width=None,
    label=None,
):
    """A vector layer shaded by ``column`` through the style's sequential ramp.

    ``hue`` picks the ramp (``"blue"`` or ``"orange"``; default the style's). The
    default ``scale="quantile"`` cuts the values into ``style.classes`` classes with
    about the same number of features each, so a few very high values do not wash out
    the rest. Static and interactive maps use the same classes. ``"linear"`` spreads
    the ramp evenly from the lowest to the highest value instead.

    ``style`` is a preset name or a :class:`~databricks.labs.gbx.vizx.Style`; pass the
    same one to ``plot_static`` / ``plot_interactive``.
    """
    from databricks.labs.gbx.vizx._style import get_style

    st = get_style(style)
    if st is None:
        raise ValueError(
            "choropleth_layer: style= is required to pick the ramp. "
            "Fix: pass 'light', 'dark' or a Style."
        )
    if scale not in ("quantile", "linear"):
        raise ValueError(
            f"choropleth_layer: scale must be 'quantile' or 'linear'; got {scale!r}."
        )
    return vector_layer(
        data,
        geom_col=geom_col,
        column=column,
        cmap=st.cmap(hue),
        scale=scale,
        opacity=opacity,
        width=width,
        label=label or column,
    )


def _looks_pmtiles(obj) -> bool:
    if isinstance(obj, (bytes, bytearray)):
        return obj[:7] == b"PMTiles"
    if isinstance(obj, str):
        return obj.endswith(".pmtiles")
    return False


def as_layers(obj) -> list:
    """Coerce a Layer / list[Layer] / bare input into list[Layer]."""
    if isinstance(obj, (list, tuple)) and len(obj) == 0:
        raise ValueError("as_layers: no layers provided")
    if isinstance(obj, Layer):
        return [obj]
    if (
        isinstance(obj, (list, tuple))
        and obj
        and all(isinstance(x, Layer) for x in obj)
    ):
        return list(obj)
    if _looks_pmtiles(obj):
        return [pmtiles_layer(obj)]
    # bare point cloud: a LAS/LAZ path -> point_cloud (else it would wrongly fall
    # through to vector_layer, which cannot read a point-cloud file).
    if isinstance(obj, str) and obj.lower().endswith((".laz", ".las")):
        return [point_cloud_layer(obj)]
    # bare raster: a path to a known raster ext, ndarray, or tile struct -> raster; else vector.
    if isinstance(obj, str) and obj.lower().endswith((".tif", ".tiff", ".cog")):
        return [raster_layer(obj)]
    try:
        import numpy as np

        if isinstance(obj, np.ndarray):
            return [raster_layer(obj)]
    except ImportError:
        pass
    return [vector_layer(obj)]
