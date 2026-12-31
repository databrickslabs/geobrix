"""Static (non-interactive) map rendering for gbx.vizx.

plot_static renders Spark- or GeoPandas-derived geometries / DGGS cells over a
contextily basemap as a static matplotlib figure -- the GitHub-renderable
counterpart to GeoDataFrame.explore(). Requires the [vizx] extra.
"""

import warnings

_GEOM_COL_CANDIDATES = ("wkt", "geometry", "geom", "ewkt", "wkb", "ewkb")
_CELL_COL_CANDIDATES = ("cellid", "cell", "cell_id", "h3", "quadbin", "bng", "index")

# Sentinel marking a styling kwarg the caller did NOT pass, so emphasis controls
# its default. An explicit value (including None) replaces the sentinel and wins.
_UNSET = object()

# ---------------------------------------------------------------------------
# emphasis styling defaults (static / matplotlib tier)
# ---------------------------------------------------------------------------
#
# ``emphasis="data"`` makes a newly-added data layer pop against the
# full-strength basemap; ``emphasis="blend"`` (default) reproduces the prior soft render.
# These set DEFAULTS only -- an explicit user kwarg (alpha/edgecolor/markersize/
# linewidth) always wins.
_STATIC_EMPHASIS = {
    "data": {
        "alpha": 0.85,
        "edgecolor": "#222222",
        "linewidth": 0.6,
        # point/line emphasis: bump marker size and line width, dark point edge.
        "markersize": 30,
        "point_edgecolor": "#222222",
        "line_linewidth": 2.0,
        # raster (COG / ndarray): vivid colormap at full strength.
        "cmap": "viridis",
        "raster_alpha": 1.0,
    },
    "blend": {
        # EXACTLY prior behavior: alpha 0.8, edgecolor "face" (no bold outline), no
        # forced linewidth/markersize, raster imshow at alpha 1.0 (no prior alpha).
        "alpha": 0.8,
        "edgecolor": "face",
        "linewidth": None,
        "markersize": None,
        "point_edgecolor": None,
        "line_linewidth": None,
        "cmap": "viridis",
        "raster_alpha": 1.0,
    },
}


def _validate_emphasis(emphasis):
    if emphasis not in _STATIC_EMPHASIS:
        raise ValueError(f"emphasis must be 'data' or 'blend'; got {emphasis!r}")
    return emphasis


def _geom_strategy(dtype):
    """Decode strategy for a Spark geometry column's dataType.

    Returns 'native' (Databricks GEOMETRY/GEOGRAPHY -> st_asbinary in Spark),
    'binary' (WKB/EWKB), or 'string' (WKT/EWKT). Raises ValueError otherwise.
    """
    name = dtype.typeName().lower()
    simple = dtype.simpleString().lower()
    if (
        "geometry" in name
        or "geography" in name
        or "geometry" in simple
        or "geography" in simple
    ):
        return "native"
    if name == "binary":
        return "binary"
    if name == "string":
        return "string"
    raise ValueError(
        f"plot_static: geometry column has unsupported type {dtype.simpleString()!r}; "
        "coerce it to WKB/WKT first (e.g. st_asbinary(col) / st_astext(col)), or "
        "pass grid_system= for DGGS cell ids."
    )


def _detect_geom_col(df, grid_system):
    """Auto-detect the geometry/cell column name. Raise ValueError if ambiguous."""
    cols = df.columns
    lower = {c.lower(): c for c in cols}
    if grid_system is not None:
        for cand in _CELL_COL_CANDIDATES:
            if cand in lower:
                return lower[cand]
        if len(cols) == 1:
            return cols[0]
        raise ValueError(
            "plot_static: could not auto-detect the cell-id column; pass "
            f"geom_col= explicitly (columns: {cols})."
        )
    for f in df.schema.fields:
        s = f.dataType.simpleString().lower()
        if "geometry" in s or "geography" in s:
            return f.name
    for cand in _GEOM_COL_CANDIDATES:
        if cand in lower:
            return lower[cand]
    raise ValueError(
        "plot_static: could not auto-detect the geometry column; pass geom_col= "
        f"explicitly (columns: {cols})."
    )


def _collect_limited(df, max_rows, sample_seed=None):
    """Collect a Spark DataFrame to pandas with a truncate-and-warn row guard.

    ``sample_seed=None`` keeps the first ``max_rows`` rows (``.limit``); an int
    draws a reproducible seeded sample. Delegates to the shared adapter helper so
    plotters and adapters share one capping implementation.
    """
    from databricks.labs.gbx.vizx._vector import _collect_capped

    return _collect_capped(df, max_rows, sample_seed, "plot_static")


def _h3_boundary(cell):
    import h3
    from shapely.geometry import Polygon

    idx = cell if isinstance(cell, str) else h3.int_to_str(int(cell))
    ring = h3.cell_to_boundary(idx)  # (lat, lng) pairs in h3 v4
    return Polygon([(lng, lat) for lat, lng in ring])


def _h3_boundaries(values):
    return [_h3_boundary(c) for c in values]


def _quadbin_boundaries(values):
    # Drive the lightweight (pygx) scalar cell->WKB on the driver, per cell,
    # exactly as the gbx_quadbin_aswkb pandas_udf does. Quadbin cells are bigint
    # (lon/lat tile bounds, EPSG:4326).
    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pygx import _quadbin

    return [parse_geom(_quadbin.as_wkb(int(c))) for c in values]


def _bng_boundaries(values):
    # Mirror gbx_bng_aswkb: _bng.parse() decodes the STRING cellid to its int
    # form, then cell_aswkb builds the cell polygon in EPSG:27700.
    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pygx import _bng

    return [parse_geom(_bng.cell_aswkb(_bng.parse(c))) for c in values]


def _custom_boundaries(values, grid_conf):
    # Custom grids are not global: a cell id only resolves with the grid's
    # config (origin/extents/cell sizes/srid). Reuse the lightweight
    # _custom.conf_from_row + cell_aswkb (the same path as gbx_custom_cellaswkb).
    # Returns (geometries, srid); srid<=0 means the grid declares no CRS.
    from databricks.labs.gbx._geom import parse_geom
    from databricks.labs.gbx.pygx import _custom

    if grid_conf is None:
        raise ValueError(
            "plot_static: grid_system='custom' requires grid_conf= -- the grid "
            "spec (Row/dict with bound_x_min/max, bound_y_min/max, cell_splits, "
            "root_cell_size_x/y, srid) that defines the custom grid."
        )
    conf = _custom.conf_from_row(grid_conf)
    srid = conf.srid if conf.srid and conf.srid > 0 else None
    geoms = [parse_geom(_custom.cell_aswkb(conf, int(c))) for c in values]
    return geoms, srid


# grid_system -> (cell-ids -> boundary geometries, source EPSG). h3/quadbin are
# lon/lat (4326); BNG is British National Grid eastings/northings (27700).
# 'custom' is handled separately in _resolve_cells: it needs grid_conf and its
# CRS comes from the grid spec, not a fixed EPSG.
_GRID_DISPATCH = {
    "h3": (_h3_boundaries, 4326),
    "quadbin": (_quadbin_boundaries, 4326),
    "bng": (_bng_boundaries, 27700),
}

_GRID_SYSTEMS = (*_GRID_DISPATCH, "custom")


def _resolve_cells(data, col, grid_system, max_rows, grid_conf, sample_seed=None):
    """DGGS cell-id column -> boundary-polygon GeoDataFrame in the grid's CRS."""
    import geopandas as gpd

    if grid_system not in _GRID_SYSTEMS:
        raise ValueError(
            f"plot_static: grid_system={grid_system!r} is not one of "
            f"{sorted(_GRID_SYSTEMS)} or None."
        )
    pdf = _collect_limited(data, max_rows, sample_seed)
    cells = pdf[col].tolist()
    if grid_system == "custom":
        geometry, srid = _custom_boundaries(cells, grid_conf)
    else:
        boundaries, srid = _GRID_DISPATCH[grid_system]
        geometry = boundaries(cells)
    return gpd.GeoDataFrame(pdf.drop(columns=[col]), geometry=geometry, crs=srid)


def _resolve_gdf(
    data, geom_col, grid_system, max_rows, srid, grid_conf=None, sample_seed=None
):
    """Spark DataFrame or GeoDataFrame -> geopandas.GeoDataFrame (EPSG:4326 or srid)."""
    import geopandas as gpd

    if isinstance(data, gpd.GeoDataFrame):
        return data

    col = geom_col or _detect_geom_col(data, grid_system)

    if grid_system is not None:
        return _resolve_cells(data, col, grid_system, max_rows, grid_conf, sample_seed)

    from databricks.labs.gbx._geom import parse_geom

    field = data.schema[col]
    strategy = _geom_strategy(field.dataType)
    work = data
    if strategy == "native":
        from pyspark.sql.functions import expr

        work = data.withColumn(col, expr(f"st_asbinary(`{col}`)"))
        if srid is None and "geography" in field.dataType.simpleString().lower():
            srid = 4326

    pdf = _collect_limited(work, max_rows, sample_seed)
    geoms = [parse_geom(v) for v in pdf[col]]
    pdf = pdf.drop(columns=[col])
    return gpd.GeoDataFrame(pdf, geometry=geoms, crs=(srid or 4326))


_CATEGORY_FALLBACK_COLOR = "#bbbbbb"

# The colour of a layer given no colour and no column: the first hue of the palette, the
# same on the static and the interactive map.
from databricks.labs.gbx.vizx._style import PALETTE_LIGHT as _PALETTE  # noqa: E402

DEFAULT_COLOR = _PALETTE[0]
# Classes of a quantile-scaled layer drawn without a style (a style sets its own).
QUANTILE_CLASSES = 6


def _add_category_legend(ax, color_map, present, fallback=_CATEGORY_FALLBACK_COLOR):
    """Add a discrete Patch legend for the present categories, ordered by the
    ``color_map``'s insertion order (unmapped-but-present categories appended so
    they still show, in a neutral fallback color)."""
    from matplotlib.patches import Patch

    ordered = [c for c in color_map if c in present]
    ordered += [c for c in present if c not in color_map]
    handles = [
        Patch(facecolor=color_map.get(c, fallback), edgecolor="none", label=str(c))
        for c in ordered
    ]
    ax.legend(handles=handles, loc="upper right", framealpha=0.9)


def _draw_category_colors(plot_gdf, lyr, ax, kwargs, legend):
    """Draw a vector layer with an explicit ``{category: color}`` map.

    Colors each row by its category's mapped color (a category present in the
    data but absent from the map falls back to a neutral gray), bypassing the
    colormap so categories keep stable, meaningful colors. Builds a discrete
    legend listing the present categories in the map's insertion order
    (unmapped-but-present categories appended), so the legend reads as authored
    rather than alphabetically.
    """
    color_map = lyr.category_colors
    col = plot_gdf[lyr.column]
    row_colors = [color_map.get(v, _CATEGORY_FALLBACK_COLOR) for v in col]

    draw_kwargs = dict(kwargs)
    # Per-row explicit colors replace colormap / column-driven coloring.
    for k in ("cmap", "column", "legend"):
        draw_kwargs.pop(k, None)
    draw_kwargs["color"] = row_colors
    plot_gdf.plot(**draw_kwargs)

    if legend:
        present = list(dict.fromkeys(col.dropna().tolist()))
        _add_category_legend(ax, color_map, present)


def _draw_point_cloud(lyr, ax, legend):
    """Draw a LiDAR/point-cloud layer as a decimated 2D scatter.

    Normalizes the source to x/y/z + color values (see ``_pointcloud``),
    reprojects to Web Mercator so the cloud composes over raster/vector layers
    (a CRS-less source draws in native coordinates), and scatters colored by
    elevation (continuous ``cmap`` + colorbar) or by an explicit
    ``category_colors`` map (discrete legend).
    """
    import numpy as np

    from databricks.labs.gbx.vizx._pointcloud import load_point_cloud

    x, y, _z, values, _rgb, src_crs = load_point_cloud(
        lyr.data,
        column=lyr.column,
        max_points=lyr.max_points or 150_000,
        crs=lyr.crs,
    )
    if src_crs is not None:
        from pyproj import Transformer

        tx, ty = Transformer.from_crs(src_crs, "EPSG:3857", always_xy=True).transform(
            x, y
        )
        x, y = np.asarray(tx), np.asarray(ty)

    alpha = lyr.opacity if lyr.opacity is not None else 0.9
    size = lyr.point_size if lyr.point_size is not None else 2.0
    # zorder=3 mirrors the vector branch: composite the cloud ABOVE any raster.
    if lyr.category_colors is not None and lyr.column is not None:
        row_colors = [
            lyr.category_colors.get(v, _CATEGORY_FALLBACK_COLOR) for v in values
        ]
        ax.scatter(x, y, c=row_colors, s=size, alpha=alpha, linewidths=0, zorder=3)
        if legend:
            present = list(dict.fromkeys(values.tolist()))
            _add_category_legend(ax, lyr.category_colors, present)
    else:
        sc = ax.scatter(
            x,
            y,
            c=np.asarray(values, dtype="float64"),
            cmap=lyr.cmap,
            s=size,
            alpha=alpha,
            linewidths=0,
            zorder=3,
        )
        if legend:
            ax.figure.colorbar(
                sc, ax=ax, shrink=0.6, pad=0.02, label=lyr.column or "elevation"
            )


def _ramp_kwargs(lyr, legend):
    """The geopandas ``vmin`` / ``vmax`` / colorbar title of a layer with a colour range."""
    out = {}
    if lyr.vmin is not None:
        out["vmin"] = lyr.vmin
    if lyr.vmax is not None:
        out["vmax"] = lyr.vmax
    if legend and lyr.label and lyr.vmin is not None:  # a numeric ramp: title its bar
        out["legend_kwds"] = {"label": lyr.label, "shrink": 0.7}
    return out


# ---------------------------------------------------------------------------
# styled rendering (style= is set): one preset drives colour, edges, widths, legend
# ---------------------------------------------------------------------------


def _geom_kind(plot_gdf):
    """``'point'``, ``'line'`` or ``'polygon'``: the dominant kind of a frame's geometry."""
    kinds = set(plot_gdf.geom_type.dropna().unique())
    if kinds & {"Polygon", "MultiPolygon"}:
        return "polygon"
    if kinds & {"LineString", "MultiLineString"}:
        return "line"
    return "point"


def _count_format(value, _pos=None):
    """Tick text of a count or an area: thousands separated, no trailing zeros."""
    if abs(value) >= 10 or abs(value - round(value)) < 1e-9:
        return f"{value:,.0f}"
    return f"{value:,.3g}"


def _styled_cats(lyr, plot_gdf, st):
    """The ``{category: colour}`` map of a styled layer coloured by a category column.

    A layer's own ``category_colors`` wins. A text column with none takes the palette in
    order of first appearance. A numeric column returns ``None``.
    """
    if lyr.column is None:
        return None
    if lyr.category_colors is not None:
        return lyr.category_colors
    if _is_categorical(plot_gdf[lyr.column]):
        return st.category_colors(plot_gdf[lyr.column].dropna().tolist())
    return None


def _styled_ramp(lyr, plot_gdf, st, legend):
    """geopandas kwargs that colour a styled layer by its numeric column.

    ``scale="quantile"`` cuts the values into ``st.classes`` classes (a stepped colour
    bar); otherwise the ramp runs evenly from the lowest to the highest value.
    """
    from matplotlib.colors import BoundaryNorm, ListedColormap
    from matplotlib.ticker import FuncFormatter

    from databricks.labs.gbx.vizx._style import class_edges, class_hexes

    vals = plot_gdf[lyr.column].to_numpy(dtype="float64")
    out = {"column": lyr.column, "cmap": lyr.cmap, "legend": legend}
    bar = {
        "label": lyr.label or lyr.column,
        "orientation": "horizontal",
        "shrink": 0.45,
        "pad": 0.01,
        "aspect": 38,
        "format": FuncFormatter(_count_format),
    }
    edges = class_edges(vals, st.classes) if lyr.scale == "quantile" else None
    if edges is not None:
        n = len(edges) - 1
        out["cmap"] = ListedColormap(class_hexes(lyr.cmap, n))
        out["norm"] = BoundaryNorm(edges, n)
        bar["ticks"] = edges
    else:
        if lyr.vmin is not None:
            out["vmin"] = lyr.vmin
        if lyr.vmax is not None:
            out["vmax"] = lyr.vmax
    out["legend_kwds"] = bar
    return out


def _cat_legend(cats, plot_gdf, lyr, shape, alpha, legend_items):
    """Legend rows for the categories present, in the colour map's order."""
    present = list(dict.fromkeys(plot_gdf[lyr.column].dropna().tolist()))
    for cat in [c for c in cats if c in present] + [
        c for c in present if c not in cats
    ]:
        legend_items.append(
            (str(cat), shape, cats.get(cat, _CATEGORY_FALLBACK_COLOR), alpha)
        )


def _styled_points(lyr, plot_gdf, ax, st, cats, legend, legend_items, markersize):
    size = st.marker_size if markersize is _UNSET or markersize is None else markersize
    alpha = lyr.opacity if lyr.opacity is not None else st.point_alpha
    kw = dict(
        ax=ax,
        markersize=size,
        edgecolor=lyr.edgecolor or st.marker_edge,
        linewidth=st.marker_edge_width,
        alpha=alpha,
        zorder=3,
    )
    if cats is not None:
        kw["color"] = [
            cats.get(v, _CATEGORY_FALLBACK_COLOR) for v in plot_gdf[lyr.column]
        ]
    elif lyr.column is not None:
        kw.update(_styled_ramp(lyr, plot_gdf, st, legend))
    else:
        kw["color"] = lyr.color or st.categorical[0]
    plot_gdf.plot(**kw)
    if cats is not None and legend:
        _cat_legend(cats, plot_gdf, lyr, "point", alpha, legend_items)
    elif lyr.label and lyr.column is None:
        legend_items.append((lyr.label, "point", kw["color"], alpha))


def _styled_lines(lyr, plot_gdf, ax, st, cats, legend, legend_items):
    lw = lyr.width if lyr.width is not None else st.line_width
    alpha = lyr.opacity if lyr.opacity is not None else 1.0
    kw = dict(
        ax=ax, linewidth=lw, alpha=alpha, zorder=3, capstyle="round", joinstyle="round"
    )
    if cats is not None:
        kw["color"] = [
            cats.get(v, _CATEGORY_FALLBACK_COLOR) for v in plot_gdf[lyr.column]
        ]
    elif lyr.column is not None:
        kw.update(_styled_ramp(lyr, plot_gdf, st, legend))
    else:
        kw["color"] = lyr.color or st.categorical[0]
    plot_gdf.plot(**kw)
    if cats is not None and legend:
        _cat_legend(cats, plot_gdf, lyr, "line", alpha, legend_items)
    elif lyr.label and lyr.column is None:
        legend_items.append((lyr.label, "line", kw["color"], alpha))


def _styled_polygons(lyr, plot_gdf, ax, st, cats, legend, legend_items):
    from matplotlib.colors import to_rgba

    z = 3
    lw = lyr.width if lyr.width is not None else st.edge_width
    if cats is not None:
        alpha = lyr.opacity if lyr.opacity is not None else st.fill_alpha
        rows = [cats.get(v, _CATEGORY_FALLBACK_COLOR) for v in plot_gdf[lyr.column]]
        plot_gdf.plot(
            ax=ax,
            facecolor=[to_rgba(c, alpha) for c in rows],
            edgecolor=lyr.edgecolor or rows,
            linewidth=lw,
            zorder=z,
        )
        if legend:
            _cat_legend(cats, plot_gdf, lyr, "polygon", alpha, legend_items)
    elif lyr.column is not None:
        # A data-coloured fill keeps its ramp colours: nearly opaque, so the validated
        # steps are the ones the reader sees.
        alpha = lyr.opacity if lyr.opacity is not None else st.data_alpha
        kw = dict(ax=ax, edgecolor="none", alpha=alpha, zorder=z)
        kw.update(_styled_ramp(lyr, plot_gdf, st, legend))
        plot_gdf.plot(**kw)
        plot_gdf.boundary.plot(
            ax=ax, color=lyr.edgecolor or st.edge, linewidth=lw, zorder=z
        )
    else:
        alpha = lyr.opacity if lyr.opacity is not None else st.fill_alpha
        c = lyr.color or st.categorical[0]
        if lyr.fill:
            plot_gdf.plot(
                ax=ax,
                facecolor=to_rgba(c, alpha),
                edgecolor=lyr.edgecolor or c,
                linewidth=lw,
                zorder=z,
            )
        else:
            plot_gdf.plot(
                ax=ax,
                facecolor="none",
                edgecolor=lyr.edgecolor or c,
                linewidth=lyr.width if lyr.width is not None else st.line_width,
                zorder=z,
            )
        if lyr.label:
            legend_items.append(
                (lyr.label, "polygon" if lyr.fill else "line", c, alpha)
            )


def _draw_styled_vector(lyr, plot_gdf, ax, *, legend, legend_items, markersize):
    """Draw one vector/grid layer in its Style (``lyr.theme``).

    Polygons get a translucent fill and a solid edge; a layer coloured by a number gets
    the style's ramp and edge colour; a text column gets the palette, in order. Points
    get a light halo so a dense cluster stays readable. Explicit layer settings
    (``color``, ``opacity``, ``width``, ``edgecolor``) win over the style. Flat layers
    with a ``label`` add an entry to ``legend_items``.
    """
    st = lyr.theme
    kind = _geom_kind(plot_gdf)
    cats = _styled_cats(lyr, plot_gdf, st)
    if kind == "point":
        _styled_points(lyr, plot_gdf, ax, st, cats, legend, legend_items, markersize)
    elif kind == "line":
        _styled_lines(lyr, plot_gdf, ax, st, cats, legend, legend_items)
    else:
        _styled_polygons(lyr, plot_gdf, ax, st, cats, legend, legend_items)


def _style_legend(ax, st, items, below_bar):
    """A compact legend of the flat layers, centred under the map."""
    from matplotlib.colors import to_rgba
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch

    handles = []
    for label, kind, color, alpha in items:
        if kind == "point":
            handles.append(
                Line2D(
                    [],
                    [],
                    marker="o",
                    linestyle="none",
                    markersize=6.5,
                    markerfacecolor=to_rgba(color, alpha),
                    markeredgecolor=st.marker_edge,
                    markeredgewidth=0.6,
                    label=label,
                )
            )
        elif kind == "line":
            handles.append(Line2D([], [], color=color, linewidth=2.2, label=label))
        else:
            handles.append(
                Patch(
                    facecolor=to_rgba(color, alpha),
                    edgecolor=color,
                    linewidth=0.8,
                    label=label,
                )
            )
    leg = ax.legend(
        handles=handles,
        loc="upper center",
        bbox_to_anchor=(0.5, -0.1 if below_bar else -0.005),
        ncols=min(len(handles), 3),
        frameon=False,
        fontsize=9,
        labelcolor=st.ink_muted,
        handlelength=1.6,
        columnspacing=1.8,
    )
    return leg


def _pad_extent(ax, pad):
    """Widen the view by ``pad`` of the larger side on every edge, so data does not touch
    the frame."""
    x0, x1 = ax.get_xlim()
    y0, y1 = ax.get_ylim()
    m = max(abs(x1 - x0), abs(y1 - y0)) * pad
    ax.set_xlim(x0 - m, x1 + m)
    ax.set_ylim(y0 - m, y1 + m)


def _nice_length(target):
    """The largest 1, 2 or 5 times a power of ten that is at most ``target``."""
    import math

    if target <= 0:
        return 0.0
    p = 10 ** math.floor(math.log10(target))
    for m in (5, 2, 1):
        if m * p <= target:
            return m * p
    return p


def _add_scale_bar(ax, st):
    """A ground-distance scale bar at the lower left of a Web Mercator map.

    The bar and its label sit on a small box in the surface colour, so a place name of
    the basemap never runs through them.
    """
    import math

    from matplotlib.patches import FancyBboxPatch

    x0, x1 = ax.get_xlim()
    y0, y1 = ax.get_ylim()
    lat = math.atan(math.sinh((y0 + y1) / 2 / 6378137.0))
    ground = math.cos(lat)  # ground metres per map metre
    length_m = _nice_length((x1 - x0) * ground * 0.2)
    if length_m <= 0:
        return
    span = length_m / ground
    dx, dy = x1 - x0, y1 - y0
    bx, by = x0 + dx * 0.035, y0 + dy * 0.04
    pad_x, pad_y = dx * 0.012, dy * 0.012
    ax.add_patch(
        FancyBboxPatch(
            (bx - pad_x, by - pad_y),
            span + 2 * pad_x,
            dy * 0.045 + 2 * pad_y,
            boxstyle="round,pad=0,rounding_size=%g" % (dx * 0.006),
            facecolor=st.surface,
            edgecolor="none",
            alpha=0.88,
            zorder=8.5,
        )
    )
    ax.plot(
        [bx, bx + span],
        [by, by],
        color=st.ink,
        linewidth=1.6,
        solid_capstyle="butt",
        zorder=9,
    )
    text = f"{length_m / 1000:g} km" if length_m >= 1000 else f"{length_m:g} m"
    ax.text(
        bx,
        by + dy * 0.01,
        text,
        color=st.ink,
        fontsize=7.5,
        va="bottom",
        ha="left",
        zorder=9,
    )
    ax.set_xlim(x0, x1)
    ax.set_ylim(y0, y1)


def _pick_zoom(ax, max_zoom=16):
    """A web tile zoom that gives about one tile pixel per figure pixel."""
    import math

    fig = ax.figure
    fig.canvas.draw()
    bb = ax.get_window_extent()
    px = max(bb.width, bb.height, 256.0)
    x0, x1 = ax.get_xlim()
    y0, y1 = ax.get_ylim()
    extent = max(abs(x1 - x0), abs(y1 - y0))
    if extent <= 0:
        return None
    z = math.ceil(math.log2(px * 40075016.686 / (extent * 256.0)))
    return int(max(0, min(max_zoom, z)))


def _add_styled_basemap(ax, st, source_name, crs, labels, attribution=True):
    """Basemap tiles for a style: the canvas, an optional dark veil and place labels.

    ``st`` may be ``None`` (the default grey canvas of an unstyled map): no veil, and the
    attribution in the light preset's ink.
    """
    import contextily as cx
    import matplotlib.patheffects as pe
    from matplotlib.patches import Rectangle

    from databricks.labs.gbx.vizx._basemap import (
        _basemap_add_kwargs,
        _enable_tile_cache,
        _resolve_basemap_source,
        _resolve_reference_source,
    )

    _enable_tile_cache()
    source = _resolve_basemap_source(source_name)
    zoom = _pick_zoom(ax, max_zoom=getattr(source, "max_zoom", 16) or 16)
    kw = dict(source=source, crs=crs, attribution=False, **_basemap_add_kwargs())
    if zoom is not None:
        kw["zoom"] = zoom
    xlim, ylim = ax.get_xlim(), ax.get_ylim()
    cx.add_basemap(ax, **kw)
    if st is not None and st.basemap_dim:
        ax.add_patch(
            Rectangle(
                (xlim[0], ylim[0]),
                xlim[1] - xlim[0],
                ylim[1] - ylim[0],
                facecolor="black",
                edgecolor="none",
                alpha=st.basemap_dim,
                zorder=1.5,
            )
        )
    if labels:
        ref = _resolve_reference_source(source_name)
        if ref is not None:
            try:
                img, ext = cx.bounds2img(
                    xlim[0],
                    ylim[0],
                    xlim[1],
                    ylim[1],
                    zoom=zoom or "auto",
                    source=ref,
                    ll=False,
                )
                ax.imshow(
                    img,
                    extent=ext,
                    zorder=1.8,
                    interpolation="bilinear",
                    alpha=st.label_alpha if st is not None else 0.55,
                )
            except Exception as exc:  # noqa: BLE001 -- labels are a nicety
                warnings.warn(
                    f"plot_static: place labels unavailable ({type(exc).__name__}: {exc}).",
                    stacklevel=3,
                )
    ax.set_xlim(xlim)
    ax.set_ylim(ylim)
    note = getattr(source, "attribution", None)
    ink, surface = (
        (st.ink_muted, st.surface) if st is not None else ("#52514e", "#ffffff")
    )
    if note and attribution:
        t = ax.text(
            0.995,
            0.006,
            note,
            transform=ax.transAxes,
            ha="right",
            va="bottom",
            fontsize=5.5,
            color=ink,
            zorder=9,
        )
        t.set_path_effects(
            [pe.withStroke(linewidth=1.8, foreground=surface, alpha=0.85)]
        )


def _flat_default(kwargs, plot_gdf):
    """Give a layer with no color and no column the default hue.

    geopandas lets ``color`` win over ``facecolor``, which would break ``fill=False``, so
    polygons take ``facecolor`` and points and lines take ``color``.
    """
    if set(plot_gdf.geom_type.dropna().unique()) <= {"Polygon", "MultiPolygon"}:
        kwargs["facecolor"] = DEFAULT_COLOR
    else:
        kwargs["color"] = DEFAULT_COLOR


def _apply_quantile(kwargs, lyr, plot_gdf):
    """Colour a numeric column in quantile classes: about the same number of features
    in each, so a few large values do not wash out the rest. Ties merge classes; a
    column with fewer than two distinct values keeps the linear ramp."""
    from matplotlib.colors import BoundaryNorm, ListedColormap
    from matplotlib.ticker import FuncFormatter

    from databricks.labs.gbx.vizx._style import class_edges, class_hexes

    edges = class_edges(
        plot_gdf[lyr.column].to_numpy(dtype="float64"), QUANTILE_CLASSES
    )
    if edges is None:
        return
    n = len(edges) - 1
    kwargs["cmap"] = ListedColormap(class_hexes(lyr.cmap, n))
    kwargs["norm"] = BoundaryNorm(edges, n)
    kwargs.pop("vmin", None)
    kwargs.pop("vmax", None)
    bar = dict(kwargs.get("legend_kwds") or {})
    bar["ticks"] = edges
    bar["format"] = FuncFormatter(_count_format)
    kwargs["legend_kwds"] = bar


def _draw_plain_vector(lyr, plot_gdf, ax, *, legend, em, debug_mode):
    """Draw one vector/grid layer in the emphasis look (no style)."""
    geom_kinds = set(plot_gdf.geom_type.dropna().unique())
    is_pointish = bool(geom_kinds & {"Point", "MultiPoint"})
    is_lineish = bool(geom_kinds & {"LineString", "MultiLineString"})
    # User opacity wins over the emphasis alpha default.
    alpha = lyr.opacity if lyr.opacity is not None else em["alpha"]
    edgecolor = (em["point_edgecolor"] or "face") if is_pointish else em["edgecolor"]
    kwargs = {"ax": ax, "alpha": alpha, "edgecolor": edgecolor}
    if lyr.color is not None:
        # Scalar color: geopandas disallows 'cmap' + 'color' together.
        kwargs["color"] = lyr.color
    elif lyr.column is None:
        # A layer with no color and no column takes the first hue of the palette.
        _flat_default(kwargs, plot_gdf)
    else:
        kwargs["cmap"] = lyr.cmap
    if lyr.column is not None:
        kwargs["column"] = lyr.column
        kwargs["legend"] = legend
        kwargs.update(_ramp_kwargs(lyr, legend))
        if lyr.scale == "quantile" and not _is_categorical(plot_gdf[lyr.column]):
            _apply_quantile(kwargs, lyr, plot_gdf)
    # Line width: explicit lyr.width wins; else the emphasis bump (bolder for
    # lines, a thin outline for polygons in data mode).
    if lyr.width is not None:
        kwargs["linewidth"] = lyr.width
    else:
        em_lw = em["line_linewidth"] if is_lineish else em["linewidth"]
        if em_lw is not None:
            kwargs["linewidth"] = em_lw
    if is_pointish and em["markersize"] is not None:
        kwargs["markersize"] = em["markersize"]
    if not lyr.fill:
        kwargs["facecolor"] = "none"
    # Vectors are overlays: composite them ABOVE any raster layer. plot_cog draws a
    # raster at zorder=2 (so it sits above a basemap at zorder=1); without a higher
    # zorder here, a raster layer would occlude the vectors entirely (they otherwise
    # take geopandas' lower default zorder), rendering a raster+vector composite as
    # raster-only.
    kwargs.setdefault("zorder", 3)
    if lyr.category_colors is not None and lyr.column is not None:
        _draw_category_colors(plot_gdf, lyr, ax, kwargs, legend)
        return
    plot_gdf.plot(**kwargs)
    _note_palette_reuse(
        plot_gdf, lyr.column, lyr.cmap, legend, debug_mode, color=lyr.color
    )


def _draw_one_layer(
    lyr,
    ax,
    *,
    max_rows=10_000,
    sample_seed=None,
    srid=None,
    legend=True,
    emphasis="blend",
    debug_mode=1,
    legend_items=None,
    markersize=_UNSET,
):
    """Draw a single Layer onto an existing matplotlib Axes (already in EPSG:3857).

    Dispatches by lyr.kind:
    - 'vector' / 'grid': resolve via _resolve_gdf, reproject to 3857, plot.
    - 'raster': delegate to plot_cog with basemap=False and
      to_crs="EPSG:3857" (a georeferenced path/dataset warps to match the
      vector branch's 3857; a decoded ndarray tile is drawn as-is in pixel
      space -- it has no CRS to warp).

    ``emphasis`` sets the per-layer styling defaults: ``"data"`` pops the layer
    (dark outline, firmer alpha, full raster strength); ``"blend"`` (default) keeps the
    prior soft render. Explicit per-layer style attributes (opacity/color/width)
    always win.
    """
    em = _STATIC_EMPHASIS[emphasis]
    if lyr.kind in ("vector", "grid"):
        gdf = _resolve_gdf(
            lyr.data,
            lyr.geom_col if lyr.kind == "vector" else lyr.cellid_col,
            lyr.grid_system if lyr.kind == "grid" else None,
            max_rows,
            srid,
            lyr.grid_conf,
            sample_seed,
        )
        plot_gdf = gdf.to_crs(3857) if gdf.crs is not None else gdf
        if lyr.theme is not None:
            _draw_styled_vector(
                lyr,
                plot_gdf,
                ax,
                legend=legend,
                legend_items=legend_items if legend_items is not None else [],
                markersize=markersize,
            )
            return
        _draw_plain_vector(
            lyr, plot_gdf, ax, legend=legend, em=em, debug_mode=debug_mode
        )
    elif lyr.kind == "raster":
        import numpy as np

        if isinstance(lyr.data, np.ndarray):
            # A decoded image array (e.g. a PMTiles raster overview tile, or any
            # ndarray raster_layer) — show it directly. Raw web-map tiles are not
            # georeferenced, so they cannot go through plot_cog/rasterio. User
            # opacity wins; else emphasis sets the raster strength.
            ras_alpha = lyr.opacity if lyr.opacity is not None else em["raster_alpha"]
            if lyr.extent is not None:
                # Georeferenced (a decoded PMTiles overview): draw in Web Mercator
                # metres like the vector layers so a basemap frames the real area, above
                # the basemap's zorder (as plot_cog does).
                ax.imshow(lyr.data, alpha=ras_alpha, extent=lyr.extent, zorder=2)
            else:
                ax.imshow(lyr.data, alpha=ras_alpha)
            ax.set_axis_off()
        else:
            # Detect in-memory bytes or tile Row/dict (the ``raster`` field is bytes
            # inside the Spark tile struct) vs a file path string.  plot_cog only
            # handles file paths (it calls ``rasterio.open(str(path))``); in-memory
            # inputs must go through plot_raster which uses a MemoryFile.
            _is_inmem = isinstance(lyr.data, (bytes, bytearray, memoryview))
            if not _is_inmem and not isinstance(lyr.data, str):
                # Possibly a tile Row/dict — resolve to check for embedded raster bytes.
                try:
                    from databricks.labs.gbx.vizx._raster import _resolve_tile_input

                    # A virtual tile (raster NULL, path set) resolves to a path, not
                    # bytes; plot_raster opens either, so both take the tile branch.
                    _resolve_tile_input(lyr.data)
                    _is_inmem = True
                except Exception:
                    pass
            if _is_inmem:
                # In-memory path: use plot_raster (MemoryFile-based, handles bytes and
                # tile Row/VirtualTile).  The tile is already in its source CRS; if it
                # matches the vector layers (EPSG:3857 for Databricks surface tiles) the
                # composite aligns without reprojection.
                #
                # zorder: matplotlib's ax.imshow default is 0; the basemap is added
                # AFTER this layer via cx.add_basemap at zorder=1.  Without an explicit
                # zorder=2 here the basemap (drawn later, same z-plane) occludes the
                # raster entirely — only the basemap shows.  Match plot_cog's convention
                # (zorder=2 raster, zorder=1 basemap, zorder=3 vectors).
                _imgs_before = len(ax.get_images())
                from databricks.labs.gbx.vizx._raster import plot_raster

                plot_raster(
                    lyr.data,
                    bands=lyr.band,
                    ax=ax,
                    cmap=lyr.cmap or None,
                    emphasis=emphasis,
                )
                # Lift above basemap and apply opacity in one pass over new images.
                for _img in ax.get_images()[_imgs_before:]:
                    _img.set_zorder(2)
                    if lyr.opacity is not None:
                        _img.set_alpha(lyr.opacity)
            else:
                from databricks.labs.gbx.vizx._cog import plot_cog

                # Warp to the SAME CRS the vector branch above already reprojects
                # to (Web Mercator) so a composite raster+vector render aligns --
                # otherwise a geographic-CRS raster draws at degree-scale
                # coordinates while the vector draws at mercator-meters, and both
                # collapse to sub-pixel specks (a near-blank composite).
                plot_cog(
                    lyr.data,
                    band=lyr.band,
                    basemap=False,
                    ax=ax,
                    emphasis=emphasis,
                    to_crs="EPSG:3857",
                )
    elif lyr.kind == "point_cloud":
        _draw_point_cloud(lyr, ax, legend)
    elif lyr.kind == "pmtiles":
        warnings.warn(
            "plot_static: 'pmtiles' layers are not rendered by the static compositor "
            "and produce no output here. Use plot_interactive for pmtiles, or let the "
            ">64MB static fallback decode them to a raster first.",
            stacklevel=2,
        )


# A categorical legend with more entries than this would cover the map, so it moves
# outside the axes (to the right, in columns, smaller font). Up to this many it keeps
# the default in-axes placement.
_LEGEND_INSIDE_MAX = 12
# Gap between the map and an outside legend, in axes-width fractions.
_LEGEND_OUTSIDE_PAD = 0.02


def _is_categorical(series):
    """True when geopandas would draw ``series`` as categories (a discrete legend)
    rather than a continuous colorbar."""
    from pandas.api.types import is_bool_dtype, is_numeric_dtype

    return is_bool_dtype(series.dtype) or not is_numeric_dtype(series.dtype)


def _note_palette_reuse(plot_gdf, column, cmap, legend, debug_mode, color=None):
    """Say so when a qualitative cmap has fewer colours than the categories.

    geopandas maps category codes ``0..n-1`` onto the cmap through a linear
    ``Normalize``; a ``ListedColormap`` with ``N < n`` colours (``tab20`` has 20)
    then gives runs of 2-3 neighbouring categories the same colour, so the legend
    shows one swatch for several different labels. The caller's cmap is kept (no
    change to what existing callers render); this note keeps the legend honest.
    A continuous cmap (``viridis``, 256 entries) still gives every category its own
    colour and is not flagged. A scalar ``color`` bypasses the cmap: nothing to note.
    """
    if color is not None or not legend or column not in plot_gdf.columns:
        return
    if not _is_categorical(plot_gdf[column]):
        return
    import matplotlib
    from matplotlib.colors import Colormap, ListedColormap

    # geopandas' own default for a categorical column with no cmap.
    cm = cmap if isinstance(cmap, Colormap) else matplotlib.colormaps[cmap or "tab10"]
    n = int(plot_gdf[column].dropna().nunique())
    if not isinstance(cm, ListedColormap) or cm.N >= n:
        return
    from databricks.labs.gbx.vizx._maplibre import _emit

    _emit(
        f"[vizx]   legend: {n} categories share the {cm.N} colours of cmap "
        f"{cm.name!r}, so some swatches stand for more than one category. Pass a "
        f"cmap with at least {n} colours (or category_colors=) for one colour each.",
        debug_mode=debug_mode,
    )


def _fit_legend(ax, created):
    """Move a many-entry legend off the map.

    Up to ``_LEGEND_INSIDE_MAX`` entries the legend stays where geopandas / the
    category legend put it. Beyond that it covers the map, so it is rebuilt to the
    right of the axes with a smaller font and as many columns as it takes to fit
    the map's height. When ``plot_static`` created the figure (``created=True``)
    and the map is its only axes, the figure is widened by the legend's width, the
    map keeping its size and place, so nothing is clipped even without a tight
    bbox. A caller-owned figure keeps its size (a tight-bbox save still frames the
    legend). Wrapped in try/except so a layout edge case never breaks a render.
    """
    leg = ax.get_legend()
    if leg is None:
        return
    labels = [t.get_text() for t in leg.get_texts()]
    n = len(labels)
    if n <= _LEGEND_INSIDE_MAX:
        return
    try:
        handles = list(leg.legend_handles)
        title = leg.get_title().get_text() or None
        fig = ax.figure
        # Realise the equal-aspect map box before measuring against it.
        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()
        ax_h = ax.get_window_extent(renderer).height
        ncol = 1
        while True:
            new = ax.legend(
                handles,
                labels,
                loc="upper left",
                bbox_to_anchor=(1.0 + _LEGEND_OUTSIDE_PAD, 1.0),
                borderaxespad=0.0,
                ncols=ncol,
                fontsize="small",
                title=title,
                title_fontsize="small",
                framealpha=0.9,
            )
            if ncol >= n or new.get_window_extent(renderer).height <= ax_h:
                break
            ncol += 1
        if not created or len(fig.axes) != 1:
            return
        overflow_px = new.get_window_extent(renderer).x1 - fig.bbox.width
        if overflow_px <= 0:
            return
        old_w, h = fig.get_size_inches()
        new_w = old_w + overflow_px / fig.dpi + 0.1
        # Keep the map's absolute box: its figure fractions shrink as the figure widens.
        pos = ax.get_position(original=True)
        s = old_w / new_w
        fig.set_size_inches(new_w, h)
        ax.set_position([pos.x0 * s, pos.y0, pos.width * s, pos.height])
    except Exception:  # noqa: BLE001
        pass


def _fix_colorbar_position(ax, created):
    """Resize a single colorbar axes to match the map axes height.

    When ``plot_static`` creates the figure itself (``created=True``) and exactly
    one colorbar axes exists, the colorbar can overrun the map area because
    geopandas sizes it to the full subplot area while the map axes (equal-aspect,
    geographic data) realises a shorter box.  Force a canvas draw so that the
    equal-aspect constraint recomputes the axes box, then pin the colorbar's
    y-position and height to match the map axes.

    Only acts when: (a) ``created=True`` — caller-owned layouts are untouched;
    (b) exactly one colorbar axes is found — conservative; zero or more than one
    are left alone.  Wrapped in try/except so a layout edge-case never breaks a
    render.
    """
    if not created:
        return
    try:
        fig = ax.figure
        fig.canvas.draw()
        _cbars = [a for a in fig.axes if a is not ax and a.get_label() == "<colorbar>"]
        # Fall back to "any extra axes" if the label isn't set, but be conservative.
        if not _cbars:
            _cbars = [a for a in fig.axes if a is not ax]
        if len(_cbars) == 1:
            mb = ax.get_position()
            cb = _cbars[0].get_position()
            _cbars[0].set_position([cb.x0, mb.y0, cb.width, mb.height])
    except Exception:  # noqa: BLE001
        pass


def _resolve_static_style(plot_gdf, em, *, cmap, alpha, edgecolor, markersize):
    """Resolve effective matplotlib draw style: an explicit (non-_UNSET) kwarg wins,
    else the emphasis profile ``em`` keyed by geometry kind. Returns
    ``(cmap, alpha, edgecolor, markersize, linewidth)``; ``linewidth`` is ``None``
    unless the emphasis profile declares one (polygon/point outline vs line bump)."""
    geom_kinds = set(plot_gdf.geom_type.dropna().unique())
    is_pointish = bool(geom_kinds & {"Point", "MultiPoint"})
    is_lineish = bool(geom_kinds & {"LineString", "MultiLineString"})

    eff_cmap = "viridis" if cmap is _UNSET else cmap
    eff_alpha = em["alpha"] if alpha is _UNSET else alpha
    if edgecolor is not _UNSET:
        eff_edgecolor = edgecolor
    elif is_pointish:
        eff_edgecolor = em["point_edgecolor"] or "face"
    else:
        eff_edgecolor = em["edgecolor"]
    if markersize is not _UNSET:
        eff_markersize = markersize
    else:
        eff_markersize = em["markersize"] if is_pointish else None
    em_lw = em["line_linewidth"] if is_lineish else em["linewidth"]
    return eff_cmap, eff_alpha, eff_edgecolor, eff_markersize, em_lw


def _style_colorbars(ax, st):
    """Colour a styled map's colour bars in the style's muted ink."""
    for bar in (
        a for a in ax.figure.axes if a is not ax and a.get_label() == "<colorbar>"
    ):
        bar.tick_params(colors=st.ink_muted, labelsize=8.5, length=3, width=0.6)
        for lab in (bar.xaxis.label, bar.yaxis.label):
            lab.set_color(st.ink_muted)
            lab.set_size(9)
        for sp in bar.spines.values():
            sp.set_visible(False)


def _add_layer_credits(ax, lyrs, st):
    """Credit the data a map draws: each layer's ``attribution`` (a PMTiles archive's), bottom-left.

    The basemap credit sits bottom-right, so the two never overlap.
    """
    notes = []
    for lyr in lyrs:
        note = getattr(lyr, "attribution", None)
        if note and note not in notes:
            notes.append(note)
    if not notes:
        return
    import matplotlib.patheffects as pe

    ink, surface = (
        (st.ink_muted, st.surface) if st is not None else ("#52514e", "#ffffff")
    )
    t = ax.text(
        0.005,
        0.006,
        "; ".join(notes),
        transform=ax.transAxes,
        ha="left",
        va="bottom",
        fontsize=5.5,
        color=ink,
        zorder=9,
    )
    t.set_path_effects([pe.withStroke(linewidth=1.8, foreground=surface, alpha=0.85)])


def _add_plain_basemap(ax, basemap_source, crs="EPSG:3857", classic=False):
    """The basemap of an unstyled map; a failure only warns.

    With no ``basemap_source`` the default is the light grey canvas with place names, so
    data stands out. ``classic`` (``style="classic"``) keeps the Esri street map the
    default used to be.
    """
    try:
        if basemap_source is None and not classic:
            _add_styled_basemap(ax, None, "gray", crs, True)
            return
        import contextily as cx

        from databricks.labs.gbx.vizx._basemap import (
            _basemap_add_kwargs,
            _enable_tile_cache,
            _resolve_basemap_source,
        )

        # Enable disk cache once per session (prevents re-fetching the same
        # tiles on every render of the same AOI → avoids rate-limit blocks).
        _enable_tile_cache()
        # Esri tiles are keyless from Databricks egress; OSM/CartoDB are blocked or
        # key-gated there. Override with basemap_source="imagery"|"topo"|"streetmap" or
        # any cx provider.
        source = _resolve_basemap_source(basemap_source)
        cx.add_basemap(ax, source=source, crs=crs, **_basemap_add_kwargs())
    except Exception as exc:  # noqa: BLE001
        warnings.warn(
            f"plot_static: basemap unavailable ({type(exc).__name__}: {exc}); "
            "rendering without basemap. Ensure network egress to the tile "
            "server at execution time for the basemap to bake into the output.",
            stacklevel=3,
        )


def _style_title(ax, st, title):
    """A left-aligned, semibold title in the style's ink, wrapped to the width of the map."""
    import textwrap

    fig = ax.figure
    width_in = fig.get_size_inches()[0] * ax.get_position().width
    chars = max(18, int(width_in * 72 / (st.title_size * 0.62)))
    ax.set_title(
        "\n".join(textwrap.wrap(title or "", chars)) if title else "",
        loc="left",
        fontsize=st.title_size,
        color=st.ink,
        fontweight="semibold",
        pad=8,
    )


def _style_finish(ax, st, legend_items, legend, scale_bar):
    """Scale bar and legend under the map of a styled map."""
    if st.scale_bar if scale_bar is None else scale_bar:
        _add_scale_bar(ax, st)
    if legend and legend_items:
        has_bar = any(
            a is not ax and a.get_label() == "<colorbar>" for a in ax.figure.axes
        )
        _style_legend(ax, st, legend_items, below_bar=has_bar)


def _fit_figure(ax, fig_w, fig_h, need_bottom):
    """Size the figure to the extent: fit the map box inside ``fig_w`` x ``fig_h`` at the
    extent's aspect, and add the room a title and a legend need. A tall map is narrow,
    so it leaves no white space beside it."""
    x0, x1 = ax.get_xlim()
    y0, y1 = ax.get_ylim()
    ar = (x1 - x0) / (y1 - y0) if y1 != y0 else 1.0
    w, h = min(fig_w, fig_h * ar), min(fig_h, fig_w / ar)
    top, bottom = 0.6, (1.0 if need_bottom else 0.35)
    total = h + top + bottom
    fig = ax.figure
    fig.set_size_inches(w, total)
    fig.subplots_adjust(
        left=0.01, right=0.99, bottom=bottom / total, top=1 - top / total
    )


def _frame_styled(
    ax, st, *, overlay, created, pad, fit_aspect, fig_w, fig_h, need_bottom
):
    """Colour bars, extent padding and figure size of a styled map, before the basemap."""
    _style_colorbars(ax, st)
    if overlay:
        return
    ax.set_facecolor(st.surface)
    _pad_extent(ax, st.pad if pad is None else pad)
    if not created:
        return
    if st.fit_aspect if fit_aspect is None else fit_aspect:
        _fit_figure(ax, fig_w, fig_h, need_bottom)
    else:
        ax.figure.subplots_adjust(left=0.02, right=0.98, top=0.93, bottom=0.08)


def _add_inset(ax, lyrs, st, spec, **draw):
    """A zoomed inset of ``spec["bounds"]`` (west, south, east, north in degrees).

    ``spec`` may set ``loc`` (``"upper left"``, ``"upper right"``, ``"lower left"`` or
    ``"lower right"``), ``size`` (the inset's width as a fraction of the map, 0.38) and
    ``title``. The inset draws the same layers over its own basemap, and the map shows
    the zoomed box and its connectors.
    """
    from pyproj import Transformer

    w, s_, e, n = spec["bounds"]
    tr = Transformer.from_crs(4326, 3857, always_xy=True)
    x0, y0 = tr.transform(w, s_)
    x1, y1 = tr.transform(e, n)
    fig = ax.figure
    fig.canvas.draw()
    box = ax.get_position()
    fw, fh = fig.get_size_inches()
    width = float(spec.get("size", 0.38))
    height = width * (box.width * fw) / (box.height * fh) * (y1 - y0) / (x1 - x0)
    if height > 0.6:
        width, height = width * 0.6 / height, 0.6
    loc, m = spec.get("loc", "upper left"), 0.02
    left = m if "left" in loc else 1 - m - width
    bottom = 1 - m - height if "upper" in loc else m + 0.07
    iax = ax.inset_axes([left, bottom, width, height], zorder=10)
    for lyr in lyrs:
        _draw_one_layer(lyr, iax, legend=False, legend_items=[], **draw["layer"])
    iax.set_xlim(x0, x1)
    iax.set_ylim(y0, y1)
    iax.set_aspect("equal", adjustable="datalim")
    iax.set_xticks([])
    iax.set_yticks([])
    if draw["basemap"]:
        try:
            _add_styled_basemap(
                iax, st, draw["source"], "EPSG:3857", draw["labels"], attribution=False
            )
        except Exception as exc:  # noqa: BLE001
            warnings.warn(
                f"plot_static: inset basemap unavailable ({exc}).", stacklevel=2
            )
    iax.set_xlim(x0, x1)
    iax.set_ylim(y0, y1)
    for sp in iax.spines.values():
        sp.set_edgecolor(st.ink)
        sp.set_linewidth(1.3)
    if spec.get("title"):
        iax.text(
            0.02,
            0.96,
            spec["title"],
            transform=iax.transAxes,
            va="top",
            ha="left",
            fontsize=8,
            color=st.ink,
            bbox={"facecolor": st.surface, "edgecolor": "none", "alpha": 0.9, "pad": 2},
            zorder=12,
        )
    _add_scale_bar(iax, st)
    xl, yl = ax.get_xlim(), ax.get_ylim()
    ax.indicate_inset_zoom(iax, edgecolor=st.ink, linewidth=1.2)
    ax.set_xlim(xl)
    ax.set_ylim(yl)


def _plot_layers(
    data,
    *,
    st,
    ax,
    fig_w,
    fig_h,
    emphasis,
    em,
    debug_mode,
    max_rows,
    sample_seed,
    srid,
    legend,
    markersize,
    pad,
    scale_bar,
    basemap,
    basemap_source,
    basemap_labels,
    title,
    classic=False,
    fit_aspect=None,
    inset=None,
):
    """The layer-list path of :func:`plot_static`: draw, frame, basemap, title, legend."""
    import matplotlib.pyplot as plt

    from databricks.labs.gbx.vizx._layers import as_layers
    from databricks.labs.gbx.vizx._maplibre import _emit
    from databricks.labs.gbx.vizx._style import apply_style

    lyrs = as_layers(data)
    if any(getattr(lyr, "kind", None) == "zarr_cube" for lyr in lyrs):
        from databricks.labs.gbx.vizx._zarr_cube import cube_for_plot_static

        lyrs = [
            cube_for_plot_static(lyr) if lyr.kind == "zarr_cube" else lyr
            for lyr in lyrs
        ]
    if st is not None:
        lyrs = apply_style(lyrs, st)
    created = ax is None
    if created:
        _, ax = plt.subplots(1, figsize=(fig_w, fig_h))
        if st is not None:
            ax.figure.set_dpi(st.dpi)
            ax.figure.set_facecolor(st.surface)
    _emit(
        f"[vizx]   emphasis={emphasis}: edgecolor={em['edgecolor']}, "
        f"linewidth={em['linewidth']}, alpha={em['alpha']}, "
        f"raster_alpha={em['raster_alpha']}",
        level=2,
        debug_mode=debug_mode,
    )
    legend_items = []
    for lyr in lyrs:
        _draw_one_layer(
            lyr,
            ax,
            max_rows=max_rows,
            sample_seed=sample_seed,
            srid=srid,
            legend=legend,
            emphasis=emphasis,
            debug_mode=debug_mode,
            legend_items=legend_items,
            markersize=markersize,
        )
    # A styled call on an axes the caller owns, with no basemap, adds a layer to a map
    # drawn earlier: it leaves the title, the extent and the scale bar of that map alone.
    overlay = st is not None and not created and not basemap
    if st is not None:
        has_bar = any(
            a is not ax and a.get_label() == "<colorbar>" for a in ax.figure.axes
        )
        _frame_styled(
            ax,
            st,
            overlay=overlay,
            created=created,
            pad=pad,
            fit_aspect=fit_aspect,
            fig_w=fig_w,
            fig_h=fig_h,
            need_bottom=bool(legend and (legend_items or has_bar)),
        )
    source = st.basemap if st is not None and basemap_source is None else basemap_source
    labels = (
        st.basemap_labels
        if st is not None and basemap_labels is None
        else basemap_labels
    )
    if basemap and st is not None:
        try:
            _add_styled_basemap(ax, st, source, "EPSG:3857", labels)
        except Exception as exc:  # noqa: BLE001
            warnings.warn(
                f"plot_static: basemap unavailable ({type(exc).__name__}: {exc}); "
                "rendering without basemap.",
                stacklevel=2,
            )
    elif basemap:
        _add_plain_basemap(ax, basemap_source, "EPSG:3857", classic)
    if not overlay:
        _add_layer_credits(ax, lyrs, st)
    if st is not None and inset is not None:
        _add_inset(
            ax,
            lyrs,
            st,
            inset,
            layer=dict(
                max_rows=max_rows,
                sample_seed=sample_seed,
                srid=srid,
                emphasis=emphasis,
                debug_mode=debug_mode,
                markersize=markersize,
            ),
            basemap=basemap,
            source=source,
            labels=labels,
        )
    # Compositor owns the title — set unconditionally so a per-layer plot_cog
    # default ("COG") never leaks onto the composite.
    if st is not None:
        if title or not overlay:
            _style_title(ax, st, title)
    else:
        ax.set_title(title or "")
    ax.set_axis_off()
    if st is not None and not overlay:
        _style_finish(ax, st, legend_items, legend, scale_bar)
    else:
        _fix_colorbar_position(ax, created)
    _fit_legend(ax, created)
    return ax


def plot_static(
    data,
    *,
    column=None,
    geom_col=None,
    grid_system=None,
    grid_conf=None,
    max_rows=10_000,
    sample_seed=None,
    srid=None,
    cmap=_UNSET,
    legend=True,
    basemap=True,
    basemap_source=None,
    alpha=_UNSET,
    edgecolor=_UNSET,
    fill=True,
    markersize=_UNSET,
    title=None,
    fig_w=10,
    fig_h=10,
    ax=None,
    emphasis="blend",
    debug_mode=1,
    style=None,
    pad=None,
    scale_bar=None,
    basemap_labels=None,
    fit_aspect=None,
    inset=None,
):
    """Render geometries / DGGS cells over a basemap as a static figure.

    ``data`` accepts a Spark DataFrame, a geopandas.GeoDataFrame, a
    :class:`~databricks.labs.gbx.vizx.Layer`, or a ``list[Layer]`` for
    multi-layer compositing. When a list of Layers is given every layer is drawn
    in order on a single :class:`matplotlib.axes.Axes` and the function returns
    that axes.

    Geometry columns accept WKT/EWKT/WKB/EWKB and native GEOMETRY/GEOGRAPHY
    (decoded via the shared parse_geom); set ``grid_system`` to treat the column
    as DGGS cell ids instead -- ``'h3'`` / ``'quadbin'`` (lon/lat) or ``'bng'``
    (EPSG:27700), string or long. ``grid_system='custom'`` additionally requires
    ``grid_conf=`` (the grid-spec Row/dict that defines the custom grid); its CRS
    comes from the grid's ``srid`` (a custom grid with ``srid<=0`` has no CRS, so
    the basemap is skipped). The contextily basemap is rendered when
    ``basemap=True``; any failure (no egress / missing dep) degrades to a
    warning and a basemap-less render. Returns the matplotlib Axes; pass it back
    via ``ax=`` to overlay layers -- every layer is reprojected to Web Mercator
    (EPSG:3857), so a ``basemap=False`` overlay aligns with a basemap layer on
    the same axes.

    ``plot_static`` does not call ``pyplot.show()``; in a notebook the figure
    auto-displays at cell end with all overlaid layers present, and a script can
    call ``plt.show()`` itself. ``sample_seed`` (Spark-only) selects how the
    ``max_rows`` cap is filled: ``None`` (default) takes the first ``max_rows``
    rows; an int draws a reproducible seeded sample. Pass ``fill=False`` to draw
    geometries as
    outlines only (no face) -- e.g. a canvas/footprint boundary over a filled
    choropleth; combine with ``edgecolor`` to colour the outline.

    ``emphasis`` controls the default styling: ``"data"`` makes the
    layer pop against the full-strength basemap (a dark outline ~#222222,
    ``linewidth`` ~0.6, ``alpha`` ~0.85, bumped point markers); ``"blend"``
    reproduces the prior soft render (``edgecolor="face"``, ``alpha`` 0.8, no bold
    outline). Explicit ``alpha`` / ``edgecolor`` / ``markersize`` / ``cmap`` /
    ``column`` / ``color`` kwargs always override the emphasis defaults.
    ``debug_mode`` mirrors the interactive entrypoints: ``0`` silent, ``1``
    (default) concise notes, ``2`` prints the chosen emphasis style values.

    ``style`` (``"light"``, ``"dark"`` or a :class:`~databricks.labs.gbx.vizx.Style`)
    opts in to a named look: a quiet grey basemap with place names, a validated
    palette, translucent fills with solid edges, a legend under the map, a scale
    bar and a padded extent. It supersedes ``emphasis``. Explicit layer settings and
    ``basemap_source`` still win. ``pad`` (a fraction of the larger side),
    ``scale_bar`` and ``basemap_labels`` tune the styled framing; they apply only
    with ``style``. A styled figure that ``plot_static`` creates is sized to the
    extent's aspect inside ``fig_w`` x ``fig_h`` (``fit_aspect=False`` keeps the
    square box). ``inset={"bounds": (west, south, east, north), "loc": "upper left",
    "size": 0.38, "title": "..."}`` adds a zoomed inset of a small area, so a small
    highlighted set stays readable. Without ``style`` every default is unchanged.
    Requires the [vizx] extra.
    """
    from databricks.labs.gbx.vizx._env import assert_viz_available
    from databricks.labs.gbx.vizx._layers import Layer
    from databricks.labs.gbx.vizx._maplibre import _emit

    _validate_emphasis(emphasis)
    assert_viz_available()

    import matplotlib.pyplot as plt

    em = _STATIC_EMPHASIS[emphasis]

    # --- Layer-list path ---
    # Detect a Layer / list[Layer] input and route through the multi-layer loop.
    # A bare GeoDataFrame / Spark DataFrame / other coercible passes through
    # as_layers too (wraps to a single vector_layer), so the legacy keyword
    # arguments (column, geom_col, etc.) are applied onto that single layer.
    if isinstance(data, (list, tuple)) and len(data) == 0:
        raise ValueError("plot_static: no layers provided")

    is_layer_input = isinstance(data, Layer) or (
        isinstance(data, (list, tuple)) and data and isinstance(data[0], Layer)
    )

    from databricks.labs.gbx.vizx._style import get_style

    st = get_style(style)
    classic = isinstance(style, str) and style == "classic"
    if st is not None and not is_layer_input:
        # A bare frame: wrap it in the layer the styled path draws.
        from databricks.labs.gbx.vizx._layers import grid_layer, vector_layer

        extra = {} if cmap is _UNSET else {"cmap": cmap}
        edge = None if edgecolor is _UNSET else edgecolor
        if grid_system is not None:
            data = grid_layer(
                data,
                grid_system=grid_system,
                cellid_col=geom_col,
                column=column,
                grid_conf=grid_conf,
                **extra,
            )
        else:
            data = vector_layer(
                data,
                geom_col=geom_col,
                column=column,
                fill=fill,
                opacity=None if alpha is _UNSET else alpha,
                edgecolor=edge,
                **extra,
            )
        is_layer_input = True

    if is_layer_input:
        return _plot_layers(
            data,
            st=st,
            ax=ax,
            fig_w=fig_w,
            fig_h=fig_h,
            emphasis=emphasis,
            em=em,
            debug_mode=debug_mode,
            max_rows=max_rows,
            sample_seed=sample_seed,
            srid=srid,
            legend=legend,
            markersize=markersize,
            pad=pad,
            scale_bar=scale_bar,
            basemap=basemap,
            basemap_source=basemap_source,
            basemap_labels=basemap_labels,
            title=title,
            classic=classic,
            fit_aspect=fit_aspect,
            inset=inset,
        )

    # --- Legacy single-data path (Spark DataFrame / GeoDataFrame / bare) ---
    gdf = _resolve_gdf(
        data, geom_col, grid_system, max_rows, srid, grid_conf, sample_seed
    )

    created = ax is None
    if created:
        _, ax = plt.subplots(1, figsize=(fig_w, fig_h))

    # Reproject to Web Mercator (3857) regardless of `basemap` so that (a) a
    # contextily basemap lines up and (b) layers drawn on the same `ax` via
    # `ax=` share one coordinate system and overlay correctly -- `basemap` only
    # toggles whether tiles are fetched, not the projection. A CRS-less
    # GeoDataFrame cannot be reprojected, so it is plotted as-is.
    plot_gdf = gdf.to_crs(3857) if gdf.crs is not None else gdf

    # Resolve styling: an explicit user kwarg (not _UNSET) always wins; otherwise
    # the emphasis profile supplies the default (keyed by geometry kind).
    eff_cmap, eff_alpha, eff_edgecolor, eff_markersize, em_lw = _resolve_static_style(
        plot_gdf,
        em,
        cmap=cmap,
        alpha=alpha,
        edgecolor=edgecolor,
        markersize=markersize,
    )

    _emit(
        f"[vizx]   emphasis={emphasis}: edgecolor={eff_edgecolor}, "
        f"alpha={eff_alpha}, markersize={eff_markersize}",
        level=2,
        debug_mode=debug_mode,
    )
    kwargs = {"ax": ax, "alpha": eff_alpha, "edgecolor": eff_edgecolor}
    if column is None:
        _flat_default(kwargs, plot_gdf)  # no column: the first hue of the palette
    else:
        kwargs["cmap"] = eff_cmap
        kwargs["column"] = column
        kwargs["legend"] = legend
    if eff_markersize is not None:
        kwargs["markersize"] = eff_markersize
    # Emphasis line width (resolved above; None unless emphasis declares one).
    if em_lw is not None:
        kwargs["linewidth"] = em_lw
    if not fill:
        # Outline-only: no face, so polygons don't cover layers beneath them.
        # The caller supplies a visible `edgecolor` (default "face" would be
        # invisible against a "none" face).
        kwargs["facecolor"] = "none"
    plot_gdf.plot(**kwargs)
    _note_palette_reuse(plot_gdf, column, eff_cmap, legend, debug_mode)

    if basemap and plot_gdf.crs is None:
        # No CRS to align tiles against (e.g. a custom grid with srid<=0);
        # a basemap would be placed against arbitrary coordinates, so skip it.
        warnings.warn(
            "plot_static: data has no CRS (e.g. a custom grid with srid<=0); "
            "skipping the basemap. Pass basemap=False to silence this, or use "
            "geometries / a grid that declares a real CRS.",
            stacklevel=2,
        )
    elif basemap:
        _add_plain_basemap(ax, basemap_source, plot_gdf.crs, classic)

    if title:
        ax.set_title(title)
    ax.set_axis_off()
    _fix_colorbar_position(ax, created)
    _fit_legend(ax, created)

    # No pyplot.show(): the inline/Databricks backend auto-displays the figure at
    # cell end with all overlaid layers; calling show() on the creating call
    # would flush the base layer before an `ax=` overlay is added. (`created` is
    # retained only to gate figure creation above.)
    return ax
