"""Cloud-Optimized GeoTIFF viewer for gbx.vizx.

Reads a COG decimated (an overview-equivalent read) and renders it over a
contextily basemap as a static matplotlib figure. Driver-side; requires the
[vizx] extra plus rasterio.
"""

from __future__ import annotations

import warnings

from databricks.labs.gbx._gdal_policy import open_data


def _strip_scheme(path: str) -> str:
    for scheme in ("dbfs:", "file:"):
        if path.startswith(scheme):
            path = path[len(scheme) :]
            break
    if path.startswith("//"):
        path = "/" + path.lstrip("/")
    return path


def _resolve_plot_crs(ds_crs, crs_override=None):
    """The CRS VizX hands to the basemap (Group G, source role).

    Routes through the shared canonical CRS authority so VizX shares one CRS
    implementation instead of a parallel ``ds.crs`` read: a raster that carries a
    CRS uses it (canonicalised, so ESRI/WKT are consistent); else the ``crs_override``
    (for a CRS-less-but-known raster); else ``None`` -> a basemap-less plot. Never
    errors on an absent CRS (the never-error invariant).
    """
    from databricks.labs.gbx.core.crs import crs_to_exact_canonical, resolve_crs

    if ds_crs is not None:
        try:
            return crs_to_exact_canonical(ds_crs)
        except Exception:
            return crs_to_exact_canonical(resolve_crs(str(ds_crs)))
    if crs_override is not None:
        return crs_to_exact_canonical(resolve_crs(crs_override))
    return None


# ---------------------------------------------------------------------------
# emphasis styling defaults (static raster / COG tier)
# ---------------------------------------------------------------------------
#
# ``emphasis="data"`` renders the raster at full strength with a vivid
# colormap; ``emphasis="blend"`` (default) keeps the prior softer render. The basemap stays
# full-strength in both modes -- we emphasize the DATA, not the basemap.
_COG_EMPHASIS = {
    "data": {"cmap": "viridis", "alpha": 1.0},
    "blend": {"cmap": "viridis", "alpha": 1.0},  # prior: imshow had no alpha (=1.0)
}


def _validate_emphasis(emphasis):
    if emphasis not in _COG_EMPHASIS:
        raise ValueError(f"emphasis must be 'data' or 'blend'; got {emphasis!r}")
    return emphasis


def _render_cog(
    data,
    transform,
    *,
    crs,
    fig_w,
    fig_h,
    title,
    basemap,
    basemap_source,
    ax=None,
    emphasis="blend",
):
    """Render a decimated COG array (bands, h, w) over a contextily basemap.

    When *ax* is provided the caller owns the figure; this function draws onto
    it and returns it without calling ``plt.show``.  When *ax* is ``None`` a
    new figure is created (original behaviour). ``emphasis="data"`` renders the
    raster vivid at full opacity; ``"blend"`` (default) keeps the prior softer
    render. The basemap is full-strength in both modes.
    """
    import matplotlib.pyplot as plt
    from rasterio.plot import plotting_extent, show

    from databricks.labs.gbx.vizx._raster import (
        _needs_percentile_stretch,
        _percentile_stretch,
    )

    em = _COG_EMPHASIS[emphasis]
    if _needs_percentile_stretch(data):
        data = _percentile_stretch(data)
    owns_fig = ax is None
    if owns_fig:
        _, ax = plt.subplots(1, figsize=(fig_w, fig_h))
    # Draw the COG ABOVE the basemap (zorder): a basemap added after imshow renders
    # on top and hides an opaque full-extent raster (a DEM showed only the map).
    # With the raster on top, the basemap shows through nodata / around a partial COG.
    if data.shape[0] == 1:
        band = data[0]
        ax.imshow(
            band,
            extent=plotting_extent(band, transform),
            cmap=em["cmap"],
            alpha=em["alpha"],
            zorder=2,
        )
    else:
        show(data, ax=ax, transform=transform, zorder=2, alpha=em["alpha"])
    if basemap and crs is not None:
        try:
            import contextily as cx

            from databricks.labs.gbx.vizx._basemap import (
                _basemap_add_kwargs,
                _enable_tile_cache,
                _resolve_basemap_source,
            )

            _enable_tile_cache()
            # Default is Esri.WorldStreetMap — keyless from Databricks egress.
            # OSM/CartoDB are blocked/key-gated from datacenter IPs.
            # Override with basemap_source="imagery"|"topo" or any cx provider.
            source = _resolve_basemap_source(basemap_source)
            cx.add_basemap(
                ax, source=source, crs=crs, zorder=1, **_basemap_add_kwargs()
            )
        except Exception as exc:  # noqa: BLE001 — offline/no-egress -> warn + skip
            warnings.warn(
                f"plot_cog: basemap unavailable ({type(exc).__name__}: {exc}); "
                "rendering without basemap.",
                stacklevel=2,
            )
    if title:
        ax.set_title(title)
    ax.set_axis_off()
    return ax


def plot_tile(
    tile,
    *,
    band=1,
    window_bounds=None,
    mask_below=None,
    mask_below_percentile=None,
    stretch=(2, 98),
    cmap="inferno",
    colorbar_label=None,
    basemap=True,
    basemap_source=None,
    title=None,
    fig_w=10,
    fig_h=9,
    ax=None,
    crs=None,
):
    """Drape a single raster-tile band over a contextily basemap (static figure).

    The in-memory companion to :func:`plot_cog`: takes a GeoBrix tile (a
    materialized struct with ``raster`` GeoTIFF bytes, a virtual tile with
    ``raster`` NULL and a ``path``, or a ``VirtualTile``) or raw ``bytes`` rather
    than a file path. Reads ``band`` (1-based), optionally windowed to
    ``window_bounds`` ``(minx, miny, maxx, maxy)`` in the tile's own CRS for a
    zoomed-in view; and masks the background so the basemap shows through and the
    signal glows in place — pass ``mask_below`` (an absolute value, robust across
    zoom levels) or ``mask_below_percentile`` (a percentile of the window). The
    contrast ``stretch`` percentile pair is computed on the VISIBLE (post-mask)
    values so the signal keeps its contrast at any zoom. A labeled colorbar is
    drawn when ``colorbar_label`` is given. The basemap is rendered in the tile's
    CRS; any fetch failure (no egress) degrades to a warning and a basemap-less
    render. Requires the [vizx] extra plus rasterio. Returns the matplotlib Axes.
    """
    import matplotlib.pyplot as plt
    import numpy as np
    from rasterio.transform import array_bounds
    from rasterio.windows import from_bounds

    from databricks.labs.gbx.vizx._env import assert_viz_available
    from databricks.labs.gbx.vizx._tiles import resolve_tile_row

    assert_viz_available()
    # resolve_tile_row is the tile->pixels boundary shared with plot_tiles: bytes, a
    # materialized tile and a VIRTUAL tile (raster NULL, path set, as the readers
    # return) all open the same way, with the window applied.
    with resolve_tile_row(tile) as ds:
        # Group G: canonical CRS for the basemap; `crs` overrides a CRS-less tile.
        crs = _resolve_plot_crs(ds.crs, crs)
        if window_bounds is not None:
            win = from_bounds(*window_bounds, ds.transform)
            # boundless: return the FULL requested window (pixels outside the raster
            # masked) so arr matches window_transform(win). A plain read clips the
            # array to the raster overlap while the transform stays full-window,
            # which misplaces the data into a corner when the window extends past
            # the scene (e.g. a plume near the scene edge).
            arr = ds.read(band, window=win, masked=True, boundless=True)
            wt = ds.window_transform(win)
        else:
            arr = ds.read(band, masked=True)
            wt = ds.transform
    left, bottom, right, top = array_bounds(arr.shape[0], arr.shape[1], wt)

    valid = arr.compressed() if np.ma.isMaskedArray(arr) else arr[np.isfinite(arr)]
    shown = arr
    alpha = 1.0
    thr = None
    if mask_below is not None:
        thr = float(mask_below)
    elif mask_below_percentile is not None:
        thr = float(np.percentile(valid, mask_below_percentile))
    if thr is not None:
        shown = np.ma.masked_less(arr, thr)
        alpha = 0.85  # let the basemap read through around the masked signal
    # stretch over the VISIBLE values so the signal keeps contrast at any zoom
    basis = shown.compressed() if np.ma.isMaskedArray(shown) else valid
    basis = basis if basis.size else valid
    lo, hi = (float(x) for x in np.percentile(basis, list(stretch)))

    owns_fig = ax is None
    if owns_fig:
        _, ax = plt.subplots(1, figsize=(fig_w, fig_h))
    im = ax.imshow(
        shown,
        cmap=cmap,
        extent=(left, right, bottom, top),
        vmin=lo,
        vmax=hi,
        alpha=alpha,
        zorder=2,
    )
    ax.set_xlim(left, right)
    ax.set_ylim(bottom, top)
    if basemap and crs is not None:
        try:
            import contextily as cx

            from databricks.labs.gbx.vizx._basemap import (
                _basemap_add_kwargs,
                _enable_tile_cache,
                _resolve_basemap_source,
            )

            _enable_tile_cache()
            # Default is Esri.WorldStreetMap — keyless from Databricks egress.
            # OSM/CartoDB are blocked/key-gated from datacenter IPs.
            # Override with basemap_source="imagery"|"topo" or any cx provider.
            source = _resolve_basemap_source(basemap_source)
            cx.add_basemap(
                ax, source=source, crs=crs, zorder=1, **_basemap_add_kwargs()
            )
        except Exception as exc:  # noqa: BLE001 — offline/no-egress -> warn + skip
            warnings.warn(
                f"plot_tile: basemap unavailable ({type(exc).__name__}: {exc}); "
                "rendering without basemap.",
                stacklevel=2,
            )
    if colorbar_label:
        ax.figure.colorbar(im, ax=ax, shrink=0.82).set_label(colorbar_label)
    if title:
        ax.set_title(title)
    return ax


def plot_cog(
    path,
    *,
    band=None,
    max_pixels=2000,
    fig_w=10,
    fig_h=10,
    basemap=True,
    basemap_source=None,
    title=None,
    ax=None,
    emphasis="blend",
    debug_mode=1,
    crs=None,
    to_crs=None,
    **kw,
):
    """Render a Cloud-Optimized GeoTIFF inline over a contextily basemap.

    Reads ``path`` decimated so the longest edge is <= ``max_pixels`` (uses the
    COG's overviews when present). ``band`` (1-based) selects a single band;
    otherwise all bands render (1 -> viridis, 3+ -> RGB). Volume/DBFS scheme
    prefixes are stripped. ``emphasis="data"`` renders the raster vivid
    at full opacity so it pops against the full-strength basemap; ``"blend"``
    keeps the prior softer render. ``debug_mode`` (``0`` silent, ``1`` default,
    ``2`` diagnostics) mirrors the other entrypoints. ``to_crs`` (e.g.
    ``"EPSG:3857"``) reprojects the read on the fly through a
    ``rasterio.vrt.WarpedVRT`` when the source has a CRS that differs from
    ``to_crs`` (compared via ``crs_equal``) -- lets a composite caller (e.g.
    ``plot_static``) align this raster with layers already in a different CRS
    (a source with no CRS, or already matching ``to_crs``, is left untouched:
    byte-identical to the ``to_crs=None`` behavior). Requires the [vizx] extra
    plus rasterio.
    """
    from databricks.labs.gbx.vizx._env import assert_viz_available
    from databricks.labs.gbx.vizx._maplibre import _emit

    _validate_emphasis(emphasis)
    assert_viz_available()
    import contextlib

    import rasterio
    from rasterio.vrt import WarpedVRT

    em = _COG_EMPHASIS[emphasis]
    _emit(
        f"[vizx]   emphasis={emphasis}: cmap={em['cmap']}, alpha={em['alpha']}",
        level=2,
        debug_mode=debug_mode,
    )

    from databricks.labs.gbx.vizx._raster import _decimated_read

    p = _strip_scheme(str(path))
    with open_data(p, remote_ok=True) as src:  # the caller's own path
        warp_crs = None
        if to_crs is not None and src.crs is not None:
            from databricks.labs.gbx.core.crs import crs_equal, resolve_crs

            target_crs = resolve_crs(to_crs)
            if not crs_equal(src.crs, target_crs):
                warp_crs = target_crs
        vrt_ctx = (
            WarpedVRT(src, crs=warp_crs)
            if warp_crs is not None
            else contextlib.nullcontext(src)
        )
        with vrt_ctx as reader:
            if band is not None:
                scale = max(reader.width, reader.height) / max_pixels
                out_h = (
                    max(1, int(reader.height // scale)) if scale > 1 else reader.height
                )
                out_w = (
                    max(1, int(reader.width // scale)) if scale > 1 else reader.width
                )
                data = reader.read(
                    indexes=[band],
                    out_shape=(1, out_h, out_w),
                    resampling=rasterio.enums.Resampling.bilinear,
                    masked=True,
                )
                transform = reader.transform * reader.transform.scale(
                    reader.width / out_w, reader.height / out_h
                )
            else:
                data, transform, _ = _decimated_read(reader, max_pixels)
            # Group G: canonical CRS for the basemap; `crs` overrides a CRS-less source.
            crs = _resolve_plot_crs(reader.crs, crs)
    return _render_cog(
        data,
        transform,
        crs=crs,
        fig_w=fig_w,
        fig_h=fig_h,
        title=title or "COG",
        basemap=basemap,
        basemap_source=basemap_source,
        ax=ax,
        emphasis=emphasis,
    )
