"""MapLibre GL per-layer adapters and HTML builder for the VizX interactive compositor.

``layer_to_sources_layers(layer, idx)`` converts one :class:`~databricks.labs.gbx.vizx._layers.Layer`
into the MapLibre GL ``sources`` dict, ``layers`` list, and ``embed_bytes`` integer
that ``build_html`` stitches together into a self-contained HTML viewer.

``build_html(prepared, *, basemap, center, zoom)`` assembles N per-layer outputs into
one self-contained HTML page with SRI-pinned ``<script>`` tags, a CARTO basemap,
and pmtiles protocol registration (embed or url mode per layer).

Dispatch by ``layer.kind``:

* ``"vector"`` / ``"grid"`` — inline ``geojson`` source reprojected to EPSG:4326;
  fill/line/circle sub-layers chosen by geometry type.
* ``"raster"`` — ``image`` source with 4-corner ``coordinates`` in lon/lat;
  PNG rendered via rasterio (decimated to ≤ ``raster_max_px``).
* ``"pmtiles"`` — ``raster|vector`` source with ``pmtiles://gbx{idx}`` URL plus a
  ``_gbx_pmtiles`` sidecar dict recording embed mode or remote URL; consumed and
  popped by the HTML builder.
* ``"zarr_cube"`` — an ``image`` source the page's script repaints from embedded float32 frames
  (see :mod:`~databricks.labs.gbx.vizx._zarr_cube`); the slider block rides on a 4th item.
"""

from __future__ import annotations

import base64
import dataclasses
import io
import json
import warnings as _warnings
from typing import TYPE_CHECKING, Any

from databricks.labs.gbx._gdal_policy import open_bytes, open_data
from databricks.labs.gbx.vizx._style import PALETTE_LIGHT

if TYPE_CHECKING:
    from databricks.labs.gbx.vizx._layers import Layer

# ---------------------------------------------------------------------------
# embed-budget defaults (Serverless cell-output cap aware)
# ---------------------------------------------------------------------------
#
# GeoBrix vizx targets Databricks notebooks ONLY. On current Serverless notebooks
# (serverless environment 3 / DBR 17.0+) the per-cell output is capped at 10 MB
# by default and at most 20 MB via ``%set_cell_max_output_size_in_mb`` -- output
# over the cap is TRUNCATED, which silently breaks a base64-embedded interactive
# map.
#
# CRUCIAL: the cell counts MUCH more than the archive bytes. build_html base64-embeds
# the archive (archive x 4/3), and then Databricks' displayHTML wraps that whole page
# into its sandboxed iframe with further encoding -- so the cell payload is MEASURED at
# ~2-3.3x the build_html size, NOT a clean single (or double) base64. This was pinned by
# LIVE Serverless renders, not modeled (the (4/3)^2 ~= 1.78x guess was still too low):
#   - build_html 6.1 MB  -> EMBEDS at the raised 20 MB cap.
#   - build_html 13.1 MB -> TRUNCATED even at the raised 20 MB cap.
#
# The over-budget guard compares archive x _BASE64_INFLATION (the build_html size) to
# max_embed_mb, so max_embed_mb IS the build_html ceiling. Set it to the measured
# proven-safe build_html: ~6 MB at the raised 20 MB cap, and proportionally ~3 MB at the
# 10 MB default cap. Larger archives auto-fit via interactive_fit='downzoom' (the
# plot_pmtiles default), route to the static fallback, or should be staged at a URL.
DEFAULT_MAX_EMBED_MB: float = 3

# Base64 inflation factor for embedded payloads (3 raw bytes -> 4 ASCII chars).
_BASE64_INFLATION = 4.0 / 3.0

# Databricks Serverless caps cell output at 10 MB by default, 20 MB max (raised via
# the %set_cell_max_output_size_in_mb magic). vizx interactive embeds base64 into one
# cell, so when set_cell_max_output is on we raise the cap to its max and size the
# embed budget for it; otherwise we stay conservative for the 10 MB default cap.
CELL_OUTPUT_CAP_MAX_MB: int = 20
# Safe embed budget when the cap is raised to its 20 MB max. max_embed_mb is the
# build_html-size ceiling; the displayHTML iframe then inflates the cell payload to
# ~2-3.3x that (see above). Calibrated from measured renders: build_html 6.1 MB embeds,
# 13 MB truncates -> proven-safe ceiling ~6 MB. (Do NOT bump this without a fresh live
# render; 14 and 18 both embedded-then-truncated.)
MAX_EMBED_MB_CAP_RAISED: float = 6

# Default verbosity for the [vizx] status lines the plot entrypoints emit.
DEFAULT_DEBUG_MODE: int = 1

# ---------------------------------------------------------------------------
# emphasis styling defaults (interactive / MapLibre tier)
# ---------------------------------------------------------------------------
#
# ``emphasis="data"`` makes a newly-added data layer visually pop
# against the full-strength basemap; ``emphasis="blend"`` (default) reproduces the prior
# soft composite exactly. These are DEFAULTS only -- an explicit user style kwarg
# (color/opacity/width on the Layer) always wins, so the per-layer builders mark
# which emphasis-controlled paint keys they left at default and ``build_html``
# fills those (and only those) per the chosen emphasis.
_MAPLIBRE_EMPHASIS = {
    "data": {
        "fill_opacity": 0.85,  # firmer than blend's prior 0.8; pop is the outline
        "fill_outline_color": "#222222",
        "line_width": 2.0,
        "raster_opacity": 1.0,
    },
    "blend": {
        # EXACTLY prior behavior (the "current look" the user wants preserved):
        # vector_layer's factory fill-opacity was 0.8, raster default 1.0, no outline.
        "fill_opacity": 0.8,
        "fill_outline_color": None,  # no distinct outline (prior behavior)
        "line_width": 1.0,
        "raster_opacity": 1.0,
    },
}

# Sidecar key recorded on each built MapLibre layer dict: lists the emphasis-
# controlled paint properties the user did NOT set, so build_html may fill them.
_GBX_EMPHASIS = "_gbx_emphasis"


def _validate_emphasis(emphasis: str) -> str:
    if emphasis not in _MAPLIBRE_EMPHASIS:
        raise ValueError(f"emphasis must be 'data' or 'blend'; got {emphasis!r}")
    return emphasis


def _apply_emphasis_paint(layer_dict: dict, emphasis: str) -> dict:
    """Fill the emphasis-controlled paint keys this layer left at default.

    The per-layer builders record an ``_gbx_emphasis`` sidecar listing which
    paint keys are emphasis-defaultable (i.e. the user did not set them). This
    rewrites only those keys per *emphasis* and strips the sidecar. Keys the
    user set explicitly are left untouched.
    """
    pending = layer_dict.pop(_GBX_EMPHASIS, None)
    if not pending:
        return layer_dict
    vals = _MAPLIBRE_EMPHASIS[emphasis]
    paint = layer_dict.setdefault("paint", {})
    for key in pending:
        if key == "fill-opacity":
            paint["fill-opacity"] = vals["fill_opacity"]
        elif key == "fill-outline-color":
            if vals["fill_outline_color"] is not None:
                paint["fill-outline-color"] = vals["fill_outline_color"]
            else:
                paint.pop("fill-outline-color", None)
        elif key == "line-width":
            paint["line-width"] = vals["line_width"]
        elif key == "raster-opacity":
            paint["raster-opacity"] = vals["raster_opacity"]
    return layer_dict


def _emit(msg: str, *, level: int = 1, debug_mode: int = DEFAULT_DEBUG_MODE) -> None:
    """Print a ``[vizx]`` status line only when ``debug_mode >= level``.

    debug_mode: 0 = silent (no status lines; genuine warnings still fire),
    1 = concise notes (default), 2 = + diagnostics. ``level`` is the minimum
    debug_mode at which this message shows (1 = a normal note, 2 = a diagnostic).
    """
    if debug_mode >= level:
        print(msg)


def _resolve_embed_budget(max_embed_mb, set_cell_max_output: bool) -> float:
    """Resolve the effective embed budget in MB.

    An explicit ``max_embed_mb`` always wins. Otherwise the default tracks whether
    the Serverless cell-output cap will be raised: ``MAX_EMBED_MB_CAP_RAISED``
    (6 MB, sized for the 20 MB max cap) when ``set_cell_max_output`` is on, else
    the conservative ``DEFAULT_MAX_EMBED_MB`` (3 MB, safe for the 10 MB default cap).
    """
    if max_embed_mb is not None:
        return max_embed_mb
    return MAX_EMBED_MB_CAP_RAISED if set_cell_max_output else DEFAULT_MAX_EMBED_MB


# ---------------------------------------------------------------------------
# security helper
# ---------------------------------------------------------------------------


def _json_for_script(obj) -> str:
    """json.dumps escaped for safe embedding inside an HTML <script> block.

    json.dumps alone does NOT escape ``</script>``, ``<``, ``>``, or ``&``,
    so a crafted value in user data can break out of the script context.
    The Unicode escapes produced here are valid JSON/JS string escapes —
    ``JSON.parse`` and the JS engine see the original characters at runtime.
    """
    return (
        json.dumps(obj)
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
        .replace("&", "\\u0026")
        .replace(" ", "\\u2028")
        .replace(" ", "\\u2029")
    )


# ---------------------------------------------------------------------------
# SRI-pinned CDN constants.
# ---------------------------------------------------------------------------

_MAPLIBRE_JS = "https://unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.js"
_MAPLIBRE_JS_SRI = (
    "sha384-SYKAG6cglRMN0RVvhNeBY0r3FYKNOJtznwA0v7B5Vp9tr31xAHsZC0DqkQ/pZDmj"
)
_MAPLIBRE_CSS = "https://unpkg.com/maplibre-gl@4.7.1/dist/maplibre-gl.css"
_MAPLIBRE_CSS_SRI = (
    "sha384-MinO0mNliZ3vwppuPOUnGa+iq619pfMhLVUXfC4LHwSCvF9H+6P/KO4Q7qBOYV5V"
)
_PMTILES_JS = "https://unpkg.com/pmtiles@3.2.0/dist/pmtiles.js"
_PMTILES_JS_SRI = (
    "sha384-QfbOCebHNw8pQiPAOd2IFee2v2A5VYZxBk0+JGZ5H+3mfzVIp6zsQNkTsfGJot93"
)
_CARTO_STYLE = "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json"
# Named basemaps. An unknown name keeps the Positron look, as it always did.
_CARTO_STYLES = {
    "carto-positron": _CARTO_STYLE,
    "carto-dark-matter": "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
    "carto-voyager": "https://basemaps.cartocdn.com/gl/voyager-gl-style/style.json",
}

_DEFAULT_RASTER_MAX_PX = 1024

# The colour of a vector or grid layer given none: the first hue of the palette, the
# same as on the static map.
_DEFAULT_COLOR = PALETTE_LIGHT[0]

# Vector coordinates are written to the page rounded to this many degrees (about 11 cm),
# so a map embeds in roughly a third fewer bytes. The rounding is pointwise: no point
# moves to fix a shape.
_COORD_GRID_DEG = 1e-6

# Cycled per source-layer for a multi-layer vector archive rendered without an
# explicit pmtiles_layer color, so each layer gets its own hue (blue/orange/teal/
# violet/rose/green).
_VECTOR_PALETTE = ["#1F6FB5", "#E04E2A", "#0F8E8B", "#6B4FA0", "#C2255C", "#2FA56A"]


# ---------------------------------------------------------------------------
# public entry point
# ---------------------------------------------------------------------------


def layer_to_sources_layers(
    layer,
    idx: int,
    *,
    raster_max_px: int = _DEFAULT_RASTER_MAX_PX,
    emphasis: str = "blend",
    embed_budget_bytes: int | None = None,
) -> tuple[dict, list[dict], int]:
    """Convert *layer* to MapLibre GL ``(sources, layers, embed_bytes)``.

    Args:
        layer:        A :class:`~databricks.labs.gbx.vizx._layers.Layer`.
        idx:          Integer index; drives the source key ``f"gbx{idx}"`` and
                      layer ids ``f"gbx{idx}-{type}"``.
        raster_max_px: Maximum pixel size (longest edge) for decimated raster PNG.
        emphasis:     ``"data"`` makes the data layer pop against the
                      basemap; ``"blend"`` (default) reproduces the prior soft composite.
                      Each built layer records which emphasis-controlled paint
                      keys the user did NOT set via a ``_gbx_emphasis`` sidecar;
                      :func:`build_html` fills those per its own ``emphasis``.
        embed_budget_bytes: Rendered-size budget a ``pmtiles_series`` layer holds its
                      shown steps to (default ``DEFAULT_MAX_EMBED_MB``). Other kinds ignore it.

    Returns:
        ``(sources, layers, embed_bytes)`` where *sources* is a dict of MapLibre
        source entries, *layers* is a list of MapLibre layer dicts, and
        *embed_bytes* reports the driver-side payload (GeoJSON bytes for vector/grid,
        PNG bytes for raster, archive bytes for pmtiles embed mode, 0 for url mode).
        A ``pmtiles_series`` layer returns a fourth item, ``{"series": {...}}``, naming its
        layer ids and step values (for the slider) and how many steps it shows of how many.
        A ``zarr_cube`` layer returns a fourth item, ``{"cube": {...}}``: its embedded frames,
        colour table and sliders.
    """
    _validate_emphasis(emphasis)
    kind = getattr(layer, "kind", None)
    if kind in ("vector", "grid"):
        return _vector_or_grid(layer, idx)
    if kind == "raster":
        return _raster(layer, idx, raster_max_px=raster_max_px)
    if kind == "pmtiles":
        return _pmtiles(layer, idx)
    if kind == "pmtiles_series":
        return _pmtiles_series(layer, idx, embed_budget_bytes)
    if kind == "zarr_cube":
        from databricks.labs.gbx.vizx._zarr_cube import cube_sources_layers

        return cube_sources_layers(layer, idx)
    raise ValueError(f"layer_to_sources_layers: unknown layer.kind={kind!r}")


# ---------------------------------------------------------------------------
# public HTML builder
# ---------------------------------------------------------------------------


def _fit_zoom_for_bounds(w, s, e, n, viewport_px=760, tile_px=256):
    """Web-mercator zoom that frames the bounds ``[w, s, e, n]`` (lon/lat degrees) in a
    ~``viewport_px`` square, computed WITHOUT the map container.

    build_html opens the auto-view via an explicit center+zoom rather than MapLibre's
    container-measured fitBounds (unreliable in a notebook iframe — see build_html). This
    derives that opening zoom from the data extent alone: fit the more constraining of the
    lon/lat spans into the viewport with a small padding margin. Degenerate extent -> a
    sensible mid zoom. ``tile_px`` is the world width at zoom 0: 256 for the archive
    view this was written for, 512 for MapLibre's own zoom scale (the data view).
    """
    import math

    def _merc_y_frac(lat):
        lat = max(min(float(lat), 85.05112878), -85.05112878)
        return (
            math.log(math.tan(math.pi / 4 + math.radians(lat) / 2)) / (2 * math.pi)
            + 0.5
        )

    x_frac = abs(float(e) - float(w)) / 360.0
    y_frac = abs(_merc_y_frac(n) - _merc_y_frac(s))
    frac = max(x_frac, y_frac)
    if frac <= 0:
        return 11.0
    # World at zoom z is 256*2^z px wide; fit `frac` of the world into viewport_px with a
    # 0.9 padding margin so the extent doesn't touch the edges.
    z = math.log2(viewport_px * 0.9 / (float(tile_px) * frac))
    return max(0.0, min(22.0, z))


def _bounds_of_geojson_sources(sources):
    """``(west, south, east, north)`` of every GeoJSON source, or ``None``."""
    xs0, ys0 = [], []

    def walk(coords):
        if coords and isinstance(coords[0], (int, float)):
            xs0.append(coords[0])
            ys0.append(coords[1])
            return
        for c in coords or []:
            walk(c)

    for sdef in sources.values():
        data = sdef.get("data") if sdef.get("type") == "geojson" else None
        if not isinstance(data, dict):
            continue
        for feat in data.get("features", []):
            walk((feat.get("geometry") or {}).get("coordinates"))
    if not xs0:
        return None
    return (min(xs0), min(ys0), max(xs0), max(ys0))


def _auto_view_from_pmtiles(pm_pairs):
    """Derive an opening view from the first EMBEDDED pmtiles archive's header.

    Returns ``(bounds, min_zoom, max_zoom, center)`` where ``bounds`` is
    ``[w, s, e, n]`` (for MapLibre ``fitBounds`` — frames the whole data extent
    rather than guessing a fixed zoom). ``min_zoom``/``max_zoom`` are the archive's
    zoom range: the opening view MUST stay within it — MapLibre does not render a
    raster/vector source below its min zoom (opening wider than the archive's coarsest
    level shows a blank map), so ``fitBounds`` is clamped to ``[min_zoom, max_zoom]``.
    ``center`` is the header centre, kept as a fallback when bounds are absent.

    Returns ``(None, None, None, None)`` when no embedded archive is inspectable
    (e.g. url-only) so the caller keeps its default. Parse failures are swallowed.
    """
    from databricks.labs.gbx.pmtiles import pmtiles_info

    for _sid, info in pm_pairs:
        raw = info.get("bytes")
        if not raw:
            continue  # url mode (no local bytes to inspect)
        try:
            hdr = pmtiles_info(raw)
        except Exception:  # noqa: BLE001 — best-effort; fall back to caller default
            continue
        b = hdr.get("bounds")
        bounds = (
            [float(b[0]), float(b[1]), float(b[2]), float(b[3])]
            if b and len(b) >= 4
            else None
        )
        c = hdr.get("center")
        center = [c[0], c[1]] if c and len(c) >= 2 else None
        mn, mx = hdr.get("min_zoom"), hdr.get("max_zoom")
        min_zoom = int(mn) if mn is not None else None
        max_zoom = int(mx) if mx is not None else min_zoom
        return bounds, min_zoom, max_zoom, center
    return None, None, None, None


def build_html(
    prepared,
    *,
    basemap: str = "carto-positron",
    center=None,
    zoom=None,
    emphasis: str = "blend",
    style=None,
) -> str:
    """Assemble N per-layer adapter outputs into one self-contained HTML viewer.

    Args:
        prepared: A list of ``(sources, layers, embed_bytes)`` tuples as returned
                  by :func:`layer_to_sources_layers`.  The ``sources`` dicts are
                  mutated in-place: any ``_gbx_pmtiles`` sidecar key is popped
                  before the source is serialised into the MapLibre style.
        basemap:  ``"carto-positron"`` (default) uses the CARTO Positron style as
                  the base layer; ``"carto-dark-matter"`` and ``"carto-voyager"`` pick
                  the other CARTO styles.  Pass ``"none"`` to render a blank dark canvas.
        center:   ``[lon, lat]`` map centre (default San Francisco ``[-122.43, 37.77]``).
        zoom:     Initial zoom level (default ``11``).
        emphasis: ``"data"`` fills the emphasis-controlled paint keys so
                  data layers pop against the basemap; ``"blend"`` (default) reproduces the
                  prior soft composite. Per-layer ``_gbx_emphasis`` sidecars name
                  the keys the user left at default — only those are filled, so
                  explicit user style kwargs always win.
        style:    A :class:`~databricks.labs.gbx.vizx.Style` (or ``None``). With a
                  style the legend takes its colours, the map gets a scale bar and zoom
                  buttons, and a map given no ``center`` or ``zoom`` opens framed on
                  its vector and grid layers.

    Returns:
        A self-contained HTML string with inline ``<script>`` tags, SRI hashes,
        and base64-embedded PMTiles archives (or URL-referenced ones).
    """
    _validate_emphasis(emphasis)
    # Per-map id: namespaces the container div, the embedded-archive protocol keys, and
    # an IIFE scope so MULTIPLE vizx maps in one document (e.g. §7 then §8) don't collide
    # -- without it the second map's top-level `const proto` re-declares the first's
    # ("Identifier 'proto' has already been declared"), both target #gbx-map, and the
    # shared pmtiles registry keys (gbx0) clash.
    import uuid

    uid = uuid.uuid4().hex[:10]

    sources: dict = {}
    layers: list = []
    pm_pairs: list[tuple[str, dict]] = []

    legends: list[dict] = []
    series_list: list[dict] = []
    cube_list: list[dict] = []
    for s, ls, *_rest in prepared:
        if _rest and isinstance(_rest[-1], dict) and "series" in _rest[-1]:
            series_list.append(_rest[-1]["series"])
        if _rest and isinstance(_rest[-1], dict) and "cube" in _rest[-1]:
            cube_list.append(_rest[-1]["cube"])
        for sid, sdef in s.items():
            # Collect a data-driven colormap legend (vector/grid), then strip the sidecar
            # from every source copy below — MapLibre rejects unknown source keys.
            leg = sdef.get("_gbx_legend")
            if leg:
                legends.append(leg)
            if "_gbx_pmtiles" in sdef:
                # Read sidecar WITHOUT mutating the caller's dict — the size check calls
                # build_html twice (size-check then real build) and must find the
                # sidecar intact on the second call.
                info_sc = sdef["_gbx_pmtiles"]
                pm_pairs.append((sid, info_sc))
                # Build a clean copy for the overlay (MapLibre rejects unknown keys).
                clean = {
                    k: v
                    for k, v in sdef.items()
                    if k not in ("_gbx_pmtiles", "_gbx_legend")
                }
                # Embedded archives register under a per-map key (uid_sid) on a shared
                # protocol, so point this source's URL at that key. URL mode keeps the
                # remote URL as its key (already unique).
                if info_sc.get("mode") == "embed":
                    clean["url"] = f"pmtiles://{uid}_{sid}"
                sources[sid] = clean
            else:
                sources[sid] = {k: v for k, v in sdef.items() if k != "_gbx_legend"}
        # Apply emphasis to each layer's emphasis-controlled paint keys, then strip
        # the _gbx_emphasis sidecar (MapLibre rejects unknown layer keys). Copy so
        # the caller's prepared dicts stay intact across repeated build_html calls
        # (prepare_layers/audit_layers call build_html for measurement first).
        for ly in ls:
            if _GBX_EMPHASIS in ly:
                ly = {
                    **ly,
                    "paint": dict(ly.get("paint", {})),
                    _GBX_EMPHASIS: ly[_GBX_EMPHASIS],
                }
                _apply_emphasis_paint(ly, emphasis)
            layers.append(ly)

    if basemap and basemap != "none":
        base_js = f'"{_CARTO_STYLES.get(basemap, _CARTO_STYLE)}"'
    else:
        base_js = "{version:8,sources:{},layers:[]}"

    overlay_json = _json_for_script({"sources": sources, "layers": layers})
    pm_js = "".join(_pmtiles_register_js(sid, info, uid) for sid, info in pm_pairs)

    # Open ON the data. When the caller passes neither center nor zoom, FIT the first
    # embedded archive's bounds (frames the whole extent) instead of guessing a fixed
    # zoom -- clamped to [min_zoom, max_zoom] because MapLibre does not render a source
    # below its min zoom (opening wider than the coarsest level = a blank map). An
    # explicit center/zoom from the caller wins; the SF default is the last resort when
    # no embedded archive is inspectable (e.g. url-only).
    auto_bounds = auto_min_zoom = auto_max_zoom = auto_center = None
    if center is None and zoom is None:
        auto_bounds, auto_min_zoom, auto_max_zoom, auto_center = (
            _auto_view_from_pmtiles(pm_pairs)
        )
        data_fit = False
        if auto_bounds is None and cube_list:
            # open on the cube: its corners are lon/lat, upper-left first
            (cw, cn), _, (ce, cs), _ = cube_list[0]["corners"]
            auto_bounds = (cw, cs, ce, cn)
            auto_center = [(cw + ce) / 2, (cs + cn) / 2]
            data_fit = True
        elif auto_bounds is None and style is not None:
            # No archive to frame: open on the vector and grid data instead of a fixed
            # default view.
            auto_bounds = _bounds_of_geojson_sources(sources)
            if auto_bounds is not None:
                w_, s_, e_, n_ = auto_bounds
                auto_center = [(w_ + e_) / 2, (s_ + n_) / 2]
                data_fit = True

    # Both view modes open via an EXPLICIT center+zoom (constructor + a jumpTo once the
    # container is measured). We deliberately do NOT use MapLibre's constructor `bounds`
    # or fitBounds: both measure the container, which inside a notebook iframe is 0-sized
    # at construction and unreliable even on load — a container-measured fit then collapses
    # to minZoom (a globe when min zoom is low) or leaves the map blank. An explicit zoom
    # (auto-derived from the archive extent, container-INDEPENDENTLY, for the auto-view
    # path) opens framed regardless of when the container is measured.
    if center is None and zoom is None and auto_bounds is not None:
        w, s, e, n = auto_bounds
        # minZoom floor keeps a wide drag from underzooming into blank tiles; maxZoom cap
        # keeps a tiny AOI from opening over-zoomed past the archive's detail.
        min_z = auto_min_zoom if auto_min_zoom is not None else 0
        max_z = auto_max_zoom if auto_max_zoom is not None else 22
        eff_center = (
            auto_center if auto_center is not None else [(w + e) / 2, (s + n) / 2]
        )
        eff_zoom = max(
            min_z,
            min(
                max_z,
                (
                    _fit_zoom_for_bounds(w, s, e, n, 700, 512)
                    if data_fit
                    else _fit_zoom_for_bounds(w, s, e, n)
                ),
            ),
        )
        init_view_js = f"center: {_json_for_script(eff_center)}, zoom: {eff_zoom}, minZoom: {min_z}"
        load_view_js = f"map.jumpTo({{ center: {_json_for_script(eff_center)}, zoom: {eff_zoom} }});"
    else:
        eff_center = center if center is not None else [-122.43, 37.77]
        eff_zoom = zoom if zoom is not None else 11
        init_view_js = f"center: {_json_for_script(eff_center)}, zoom: {eff_zoom}"
        load_view_js = f"map.jumpTo({{ center: {_json_for_script(eff_center)}, zoom: {eff_zoom} }});"

    container = f"gbx-map-{uid}"
    credit = any(sdef.get("attribution") for sdef in sources.values())
    legend_html = _legend_html(legends, style, credit=credit)
    series_html, series_js = _series_slider(series_list, uid)
    # the cube sliders sit under any series sliders
    from databricks.labs.gbx.vizx._zarr_cube import cube_blocks

    cube_html, cube_js = cube_blocks(cube_list, uid, 10 + 40 * len(series_list))
    # The scale bar (bottom-left) shares the bottom edge with the attribution (bottom-right),
    # which opens to a pill about 270 px wide: a fixed 120 px bar runs under it on a map near
    # 400 px. The bar's width follows the container (120 px from about 800 px down to 50 px),
    # and the resize pass below re-reads it once the iframe is measured.
    controls_js = (
        "const _gbxScaleWidth = () => Math.min(120, Math.max(50, Math.round(map.getContainer().clientWidth * 0.15)));\n"
        "  map.addControl(new maplibregl.NavigationControl({showCompass: false}), 'top-right');\n"
        "  const _gbxScale = new maplibregl.ScaleControl({maxWidth: _gbxScaleWidth(), unit: 'metric'});\n"
        "  map.addControl(_gbxScale, 'bottom-left');"
        if style is not None
        else "const _gbxScale = null;"
    )
    return f"""\
<div style="position:relative">
<div id="{container}" style="height:720px"></div>
{legend_html}
{series_html}
{cube_html}
</div>
<link href="{_MAPLIBRE_CSS}" rel="stylesheet" integrity="{_MAPLIBRE_CSS_SRI}" crossorigin="anonymous"/>
<script src="{_MAPLIBRE_JS}" integrity="{_MAPLIBRE_JS_SRI}" crossorigin="anonymous"></script>
<script src="{_PMTILES_JS}" integrity="{_PMTILES_JS_SRI}" crossorigin="anonymous"></script>
<script>
(function() {{
  // ONE shared pmtiles protocol per document, registered once: multiple vizx maps in
  // the same document add their archives (under per-map keys) to the same registry, so
  // the global 'pmtiles' protocol resolves every map's tiles. Everything else lives in
  // this IIFE so each map's locals (map, overlay, _b*) never collide across maps.
  const proto = window.__gbxPmtilesProto
    || (window.__gbxPmtilesProto = new pmtiles.Protocol());
  if (!window.__gbxPmtilesRegistered) {{
    maplibregl.addProtocol('pmtiles', proto.tile.bind(proto));
    window.__gbxPmtilesRegistered = true;
  }}
  {pm_js}
  const map = new maplibregl.Map({{
    container: '{container}',
    style: {base_js},
    {init_view_js}
  }});
  const overlay = {overlay_json};
  // Frame + size the canvas only once the container has REAL dimensions. In a notebook
  // iframe the map is built before layout (container 0-sized), so we defer resize()+
  // framing until the container is measured — via map load AND a ResizeObserver, since
  // Databricks often sizes the output iframe after the map is constructed.
  {controls_js}
  let _gbxFramed = false;
  const _gbxApplyView = () => {{
    const c = map.getContainer();
    if (_gbxScale) _gbxScale.options.maxWidth = _gbxScaleWidth();
    if (_gbxFramed || !c || c.clientWidth === 0 || c.clientHeight === 0) {{
      map.resize();
      return;
    }}
    _gbxFramed = true;
    map.resize();
    {load_view_js}
  }};
  map.on('load', () => {{
    for (const [sid, sdef] of Object.entries(overlay.sources)) {{
      map.addSource(sid, sdef);
    }}
    for (const ly of overlay.layers) {{
      map.addLayer(ly);
    }}
    _gbxApplyView();
  }});
  {series_js}
  {cube_js}
  if (typeof ResizeObserver !== 'undefined') {{
    new ResizeObserver(_gbxApplyView).observe(map.getContainer());
  }}
}})();
</script>"""


# ---------------------------------------------------------------------------
# budget ladder
# ---------------------------------------------------------------------------


def _simplify_layer(layer, spec: dict, max_embed_mb: float):
    """Route the layer through the appropriate simplify engine and return a pmtiles_layer.

    Existing PMTiles archives are reduced with the binary-free ``autofit_archive``
    down-zoom (drop the highest zoom levels until the base64-rendered archive fits
    ``max_embed_mb``) — no tippecanoe, no tile-join. Source-carrying layers
    (vector/grid/raster) re-tile from source via ``simplify_tiles_from_source``.
    """
    from databricks.labs.gbx.vizx._layers import pmtiles_layer as _pmtiles_layer

    kind = getattr(layer, "kind", None)

    if kind == "pmtiles":
        # Existing archive: reduce it to the embed budget by dropping the highest
        # (densest) zoom levels. Binary-free, tier-agnostic (raster or vector tiles).
        data = layer.data
        if isinstance(data, (bytes, bytearray)):
            raw = bytes(data)
        elif isinstance(data, str) and not (
            data.startswith("http://") or data.startswith("https://")
        ):
            import pathlib

            raw = pathlib.Path(data).read_bytes()
        else:
            # URL mode — can't simplify a remote archive; return as-is.
            return layer

        from databricks.labs.gbx.vizx._pmtiles_autofit import autofit_archive

        reduced, _report = autofit_archive(raw, max_embed_mb=max_embed_mb)
        return dataclasses.replace(layer, data=reduced)
    else:
        # vector/grid/raster layer carrying SOURCE data.
        # For vector/grid, extract the GeoDataFrame; for raster, pass layer.data directly.
        from databricks.labs.gbx.vizx._simplify import simplify_tiles_from_source

        if kind in ("vector", "grid"):
            source = _gdf_for(layer).to_crs(4326)
        else:
            source = layer.data
        simplified = simplify_tiles_from_source(source, spec=spec)
        return _pmtiles_layer(simplified, label=layer.label)


def _pmtiles_is_url(layer) -> bool:
    """Return True when the pmtiles layer carries an explicit http(s) URL."""
    data = getattr(layer, "data", None)
    if not isinstance(data, str):
        return False
    return data.startswith("http://") or data.startswith("https://")


def _layer_label(layer, idx: int) -> str:
    """Return a human-readable label for *layer* (for warning messages)."""
    lbl = getattr(layer, "label", None)
    if lbl:
        return repr(lbl)
    kind = getattr(layer, "kind", "unknown")
    return f"layer[{idx}] ({kind})"


# Half the Web Mercator world width, in metres (EPSG:3857 bound).
_WEB_MERCATOR_HALF = 20037508.342789244


def _decode_pmtiles_for_static(layer) -> "Layer":
    """The static layer of a pmtiles layer, with the archive's credit line (``attribution``) on it."""
    import dataclasses

    from databricks.labs.gbx.pmtiles import pmtiles_info

    out = _decode_pmtiles_layer(layer)
    data = layer.data
    if isinstance(data, str):
        credit = pmtiles_info(data)["metadata"].get("attribution")
    elif isinstance(data, (bytes, bytearray)):
        credit = pmtiles_info(bytes(data))["metadata"].get("attribution")
    else:
        credit = None
    return dataclasses.replace(out, attribution=str(credit)) if credit else out


def _decode_pmtiles_layer(layer) -> "Layer":
    """Convert a pmtiles Layer into a raster_layer or vector_layer for plot_static.

    Reads the raw archive bytes, calls the appropriate static fallback renderer
    to produce a decoded representation, but rather than *rendering* it here we
    return a Layer that plot_static can accept.

    For raster pmtiles: mosaic the finest zoom that fits a tile budget →
        raster_layer(ndarray) (finest level preserves source contrast/detail).
    For vector pmtiles: decode the coarsest (min) zoom → vector_layer(GeoDataFrame).

    Raises ValueError when the archive contains no renderable tiles.
    """
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.pmtiles._directory import iter_tiles
    from databricks.labs.gbx.vizx._layers import Layer, raster_layer, vector_layer
    from databricks.labs.gbx.vizx._pmtiles import (
        _decode_mvt_to_geoms,
        _is_raster_type,
        _maybe_gunzip,
    )

    data = layer.data
    if isinstance(data, (bytes, bytearray)):
        raw = bytes(data)
    elif isinstance(data, str):
        with open(data, "rb") as f:
            raw = f.read()
    else:
        raise TypeError(
            f"_decode_pmtiles_for_static: unsupported data type {type(data).__name__!r}"
        )

    info = pmtiles_info(raw)
    if _is_raster_type(info["tile_type"]) and layer.column is not None:
        raise ValueError(
            f"plot_pmtiles: column={layer.column!r} colours a vector archive, and this "
            "one holds raster tiles. Fix: drop column=, or pass a vector (MVT) archive."
        )
    if layer.column is not None:
        # A choropleth: the finest zoom within the tile budget, one value per feature,
        # drawn through the layer's cmap over [vmin, vmax] (default: 2nd-98th percentile).
        import geopandas as gpd

        from databricks.labs.gbx.vizx._pmtiles import _column_range, _decode_column

        geoms, values, _zoom = _decode_column(raw, layer.column)
        lo, hi = _column_range(values, layer.vmin, layer.vmax)
        gdf = gpd.GeoDataFrame({layer.column: values}, geometry=geoms, crs=4326)
        # Built as a Layer: the static renderer reads vmin / vmax, vector_layer takes none
        # (the interactive vector renderer does not honour them).
        return Layer(
            "vector",
            gdf,
            column=layer.column,
            cmap=layer.cmap,
            vmin=lo,
            vmax=hi,
            opacity=layer.opacity,
            label=layer.label,
        )
    if _is_raster_type(info["tile_type"]):
        # Build an overview image from the FINEST zoom that fits a tile budget: web-map
        # tiles are images (PNG/JPEG/WEBP, possibly gzip-wrapped), NOT georeferenced
        # rasters, so they can't go to plot_cog/rasterio. Mosaic the chosen level's tiles
        # by their (x, y) grid position, then crop to the non-transparent data extent so a
        # small AOI doesn't render as a speck in the corner of one coarse tile. plot_static
        # imshows the resulting ndarray.
        #
        # Why the finest (not coarsest) zoom: unlike vector tiles — where every level
        # re-encodes the same features so the coarsest is sufficient — raster pyramid
        # levels are independently resampled. The coarsest (min-zoom) overview averages
        # many source pixels into few, which lowers contrast and lightens the image (the
        # NB02 "washed-out" basemap). The finest level preserves the source imagery's
        # contrast and detail. For a bounded AOI the finest level is only a handful of
        # tiles; we cap the count and step down to a coarser level if it would be too
        # large, so a wide-area archive still renders a sane overview.
        import io

        import numpy as np
        from PIL import Image

        # Tile counts per zoom; pick the highest zoom whose count is within budget.
        _MAX_OVERVIEW_TILES = 256
        per_zoom: dict = {}
        for (z, x, y), _payload in iter_tiles(raw):
            per_zoom.setdefault(z, 0)
            per_zoom[z] += 1
        if not per_zoom:
            raise ValueError(
                "prepare_layers static fallback: raster pmtiles archive has no tiles"
            )
        zooms_desc = sorted(per_zoom, reverse=True)
        target_z = next(
            (z for z in zooms_desc if per_zoom[z] <= _MAX_OVERVIEW_TILES),
            zooms_desc[-1],  # all levels exceed budget -> coarsest is the smallest
        )

        placed = []
        for (z, x, y), payload in iter_tiles(raw):
            if z != target_z:
                continue
            img = Image.open(io.BytesIO(_maybe_gunzip(payload))).convert("RGBA")
            placed.append((x, y, np.asarray(img)))
        if not placed:
            raise ValueError(
                "prepare_layers static fallback: raster pmtiles archive has no tiles"
            )
        th, tw = placed[0][2].shape[:2]
        xs = [p[0] for p in placed]
        ys = [p[1] for p in placed]
        minx, maxx, miny, maxy = min(xs), max(xs), min(ys), max(ys)
        canvas = np.zeros(((maxy - miny + 1) * th, (maxx - minx + 1) * tw, 4), np.uint8)
        for x, y, a in placed:
            r0, c0 = (y - miny) * th, (x - minx) * tw
            canvas[r0 : r0 + th, c0 : c0 + tw] = a[:th, :tw]
        alpha = canvas[..., 3]
        rows, cols = np.any(alpha > 0, axis=1), np.any(alpha > 0, axis=0)
        if rows.any() and cols.any():
            r = np.where(rows)[0][[0, -1]]
            c = np.where(cols)[0][[0, -1]]
            r0, r1, c0, c1 = r[0], r[1] + 1, c[0], c[1] + 1
            canvas = canvas[r0:r1, c0:c1]
        else:
            r0, r1, c0, c1 = 0, canvas.shape[0], 0, canvas.shape[1]
        # Place the mosaic in Web Mercator metres from its tile grid. Drawn in pixel
        # space instead, the axes sit near (0, 0) with y inverted and a contextily
        # basemap computes an empty tile list for them ("zero-size array to reduction
        # operation minimum"); with a real extent the basemap zoom follows the area.
        world = 2 * _WEB_MERCATOR_HALF
        m_per_px_x = world / (2**target_z) / tw
        m_per_px_y = world / (2**target_z) / th
        left = -_WEB_MERCATOR_HALF + minx * tw * m_per_px_x
        top = _WEB_MERCATOR_HALF - miny * th * m_per_px_y
        lyr = raster_layer(canvas, opacity=layer.opacity)
        lyr.extent = (
            left + c0 * m_per_px_x,
            left + c1 * m_per_px_x,
            top - r1 * m_per_px_y,
            top - r0 * m_per_px_y,
        )
        return lyr
    else:
        # Vector (MVT): decode the COARSEST zoom that actually has features. A normal
        # pyramid (e.g. gbx_st_asmvt_pyramid) carries every feature at every zoom, so the
        # min zoom suffices and decoding just one level avoids re-rendering N_levels x the
        # geometries (a 171k-feature z12-z16 archive took minutes). But a tippecanoe
        # drop_densest OVERVIEW drops most/all features at the lowest zooms, so the min
        # zoom can decode to nothing -> scan UPWARD and stop at the first non-empty zoom
        # (still cheap: coarse zooms have few tiles, and we stop as soon as features appear).
        from collections import defaultdict

        import geopandas as gpd

        tiles_by_z: dict = defaultdict(list)
        for (z, x, y), payload in iter_tiles(raw):
            tiles_by_z[z].append((x, y, payload))

        # A drop_densest overview drops most features at low zooms, so the min zoom can
        # be empty or near-empty. Scan zooms ascending and use the COARSEST one that is
        # populated enough to read as an overview (>= _STATIC_MIN_FEATURES); fall back to
        # the richest zoom seen if none clears the bar. One zoom only -- a normal pyramid
        # repeats features at every level, so we must never sum across zooms (that would
        # render N_levels x the geometries). A raw min_zoom=12 archive hits its first
        # (coarsest) zoom already populated, so this keeps the prior fast path for it.
        _STATIC_MIN_FEATURES = 50
        geoms, rows = [], []
        for z in sorted(tiles_by_z):
            zg, zr = [], []
            for x, y, payload in tiles_by_z[z]:
                for geom, props in _decode_mvt_to_geoms(payload, z, x, y):
                    zg.append(geom)
                    zr.append(props)
            if len(zg) > len(geoms):  # track the richest zoom seen
                geoms, rows = zg, zr
            if len(zg) >= _STATIC_MIN_FEATURES:
                break  # coarsest sufficiently-populated zoom -> stop (don't decode finer)
        if not geoms:
            raise ValueError(
                "prepare_layers static fallback: vector pmtiles archive decoded to no geometries"
            )
        gdf = gpd.GeoDataFrame(rows, geometry=geoms, crs=4326)
        return vector_layer(
            gdf, opacity=layer.opacity, color=layer.color, label=layer.label
        )


def _decode_series_for_static(layer, warn_msgs: list, max_embed_mb) -> "Layer":
    """The static fallback of a time series: its newest step, decoded like a ``pmtiles`` layer."""
    from databricks.labs.gbx.vizx._layers import pmtiles_layer

    tok, path = layer.data["steps"][-1]
    msg = (
        f"prepare_layers: the time series does not fit the embed budget; the static "
        f"fallback shows its newest step ({tok}) only."
    )
    _warn_static_fallback(max_embed_mb, msg, warn_msgs)
    step = pmtiles_layer(
        _series_step_bytes(layer.data, path),
        column=layer.column,
        cmap=layer.cmap,
        vmin=layer.vmin,
        vmax=layer.vmax,
        opacity=layer.opacity,
        color=layer.color,
        label=layer.label,
    )
    return _decode_pmtiles_for_static(step)


def _pmtiles_raw_bytes(layer):
    """Return the raw archive bytes for an embedded pmtiles layer, or None for url mode."""
    data = getattr(layer, "data", None)
    if isinstance(data, (bytes, bytearray)):
        return bytes(data)
    if isinstance(data, str) and not (
        data.startswith("http://") or data.startswith("https://")
    ):
        try:
            with open(data, "rb") as f:
                return f.read()
        except OSError:
            return None
    return None  # url mode or unrecognised


def _layer_audit_entry(layer, idx: int, embed_bytes: int) -> dict:
    """Return the per-layer dict for the audit structure."""
    label = getattr(layer, "label", None) or f"layer[{idx}]"
    kind = getattr(layer, "kind", "unknown")
    if kind == "zarr_cube":
        from databricks.labs.gbx.vizx._zarr_cube import audit_label

        label = audit_label(layer)  # names the level and the frames
    entry: dict = {"label": label, "kind": kind, "embed_bytes": embed_bytes}

    # For embedded pmtiles archives, report the max single-tile size.
    if kind == "pmtiles":
        raw = _pmtiles_raw_bytes(layer)
        if raw is not None:
            max_tile = _max_tile_bytes(raw)
            entry["max_tile_bytes"] = max_tile
        else:
            entry["max_tile_bytes"] = None
    else:
        entry["max_tile_bytes"] = None

    return entry


def _max_tile_bytes(raw: bytes) -> int | None:
    """Return the maximum single-tile decompressed byte size in a pmtiles archive.

    Iterates the archive's actual tiles via ``iter_tiles``.
    Returns ``None`` if the archive contains no tiles or cannot be parsed.
    """
    try:
        import gzip

        from databricks.labs.gbx.pmtiles._directory import iter_tiles

        max_size = 0
        found = False
        for (z, x, y), payload in iter_tiles(raw):
            found = True
            data = payload
            if data[:2] == b"\x1f\x8b":
                try:
                    data = gzip.decompress(data)
                except Exception:
                    pass
            max_size = max(max_size, len(data))
        return max_size if found else None
    except Exception:
        return None


def _skipped_embed_estimate(layer) -> int:
    """Rendered (base64-inflated) size of a layer that was not prepared.

    An over-budget embedded pmtiles layer is skipped before assembly, so it has
    no prepared ``embed_bytes``; its real cost is the archive size x
    ``_BASE64_INFLATION`` (the same measure the over-budget guard uses).
    """
    if getattr(layer, "kind", None) != "pmtiles":
        return 0
    return int(len(_pmtiles_raw_bytes(layer) or b"") * _BASE64_INFLATION)


def _build_audit(
    layers, prepared, total_embed_bytes, max_embed_bytes, simplify_tiles_spec
) -> dict:
    """Build the audit dict from layers + their prepared (sources, layers, embed_bytes) entries."""
    audit_layers_list = []
    for idx, layer in enumerate(layers):
        entry = prepared[idx] if idx < len(prepared) else None
        if entry is None:
            # Skipped (over-budget) layer: report its estimated rendered size, not 0,
            # so the per-layer figures add up to the total.
            eb = _skipped_embed_estimate(layer)
        else:
            eb = entry[2] if len(entry) > 2 else 0
        audit_layers_list.append(_layer_audit_entry(layer, idx, eb))

    fits = total_embed_bytes <= max_embed_bytes

    # Determine verdict.
    # "url"      — all over-budget pmtiles have an http(s) URL (zero embed cost).
    # "embed"    — total fits within budget.
    # "simplify" — over budget but a simplify spec / layer.simplify is present.
    # "static"   — over budget, no simplify path.
    if fits:
        verdict = "embed"
    else:
        # "url" — at least one pmtiles layer exists AND every pmtiles layer is
        # url-mode (no archive needs embedding; non-pmtiles layers are irrelevant).
        pmtiles_layers = [
            lyr for lyr in layers if getattr(lyr, "kind", None) == "pmtiles"
        ]
        all_url = bool(pmtiles_layers) and all(
            _pmtiles_is_url(lyr) for lyr in pmtiles_layers
        )
        if all_url:
            verdict = "url"
        elif simplify_tiles_spec or any(
            getattr(layer, "simplify", None) for layer in layers
        ):
            verdict = "simplify"
        else:
            verdict = "static"

    audit = {
        "layers": audit_layers_list,
        "total_embed_bytes": total_embed_bytes,
        "max_embed_bytes": max_embed_bytes,
        "fits": fits,
        "verdict": verdict,
    }
    # A time series shows the steps the embed budget holds: say how many of how many.
    series = [
        e[3]["series"]
        for e in prepared
        if e is not None and len(e) > 3 and isinstance(e[3], dict) and "series" in e[3]
    ]
    if series:
        audit["series_shown"] = sum(x["shown"] for x in series)
        audit["series_total"] = sum(x["total"] for x in series)
    return audit


def _series_budget_bytes(layers, budget_bytes: int) -> int:
    """The budget a ``pmtiles_series`` layer holds its steps to: the whole budget less the
    embedded plain archives it shares the page with."""
    other = sum(
        _skipped_embed_estimate(lyr)
        for lyr in layers
        if getattr(lyr, "kind", None) == "pmtiles" and not _pmtiles_is_url(lyr)
    )
    return max(budget_bytes - other, 0)


def audit_layers(
    layers,
    *,
    max_embed_mb: float = DEFAULT_MAX_EMBED_MB,
    simplify_tiles_spec=None,
    emphasis: str = "blend",
) -> dict:
    """Dry pre-flight embed-size audit — no render, no displayHTML.

    Coerces *layers* via :func:`~databricks.labs.gbx.vizx._layers.as_layers`,
    prepares each layer (without simplification), measures the assembled-HTML
    size, and returns an audit dict:

    .. code-block:: python

        {
            "layers": [
                {"label": str, "kind": str, "embed_bytes": int, "max_tile_bytes": int | None},
                ...
            ],
            "total_embed_bytes": int,   # len(build_html(prepared).encode())
            "max_embed_bytes": int,     # int(max_embed_mb * 1_048_576)
            "fits": bool,               # total_embed_bytes <= max_embed_bytes
            "verdict": "embed" | "simplify" | "url" | "static",
        }

    ``total_embed_bytes`` is the authoritative embed measure — the actual
    assembled-HTML byte length that the browser must load.  ``max_tile_bytes``
    is the gzip-decompressed max single-tile size for pmtiles archive layers
    (``None`` for other layer kinds and url-mode pmtiles).

    ``verdict`` interpretation:

    - ``"embed"``    — total fits within budget; inline embed is viable.
    - ``"url"``      — all pmtiles layers are remote http(s) URLs (zero embed cost).
    - ``"simplify"`` — over budget but a ``simplify_tiles_spec`` or per-layer
                       ``simplify`` dict is present to reduce the payload.
    - ``"static"``   — over budget with no simplify path; only static render viable.

    Args:
        layers:              A list of :class:`~databricks.labs.gbx.vizx._layers.Layer`
                             or any input accepted by
                             :func:`~databricks.labs.gbx.vizx._layers.as_layers`.
        max_embed_mb:        HTML size threshold in mebibytes (default ``DEFAULT_MAX_EMBED_MB`` = 8).
        simplify_tiles_spec: Optional spec dict; its presence drives
                             ``verdict="simplify"`` when the budget is exceeded.

    Returns:
        Audit dict as described above.
    """
    from databricks.labs.gbx.vizx._layers import as_layers

    lyrs = as_layers(layers) if not isinstance(layers, list) else layers
    max_embed_bytes = int(max_embed_mb * 1_048_576)

    # Prepare each layer without triggering simplification or fallback.
    prepared: list = []
    for idx, layer in enumerate(lyrs):
        kind = getattr(layer, "kind", None)
        if kind == "pmtiles" and _pmtiles_is_url(layer):
            entry = layer_to_sources_layers(layer, idx, emphasis=emphasis)
            prepared.append(entry)
            continue
        if kind == "pmtiles":
            raw = _pmtiles_raw_bytes(layer)
            # Compare the RENDERED embed size (base64-inflated ~4/3x), not the raw
            # archive bytes — the Serverless cell-output cap counts rendered HTML.
            if raw is not None and len(raw) * _BASE64_INFLATION > max_embed_bytes:
                # Over-budget before even assembling HTML — record zero embed bytes
                # in the prepared list (won't be included in build_html).
                prepared.append(None)
                continue
        try:
            entry = layer_to_sources_layers(
                layer,
                idx,
                emphasis=emphasis,
                embed_budget_bytes=_series_budget_bytes(lyrs, max_embed_bytes),
            )
            prepared.append(entry)
        except Exception:
            prepared.append(None)

    valid_prepared = [e for e in prepared if e is not None]
    # Skipped (over-budget) layers still count toward the embed total, at their
    # estimated RENDERED size (base64-inflated ~4/3x; the cell-output cap counts
    # rendered HTML). Without them an over-budget archive next to a small layer
    # would audit as "embed".
    skipped_bytes = sum(
        _skipped_embed_estimate(layer)
        for layer, entry in zip(lyrs, prepared)
        if entry is None
    )
    html_bytes = (
        len(build_html(valid_prepared, emphasis=emphasis).encode())
        if valid_prepared
        else 0
    )
    total_embed_bytes = html_bytes + skipped_bytes

    return _build_audit(
        lyrs, prepared, total_embed_bytes, max_embed_bytes, simplify_tiles_spec
    )


def _autofit_pmtiles_layer(layer, per_pmtiles_mb: float):
    """Down-zoom an embedded pmtiles layer to fit ``per_pmtiles_mb`` (its budget share).

    Returns ``(layer, reduced)``. A no-op returning ``(layer, False)`` when the archive
    already fits its share, isn't an embeddable local archive, or autofit fails (the
    caller then lets the over-budget gate decide). On a real reduction returns a fresh
    ``pmtiles_layer`` wrapping the down-zoomed bytes and ``True``.
    """
    raw = _pmtiles_raw_bytes(layer)
    if raw is None or len(raw) * _BASE64_INFLATION <= per_pmtiles_mb * 1_048_576:
        return layer, False
    from databricks.labs.gbx.vizx._pmtiles_autofit import autofit_archive

    try:
        reduced, report = autofit_archive(raw, max_embed_mb=per_pmtiles_mb)
    except Exception:  # noqa: BLE001 — fall through to the over-budget gate
        return layer, False
    if not report["dropped_zooms"]:
        return layer, False
    return dataclasses.replace(layer, data=reduced), True


def _warn_static_fallback(max_embed_mb, text, warn_msgs) -> None:
    """Warn that an over-budget embed fell back to static, unless that was asked for.

    An explicit ``max_embed_mb=0`` is the caller choosing the static render (every
    default budget is > 0), so nothing was silently dropped: the one-line audit already
    states the verdict, and a warning would scold a deliberate choice.
    """
    if max_embed_mb == 0:
        return
    warn_msgs.append(text)
    _warnings.warn(text, stacklevel=3)


def _static_layer_list(layers, warn_msgs: list, max_embed_mb) -> list:
    """The layers of the static fallback: each pmtiles layer decoded to a raster or vector layer
    (a time series to its newest step, a cube to its last frame), the rest as they are.
    """
    static_layers = []
    for idx, layer in enumerate(layers):
        kind = getattr(layer, "kind", None)
        if kind == "pmtiles":
            try:
                static_layers.append(_decode_pmtiles_for_static(layer))
            except Exception as e:
                msg = (
                    f"prepare_layers: could not decode pmtiles {_layer_label(layer, idx)} "
                    f"for static fallback: {e}"
                )
                warn_msgs.append(msg)
                _warnings.warn(msg, stacklevel=2)
        elif kind == "pmtiles_series":
            static_layers.append(
                _decode_series_for_static(layer, warn_msgs, max_embed_mb)
            )
        elif kind == "zarr_cube":
            from databricks.labs.gbx.vizx._zarr_cube import decode_cube_for_static

            static_layers.append(decode_cube_for_static(layer, warn_msgs, max_embed_mb))
        else:
            static_layers.append(layer)
    return static_layers


def prepare_layers(
    layers,
    *,
    max_embed_mb: float = DEFAULT_MAX_EMBED_MB,
    simplify_tiles_spec=None,
    fallback: bool = True,
    emphasis: str = "blend",
) -> dict:
    """Decide, per layer, whether the interactive map can be embedded or must fall back.

    Rung order per layer:

    1. pmtiles layer whose source is an explicit ``http(s)://`` URL -> url-stream
       mode (0 embed cost; always interactive regardless of budget).
    2. Embedded pmtiles layers whose raw archive bytes already exceed the budget
       are flagged before calling ``layer_to_sources_layers`` (which would call
       ``pmtiles_info`` on potentially-malformed archives and throw).  These are
       immediately routed to the fallback path.
    3. All other layers -> :func:`layer_to_sources_layers` (embed bytes measured).
    4. **(Simplify hook)** if ``simplify_tiles_spec`` or
       ``layer.simplify`` is present, invoke :func:`_simplify_layer`.  Since the
       engine is not yet implemented the stub raises :exc:`NotImplementedError`;
       this rung is therefore **not** entered unless a spec is explicitly supplied.
    5. If the fully-assembled HTML (via :func:`build_html`) exceeds *max_embed_mb*:
       - ``fallback=True`` (default) -> ``mode="static"`` with a loud warning
         naming the offending layer(s) and the three remedies.  pmtiles layers
         are decoded to raster/vector layers for ``plot_static`` so they are never
         silently dropped.
       - ``fallback=False`` -> raises :exc:`ValueError`.

    The budget gate is the **actual assembled-HTML byte-length**, not a per-layer
    sum.  :func:`build_html` is called once (non-mutating) to measure, then the
    result is returned in ``"prepared"``.

    Args:
        layers:               A list of :class:`~databricks.labs.gbx.vizx._layers.Layer`.
        max_embed_mb:         HTML size threshold in mebibytes (default ``DEFAULT_MAX_EMBED_MB`` = 8).
        simplify_tiles_spec:  Optional spec dict passed to the simplify
                              engine.  Currently wired only; passing a non-``None``
                              value invokes the stub and raises
                              :exc:`NotImplementedError`.
        fallback:             When ``True`` (default), degrade gracefully to a
                              static render if the budget is exceeded.  When
                              ``False``, raise :exc:`ValueError` instead.

    Returns:
        ``{"mode": "interactive"|"static", "prepared": [...], "warnings": [str, ...]}``.
        On the ``"interactive"`` path, ``"prepared"`` is the list of
        ``(sources, layers, embed_bytes)`` tuples suitable for :func:`build_html`.
        On the ``"static"`` path, ``"prepared"`` is a list of
        :class:`~databricks.labs.gbx.vizx._layers.Layer` objects suitable for
        ``plot_static``.
    """
    from databricks.labs.gbx.vizx._layers import as_layers

    layers = as_layers(layers) if not isinstance(layers, list) else layers
    budget_bytes = int(max_embed_mb * 1_048_576)

    remedy_msg = (
        "Remedies: (1) stage the archive at a reachable https:// URL and pass it "
        "to pmtiles_layer() (zero embed cost, always interactive); (2) pre-tile or "
        "shard your data into a smaller PMTiles archive (reduce AOI or max zoom). "
        "Note: a Databricks Serverless notebook caps cell output at 10 MB by "
        "default (20 MB max via %set_cell_max_output_size_in_mb), and displayHTML "
        "inflates the cell payload to ~2-3x the embedded HTML (measured) -- so "
        "raising max_embed_mb alone cannot exceed the cell ceiling; an archive "
        "over ~4-5 MB cannot embed inline even at the raised 20 MB cap and must "
        "use a URL, a smaller/sharded archive, or the static fallback."
    )

    prepared: list = []
    warn_msgs: list[str] = []
    # Layers that are known-oversize before even trying to process them.
    early_oversize_labels: list[str] = []
    # Labels of layers that were simplified (for interactive-mode warning).
    simplified_labels: list[str] = []

    # Auto-fit: when a MULTI-layer overlay has >=2 embedded pmtiles layers (e.g. a NAIP
    # raster basemap + buildings), split the budget across them and down-zoom each to its
    # share below so the overlay embeds instead of busting the cell cap (autofit is a
    # no-op when an archive already fits). URL-mode pmtiles stream for free and are
    # excluded. A SINGLE archive is left alone here -- plot_pmtiles already governs its
    # reduction via interactive_fit (so interactive_fit=None still means "do not reduce").
    _n_embed_pm = sum(
        1
        for _l in layers
        if getattr(_l, "kind", None) == "pmtiles" and not _pmtiles_is_url(_l)
    )
    per_pmtiles_mb = (max_embed_mb / _n_embed_pm) if _n_embed_pm >= 2 else 0

    for idx, layer in enumerate(layers):
        kind = getattr(layer, "kind", None)

        # ------------------------------------------------------------------ #
        # Rung 1 -- pmtiles with an explicit http(s) URL: zero embed cost.   #
        # Always interactive; skip budget accounting entirely.                #
        # ------------------------------------------------------------------ #
        if kind == "pmtiles" and _pmtiles_is_url(layer):
            entry = layer_to_sources_layers(layer, idx, emphasis=emphasis)
            prepared.append(entry)
            continue

        # ------------------------------------------------------------------ #
        # Rung 3 -- simplify hook.                                 #
        # Runs BEFORE the raw-oversize bail so an over-budget archive gets a  #
        # chance to be reduced under budget and stay interactive.             #
        # URL-mode pmtiles skip simplify (remote archive, zero embed cost).   #
        # ------------------------------------------------------------------ #
        spec = simplify_tiles_spec or getattr(layer, "simplify", None)
        # The url-mode clause is defensive: URL-mode pmtiles already `continue`d
        # at Rung 1, so they never reach here -- the guard just documents intent.
        if spec is not None and not (kind == "pmtiles" and _pmtiles_is_url(layer)):
            layer = _simplify_layer(layer, spec, max_embed_mb)
            simplified_labels.append(_layer_label(layer, idx))

        # ------------------------------------------------------------------ #
        # Rung 2.5 -- auto-fit: down-zoom an embedded pmtiles archive to its  #
        # share of the budget so a multi-layer overlay embeds (the same       #
        # binary-free downzoom plot_pmtiles does for a single archive). No-op  #
        # when the archive already fits its share; failures fall through to    #
        # the over-budget gate below.                                          #
        # ------------------------------------------------------------------ #
        if kind == "pmtiles" and per_pmtiles_mb > 0:
            layer, _reduced = _autofit_pmtiles_layer(layer, per_pmtiles_mb)
            if _reduced:
                simplified_labels.append(_layer_label(layer, idx))

        # ------------------------------------------------------------------ #
        # Rung 2 (pre-check) -- for embedded pmtiles, guard against archives  #
        # whose raw bytes already exceed the budget.  This avoids calling     #
        # pmtiles_info on potentially-invalid archives and keeps the error    #
        # boundary clean.  Measured on the (possibly-simplified) archive so   #
        # that a spec that reduces the archive under budget falls through to   #
        # normal interactive preparation below.                               #
        # ------------------------------------------------------------------ #
        if kind == "pmtiles":
            raw = _pmtiles_raw_bytes(layer)
            # Compare the RENDERED embed size (base64-inflated ~4/3x), not the raw
            # archive bytes — the Serverless cell-output cap counts rendered HTML.
            if raw is not None and len(raw) * _BASE64_INFLATION > budget_bytes:
                early_oversize_labels.append(_layer_label(layer, idx))
                # Placeholder so indices stay aligned for the static-path pass.
                prepared.append(None)
                continue

        # ------------------------------------------------------------------ #
        # Rung 2 (normal) -- prepare via layer_to_sources_layers.            #
        # ------------------------------------------------------------------ #
        entry = layer_to_sources_layers(
            layer,
            idx,
            emphasis=emphasis,
            embed_budget_bytes=_series_budget_bytes(layers, budget_bytes),
        )
        prepared.append(entry)

    # ------------------------------------------------------------------ #
    # If any layer was early-flagged as oversize, skip the HTML build and #
    # jump straight to the fallback decision.                             #
    # ------------------------------------------------------------------ #
    oversize_labels: list[str] = list(early_oversize_labels)
    html_bytes = None

    if not early_oversize_labels:
        # Budget gate: measure actual assembled-HTML size.
        # (build_html is non-mutating -- safe to call for measurement.)
        valid_prepared = [e for e in prepared if e is not None]
        html_bytes = len(build_html(valid_prepared, emphasis=emphasis).encode())
        if html_bytes <= budget_bytes:
            if simplified_labels:
                for lbl in simplified_labels:
                    msg = f"simplified {lbl}"
                    warn_msgs.append(msg)
                    _warnings.warn(msg, stacklevel=2)
            audit = _build_audit(
                layers, prepared, html_bytes, budget_bytes, simplify_tiles_spec
            )
            return {
                "mode": "interactive",
                "prepared": valid_prepared,
                "warnings": warn_msgs,
                "audit": audit,
            }

        # Over budget -- identify embedded layer(s) for the warning.
        for i, (lyr, entry) in enumerate(zip(layers, prepared)):
            eb = entry[2] if entry is not None and len(entry) > 2 else 0
            if eb > 0:
                oversize_labels.append(_layer_label(lyr, i))
        if not oversize_labels:
            oversize_labels = [_layer_label(l, i) for i, l in enumerate(layers)]

    # Unified over-budget measure: the actual assembled-HTML size when we built it,
    # else the base64-inflated (~4/3x) RENDERED estimate of the pmtiles archives
    # (the Serverless cell-output cap counts rendered bytes, not raw archive bytes).
    # The SAME measure feeds the warning, the ValueError, and the audit below -- so
    # the audit verdict can never disagree with the mode decision.
    total_bytes = (
        html_bytes
        if html_bytes is not None
        else int(
            sum(
                len(_pmtiles_raw_bytes(layer) or b"")
                for layer in layers
                if getattr(layer, "kind", None) == "pmtiles"
            )
            * _BASE64_INFLATION
        )
        + sum(
            entry[2]
            for layer, entry in zip(layers, prepared)
            if entry is not None
            and len(entry) > 2
            and getattr(layer, "kind", None) != "pmtiles"
        )
    )
    size_desc = f"{total_bytes / 1_048_576:.1f} MB" + (
        "" if html_bytes is not None else " (rendered est.)"
    )

    if not fallback:
        raise ValueError(
            f"prepare_layers: assembled HTML exceeds budget ({size_desc} > "
            f"{max_embed_mb} MB). {remedy_msg}"
        )
    _warn_static_fallback(
        max_embed_mb,
        f"prepare_layers: embedded HTML ({size_desc}) exceeds "
        f"max_embed_mb={max_embed_mb}; falling back to static render. "
        f"Offending layer(s): {', '.join(oversize_labels)}. {remedy_msg}",
        warn_msgs,
    )

    # Build static-path layer list: decode pmtiles -> raster/vector for plot_static.
    static_layers = _static_layer_list(layers, warn_msgs, max_embed_mb)

    # Build audit for the static-fallback path. total_bytes (computed above) is the
    # SAME rendered measure as the mode decision, so the audit verdict matches mode.
    audit = _build_audit(
        layers, prepared, total_bytes, budget_bytes, simplify_tiles_spec
    )
    return {
        "mode": "static",
        "prepared": static_layers,
        "warnings": warn_msgs,
        "audit": audit,
    }


def _pmtiles_register_js(sid: str, info: dict, uid: str = "") -> str:
    """Return the JS snippet that registers one PMTiles source with the protocol.

    For ``"url"`` mode the archive is fetched on demand from the remote URL (keyed by
    that URL). For ``"embed"`` mode the bytes are base64-encoded into a JS ``Uint8Array``
    wrapped in a ``File`` → ``pmtiles.FileSource`` keyed by ``uid_sid`` (per-map unique)
    when ``uid`` is given, or by ``sid`` alone when it is empty.
    """
    if info["mode"] == "url":
        return f"  proto.add(new pmtiles.PMTiles({_json_for_script(info['url'])}));\n"
    # Embed mode: base64 → Uint8Array → File → FileSource.
    # The File name IS the protocol key (FileSource.getKey() returns it) and MUST match
    # the source URL (see build_html). A per-map `uid` prefix keeps keys unique when
    # several maps add archives to the one shared protocol (URL "pmtiles://<uid>_<sid>");
    # callers that keep the bare "pmtiles://<sid>" URL (e.g. the dynamic widget) pass no
    # uid and key by `sid` alone. The name must NOT carry a ".pmtiles" suffix (that
    # mismatched the URL -> blank map).
    key = f"{uid}_{sid}" if uid else sid
    b64 = base64.b64encode(info["bytes"]).decode("ascii")
    return (
        f"  const _b{sid} = Uint8Array.from(atob({json.dumps(b64)}), c => c.charCodeAt(0));\n"
        f"  proto.add(new pmtiles.PMTiles(new pmtiles.FileSource("
        f"new File([_b{sid}.buffer], '{key}'))));\n"
    )


# ---------------------------------------------------------------------------
# vector / grid
# ---------------------------------------------------------------------------


def _gdf_for(layer) -> Any:
    """Return a GeoDataFrame for *layer* (vector or grid)."""
    from databricks.labs.gbx.vizx import _vector

    if layer.kind == "grid":
        # Carry the value column through so the data-driven fill/legend can read it —
        # cells_as_gdf drops everything except cell_col + extra_cols, so a grid heatmap
        # colored by `column` would otherwise lose its values and render one flat fill.
        extra = [layer.column] if getattr(layer, "column", None) else ()
        return _vector.cells_as_gdf(
            layer.data, cell_col=layer.cellid_col or "cellid", extra_cols=extra
        )
    data = layer.data
    # Already a GeoDataFrame (has a .geometry attribute).
    if hasattr(data, "geometry"):
        return data
    # Spark DataFrame with a WKT column — collect and wrap.
    wkt_col = layer.geom_col or "wkt"
    return _vector.as_gdf(data, wkt_col=wkt_col)


def _cmap_hex_colors(values, cmap_name, scale="linear", classes=None):
    """Map numeric ``values`` through a matplotlib colormap to hex color strings.

    ``scale`` controls the value -> ramp-position mapping:
      * ``"linear"`` (default) -- position = (x - min) / (max - min).
      * ``"quantile"`` -- position = the value's percentile rank, so a skewed
        distribution (e.g. most H3 cells holding 1..25 of a 1..128 roof-count range)
        spreads across the full ramp instead of collapsing into one end of the colormap.

    Finite values map to a color; non-finite/None -> neutral grey. A single distinct
    finite value -> mid-ramp. With ``classes`` and ``scale="quantile"`` each value takes
    the colour of its quantile class (the same classes the static map draws).
    MapLibre has no server-side colormap, so the interactive
    vector/grid renderer precomputes a per-feature color; this is what makes a grid
    heatmap render a real ramp instead of one flat fill.
    """
    import math

    import matplotlib
    import matplotlib.colors as mcolors

    cmap = matplotlib.colormaps[cmap_name]
    nums = []
    for v in values:
        try:
            nums.append(float(v))
        except (TypeError, ValueError):
            nums.append(math.nan)
    finite = [x for x in nums if math.isfinite(x)]
    if not finite:
        return ["#cccccc"] * len(nums)
    lo, hi = min(finite), max(finite)
    span = hi - lo

    if classes and scale == "quantile" and span != 0:
        import numpy as np

        from databricks.labs.gbx.vizx._style import class_edges, class_hexes

        edges = class_edges(finite, classes)
        if edges is not None:
            hexes = class_hexes(cmap_name, len(edges) - 1)
            out = []
            for x in nums:
                if not math.isfinite(x):
                    out.append("#cccccc")
                    continue
                i = int(np.searchsorted(edges, x, side="right")) - 1
                out.append(hexes[min(max(i, 0), len(hexes) - 1)])
            return out

    if span == 0:
        positions = [None if not math.isfinite(x) else 0.5 for x in nums]
    elif scale == "quantile":
        import numpy as np

        srt = np.sort(np.asarray(finite, dtype=float))
        n = len(srt)
        positions = []
        for x in nums:
            if not math.isfinite(x):
                positions.append(None)
                continue
            lo_i = int(np.searchsorted(srt, x, side="left"))
            hi_i = int(np.searchsorted(srt, x, side="right"))
            positions.append(min(max(((lo_i + hi_i) / 2.0) / n, 0.0), 1.0))
    else:  # linear
        positions = [None if not math.isfinite(x) else (x - lo) / span for x in nums]

    return ["#cccccc" if p is None else mcolors.to_hex(cmap(p)) for p in positions]


def _legend_for(values, cmap_name, label, scale="linear", classes=None):
    """Legend descriptor for a data-driven layer: ``{label, vmin, vmax, stops[, mid]}``
    or None.

    ``stops`` are 9 hex colors sampled evenly along the colormap for the CSS gradient
    bar; ``vmin``/``vmax`` are the finite value range. For ``scale="quantile"`` the ramp
    position is percentile rank, so the bar midpoint is the median — ``mid`` carries it
    for a center tick, keeping the labels honest about the non-linear mapping. None when
    no finite values.
    """
    import math

    import matplotlib
    import matplotlib.colors as mcolors

    nums = []
    for v in values:
        try:
            f = float(v)
        except (TypeError, ValueError):
            continue
        if math.isfinite(f):
            nums.append(f)
    if not nums:
        return None
    cmap = matplotlib.colormaps[cmap_name]
    stops = [mcolors.to_hex(cmap(i / 8.0)) for i in range(9)]
    lg = {"label": str(label), "vmin": min(nums), "vmax": max(nums), "stops": stops}
    if classes and scale == "quantile":
        from databricks.labs.gbx.vizx._style import class_edges, class_hexes

        edges = class_edges(nums, classes)
        if edges is not None:
            lg["edges"] = edges
            lg["stops"] = class_hexes(cmap_name, len(edges) - 1)
            return lg
    if scale == "quantile" and len(nums) > 2:
        import numpy as np

        lg["mid"] = float(np.median(np.asarray(nums, dtype=float)))
    return lg


def _legend_num(v) -> str:
    """A legend end as text: three significant digits, and a value from 1,000 up in whole numbers (``.3g``
    would write 100,000 as 1e+05)."""
    return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:.3g}"


def _legend_html(legends, style=None, credit=False):
    """An absolute-positioned legend overlay for the layers of a map (or "").

    Without ``style`` the box keeps its original light look. With a style it takes the
    style's surface and ink, so a dark map gets a dark legend. Flat labelled layers
    arrive as ``{"flat": True, "items": [...]}`` entries and share one list. ``credit`` marks a map whose sources carry
    an attribution: the credit line can wrap to two lines on a narrow map, so the legend sits higher.
    """
    if not legends:
        return ""
    import html as _html

    if style is not None:
        bg, ink, muted, rim = style.surface, style.ink, style.ink_muted, style.muted
    else:
        bg, ink, muted, rim = "#ffffff", "#222", "#555", "#aaa"
    font = (
        "system-ui,-apple-system,'Segoe UI',sans-serif"
        if style is not None
        else "sans-serif"
    )

    def swatch(color, shape):
        c = _html.escape(str(color))
        if shape == "point":
            return (
                '<span style="display:inline-block;width:10px;height:10px;border-radius:50%;'
                f'border:1px solid {_html.escape(style.marker_edge) if style else rim};background:{c}"></span>'
            )
        if shape == "line":
            return f'<span style="display:inline-block;width:14px;height:0;border-top:3px solid {c};border-radius:2px"></span>'
        return (
            '<span style="display:inline-block;width:12px;height:12px;border-radius:2px;'
            f'border:1px solid {c};background:{c}"></span>'
        )

    entries = []
    flat_rows = []
    for lg in legends:
        if lg.get("flat"):
            for it in lg["items"]:
                flat_rows.append(
                    '<div style="display:flex;align-items:center;gap:7px;margin:3px 0">'
                    + swatch(it["color"], it.get("shape", "polygon"))
                    + f'<span style="font:11px {font};color:{ink}">{_html.escape(str(it["label"]))}</span></div>'
                )
            continue
        if lg.get("items"):  # categorical: a colored swatch + label per item
            rows = []
            if lg.get("label"):
                rows.append(
                    f'<div style="font:600 11px {font};color:{ink};margin-bottom:3px">'
                    f'{_html.escape(str(lg["label"]))}</div>'
                )
            for it in lg["items"]:
                rows.append(
                    '<div style="display:flex;align-items:center;gap:6px;margin:2px 0">'
                    '<span style="display:inline-block;width:12px;height:12px;'
                    f"border-radius:2px;border:1px solid {rim};"
                    f'background:{_html.escape(str(it["color"]))}"></span>'
                    f'<span style="font:11px {font};color:{ink}">'
                    f'{_html.escape(str(it["label"]))}</span></div>'
                )
            entries.append('<div style="margin:3px 0 5px">' + "".join(rows) + "</div>")
            continue
        title = (
            f'<div style="font:600 11px {font};color:{ink};margin-bottom:3px">'
            f'{_html.escape(lg["label"])}</div>'
        )
        if lg.get(
            "marks"
        ):  # colour stops: a blended bar, each value labelled where it falls
            marks = lg["marks"]
            grad = ", ".join(
                f'{_html.escape(m["color"])} {100 * m["pos"]:.1f}%' for m in marks
            )
            labels = []
            for m in marks:
                at = f'left:{100 * m["pos"]:.1f}%;transform:translateX(-{100 * m["pos"]:.0f}%)'
                labels.append(
                    f'<span style="position:absolute;top:0;{at}">{_html.escape(m["text"])}</span>'
                )
            entries.append(
                f'<div style="margin:3px 0 5px">{title if lg["label"] else ""}'
                f'<div style="width:210px;height:10px;border:1px solid {rim};'
                f'background:linear-gradient(to right,{grad})"></div>'
                f'<div style="position:relative;width:210px;height:13px;'
                f'font:10px {font};color:{muted};margin-top:2px">{"".join(labels)}</div></div>'
            )
            continue
        if lg.get("edges"):  # classed ramp: one block per class, a tick at each edge
            blocks = "".join(
                f'<span style="flex:1;height:10px;background:{_html.escape(c)}"></span>'
                for c in lg["stops"]
            )
            ticks = "".join(
                f"<span>{e:,.3g}</span>" if abs(e) < 10 else f"<span>{e:,.0f}</span>"
                for e in lg["edges"]
            )
            entries.append(
                f'<div style="margin:3px 0 5px">{title}'
                f'<div style="display:flex;width:210px;gap:1px">{blocks}</div>'
                f'<div style="display:flex;justify-content:space-between;width:210px;'
                f'font:10px {font};color:{muted};margin-top:2px">{ticks}</div></div>'
            )
            continue
        grad = ", ".join(lg["stops"])
        entries.append(
            f'<div style="margin:3px 0 5px">{title.replace("margin-bottom:3px", "margin-bottom:2px")}'
            f'<div style="width:130px;height:10px;border:1px solid {rim};'
            f'background:linear-gradient(to right,{grad})"></div>'
            '<div style="display:flex;justify-content:space-between;'
            f'font:10px {font};color:{muted}">'
            f'<span>{_legend_num(lg["vmin"])}</span>'
            + (
                f'<span>{_legend_num(lg["mid"])}</span>'
                if lg.get("mid") is not None
                else ""
            )
            + f'<span>{_legend_num(lg["vmax"])}</span></div>'
            "</div>"
        )
    if flat_rows:
        entries.insert(
            0, '<div style="margin:3px 0 6px">' + "".join(flat_rows) + "</div>"
        )
    if style is not None:
        box = (
            f"background:{_html.escape(bg)};opacity:0.96;padding:9px 12px;border-radius:8px;"
            f"border:1px solid {_html.escape(rim)}55;box-shadow:0 1px 6px rgba(0,0,0,0.25)"
        )
        pos = f"bottom:{66 if credit else 44}px;right:12px"
    else:
        box = "background:rgba(255,255,255,0.92);padding:8px 10px;border-radius:6px;box-shadow:0 1px 4px rgba(0,0,0,0.3)"
        pos = f"bottom:{66 if credit else 44}px;right:14px"
    return (
        f'<div style="position:absolute;{pos};z-index:2;{box}">'
        + "".join(entries)
        + "</div>"
    )


def _is_text_column(values) -> bool:
    """True when the non-null ``values`` are not numbers (a category column)."""
    seen = [v for v in values if v is not None]
    if not seen:
        return False
    for v in seen:
        try:
            float(v)
        except (TypeError, ValueError):
            return True
    return False


def _round_coords(gdf):
    """``gdf`` with every coordinate rounded to ``_COORD_GRID_DEG``; unchanged on failure."""
    try:
        out = gdf.copy()
        out.geometry = out.geometry.set_precision(_COORD_GRID_DEG, mode="pointwise")
        return out
    except (
        Exception
    ):  # noqa: BLE001 -- an old shapely or an odd geometry: keep full precision
        return gdf


def _vector_or_grid(layer, idx: int) -> tuple[dict, list[dict], int]:
    sid = f"gbx{idx}"
    gdf = _round_coords(_gdf_for(layer).to_crs(4326))
    st = getattr(layer, "theme", None)

    # Data-driven fill: map layer.column through layer.cmap to a per-feature hex color
    # (MapLibre has no server-side colormap, so precompute per feature). An explicit
    # scalar layer.color overrides; no column -> flat default. This is what makes a grid
    # heatmap (e.g. an H3 solar-score layer) render a real ramp, not one flat color.
    fill_color_expr = None
    legend = None
    if layer.color is None and layer.column is not None and layer.column in gdf.columns:
        gdf = gdf.copy()
        _vals = gdf[layer.column].tolist()
        _scale = getattr(layer, "scale", "linear")
        _classes = st.classes if st is not None else None
        cats = layer.category_colors
        if not cats and st is not None and _is_text_column(_vals):
            # A text column in a styled map takes the palette, in order of appearance.
            cats = st.category_colors([v for v in _vals if v is not None])
        if cats:
            gdf["_gbx_color"] = [cats.get(v, "#bbbbbb") for v in _vals]
            present = list(dict.fromkeys(v for v in _vals if v is not None))
            ordered = [c for c in cats if c in present] + [
                c for c in present if c not in cats
            ]
            legend = {
                "label": layer.label or layer.column,
                "items": [
                    {"color": cats.get(c, "#bbbbbb"), "label": str(c)} for c in ordered
                ],
            }
        else:
            gdf["_gbx_color"] = _cmap_hex_colors(_vals, layer.cmap, _scale, _classes)
            legend = _legend_for(
                _vals, layer.cmap, layer.label or layer.column, _scale, _classes
            )
        fill_color_expr = ["get", "_gbx_color"]

    gj = json.loads(gdf.to_json())

    src = {sid: {"type": "geojson", "data": gj}}
    flat_labelled = (
        st is not None and layer.label and layer.column is None and layer.color
    )

    # Collect all geometry types present in this feature collection.
    geom_types: set[str] = set()
    for feat in gj.get("features", []):
        geom = feat.get("geometry") or {}
        t = geom.get("type", "")
        if t:
            geom_types.add(t)

    layers: list[dict] = []
    color = layer.color or _DEFAULT_COLOR
    fill_color = fill_color_expr if fill_color_expr is not None else color
    # User-set opacity / width win over emphasis defaults; record the keys left at
    # default in the _gbx_emphasis sidecar so build_html fills them per emphasis.
    user_opacity = layer.opacity is not None
    user_width = layer.width is not None
    opacity = layer.opacity if user_opacity else 0.5

    if st is not None:
        # A styled layer takes every paint value from the style (or the layer's own
        # setting): nothing is left for the emphasis pass to fill.
        data_driven = fill_color_expr is not None
        kind = (
            "polygon"
            if geom_types & {"Polygon", "MultiPolygon"}
            else "line" if geom_types & {"LineString", "MultiLineString"} else "point"
        )
        if kind == "polygon":
            alpha = (
                layer.opacity
                if user_opacity
                else (st.data_alpha if data_driven else st.fill_alpha)
            )
            edge_w = layer.width if user_width else st.edge_width
            if getattr(layer, "fill", True):
                layers.append(
                    {
                        "id": f"{sid}-fill",
                        "type": "fill",
                        "source": sid,
                        "paint": {"fill-color": fill_color, "fill-opacity": alpha},
                    }
                )
                edge = layer.edgecolor or (st.edge if data_driven else color)
                lw = edge_w
            else:
                edge = layer.edgecolor or color
                lw = layer.width if user_width else st.line_width
            layers.append(
                {
                    "id": f"{sid}-line",
                    "type": "line",
                    "source": sid,
                    "layout": {"line-join": "round", "line-cap": "round"},
                    "paint": {"line-color": edge, "line-width": lw},
                }
            )
            shape = "polygon" if getattr(layer, "fill", True) else "line"
        elif kind == "line":
            layers.append(
                {
                    "id": f"{sid}-line",
                    "type": "line",
                    "source": sid,
                    "layout": {"line-join": "round", "line-cap": "round"},
                    "paint": {
                        "line-color": color,
                        "line-width": layer.width if user_width else st.line_width,
                        "line-opacity": layer.opacity if user_opacity else 1.0,
                    },
                }
            )
            shape = "line"
        else:
            layers.append(
                {
                    "id": f"{sid}-circle",
                    "type": "circle",
                    "source": sid,
                    "paint": {
                        "circle-color": fill_color,
                        "circle-radius": (
                            (layer.width / 2.0) if user_width else st.marker_radius
                        ),
                        "circle-opacity": (
                            layer.opacity if user_opacity else st.point_alpha
                        ),
                        "circle-stroke-color": st.marker_edge,
                        "circle-stroke-width": st.marker_edge_width + 0.2,
                    },
                }
            )
            shape = "point"
        if flat_labelled and legend is None:
            legend = {
                "flat": True,
                "items": [{"color": color, "label": str(layer.label), "shape": shape}],
            }
        if legend:
            src[sid]["_gbx_legend"] = legend
        embed_bytes = len(json.dumps(gj).encode())
        return src, layers, embed_bytes

    if legend:
        src[sid]["_gbx_legend"] = legend

    # Polygons → fill + outline line.
    if geom_types & {"Polygon", "MultiPolygon"}:
        if getattr(layer, "fill", True):
            fill_paint = {"fill-color": fill_color, "fill-opacity": opacity}
            fill_pending = []
            if not user_opacity:
                fill_pending.append("fill-opacity")
            # The contrasting dark outline is purely emphasis-driven (no user
            # kwarg controls it), so it is always emphasis-defaultable.
            fill_pending.append("fill-outline-color")
            layers.append(
                {
                    "id": f"{sid}-fill",
                    "type": "fill",
                    "source": sid,
                    "paint": fill_paint,
                    _GBX_EMPHASIS: fill_pending,
                }
            )
        line_paint = {
            "line-color": layer.color or _DEFAULT_COLOR,
            "line-width": layer.width or 1.0,
        }
        layers.append(
            {
                "id": f"{sid}-line",
                "type": "line",
                "source": sid,
                "paint": line_paint,
                _GBX_EMPHASIS: [] if user_width else ["line-width"],
            }
        )
    # Lines (no polygon — those already got an outline above).
    if geom_types & {"LineString", "MultiLineString"}:
        layers.append(
            {
                "id": f"{sid}-line",
                "type": "line",
                "source": sid,
                "paint": {
                    "line-color": layer.color or _DEFAULT_COLOR,
                    "line-width": layer.width or 1.0,
                },
                _GBX_EMPHASIS: [] if user_width else ["line-width"],
            }
        )
    # Points.
    if geom_types & {"Point", "MultiPoint"}:
        layers.append(
            {
                "id": f"{sid}-circle",
                "type": "circle",
                "source": sid,
                "paint": {
                    "circle-color": layer.color or _DEFAULT_COLOR,
                    "circle-radius": 4,
                },
            }
        )

    embed_bytes = len(json.dumps(gj).encode())
    return src, layers, embed_bytes


# ---------------------------------------------------------------------------
# raster
# ---------------------------------------------------------------------------


def _raster_to_image(
    layer, *, raster_max_px: int = _DEFAULT_RASTER_MAX_PX
) -> tuple[str, list]:
    """Render *layer.data* to a base64 PNG + 4-corner lon/lat coordinates.

    *layer.data* may be:
    - A filesystem path (str) to a GeoTIFF/COG.
    - ``bytes`` or ``bytearray`` of an in-memory GeoTIFF (e.g. a tile's
      ``raster`` field).
    - A tile struct / ``VirtualTile`` (materialized, or virtual: ``raster`` NULL with a
      ``path``).
    - A bare ``numpy.ndarray`` (no geo metadata; unit-square [0,1] corners
      are synthesised).

    Returns ``(png_b64, corners)`` where *png_b64* is a URL-safe base64 string
    (no newlines) and *corners* is
    ``[[ulx,uly],[urx,ury],[lrx,lry],[llx,lly]]`` in lon/lat degrees.
    """
    import numpy as np

    data = layer.data

    # --- numpy ndarray path: no spatial metadata ----------------------------
    if isinstance(data, np.ndarray):
        png_b64 = _ndarray_to_png_b64(data)
        # Synthesise unit-square corners (MapLibre image source requires 4 corners).
        corners = [[0.0, 1.0], [1.0, 1.0], [1.0, 0.0], [0.0, 0.0]]
        return png_b64, corners

    # --- rasterio path (path or bytes) -------------------------------------
    from rasterio.io import MemoryFile

    if isinstance(data, (bytes, bytearray)):
        # MemoryFile needs a double context-manager: outer opens the file object,
        # inner open_bytes(mf) returns the rasterio DatasetReader (allowed drivers only).
        with MemoryFile(bytes(data)) as mf:
            with open_bytes(mf) as src:
                png_b64, corners = _src_to_png_b64(src, raster_max_px)
        return png_b64, corners
    elif isinstance(data, str):
        # Strip dbfs:/file: scheme prefixes (mirroring _raster.py).
        path = data
        for scheme in ("dbfs:", "file:"):
            if path.startswith(scheme):
                path = path[len(scheme) :]
                break
        if path.startswith("//"):
            path = "/" + path.lstrip("/")
        with open_data(path, remote_ok=True) as src:  # the caller's own layer path
            png_b64, corners = _src_to_png_b64(src, raster_max_px)
        return png_b64, corners
    else:
        # A tile struct (Row/dict), VirtualTile: materialized or virtual (raster NULL,
        # path set, as the readers return). resolve_tile_row opens either, window applied.
        from databricks.labs.gbx.vizx._tiles import resolve_tile_row

        try:
            with resolve_tile_row(data) as src:
                png_b64, corners = _src_to_png_b64(src, raster_max_px)
        except (AttributeError, KeyError, TypeError) as exc:
            raise TypeError(
                f"_raster_to_image: unsupported data type {type(data).__name__!r}; "
                "expected str path, bytes, numpy.ndarray, or a raster tile"
            ) from exc
        return png_b64, corners


def _src_to_png_b64(src, raster_max_px: int) -> tuple[str, list]:
    """Read, decimate, render to RGBA PNG, base64-encode; extract corners."""
    import rasterio
    from rasterio.warp import transform_bounds

    # Decimate so longest edge ≤ raster_max_px.
    scale = max(src.width, src.height) / raster_max_px
    if scale > 1:
        out_h = max(1, int(src.height // scale))
        out_w = max(1, int(src.width // scale))
        data = src.read(
            out_shape=(src.count, out_h, out_w),
            resampling=rasterio.enums.Resampling.bilinear,
            masked=True,
        )
    else:
        data = src.read(masked=True)
        out_h, out_w = src.height, src.width

    # Reproject bounding box to EPSG:4326 to get lon/lat corners.
    try:
        bounds_4326 = transform_bounds(src.crs, "EPSG:4326", *src.bounds)
    except Exception:
        # Fall back to treating the existing bounds as lon/lat.
        bounds_4326 = src.bounds

    min_lon, min_lat, max_lon, max_lat = bounds_4326
    # MapLibre image source corner order: ul, ur, lr, ll (lon, lat).
    corners = [
        [min_lon, max_lat],  # upper-left
        [max_lon, max_lat],  # upper-right
        [max_lon, min_lat],  # lower-right
        [min_lon, min_lat],  # lower-left
    ]

    png_b64 = _data_to_png_b64(data, out_h, out_w)
    return png_b64, corners


def _data_to_png_b64(data, height: int, width: int) -> str:
    """Render a (bands, H, W) masked array to a base64 RGBA PNG string."""
    import numpy as np
    from PIL import Image

    # Normalise to [0, 255] uint8 for PNG encoding.
    if isinstance(data, np.ma.MaskedArray):
        arr = data.filled(0)
    else:
        arr = np.asarray(data)

    if arr.ndim == 2:
        arr = arr[np.newaxis, ...]  # treat as single band

    n_bands = arr.shape[0]
    if n_bands == 1:
        # Greyscale → viridis-like: just map to grey for simplicity, with alpha.
        band = arr[0].astype(np.float64)
        bmin, bmax = band.min(), band.max()
        rng = max(bmax - bmin, 1e-9)
        norm = ((band - bmin) / rng * 255).astype(np.uint8)
        rgba = np.stack([norm, norm, norm, np.full_like(norm, 255)], axis=-1)
    elif n_bands >= 3:
        # Take first 3 bands as RGB.
        bands = []
        for i in range(3):
            b = arr[i].astype(np.float64)
            bmin, bmax = b.min(), b.max()
            rng = max(bmax - bmin, 1e-9)
            bands.append(((b - bmin) / rng * 255).astype(np.uint8))
        alpha = np.full((height, width), 255, dtype=np.uint8)
        rgba = np.stack(bands + [alpha], axis=-1)
    else:
        # 2 bands: treat as greyscale from first band.
        band = arr[0].astype(np.float64)
        bmin, bmax = band.min(), band.max()
        rng = max(bmax - bmin, 1e-9)
        norm = ((band - bmin) / rng * 255).astype(np.uint8)
        rgba = np.stack([norm, norm, norm, np.full_like(norm, 255)], axis=-1)

    img = Image.fromarray(rgba, mode="RGBA")
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return base64.b64encode(buf.getvalue()).decode("ascii")


def _ndarray_to_png_b64(arr) -> str:
    """Render a bare ndarray (2-D or 3-D CxHxW) to a base64 PNG string."""
    if arr.ndim == 2:
        h, w = arr.shape
    elif arr.ndim == 3:
        _, h, w = arr.shape
    else:
        # Flatten extra dims.
        arr = arr.reshape(-1, arr.shape[-2], arr.shape[-1])
        _, h, w = arr.shape
    return _data_to_png_b64(arr, h, w)


def _raster(
    layer, idx: int, *, raster_max_px: int = _DEFAULT_RASTER_MAX_PX
) -> tuple[dict, list[dict], int]:
    sid = f"gbx{idx}"
    png_b64, corners = _raster_to_image(layer, raster_max_px=raster_max_px)
    url = f"data:image/png;base64,{png_b64}"
    src = {
        sid: {
            "type": "image",
            "url": url,
            "coordinates": corners,
        }
    }
    user_opacity = layer.opacity is not None
    lyr = {
        "id": f"{sid}-raster",
        "type": "raster",
        "source": sid,
        "paint": {"raster-opacity": layer.opacity if user_opacity else 1.0},
        _GBX_EMPHASIS: [] if user_opacity else ["raster-opacity"],
    }
    embed_bytes = len(png_b64.encode())
    return src, [lyr], embed_bytes


# ---------------------------------------------------------------------------
# pmtiles
# ---------------------------------------------------------------------------


def _extract_vector_layer_names(metadata: dict) -> list[str]:
    """Extract declared vector-layer names from TileJSON-style metadata.

    The standard TileJSON ``vector_layers`` key holds a list of objects each
    with an ``"id"`` string.  Returns that list of ids (preserving order).
    Falls back to an empty list when the key is absent or malformed.
    """
    layers = metadata.get("vector_layers", [])
    if not isinstance(layers, list):
        return []
    names = []
    for entry in layers:
        if isinstance(entry, dict) and isinstance(entry.get("id"), str):
            names.append(entry["id"])
    return names


def _mvt_layer_names_from_bytes(raw: bytes, *, max_tiles: int = 40) -> list:
    """Discover MVT source-layer names by decoding sample tiles from the archive.

    Used when the archive declares no ``vector_layers`` metadata, so we render the
    source-layers the tiles ACTUALLY contain rather than guessing a name. Scans up to
    ``max_tiles`` tiles and unions their layer keys (a single low-zoom tile may not
    hold every layer). Best-effort: returns ``[]`` if the archive can't be decoded.
    """
    try:
        import mapbox_vector_tile as mvt

        from databricks.labs.gbx.pmtiles._directory import iter_tiles
        from databricks.labs.gbx.vizx._pmtiles import _maybe_gunzip

        names, seen = [], set()
        for i, (_key, payload) in enumerate(iter_tiles(raw)):
            if i >= max_tiles:
                break
            for lname in mvt.decode(_maybe_gunzip(payload)).keys():
                if lname not in seen:
                    seen.add(lname)
                    names.append(lname)
        return names
    except Exception:  # noqa: BLE001 — best-effort discovery
        return []


def _vector_layer_names(metadata: dict, raw: bytes, tile_type: str) -> list:
    """Source-layer names for a vector archive: prefer the declared TileJSON
    ``vector_layers``; else decode the tiles (embed archives self-describe). No
    domain-specific name is ever guessed."""
    names = _extract_vector_layer_names(metadata or {})
    if not names and raw and (tile_type or "").lower() == "mvt":
        names = _mvt_layer_names_from_bytes(raw)
    return names


def _resolve_pmtiles_bytes_or_url(layer) -> dict:
    """Return a sidecar info dict for the pmtiles layer.

    Returns one of:
    - ``{"mode": "url", "url": <str>, "tile_type": <str>, "vector_layer_names": <list>}``
      — when ``layer.data`` is an ``http(s)://`` URL (no local bytes needed).
      ``vector_layer_names`` is empty because we cannot inspect a remote archive
      without fetching it.
    - ``{"mode": "embed", "bytes": <bytes>, "tile_type": <str>, "vector_layer_names": <list>}``
      — when ``layer.data`` is a path or bytes archive; ``pmtiles_info`` is called
      to detect the tile type and extract declared vector layer names from metadata.
    """
    from databricks.labs.gbx.pmtiles import pmtiles_info

    data = layer.data

    # Remote URL: no need to read bytes.
    if isinstance(data, str) and (
        data.startswith("http://") or data.startswith("https://")
    ):
        # We cannot call pmtiles_info on a remote URL without fetching it.
        # Report tile_type as "unknown" for the url mode; the HTML builder
        # can default to "vector" or the caller can supply a style.
        return {
            "mode": "url",
            "url": data,
            "tile_type": "unknown",
            "min_zoom": None,
            "max_zoom": None,
            "vector_layer_names": [],
        }

    # Path on disk.
    if isinstance(data, str):
        with open(data, "rb") as f:
            raw = f.read()
        info = pmtiles_info(raw)
        return {
            "mode": "embed",
            "bytes": raw,
            "tile_type": info["tile_type"],
            "min_zoom": info.get("min_zoom"),
            "max_zoom": info.get("max_zoom"),
            "vector_layer_names": _vector_layer_names(
                info.get("metadata", {}), raw, info["tile_type"]
            ),
        }

    # Already bytes.
    if isinstance(data, (bytes, bytearray)):
        raw = bytes(data)
        info = pmtiles_info(raw)
        return {
            "mode": "embed",
            "bytes": raw,
            "tile_type": info["tile_type"],
            "min_zoom": info.get("min_zoom"),
            "max_zoom": info.get("max_zoom"),
            "vector_layer_names": _vector_layer_names(
                info.get("metadata", {}), raw, info["tile_type"]
            ),
        }

    raise TypeError(
        f"_resolve_pmtiles_bytes_or_url: unsupported data type "
        f"{type(data).__name__!r}; expected str path, http(s) URL, or bytes"
    )


def _is_raster_tile_type(tile_type: str) -> bool:
    return tile_type.lower() in ("png", "jpeg", "webp", "avif")


def _raster_tile_px(info: dict) -> int:
    """Pixel side of the archive's raster tiles, for the MapLibre raster ``tileSize``.

    Reads the first tile's PNG IHDR width (raster tiles are stored uncompressed PNG).
    Defaults to 256 -- the gbx_rst_xyzpyramid default and the web-tile standard -- when
    the bytes aren't available (url mode) or the header can't be parsed. A correct
    tileSize is what places the raster at the right scale/position on the map.
    """
    raw = info.get("bytes")
    if not raw:
        return 256
    try:
        import struct

        from databricks.labs.gbx.pmtiles._directory import iter_tiles

        for _key, payload in iter_tiles(raw):
            if payload[:8] == b"\x89PNG\r\n\x1a\n" and len(payload) >= 24:
                return int(struct.unpack(">I", payload[16:20])[0])
            break  # only the first tile; non-PNG -> fall back to the default
    except Exception:  # noqa: BLE001 — best-effort; default to 256
        pass
    return 256


def _property_ramp(column, cmap, vmin, vmax, n=9):
    """A MapLibre colour expression over a numeric tile property, plus its legend.

    ``n`` stops of ``cmap`` evenly spaced from ``vmin`` to ``vmax`` (MapLibre clamps
    beyond them); a feature whose property is not a number takes a neutral grey.
    """
    import matplotlib
    import matplotlib.colors as mcolors

    cm = matplotlib.colormaps[cmap]
    colors = [mcolors.to_hex(cm(i / (n - 1))) for i in range(n)]
    stops: list = []
    for i, c in enumerate(colors):
        stops += [vmin + (vmax - vmin) * i / (n - 1), c]
    expr = [
        "case",
        ["==", ["typeof", ["get", column]], "number"],
        ["interpolate", ["linear"], ["number", ["get", column]], *stops],
        "#cccccc",
    ]
    return expr, colors


def _pmtiles_ramp(layer, info):
    """The colour expression + legend of a vector PMTiles layer coloured by ``layer.column``.

    The range comes from ``layer.vmin`` / ``layer.vmax``, the missing bound from the
    archive's tiles (one zoom). A remote archive has no bytes to read, so it needs both.
    """
    from databricks.labs.gbx.vizx._pmtiles import _column_range, _decode_column

    raw = info.get("bytes")
    if raw is None:
        if layer.vmin is None or layer.vmax is None:
            raise ValueError(
                f"plot_pmtiles: column={layer.column!r} on a remote archive needs "
                "both vmin and vmax, as there are no tile bytes to read the range from. "
                "Fix: pass vmin= and vmax=, or open the archive from a path or bytes."
            )
        lo, hi = float(layer.vmin), float(layer.vmax)
    else:
        _, values, _ = _decode_column(raw, layer.column)
        lo, hi = _column_range(values, layer.vmin, layer.vmax)
    expr, colors = _property_ramp(layer.column, layer.cmap, lo, hi)
    legend = {
        "label": str(layer.label or layer.column),
        "vmin": lo,
        "vmax": hi,
        "stops": colors,
    }
    return expr, legend


def _pmtiles(layer, idx: int) -> tuple[dict, list[dict], int]:
    sid = f"gbx{idx}"
    info = _resolve_pmtiles_bytes_or_url(layer)
    tile_type = info.get("tile_type", "unknown")
    is_raster = _is_raster_tile_type(tile_type)

    # pmtiles.js resolves a source by the key in its "pmtiles://<key>" URL, which MUST
    # equal the registered archive's key: for an embedded FileSource that key is the
    # File name (we register it as `sid`), and for url mode it is the remote URL string
    # (PMTiles(url) keys by the URL). A mismatch means MapLibre can't find the archive
    # -> no tiles load -> a silently blank map. So the source URL key is mode-dependent.
    pm_key = info["url"] if info["mode"] == "url" else sid
    src: dict[str, Any] = {
        sid: {
            "type": "raster" if is_raster else "vector",
            "url": f"pmtiles://{pm_key}",
        }
    }
    if is_raster:
        # MapLibre's raster source defaults to tileSize 512, but gbx_rst_xyzpyramid emits
        # 256px tiles -- a 256 tile rendered as 512 lands at 2x scale and the wrong place.
        # Pin the actual tile pixel size so the raster registers correctly on the map.
        src[sid]["tileSize"] = _raster_tile_px(info)
    # Declare the archive's zoom range on the SOURCE. Without maxzoom, zooming past the
    # archive's top level makes MapLibre request tiles that don't exist (-> features blink
    # out and snap back, a "jumpy" zoom); with it, MapLibre OVERZOOMS the top-level tiles
    # smoothly. minzoom likewise stops requests below the coarsest level.
    if info.get("min_zoom") is not None:
        src[sid]["minzoom"] = int(info["min_zoom"])
    if info.get("max_zoom") is not None:
        src[sid]["maxzoom"] = int(info["max_zoom"])
    # Sidecar consumed (and popped) by the HTML builder.
    src[sid]["_gbx_pmtiles"] = info

    if is_raster and layer.column is not None:
        raise ValueError(
            f"plot_pmtiles: column={layer.column!r} colours a vector archive, and this "
            "one holds raster tiles. Fix: drop column=, or pass a vector (MVT) archive."
        )
    ramp = ramp_legend = None
    if not is_raster and layer.column is not None:
        ramp, ramp_legend = _pmtiles_ramp(layer, info)

    if is_raster:
        user_opacity = layer.opacity is not None
        layers: list[dict] = [
            {
                "id": f"{sid}-raster",
                "type": "raster",
                "source": sid,
                "paint": {"raster-opacity": layer.opacity if user_opacity else 1.0},
                _GBX_EMPHASIS: [] if user_opacity else ["raster-opacity"],
            }
        ]
    else:
        # Render EVERY source-layer the archive declares (TileJSON `vector_layers`
        # ids, else names discovered from the tiles), not just the first — a
        # multi-layer archive (e.g. hotspots + plumes + wells) otherwise loses all
        # but one layer. For each source-layer add fill + line + circle sub-layers so
        # polygons, lines and points all render (MapLibre draws each feature only in
        # the type-matching sub-layer); a single pmtiles_layer color applies to all,
        # else a palette gives each source-layer its own color.
        vector_names = info.get("vector_layer_names", [])
        if not vector_names:
            import warnings

            warnings.warn(
                "plot_pmtiles: no vector source-layer could be resolved for this "
                "archive (no vector_layers metadata and none discoverable from its "
                "tiles) — pass metadata_json with vector_layers to gbx_pmtiles_agg. "
                "Rendering the basemap only.",
                stacklevel=2,
            )
        user_opacity = layer.opacity is not None
        layers = []
        legend_items: list[dict] = []
        for li, sl in enumerate(vector_names):
            col = ramp or layer.color or _VECTOR_PALETTE[li % len(_VECTOR_PALETTE)]
            if ramp is None:
                legend_items.append({"label": sl, "color": col})
            fill_pending = ([] if user_opacity else ["fill-opacity"]) + [
                "fill-outline-color"
            ]
            # Each sub-layer is filtered to its matching geometry type so a source-layer of
            # polygons (e.g. building footprints) is NOT also drawn as a circle at every
            # vertex -- MapLibre's circle type otherwise renders points for polygon/line
            # geometry too, which looks like spurious dots on the buildings.
            layers.append(
                {
                    "id": f"{sid}-{sl}-fill",
                    "type": "fill",
                    "source": sid,
                    "source-layer": sl,
                    "filter": [
                        "match",
                        ["geometry-type"],
                        ["Polygon", "MultiPolygon"],
                        True,
                        False,
                    ],
                    "paint": {
                        "fill-color": col,
                        "fill-opacity": layer.opacity if user_opacity else 0.5,
                    },
                    _GBX_EMPHASIS: fill_pending,
                }
            )
            layers.append(
                {
                    "id": f"{sid}-{sl}-line",
                    "type": "line",
                    "source": sid,
                    "source-layer": sl,
                    # LineString features + polygon outlines; never points.
                    "filter": [
                        "match",
                        ["geometry-type"],
                        ["Point", "MultiPoint"],
                        False,
                        True,
                    ],
                    "paint": {"line-color": col, "line-width": 0.5 if ramp else 1.4},
                    _GBX_EMPHASIS: [] if ramp else ["line-width"],
                }
            )
            layers.append(
                {
                    "id": f"{sid}-{sl}-circle",
                    "type": "circle",
                    "source": sid,
                    "source-layer": sl,
                    "filter": [
                        "match",
                        ["geometry-type"],
                        ["Point", "MultiPoint"],
                        True,
                        False,
                    ],
                    "paint": {
                        "circle-color": col,
                        "circle-radius": 4,
                        "circle-stroke-color": "#FFFFFF",
                        "circle-stroke-width": 0.8,
                    },
                    _GBX_EMPHASIS: [],
                }
            )
        # Categorical legend (color swatch -> source-layer name) so a multi-layer
        # archive is legible without guessing which color is which layer.
        if ramp is not None:
            src[sid]["_gbx_legend"] = ramp_legend
        elif legend_items:
            src[sid]["_gbx_legend"] = {"label": layer.label, "items": legend_items}

    embed_bytes = len(info["bytes"]) if info["mode"] == "embed" else 0
    return src, layers, embed_bytes


# ---------------------------------------------------------------------------
# pmtiles_series: one embedded archive per shown step + a slider
# ---------------------------------------------------------------------------

# What a shown step costs besides its archive: the source, its layers and the register
# call in the page. The page itself (the map, its scripts) is reserved once.
_SERIES_STEP_OVERHEAD = 1536
_SERIES_PAGE_RESERVE = 16_384

_FOLDER_TILE_TYPES = {
    "png": "PNG",
    "jpeg": "JPEG",
    "webp": "WEBP",
    "avif": "AVIF",
    "mvt": "MVT",
}
_FOLDER_EXT = {
    "png": "png",
    "jpeg": "jpg",
    "webp": "webp",
    "avif": "avif",
    "mvt": "pbf",
}


def _pack_folder(step_dir: str) -> bytes:
    """Pack one ``{z}/{x}/{y}.{ext}`` step folder into an in-memory PMTiles archive.

    The tiles are written sorted by tile id through ``pmtiles.writer.Writer``; the header's
    tile type comes from the step marker (``.gbx-xyz.json``), else from the file extension.
    A ``tms`` folder is read with its y flipped, so the archive is always XYZ.
    """
    import gzip
    import io
    import json
    import os

    from pmtiles.tile import Compression, TileType, zxy_to_tileid
    from pmtiles.writer import Writer

    from databricks.labs.gbx.ds.tiles._header import build_header_info
    from databricks.labs.gbx.ds.tiles.grid import SlippyGrid

    marker: dict = {}
    mp = os.path.join(step_dir, ".gbx-xyz.json")
    if os.path.isfile(mp):
        with open(mp) as fh:
            marker = json.load(fh)
    tj: dict = {}
    tp = os.path.join(step_dir, "tilejson.json")
    if os.path.isfile(tp):
        with open(tp) as fh:
            tj = json.load(fh)
    by_ext = {e: t for t, e in _FOLDER_EXT.items()}
    tms = str(marker.get("scheme", tj.get("scheme", "xyz"))).lower() == "tms"
    tiles: list = []
    kinds: set = set()
    for zname in os.listdir(step_dir):
        zdir = os.path.join(step_dir, zname)
        if not (zname.isdigit() and os.path.isdir(zdir)):
            continue
        z = int(zname)
        for xname in os.listdir(zdir):
            xdir = os.path.join(zdir, xname)
            if not (xname.isdigit() and os.path.isdir(xdir)):
                continue
            for fname in os.listdir(xdir):
                stem, _, ext = fname.rpartition(".")
                if not stem.isdigit():
                    continue
                if ext == "jpeg":
                    ext = "jpg"
                if ext not in by_ext:
                    raise ValueError(
                        f"pmtiles_series_layer: {os.path.join(xdir, fname)} is not a tile the slider can draw. "
                        "Fix: write the series as png, jpeg, webp, avif or mvt tiles"
                    )
                kinds.add(by_ext[ext])
                y = int(stem)
                if tms:
                    y = (1 << z) - 1 - y
                tiles.append(
                    (
                        zxy_to_tileid(z, int(xname), y),
                        z,
                        int(xname),
                        y,
                        os.path.join(xdir, fname),
                    )
                )
    if not tiles:
        raise ValueError(
            f"pmtiles_series_layer: {step_dir} holds no tiles. Fix: pass a series whose steps have tiles"
        )
    kind = marker.get("tile_type") or (kinds.pop() if len(kinds) == 1 else None)
    if kind not in _FOLDER_TILE_TYPES:
        raise ValueError(
            f"pmtiles_series_layer: {step_dir} has tile type {kind!r}, which the slider cannot draw. "
            "Fix: write the series as png, jpeg, webp, avif or mvt tiles"
        )
    tiles.sort()
    gz = False
    payloads = []
    for _, _, _, _, path in tiles:
        with open(path, "rb") as fh:
            data = fh.read()
        gz = gz or data[:2] == b"\x1f\x8b"
        payloads.append(data)
    if gz and kind == "mvt":
        payloads = [d if d[:2] == b"\x1f\x8b" else gzip.compress(d) for d in payloads]
    metadata = {
        k: v
        for k, v in tj.items()
        if k in ("name", "description", "attribution", "vector_layers")
    }
    info = build_header_info(
        [(z, x, y) for _, z, x, y, _ in tiles],
        SlippyGrid(),
        getattr(TileType, _FOLDER_TILE_TYPES[kind]),
        Compression.GZIP if (gz and kind == "mvt") else Compression.NONE,
        metadata,
        bounds=tuple(marker["bounds"]) if marker.get("bounds") else None,
    )
    buf = io.BytesIO()
    writer = Writer(buf)
    for (tid, *_), data in zip(tiles, payloads):
        writer.write_tile(tid, data)
    writer.finalize(info.header_dict(), info.metadata)
    return buf.getvalue()


def _series_step_bytes(data: dict, path: str) -> bytes:
    """The PMTiles archive bytes of one step: the file, or a packed folder."""
    if data.get("folder"):
        return _pack_folder(path)
    with open(path, "rb") as fh:
        return fh.read()


def _series_range(raws, column, vmin, vmax):
    """One ``(vmin, vmax)`` colour range over the steps of a vector series (None, None for raster)."""
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.vizx._pmtiles import _column_range, _decode_column

    if vmin is not None and vmax is not None:
        return vmin, vmax
    if _is_raster_tile_type(pmtiles_info(raws[0])["tile_type"]):
        return vmin, vmax  # _pmtiles refuses column= on a raster archive, with a Fix:
    values: list = []
    for raw in raws:
        values.extend(_decode_column(raw, column)[1])
    return _column_range(values, vmin, vmax)


def _pmtiles_series(layer, idx, embed_budget_bytes) -> tuple:
    """A time series as one embedded source + layers per shown step; the slider block rides on a 4th item.

    Steps are taken from the newest back while their rendered size (base64) fits the budget; at least
    one is kept. A folder step is packed into an archive first. Every shown step hides but the last.
    """
    from databricks.labs.gbx.vizx._layers import pmtiles_layer

    data = layer.data
    budget = (
        int(DEFAULT_MAX_EMBED_MB * 1_048_576)
        if embed_budget_bytes is None
        else int(embed_budget_bytes)
    )
    room = budget - _SERIES_PAGE_RESERVE
    kept: list = []  # (token, raw) newest first
    used = 0
    for tok, path in reversed(data["steps"]):
        raw = _series_step_bytes(data, path)
        cost = len(raw) * _BASE64_INFLATION + _SERIES_STEP_OVERHEAD
        if kept and used + cost > room:
            break
        kept.append((tok, raw))
        used += cost
    kept.reverse()  # time order
    vmin, vmax = layer.vmin, layer.vmax
    if layer.column is not None:
        vmin, vmax = _series_range([r for _, r in kept], layer.column, vmin, vmax)
    sources: dict = {}
    layers: list = []
    ids: list = []
    total = 0
    last = len(kept) - 1
    for k, (tok, raw) in enumerate(kept):
        step_layer = pmtiles_layer(
            raw,
            column=layer.column,
            cmap=layer.cmap,
            vmin=vmin,
            vmax=vmax,
            opacity=layer.opacity,
            color=layer.color,
            label=layer.label,
        )
        src, lys, eb = _pmtiles(step_layer, f"{idx}_s{k}")
        for sdef in src.values():
            if layer.attribution:
                sdef["attribution"] = layer.attribution  # the root's credit line
            if k < last:
                sdef.pop("_gbx_legend", None)  # one legend: the shown step's
            elif layer.legend:
                sdef["_gbx_legend"] = layer.legend
        for ly in lys:
            ly["layout"] = {"visibility": "visible" if k == last else "none"}
        sources.update(src)
        layers.extend(lys)
        ids.append([ly["id"] for ly in lys])
        total += eb
    meta = {
        "series": {
            "ids": ids,
            "values": [data["values"][tok] for tok, _ in kept],
            "shown": len(kept),
            "total": len(data["steps"]),
        }
    }
    return sources, layers, total, meta


def _series_slider(series_list, uid: str) -> tuple[str, str]:
    """The slider block (HTML, then JS) of every series on the map: range input, play button, step label.

    Plain HTML and script, no widget library. The JS runs inside the map's scope (``map`` is its map).
    """
    import html as _html

    blocks, scripts = [], []
    for j, ser in enumerate(series_list):
        n = len(ser["ids"])
        if n == 0:
            continue
        key = f"{uid}_{j}"
        blocks.append(
            f'<div class="gbx-series" style="position:absolute;top:{10 + 40 * j}px;left:10px;z-index:2;'
            "max-width:calc(100% - 70px);box-sizing:border-box;display:flex;align-items:center;gap:6px;"
            'background:rgba(255,255,255,.9);padding:6px 8px;font:12px sans-serif;border-radius:4px">\n'
            f'  <button id="{key}_play" type="button">&#9654;</button>\n'
            f'  <input type="range" id="{key}_t" min="0" max="{n - 1}" value="{n - 1}" step="1" '
            'style="width:220px;flex:1 1 60px;min-width:60px;vertical-align:middle">\n'
            f'  <span id="{key}_lbl" style="white-space:nowrap">{_html.escape(str(ser["values"][-1]))}</span>\n'
            "</div>"
        )
        scripts.append(f"""(function () {{
    const ids = {_json_for_script(ser["ids"])}, vals = {_json_for_script(ser["values"])};
    const slider = document.getElementById("{key}_t"), lbl = document.getElementById("{key}_lbl");
    function show(i) {{
      ids.forEach((group, k) => group.forEach((id) => {{
        if (map.getLayer(id)) map.setLayoutProperty(id, "visibility", k === i ? "visible" : "none");
      }}));
      lbl.textContent = vals[i];
    }}
    slider.addEventListener("input", () => show(+slider.value));
    let timer = null;
    document.getElementById("{key}_play").addEventListener("click", () => {{
      if (timer) {{ clearInterval(timer); timer = null; return; }}
      timer = setInterval(() => {{ slider.value = (+slider.value + 1) % ids.length; show(+slider.value); }}, 700);
    }});
  }})();""")
    return "\n".join(blocks), "\n  ".join(scripts)
