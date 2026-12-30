"""Interactive (MapLibre GL) map rendering for gbx.vizx.

``plot_interactive`` is the multi-layer interactive entry point. It coerces
``layers`` via ``as_layers``, runs the budget ladder via ``prepare_layers``, then either builds a MapLibre GL HTML page via ``build_html`` or
delegates to ``plot_static`` when the embed budget is exceeded. No folium.

Requires the [vizx] extra.
"""

from __future__ import annotations

try:
    from IPython import get_ipython
except Exception:  # noqa: BLE001 — IPython absent (plain Python)

    def get_ipython():  # type: ignore[misc]
        return None


def _raise_cell_output_cap() -> bool:
    """Best-effort raise the Databricks cell-output cap to its max for an interactive
    embed, so a larger base64-embedded map isn't truncated.

    Fires the ``%set_cell_max_output_size_in_mb`` line magic via the notebook kernel.
    Returns True if it was set, False if not applicable -- no IPython, the magic isn't
    registered (off Serverless / not Databricks), or anything throws. Never raises.
    """
    from databricks.labs.gbx.vizx._maplibre import CELL_OUTPUT_CAP_MAX_MB

    try:
        ip = get_ipython()
        if ip is None or not ip.find_line_magic("set_cell_max_output_size_in_mb"):
            return False
        ip.run_line_magic("set_cell_max_output_size_in_mb", str(CELL_OUTPUT_CAP_MAX_MB))
        return True
    except Exception:  # noqa: BLE001 — graceful skip off-Serverless / any failure
        return False


def _wants_cap_raise(setting, html: str) -> bool:
    """True when the cell-output cap should be raised for ``html``.

    ``True`` always raises it and ``False`` never does. ``"auto"`` raises it only when the
    page is larger than the default cap holds (``DEFAULT_MAX_EMBED_MB``).
    """
    from databricks.labs.gbx.vizx._maplibre import DEFAULT_MAX_EMBED_MB

    if setting == "auto":
        return len(html.encode()) > DEFAULT_MAX_EMBED_MB * 1_048_576
    return bool(setting)


def _notebook_display_html():
    """Return Databricks' notebook ``displayHTML`` callable, or None.

    GeoBrix vizx targets Databricks notebooks only. ``displayHTML`` renders into
    a sandboxed iframe and is NOT subject to the Jupyter/IPython cell-output
    size cap — so large base64-embedded PMTiles maps must go through it, never
    through ``IPython.display.HTML`` (which IS capped and silently drops the
    map with "Output too large").

    Databricks exposes ``displayHTML`` differently across runtimes:
      1. Classic DBR notebook kernels inject it into the IPython *user
         namespace* (``get_ipython().user_ns``).
      2. Serverless / newer kernels expose it via ``dbruntime.display`` instead,
         where it is NOT in ``user_ns`` — so the user-ns-only lookup returns
         None and callers wrongly degrade to the capped ``IPython.display.HTML``
         path. Resolve that case explicitly.

    Returns None only when no Databricks display channel is reachable (plain
    Python, no IPython, no dbruntime).
    """
    # 1. IPython user namespace (classic DBR notebooks).
    try:
        ip = get_ipython()
        if ip is not None:
            dh = ip.user_ns.get("displayHTML")
            if dh is not None:
                return dh
    except Exception:  # noqa: BLE001 — IPython misbehaving
        pass

    # 2. dbruntime.display (Serverless / newer DBR kernels).
    try:
        from dbruntime.display import displayHTML  # type: ignore[import-not-found]

        if displayHTML is not None:
            return displayHTML
    except Exception:  # noqa: BLE001 — not on a Databricks runtime
        pass

    return None


def _format_audit_line(audit: dict, max_embed_mb: float) -> str:
    """Return the one-line audit summary for printing before render."""
    layer_parts = []
    for entry in audit.get("layers", []):
        label = entry.get("label", "?")
        eb = entry.get("embed_bytes", 0)
        layer_parts.append(f"{label} {eb / 1_048_576:.1f}MB")
    summary = " + ".join(layer_parts) if layer_parts else "(no layers)"
    total = audit.get("total_embed_bytes", 0)
    fits = audit.get("fits", False)
    verdict = audit.get("verdict", "?")
    cmp = "≤" if fits else ">"
    verdict_desc = {
        "embed": "embedding inline",
        "url": "streaming from URL",
        "simplify": "simplifying",
        "static": "static fallback",
    }.get(verdict, verdict)
    line = (
        f"[vizx] {summary} = {total / 1_048_576:.1f}MB "
        f"{cmp} {max_embed_mb}MB → {verdict_desc}"
    )
    shown, n_steps = audit.get("series_shown"), audit.get("series_total")
    if shown is not None and n_steps is not None and shown < n_steps:
        line += f" (showing {shown} of {n_steps} steps (embed budget))"
    return line


def plot_interactive(
    layers,
    *,
    basemap: str = "auto",
    simplify_tiles_spec=None,
    max_embed_mb: float | None = None,
    set_cell_max_output: "bool | str" = "auto",
    fallback: bool = True,
    center=None,
    zoom=None,
    dry_run: bool = False,
    debug_mode: int = 1,
    emphasis: str = "blend",
    style=None,
) -> "str | None | dict":
    """Render one or more layers as an interactive MapLibre GL map.

    Args:
        layers:               A :class:`~databricks.labs.gbx.vizx._layers.Layer`,
                              a list of layers, or any input accepted by
                              :func:`~databricks.labs.gbx.vizx._layers.as_layers`
                              (GeoDataFrame, bytes pmtiles archive, etc.).
        basemap:              ``"auto"`` (default) is ``"carto-positron"``, or the
                              style's basemap with ``style``. Or ``"carto-positron"``,
                              ``"carto-dark-matter"``, ``"carto-voyager"`` or ``"none"``.
        simplify_tiles_spec:  Optional simplification spec (not yet
                              implemented — pass ``None``).
        max_embed_mb:         Maximum HTML embed size in mebibytes. Default
                              ``None`` resolves to 6 MB when ``set_cell_max_output``
                              is on (sized for the raised 20 MB cap), else 3 MB.
                              Measured against the base64-rendered HTML.
        set_cell_max_output:  ``"auto"`` (default) raises the Databricks Serverless
                              cell-output cap to its 20 MB max only when the map is
                              too large for the default cap (over 3 MB), so a map
                              that fits keeps the earlier output of its cell: the
                              magic that raises the cap clears it. ``True`` always
                              raises it. ``False`` never does, and the budget stays
                              3 MB unless ``max_embed_mb`` says more. Graceful no-op
                              off Serverless.
        fallback:             When ``True`` (default), degrade to
                              :func:`~databricks.labs.gbx.vizx._static_map.plot_static`
                              when the budget is exceeded.  When ``False``, raise.
        center:               ``[lon, lat]`` map centre override.
        zoom:                 Initial zoom level override.
        dry_run:              When ``True``, return the audit dict without rendering
                              (no ``displayHTML``, no HTML string).
        debug_mode:           ``[vizx]`` status verbosity: ``0`` silent (no status
                              lines; genuine fallback warnings still fire), ``1``
                              (default) concise notes (audit verdict, cap-raise),
                              ``2`` adds diagnostics (per-layer sizes, display
                              channel, budget math, chosen emphasis values).
        emphasis:             ``"data"`` styles the data layer to pop
                              against the full-strength basemap (firmer fill,
                              contrasting dark outline, bumped line width, full
                              raster opacity); ``"blend"`` (default) reproduces the prior
                              soft composite. Explicit per-layer style kwargs
                              (``color``/``opacity``/``width``) always override.
        style:                ``"light"``, ``"dark"`` or a
                              :class:`~databricks.labs.gbx.vizx.Style`: opts in to a named
                              look that matches the same ``style`` in ``plot_static``. It
                              sets the basemap, the layer colours, fills, edges, the legend,
                              a scale bar and zoom buttons, and opens a map with no
                              ``center`` or ``zoom`` framed on its vector and grid layers.
                              Explicit layer settings and ``basemap`` win. It supersedes
                              ``emphasis``. ``None`` (default) leaves every default as it was.

    Returns:
        ``dry_run=True``: the audit dict (see :func:`audit_layers`).
        In a Databricks/IPython notebook: calls ``displayHTML`` and returns
        ``None``.  Outside a notebook (e.g. in tests): returns the HTML string
        so callers can assert on it.  On the static-fallback path: returns
        whatever ``plot_static`` returns.
    """
    from databricks.labs.gbx.vizx._layers import as_layers
    from databricks.labs.gbx.vizx._maplibre import (
        _MAPLIBRE_EMPHASIS,
        _emit,
        _resolve_embed_budget,
        _validate_emphasis,
        build_html,
        prepare_layers,
    )
    from databricks.labs.gbx.vizx._style import apply_style, get_style

    _validate_emphasis(emphasis)
    st = get_style(style)
    max_embed_mb = _resolve_embed_budget(max_embed_mb, set_cell_max_output)
    lyrs = as_layers(layers)
    if st is not None:
        lyrs = apply_style(lyrs, st)
    if basemap == "auto":
        basemap = st.basemap_interactive if st is not None else "carto-positron"
    _vals = _MAPLIBRE_EMPHASIS[emphasis]
    _emit(
        f"[vizx]   emphasis={emphasis}: fill-opacity={_vals['fill_opacity']}, "
        f"fill-outline-color={_vals['fill_outline_color']}, "
        f"line-width={_vals['line_width']}, raster-opacity={_vals['raster_opacity']}",
        level=2,
        debug_mode=debug_mode,
    )
    result = prepare_layers(
        lyrs,
        max_embed_mb=max_embed_mb,
        simplify_tiles_spec=simplify_tiles_spec,
        fallback=fallback,
        emphasis=emphasis,
    )

    # The one-line audit (level 1), then per-layer diagnostics (level 2).
    audit = result.get("audit", {})
    _emit(_format_audit_line(audit, max_embed_mb), level=1, debug_mode=debug_mode)
    if debug_mode >= 2:
        for entry in audit.get("layers", []):
            _emit(
                f"[vizx]   layer {entry.get('label', '?')}: "
                f"kind={entry.get('kind')} "
                f"embed={entry.get('embed_bytes', 0) / 1_048_576:.2f}MB",
                level=2,
                debug_mode=debug_mode,
            )
        _emit(
            f"[vizx]   budget={max_embed_mb}MB "
            f"total={audit.get('total_embed_bytes', 0) / 1_048_576:.2f}MB "
            f"fits={audit.get('fits')} verdict={audit.get('verdict')}",
            level=2,
            debug_mode=debug_mode,
        )

    if dry_run:
        return audit

    if result["mode"] == "interactive":
        if debug_mode >= 2:
            _emit(
                "[vizx]   display channel: "
                + (
                    "displayHTML"
                    if _notebook_display_html() is not None
                    else "IPython.display/none"
                ),
                level=2,
                debug_mode=debug_mode,
            )
        html = build_html(
            result["prepared"],
            basemap=basemap,
            center=center,
            zoom=zoom,
            emphasis=emphasis,
            style=st,
        )
        # Raise the Serverless cell-output cap to its max so a larger base64-embedded map
        # isn't truncated. Graceful no-op off Serverless. "auto" raises it only when this
        # page is over the budget the default cap holds: the magic clears the earlier
        # output of its cell, so a map that fits the default cap never triggers it.
        if _wants_cap_raise(set_cell_max_output, html) and _raise_cell_output_cap():
            _emit(
                "[vizx] raised the output cap for this map, which clears the earlier "
                "output of this cell. To keep it, run %set_cell_max_output_size_in_mb 20 "
                "in a cell above, and pass set_cell_max_output=False.",
                level=1,
                debug_mode=debug_mode,
            )
        # Attempt notebook display (Databricks displayHTML via IPython user ns).
        dh = _notebook_display_html()
        if dh is not None:
            dh(html)
            return None
        # IPython.display fallback (standard Jupyter).
        try:
            from IPython.display import HTML, display

            display(HTML(html))
            return None
        except Exception:  # noqa: BLE001 — no IPython; return string for tests
            pass
        return html

    # mode == "static": delegate to plot_static.
    # result["warnings"] were already warn()'d inside prepare_layers; don't re-warn.
    from databricks.labs.gbx.vizx._static_map import plot_static

    return plot_static(
        result["prepared"], emphasis=emphasis, debug_mode=debug_mode, style=st
    )
