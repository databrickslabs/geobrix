"""Named map styles for gbx.vizx: one preset drives the static and the interactive map.

A :class:`Style` holds everything that makes a map look consistent: the basemap for
each tier, the categorical palette, the sequential ramps, edge colours, line widths,
alpha, marker size, legend and text colours. Two presets ship: ``"light"`` and
``"dark"``. Pass one as ``style=`` to :func:`~databricks.labs.gbx.vizx.plot_static` and
:func:`~databricks.labs.gbx.vizx.plot_interactive` and the same layers look alike in
both. Without ``style=`` nothing changes: every default stays as it was.

The categorical palettes are the validated eight-hue set of the dataviz method, in a
fixed order that is never cycled. The sequential ramps are one-hue, six steps, light
to dark on the light preset and dim to bright on the dark one. Each was run through
the palette validator against the basemap's own surface colour (see ``_SURFACE_*``).
"""

from __future__ import annotations

import dataclasses
from dataclasses import dataclass, field
from typing import Optional, Sequence

# ---------------------------------------------------------------------------
# Palettes (validated; see the module docstring)
# ---------------------------------------------------------------------------

#: Categorical hues for the light preset: blue, orange, aqua, yellow, magenta,
#: green, violet, red. Assign in order; a ninth series is never a generated hue.
PALETTE_LIGHT: tuple = (
    "#2a78d6",
    "#eb6834",
    "#1baf7a",
    "#eda100",
    "#e87ba4",
    "#008300",
    "#6250d6",
    "#e34948",
)

#: The same eight hues stepped for a dark surface.
PALETTE_DARK: tuple = (
    "#3987e5",
    "#d95926",
    "#199e70",
    "#c98500",
    "#d55181",
    "#0ca30c",
    "#9085e9",
    "#e66767",
)

#: Six-step one-hue ramps for a light map, light to dark. The light end still
#: clears 2:1 against the light-gray basemap, so the lowest class stays visible.
SEQUENTIAL_LIGHT: dict = {
    "blue": ("#62a6fe", "#4591f2", "#307ddc", "#1869c6", "#0257ad", "#02468d"),
    "orange": ("#fd7845", "#e6632f", "#cf4f13", "#b43f01", "#973401", "#7b2901"),
}

#: Six-step one-hue ramps for a dark map, dim to bright (more reads brighter).
SEQUENTIAL_DARK: dict = {
    "blue": ("#1c6dc9", "#3886e4", "#53a0ff", "#85baff", "#b3d4fe", "#dfedfe"),
    "orange": ("#bb4001", "#d85825", "#f57242", "#ff9975", "#ffc0aa", "#fee5dc"),
}

# Surface colours the palettes were validated against (the basemap land colour; the
# dark preset dims its basemap so the surface is darker than the raw tile).
_SURFACE_LIGHT = "#ebebeb"
_SURFACE_DARK = "#323233"

_DIVERGING_NAMES = ("diverging",)


@dataclass(frozen=True)
class Style:
    """A named look for static and interactive maps.

    Attributes are plain values so a style can be copied with
    :func:`dataclasses.replace` to tune one setting, e.g.
    ``replace(LIGHT, fill_alpha=0.6)``.
    """

    name: str
    mode: str  # "light" | "dark"
    # Basemaps. ``basemap`` is a static preset name (see ``_basemap``); the interactive
    # one is a MapLibre style name.
    basemap: str
    basemap_interactive: str
    basemap_dim: float  # 0..1 black veil over the static basemap (dark preset only)
    # Ink.
    surface: str  # figure and legend background
    ink: str  # titles, the study-area frame
    ink_muted: str  # legend text, scale bar, attribution
    muted: str  # context: skipped or background outlines
    # Colours.
    categorical: tuple
    sequential: dict
    sequential_default: str = "blue"
    edge: str = "#ffffff"  # polygon edge of a data-coloured layer
    # Marks.
    fill_alpha: float = 0.78
    point_alpha: float = 0.85
    data_alpha: float = 0.95  # a fill coloured by a value keeps its ramp colours
    edge_width: float = 0.5  # polygon edge, in points
    line_width: float = 1.6  # lines and outlines
    frame_width: float = 2.2  # the study-area frame
    marker_size: float = 14.0  # static scatter size, points^2
    marker_radius: float = 3.5  # interactive circle radius, px
    marker_edge: str = "#ffffff"
    marker_edge_width: float = 0.5
    classes: int = 6  # quantile classes of a choropleth
    # Framing.
    pad: float = 0.04  # extent padding, as a fraction of the larger side
    dpi: int = 140
    title_size: float = 12.0
    scale_bar: bool = True
    fit_aspect: bool = True  # size a created figure to the extent's aspect
    label_alpha: float = 0.55  # place names of the basemap, under the data
    basemap_labels: bool = True
    extras: dict = field(default_factory=dict)

    # -- colours -------------------------------------------------------------
    def colors(self, n: int) -> list:
        """The first ``n`` categorical hues, in order. Never cycled."""
        if n > len(self.categorical):
            raise ValueError(
                f"Style {self.name!r}: {n} categories need more than its "
                f"{len(self.categorical)} hues, and hues are never cycled. "
                "Fix: fold the smallest categories into 'Other', or split the map "
                "into small multiples."
            )
        return list(self.categorical[:n])

    def category_colors(self, categories: Sequence) -> dict:
        """``{category: hex}`` for ``category_colors=``, assigned in the given order."""
        cats = list(dict.fromkeys(categories))
        return dict(zip(cats, self.colors(len(cats))))

    def ramp(self, hue: Optional[str] = None) -> tuple:
        """The sequential ramp for ``hue`` (``"blue"`` or ``"orange"``)."""
        hue = hue or self.sequential_default
        if hue not in self.sequential:
            raise ValueError(
                f"Style {self.name!r} has no sequential hue {hue!r}. "
                f"Fix: use one of {sorted(self.sequential)}."
            )
        return self.sequential[hue]

    def cmap(self, hue: Optional[str] = None) -> str:
        """Register (idempotently) and return the matplotlib colormap name of a ramp.

        The name is stable, ``gbx_<style>_<hue>``, so a ``Layer`` can carry it as its
        ``cmap`` string through both the static and the interactive renderer.
        """
        import matplotlib
        from matplotlib.colors import LinearSegmentedColormap

        hue = hue or self.sequential_default
        name = f"gbx_{self.name}_{hue}"
        if name not in matplotlib.colormaps:
            matplotlib.colormaps.register(
                LinearSegmentedColormap.from_list(name, list(self.ramp(hue))),
                name=name,
            )
        return name


LIGHT = Style(
    name="light",
    mode="light",
    basemap="gray",
    basemap_interactive="carto-positron",
    basemap_dim=0.0,
    surface="#ffffff",
    ink="#1b1b1a",
    ink_muted="#52514e",
    muted="#8c8b86",
    categorical=PALETTE_LIGHT,
    sequential=SEQUENTIAL_LIGHT,
    edge="#ffffff",
)

DARK = Style(
    name="dark",
    mode="dark",
    basemap="dark-gray",
    basemap_interactive="carto-dark-matter",
    basemap_dim=0.35,
    surface="#1a1a19",
    ink="#f0efec",
    ink_muted="#c3c2b7",
    muted="#9a9990",
    categorical=PALETTE_DARK,
    sequential=SEQUENTIAL_DARK,
    edge="#1a1a19",
    marker_edge="#1a1a19",
    fill_alpha=0.85,
    label_alpha=0.7,
)

#: The named presets: ``style="light"`` and ``style="dark"``.
STYLES: dict = {"light": LIGHT, "dark": DARK}


def get_style(style) -> Optional[Style]:
    """Resolve ``style`` to a :class:`Style`: ``None`` stays ``None``, a name is looked
    up in :data:`STYLES`, and a :class:`Style` passes through. ``"classic"`` is the look
    before styles existed, and resolves to ``None``."""
    if style is None or isinstance(style, Style):
        return style
    if isinstance(style, str):
        if style == "classic":
            return None
        if style in STYLES:
            return STYLES[style]
        raise ValueError(
            f"Unknown style {style!r}. Fix: use one of {sorted(STYLES)} or pass a "
            "Style (e.g. dataclasses.replace(LIGHT, fill_alpha=0.6))."
        )
    raise TypeError(
        f"style must be None, a preset name or a Style; got {type(style).__name__}."
    )


def _is_flat(layer) -> bool:
    """A layer drawn in one colour: no data column, no colour set, no category map."""
    return (
        layer.kind in ("vector", "grid", "point_cloud")
        and layer.color is None
        and layer.column is None
        and layer.category_colors is None
    )


def apply_style(layers, style) -> list:
    """Return copies of ``layers`` carrying ``style``.

    Each flat layer (no ``color``, ``column`` or ``category_colors``) takes the next
    categorical hue, in order. Explicit layer settings always win. The copies keep the
    caller's layers untouched, so one list can be drawn in two styles.
    """
    st = get_style(style)
    out = []
    flat = 0
    for lyr in layers:
        if st is None:
            out.append(lyr)
            continue
        changes = {"theme": st}
        if _is_flat(lyr):
            changes["color"] = st.colors(flat + 1)[flat]
            flat += 1
        out.append(dataclasses.replace(lyr, **changes))
    return out


def class_edges(values, classes: int) -> Optional[list]:
    """Quantile class edges of the finite ``values``: ``classes`` bins with about the
    same number of values each. Repeated edges (many equal values) merge, so the result
    may hold fewer bins. ``None`` when fewer than two distinct values remain, and then
    the caller shades on a linear ramp instead."""
    import numpy as np

    arr = np.asarray(list(values), dtype="float64")
    arr = arr[np.isfinite(arr)]
    if arr.size == 0:
        return None
    edges = np.unique(np.quantile(arr, np.linspace(0.0, 1.0, int(classes) + 1)))
    if len(edges) < 3:
        return None
    return [float(e) for e in edges]


def class_hexes(cmap_name: str, n: int) -> list:
    """``n`` colours spread over a colormap, the first and last at its two ends."""
    import matplotlib
    import matplotlib.colors as mcolors

    cmap = matplotlib.colormaps[cmap_name] if isinstance(cmap_name, str) else cmap_name
    if n == 1:
        return [mcolors.to_hex(cmap(0.5))]
    return [mcolors.to_hex(cmap(i / (n - 1))) for i in range(n)]
