"""Named map styles: presets, palettes, choropleth_layer and the styled render paths."""

import builtins
import dataclasses
import json
import re

import matplotlib

matplotlib.use("Agg")

import geopandas as gpd  # noqa: E402
import pytest  # noqa: E402
from shapely.geometry import LineString, Point, box  # noqa: E402

import databricks.labs.gbx.vizx as vizx  # noqa: E402
from databricks.labs.gbx.vizx._interactive import plot_interactive  # noqa: E402
from databricks.labs.gbx.vizx._layers import (  # noqa: E402
    choropleth_layer,
    vector_layer,
)
from databricks.labs.gbx.vizx._static_map import plot_static  # noqa: E402
from databricks.labs.gbx.vizx._style import (  # noqa: E402
    DARK,
    LIGHT,
    STYLES,
    apply_style,
    class_edges,
    class_hexes,
    get_style,
)

HEX = re.compile(r"^#[0-9a-f]{6}$")


def _cells(values):
    geoms = [box(i * 0.01, 0, (i + 1) * 0.01, 0.01) for i in range(len(values))]
    return gpd.GeoDataFrame({"n": values}, geometry=geoms, crs="EPSG:4326")


def _points(n=5):
    return gpd.GeoDataFrame(
        geometry=[Point(0.001 * i, 0.002 * i) for i in range(n)], crs="EPSG:4326"
    )


def _html(monkeypatch, layers, **kw):
    import databricks.labs.gbx.vizx._interactive as itx

    monkeypatch.setattr(itx, "_notebook_display_html", lambda: None)
    real_import = builtins.__import__

    def _no_display(name, *a, **k):
        if name == "IPython.display":
            raise ImportError("off for test")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", _no_display)
    return plot_interactive(layers, debug_mode=0, **kw)


# --- presets and palettes ---------------------------------------------------


def test_presets_and_exports():
    assert set(STYLES) == {"light", "dark"}
    for name in (
        "Style",
        "STYLES",
        "get_style",
        "apply_style",
        "choropleth_layer",
        "PALETTE_LIGHT",
        "PALETTE_DARK",
        "SEQUENTIAL_LIGHT",
        "SEQUENTIAL_DARK",
    ):
        assert hasattr(vizx, name) and name in vizx.__all__, name


@pytest.mark.parametrize("style", [LIGHT, DARK])
def test_palettes_are_eight_distinct_hex_hues_and_ramps_run_one_way(style):
    assert len(style.categorical) == 8 and len(set(style.categorical)) == 8
    assert all(HEX.match(c) for c in style.categorical)
    for hue, ramp in style.sequential.items():
        assert len(ramp) == 6 and all(HEX.match(c) for c in ramp), hue
        lum = [
            sum(
                int(c[i : i + 2], 16) * w
                for i, w in ((1, 0.2126), (3, 0.7152), (5, 0.0722))
            )
            for c in ramp
        ]
        # light preset: light to dark; dark preset: dim to bright (more reads brighter)
        assert lum == sorted(lum, reverse=(style.mode == "light")), hue


def test_get_style_resolves_names_and_passes_styles_through():
    assert get_style(None) is None
    assert get_style("dark") is DARK
    assert get_style(LIGHT) is LIGHT
    with pytest.raises(ValueError, match="Fix: use one of"):
        get_style("sepia")
    with pytest.raises(TypeError):
        get_style(3)


def test_colors_are_in_order_and_never_cycled():
    assert LIGHT.colors(3) == list(LIGHT.categorical[:3])
    assert LIGHT.category_colors(["a", "b", "a"]) == {
        "a": LIGHT.categorical[0],
        "b": LIGHT.categorical[1],
    }
    with pytest.raises(ValueError, match="never cycled"):
        LIGHT.colors(9)


def test_a_style_can_be_tuned_with_replace():
    tuned = dataclasses.replace(LIGHT, fill_alpha=0.4)
    assert tuned.fill_alpha == 0.4 and LIGHT.fill_alpha != 0.4


def test_cmap_is_registered_once_under_a_stable_name():
    name = LIGHT.cmap("orange")
    assert name == "gbx_light_orange"
    assert matplotlib.colormaps[name](0.0)[:3] != matplotlib.colormaps[name](1.0)[:3]
    assert LIGHT.cmap("orange") == name
    with pytest.raises(ValueError, match="no sequential hue"):
        LIGHT.cmap("green")


# --- apply_style -------------------------------------------------------------


def test_apply_style_assigns_hues_to_flat_layers_in_order_and_keeps_explicit_ones():
    a, b, c = _points(), _points(), _cells([1, 2])
    layers = [
        vector_layer(a),
        vector_layer(b, color="#123456"),
        vector_layer(c, column="n", cmap="viridis"),
        vector_layer(_points()),
    ]
    out = apply_style(layers, "light")
    assert out[0].color == LIGHT.categorical[0]
    assert out[1].color == "#123456"
    assert out[2].color is None
    assert out[3].color == LIGHT.categorical[1]
    assert all(lyr.theme is LIGHT for lyr in out)
    assert layers[0].color is None and layers[0].theme is None  # the input is untouched


def test_apply_style_without_a_style_returns_the_layers():
    layers = [vector_layer(_points())]
    assert apply_style(layers, None) == layers


# --- choropleth_layer / classes ---------------------------------------------


def test_choropleth_layer_uses_the_style_ramp_and_quantile_scale():
    lyr = choropleth_layer(_cells([1, 2, 3]), "n", style="dark", hue="orange")
    assert lyr.cmap == "gbx_dark_orange" and lyr.scale == "quantile"
    assert lyr.label == "n"
    assert (
        choropleth_layer(_cells([1]), "n", style="light", scale="linear").scale
        == "linear"
    )
    with pytest.raises(ValueError, match="scale must be"):
        choropleth_layer(_cells([1]), "n", style="light", scale="log")
    with pytest.raises(ValueError, match="style= is required"):
        choropleth_layer(_cells([1]), "n", style=None)


def test_class_edges_split_into_equal_counts_and_merge_ties():
    edges = class_edges(list(range(100)), 4)
    assert edges[0] == 0 and edges[-1] == 99 and len(edges) == 5
    zeros = class_edges([0] * 50 + [1, 2, 3, 4, 5, 6, 7, 8, 9, 10], 6)
    assert len(zeros) < 7 and zeros == sorted(set(zeros))
    assert class_edges([5, 5, 5], 6) is None
    assert class_edges([], 6) is None


def test_class_hexes_span_the_ramp_ends():
    hexes = class_hexes(LIGHT.cmap("blue"), 6)
    assert hexes[0] == LIGHT.sequential["blue"][0]
    assert hexes[-1] == LIGHT.sequential["blue"][-1]
    assert len(class_hexes(LIGHT.cmap("blue"), 1)) == 1


# --- static ----------------------------------------------------------------


def test_static_style_draws_flat_layers_in_palette_order_with_a_legend_and_scale_bar():
    import matplotlib.pyplot as plt

    ax = plot_static(
        [
            vector_layer(_cells([1, 2]), label="cells"),
            vector_layer(_points(), label="places"),
        ],
        style="light",
        basemap=False,
        title="T",
    )
    assert ax.get_title(loc="left") == "T"
    legend = ax.get_legend()
    assert [t.get_text() for t in legend.get_texts()] == ["cells", "places"]
    assert any("km" in t.get_text() or " m" in t.get_text() for t in ax.texts)
    face = ax.collections[0].get_facecolor()[0]
    assert face[:3] == pytest.approx(
        matplotlib.colors.to_rgb(LIGHT.categorical[0]), abs=1e-6
    )
    plt.close(ax.figure)


def test_static_style_pads_the_extent_and_sets_dpi_and_surface():
    import matplotlib.pyplot as plt

    pts = _points()
    plain = plot_static([vector_layer(pts)], basemap=False)
    x0, x1 = plain.get_xlim()
    styled = plot_static([vector_layer(pts)], style="light", basemap=False, pad=0.1)
    s0, s1 = styled.get_xlim()
    assert (s1 - s0) > (x1 - x0)
    assert styled.figure.get_dpi() == LIGHT.dpi
    assert styled.figure.get_facecolor()[:3] == pytest.approx(
        matplotlib.colors.to_rgb(LIGHT.surface), abs=1e-6
    )
    plt.close("all")


def test_static_style_choropleth_uses_quantile_classes_and_a_colorbar():
    import matplotlib.pyplot as plt

    values = [1, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 3000]
    ax = plot_static(
        [choropleth_layer(_cells(values), "n", style="light", label="places")],
        style="light",
        basemap=False,
    )
    bars = [a for a in ax.figure.axes if a.get_label() == "<colorbar>"]
    assert len(bars) == 1
    assert bars[0].get_xlabel() == "places"
    plt.close(ax.figure)


def test_static_style_honours_scale_bar_false_and_legend_false():
    import matplotlib.pyplot as plt

    ax = plot_static(
        [vector_layer(_points(), label="p")],
        style="dark",
        basemap=False,
        scale_bar=False,
        legend=False,
    )
    assert ax.get_legend() is None and not ax.texts
    plt.close(ax.figure)


def test_static_style_wraps_a_bare_frame():
    import matplotlib.pyplot as plt

    ax = plot_static(_cells([1, 2, 3]), column="n", style="light", basemap=False)
    assert ax is not None
    plt.close(ax.figure)


def test_static_without_style_is_unchanged_by_the_new_arguments():
    import matplotlib.pyplot as plt

    ax = plot_static([vector_layer(_points())], basemap=False)
    assert ax.get_legend() is None and not ax.texts
    assert ax.figure.get_dpi() == matplotlib.rcParams["figure.dpi"]
    plt.close(ax.figure)


def test_basemap_presets_resolve_the_canvases(monkeypatch):
    from databricks.labs.gbx.vizx import _basemap

    monkeypatch.setattr(_basemap, "_BASEMAP_PRESETS", None)
    light = _basemap._resolve_basemap_source("gray")
    dark = _basemap._resolve_basemap_source("dark-gray")
    assert "Light_Gray" in light.build_url() or "gray" in light.build_url().lower()
    assert "World_Dark_Gray_Base" in dark.build_url()
    assert (
        "World_Dark_Gray_Reference"
        in _basemap._resolve_reference_source("dark-gray").build_url()
    )
    assert _basemap._resolve_reference_source("imagery") is None
    assert _basemap._resolve_reference_source(object()) is None


# --- interactive -----------------------------------------------------------


def test_interactive_style_sets_basemap_paint_controls_and_legend(monkeypatch):
    layers = [
        vector_layer(_cells([1, 2]), label="cells"),
        vector_layer(_points(), label="places"),
    ]
    light = _html(monkeypatch, layers, style="light")
    assert "positron-gl-style" in light and "ScaleControl" in light
    assert LIGHT.categorical[0] in light and LIGHT.categorical[1] in light
    assert "cells" in light and "places" in light
    dark = _html(monkeypatch, layers, style="dark")
    assert "dark-matter-gl-style" in dark
    assert DARK.categorical[0] in dark and DARK.surface in dark


def test_interactive_explicit_basemap_beats_the_style(monkeypatch):
    html = _html(
        monkeypatch,
        [vector_layer(_points())],
        style="dark",
        basemap="carto-voyager",
    )
    assert "voyager-gl-style" in html and "dark-matter" not in html


def test_interactive_without_style_is_unchanged(monkeypatch):
    html = _html(monkeypatch, [vector_layer(_points())])
    assert "positron-gl-style" in html
    assert "ScaleControl" not in html and "NavigationControl" not in html
    assert "center: [-122.43, 37.77]" in html


def test_interactive_style_fits_the_view_to_the_data(monkeypatch):
    pts = gpd.GeoDataFrame(
        geometry=[Point(-77.1, 38.8), Point(-76.9, 39.0)], crs="EPSG:4326"
    )
    html = _html(monkeypatch, [vector_layer(pts)], style="light")
    m = re.search(r"jumpTo\(\{ center: \[([-\d.]+), ([-\d.]+)\], zoom: ([\d.]+)", html)
    assert m, "no framed view"
    assert float(m.group(1)) == pytest.approx(-77.0, abs=1e-6)
    assert float(m.group(2)) == pytest.approx(38.9, abs=1e-6)
    assert 8.0 < float(m.group(3)) < 12.0


def test_interactive_explicit_center_beats_the_fit(monkeypatch):
    html = _html(
        monkeypatch, [vector_layer(_points())], style="light", center=[1, 2], zoom=5
    )
    assert "center: [1, 2], zoom: 5" in html


def test_interactive_choropleth_uses_the_same_classes_as_static(monkeypatch):
    values = [1, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 3000]
    html = _html(
        monkeypatch,
        [choropleth_layer(_cells(values), "n", style="light", hue="orange")],
        style="light",
    )
    colors = set(re.findall(r'"_gbx_color": "(#[0-9a-f]{6})"', html))
    assert colors <= set(LIGHT.sequential["orange"])
    assert len(colors) == LIGHT.classes
    payload = json.loads(
        re.search(r"const overlay = (\{.*?\});\n", html, re.S).group(1)
    )
    assert payload["sources"]


def test_interactive_category_colors_colour_the_features(monkeypatch):
    gdf = _cells([1, 2])
    gdf["kind"] = ["a", "b"]
    html = _html(
        monkeypatch,
        [
            vector_layer(
                gdf, column="kind", category_colors={"a": "#112233", "b": "#445566"}
            )
        ],
    )
    assert "#112233" in html and "#445566" in html


def test_interactive_line_layers_are_round_and_use_the_style_width(monkeypatch):
    gdf = gpd.GeoDataFrame(geometry=[LineString([(0, 0), (0.1, 0.1)])], crs="EPSG:4326")
    html = _html(monkeypatch, [vector_layer(gdf, color="#abcdef")], style="light")
    assert '"line-cap": "round"' in html
    assert f'"line-width": {LIGHT.line_width}' in html
