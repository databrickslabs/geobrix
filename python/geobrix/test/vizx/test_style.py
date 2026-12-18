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


# --- defaults of an unstyled map ---------------------------------------------


def _record_basemaps(monkeypatch):
    """Replace the tile fetches with recorders; return the list of sources asked for."""
    import contextily as cx
    import numpy as np

    asked = []

    def fake_add(ax, source=None, **kw):
        asked.append(("canvas", source))

    def fake_bounds(*a, source=None, **kw):
        asked.append(("labels", source))
        return np.zeros((4, 4, 4), dtype="uint8"), (0, 1, 0, 1)

    monkeypatch.setattr(cx, "add_basemap", fake_add)
    monkeypatch.setattr(cx, "bounds2img", fake_bounds)
    return asked


def _url(source):
    return source.build_url()


def test_default_static_basemap_is_the_grey_canvas_with_place_names(monkeypatch):
    import matplotlib.pyplot as plt

    asked = _record_basemaps(monkeypatch)
    ax = plot_static([vector_layer(_points())])
    kinds = [k for k, _ in asked]
    assert kinds == ["canvas", "labels"]
    assert "Light_Gray_Base" in _url(asked[0][1]) or "Gray" in _url(asked[0][1])
    assert "Light_Gray_Reference" in _url(asked[1][1])
    plt.close(ax.figure)


def test_default_basemap_also_applies_to_a_bare_frame(monkeypatch):
    import matplotlib.pyplot as plt

    asked = _record_basemaps(monkeypatch)
    ax = plot_static(_cells([1, 2, 3]), column="n")
    assert asked and "Gray" in _url(asked[0][1])
    plt.close(ax.figure)


def test_classic_keeps_the_street_map_and_the_old_look(monkeypatch):
    import matplotlib.pyplot as plt

    asked = _record_basemaps(monkeypatch)
    ax = plot_static([vector_layer(_points(), label="p")], style="classic")
    assert [k for k, _ in asked] == ["canvas"]
    assert "World_Street_Map" in _url(asked[0][1])
    assert ax.get_legend() is None and not ax.texts
    assert ax.figure.get_dpi() == matplotlib.rcParams["figure.dpi"]
    plt.close(ax.figure)


def test_an_explicit_basemap_source_beats_the_default(monkeypatch):
    import matplotlib.pyplot as plt

    asked = _record_basemaps(monkeypatch)
    ax = plot_static([vector_layer(_points())], basemap_source="topo")
    assert [k for k, _ in asked] == ["canvas"]
    assert "World_Topo_Map" in _url(asked[0][1])
    plt.close(ax.figure)


def test_basemap_false_fetches_nothing(monkeypatch):
    import matplotlib.pyplot as plt

    asked = _record_basemaps(monkeypatch)
    ax = plot_static([vector_layer(_points())], basemap=False)
    assert asked == []
    plt.close(ax.figure)


def test_classic_is_not_a_style():
    assert get_style("classic") is None


def test_interactive_classic_matches_no_style(monkeypatch):
    layers = [vector_layer(_points())]
    html = _html(monkeypatch, layers, style="classic")
    assert "positron-gl-style" in html and "ScaleControl" not in html


# --- styled overlays, columns and edges --------------------------------------


def test_a_styled_overlay_call_keeps_the_title_extent_and_scale_bar_of_the_map_below():
    import matplotlib.pyplot as plt

    base = plot_static(
        _cells([1, 2, 3]), column="n", style="light", basemap=False, title="Base"
    )
    before = base.get_xlim()
    n_texts = len(base.texts)
    box_gdf = gpd.GeoDataFrame(geometry=[box(0, 0, 0.03, 0.01)], crs="EPSG:4326")
    plot_static(
        box_gdf, ax=base, fill=False, edgecolor="#ff0000", basemap=False, style="light"
    )
    assert base.get_title(loc="left") == "Base"
    assert base.get_xlim() == before
    assert len(base.texts) == n_texts
    colors = [
        tuple(c.get_edgecolor()[0][:3])
        for c in base.collections
        if len(c.get_edgecolor())
    ]
    assert (1.0, 0.0, 0.0) in [tuple(round(v, 3) for v in c) for c in colors]
    plt.close(base.figure)


def test_styled_points_coloured_by_a_number_use_the_ramp_and_a_colour_bar():
    import matplotlib.pyplot as plt

    pts = _points(8)
    pts["v"] = range(8)
    ax = plot_static(
        [vector_layer(pts, column="v", cmap="viridis")], style="light", basemap=False
    )
    assert [a for a in ax.figure.axes if a.get_label() == "<colorbar>"]
    plt.close(ax.figure)


def test_styled_text_column_takes_the_palette_in_order_of_appearance():
    import matplotlib.pyplot as plt

    gdf = _cells([1, 2, 3])
    gdf["kind"] = ["b", "a", "b"]
    ax = plot_static(
        [vector_layer(gdf, column="kind", label="kind")], style="light", basemap=False
    )
    labels = [t.get_text() for t in ax.get_legend().get_texts()]
    assert labels == ["b", "a"]
    handles = ax.get_legend().legend_handles
    assert matplotlib.colors.to_hex(handles[0].get_edgecolor()) == LIGHT.categorical[0]
    assert matplotlib.colors.to_hex(handles[1].get_edgecolor()) == LIGHT.categorical[1]
    plt.close(ax.figure)


def test_layer_edgecolor_sets_the_edge_of_a_styled_polygon_layer(monkeypatch):
    html = _html(
        monkeypatch,
        [vector_layer(_cells([1]), color="#112233", edgecolor="#abcdef")],
        style="light",
    )
    assert '"line-color": "#abcdef"' in html


def test_interactive_text_column_takes_the_palette(monkeypatch):
    gdf = _cells([1, 2])
    gdf["kind"] = ["x", "y"]
    html = _html(monkeypatch, [vector_layer(gdf, column="kind")], style="light")
    assert LIGHT.categorical[0] in html and LIGHT.categorical[1] in html


# --- the output cap, rounding and default colours ----------------------------


def test_cap_is_raised_only_when_the_page_is_over_the_default_budget(monkeypatch):
    import databricks.labs.gbx.vizx._interactive as itx

    small = "x" * 1000
    big = "x" * (4 * 1_048_576)
    assert itx._wants_cap_raise("auto", small) is False
    assert itx._wants_cap_raise("auto", big) is True
    assert itx._wants_cap_raise(True, small) is True
    assert itx._wants_cap_raise(False, big) is False


def test_a_map_that_fits_the_default_cap_never_runs_the_cap_magic(monkeypatch):
    import databricks.labs.gbx.vizx._interactive as itx

    calls = []
    monkeypatch.setattr(itx, "_raise_cell_output_cap", lambda: calls.append(1) or True)
    _html(monkeypatch, [vector_layer(_points())], style="light")
    assert calls == []
    _html(monkeypatch, [vector_layer(_points())], set_cell_max_output=True)
    assert calls == [1]


def test_a_large_map_raises_the_cap_once_and_says_what_it_clears(monkeypatch, capsys):
    import databricks.labs.gbx.vizx._interactive as itx

    calls = []
    monkeypatch.setattr(itx, "_raise_cell_output_cap", lambda: calls.append(1) or True)
    monkeypatch.setattr(itx, "_wants_cap_raise", lambda setting, html: True)
    monkeypatch.setattr(itx, "_notebook_display_html", lambda: None)
    plot_interactive([vector_layer(_points())])
    assert calls == [1]
    assert "clears the earlier output" in capsys.readouterr().out


def test_interactive_coordinates_are_rounded_to_about_ten_centimetres(monkeypatch):
    pts = gpd.GeoDataFrame(
        geometry=[Point(-77.0123456789012, 38.9123456789012)], crs="EPSG:4326"
    )
    html = _html(monkeypatch, [vector_layer(pts)])
    assert "-77.012346" in html and "-77.0123456789" not in html


def test_unstyled_layers_take_the_first_palette_hue_on_both_maps(monkeypatch):
    import matplotlib.pyplot as plt

    first = LIGHT.categorical[0]
    html = _html(monkeypatch, [vector_layer(_cells([1])), vector_layer(_points())])
    assert html.count(first) >= 3 and "#3388ff" not in html and "#e04e2a" not in html
    ax = plot_static([vector_layer(_cells([1, 2]))], basemap=False, style="classic")
    face = ax.collections[0].get_facecolor()[0][:3]
    assert matplotlib.colors.to_hex(face) == first
    plt.close(ax.figure)
    ax = plot_static(_points(), basemap=False, style="classic")
    assert matplotlib.colors.to_hex(ax.collections[0].get_facecolor()[0][:3]) == first
    plt.close(ax.figure)


def test_static_quantile_scale_draws_classes_without_a_style():
    import matplotlib.pyplot as plt

    values = [1, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 3000]
    gdf = _cells(values)
    classed = plot_static(
        [vector_layer(gdf, column="n", cmap="viridis", scale="quantile")], basemap=False
    )
    linear = plot_static([vector_layer(gdf, column="n", cmap="viridis")], basemap=False)
    norm_q = classed.collections[0].norm
    assert type(norm_q).__name__ == "BoundaryNorm" and len(norm_q.boundaries) > 3
    assert type(linear.collections[0].norm).__name__ == "Normalize"
    # a skewed column: the high class does not swallow the rest
    assert max(norm_q.boundaries[:-1]) < 3000
    plt.close("all")


# --- framing: aspect-fit figure, wrapped title, labels, scale bar, inset -------


def _strip(width_deg, height_deg, n=4):
    geoms = [
        box(0, i * height_deg / n, width_deg, (i + 1) * height_deg / n)
        for i in range(n)
    ]
    return gpd.GeoDataFrame({"n": range(n)}, geometry=geoms, crs="EPSG:4326")


def test_a_styled_figure_follows_the_extent_aspect():
    import matplotlib.pyplot as plt

    tall = plot_static([vector_layer(_strip(0.1, 0.8))], style="light", basemap=False)
    wide = plot_static([vector_layer(_strip(0.8, 0.1))], style="light", basemap=False)
    square = plot_static(
        [vector_layer(_strip(0.1, 0.8))], style="light", basemap=False, fit_aspect=False
    )
    tw, th = tall.figure.get_size_inches()
    ww, wh = wide.figure.get_size_inches()
    assert tw < th * 0.5 and ww > wh * 1.4
    assert tuple(square.figure.get_size_inches()) == (10, 10)
    plt.close("all")


def test_a_long_title_wraps_to_the_width_of_a_narrow_map():
    import matplotlib.pyplot as plt

    ax = plot_static(
        [vector_layer(_strip(0.1, 0.8))],
        style="light",
        basemap=False,
        title="Row groups of the part files that meet the metro box",
    )
    assert "\n" in ax.get_title(loc="left")
    plt.close(ax.figure)


def test_place_names_are_drawn_under_the_data_at_the_styles_opacity(monkeypatch):
    import matplotlib.pyplot as plt

    _record_basemaps(monkeypatch)
    ax = plot_static([vector_layer(_points())], style="light")
    imgs = [i for i in ax.images if i.get_zorder() == 1.8]
    assert len(imgs) == 1 and imgs[0].get_alpha() == LIGHT.label_alpha
    assert imgs[0].get_zorder() < min(c.get_zorder() for c in ax.collections)
    plt.close(ax.figure)
    ax = plot_static([vector_layer(_points())], style="dark")
    assert [i.get_alpha() for i in ax.images if i.get_zorder() == 1.8] == [
        DARK.label_alpha
    ]
    plt.close(ax.figure)


def test_the_scale_bar_sits_on_a_box_in_the_surface_colour():
    import matplotlib.pyplot as plt
    from matplotlib.patches import FancyBboxPatch

    ax = plot_static([vector_layer(_points())], style="light", basemap=False)
    boxes = [p for p in ax.patches if isinstance(p, FancyBboxPatch)]
    assert len(boxes) == 1
    assert matplotlib.colors.to_hex(boxes[0].get_facecolor()) == LIGHT.surface
    assert boxes[0].get_zorder() > max(c.get_zorder() for c in ax.collections)
    plt.close(ax.figure)


def test_an_inset_zooms_a_small_area_and_leaves_the_map_extent_alone():
    import matplotlib.pyplot as plt

    layers = [
        vector_layer(_cells([1, 2, 3, 4]), label="cells"),
        vector_layer(_points()),
    ]
    plain = plot_static(layers, style="light", basemap=False)
    extent = (plain.get_xlim(), plain.get_ylim())
    plt.close(plain.figure)
    ax = plot_static(
        layers,
        style="light",
        basemap=False,
        inset={"bounds": (0.0, 0.0, 0.01, 0.01), "title": "Zoom", "loc": "upper right"},
    )
    assert len(ax.child_axes) == 1
    assert (ax.get_xlim(), ax.get_ylim()) == extent
    inset = ax.child_axes[0]
    assert any(t.get_text() == "Zoom" for t in inset.texts)
    x0, x1 = inset.get_xlim()
    assert 0 < (x1 - x0) < 2000  # about a kilometre of Web Mercator, not the whole map
    plt.close(ax.figure)


def test_an_inset_is_ignored_without_a_style():
    import matplotlib.pyplot as plt

    ax = plot_static(
        [vector_layer(_points())], basemap=False, inset={"bounds": (0, 0, 0.01, 0.01)}
    )
    assert len(ax.child_axes) == 0
    plt.close(ax.figure)
