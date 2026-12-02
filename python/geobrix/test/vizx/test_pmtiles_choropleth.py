"""plot_pmtiles / pmtiles_layer: a property-driven fill (column, cmap, vmin, vmax).

A vector archive used to draw one colour per source-layer, ``style=`` was accepted and
never read, and the static fallback had no ``column``. Each surface is covered:
the MapLibre layer, the static fallback and the refusals.
"""

import io
import warnings

import mapbox_vector_tile as mvt
import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import pytest
import shapely
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer

import databricks.labs.gbx.vizx._interactive as itx
import databricks.labs.gbx.vizx._maplibre as mlib
import databricks.labs.gbx.vizx._pmtiles as p
from databricks.labs.gbx.pyvx import _mvt
from databricks.labs.gbx.vizx._layers import pmtiles_layer

matplotlib.use("Agg")

_OPTS = {"extents": 4096, "y_coord_down": True}
_PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16


def _archive(tiles, tile_type=TileType.MVT):
    buf = io.BytesIO()
    w = Writer(buf)
    zs = [t[0] for t in tiles]
    header = {
        "tile_type": tile_type,
        "tile_compression": Compression.NONE,
        "internal_compression": Compression.GZIP,
        "min_zoom": min(zs),
        "max_zoom": max(zs),
        "min_lon_e7": int(-100 * 1e7),
        "min_lat_e7": int(30 * 1e7),
        "max_lon_e7": int(-90 * 1e7),
        "max_lat_e7": int(40 * 1e7),
        "center_zoom": min(zs),
        "center_lon_e7": int(-95 * 1e7),
        "center_lat_e7": int(35 * 1e7),
    }
    for z, x, y, payload in sorted(
        tiles, key=lambda t: zxy_to_tileid(t[0], t[1], t[2])
    ):
        w.write_tile(zxy_to_tileid(z, x, y), payload)
    w.finalize(header, {"name": "demo", "vector_layers": [{"id": "fields"}]})
    return buf.getvalue()


def _scored_tile(values, props_name="score"):
    """One tile holding a row of small squares, one per value."""
    feats = []
    for i, v in enumerate(values):
        x0 = 100 + 200 * i
        feats.append(
            {
                "geometry": shapely.box(x0, 1000, x0 + 150, 1150),
                "properties": {props_name: v, "id": i},
            }
        )
    return mvt.encode({"name": "fields", "features": feats}, default_options=_OPTS)


@pytest.fixture
def returns_html(monkeypatch):
    import builtins

    monkeypatch.setattr(itx, "_notebook_display_html", lambda: None)
    real_import = builtins.__import__

    def _no_ipython(name, *a, **kw):
        if name == "IPython.display":
            raise ImportError("disabled for test")
        return real_import(name, *a, **kw)

    monkeypatch.setattr(builtins, "__import__", _no_ipython)
    yield
    plt.close("all")


VALUES = [float(v) for v in range(1, 21)]  # 1..20, one tile at z6


@pytest.fixture
def scored():
    return _archive([(6, 10, 20, _scored_tile(VALUES))])


# --- the decode is the right way up -----------------------------------------------------


def test_a_decoded_tile_lands_where_it_was_encoded():
    z, x, y = 8, 64, 95
    minx, miny, maxx, maxy = _mvt._tile_bounds(z, x, y)
    g = shapely.box(
        minx + (maxx - minx) * 0.4,
        maxy - (maxy - miny) * 0.10,
        minx + (maxx - minx) * 0.6,
        maxy - (maxy - miny) * 0.05,
    )
    blob = _mvt.encode_layer(
        [{"geometry": _mvt._to_tile_local(g, z, x, y, 4096), "properties": {"v": 1}}],
        "L",
        4096,
    )
    ((back, props),) = p._decode_mvt_to_geoms(blob, z, x, y)
    assert props == {"v": 1}
    assert back.bounds == pytest.approx(g.bounds, abs=6e-4)


# --- the refusals ------------------------------------------------------------------------


def test_style_is_refused_not_ignored():
    with pytest.raises(ValueError, match=r"style.*column.*Fix:|Fix:.*column"):
        pmtiles_layer(b"PMTiles", style={"fill-color": "red"})


@pytest.mark.parametrize(
    "kw,msg",
    [
        ({"vmin": 0.0}, "column"),
        ({"cmap": "magma", "vmax": 1.0}, "column"),
        ({"column": "score", "color": "#ff0000"}, "color"),
        ({"column": "score", "vmin": 5.0, "vmax": 5.0}, "Fix:.*vmin"),
    ],
)
def test_a_colour_range_without_a_column_or_with_a_clash_is_refused(kw, msg):
    with pytest.raises(ValueError, match=msg):
        pmtiles_layer(b"PMTiles", **kw)


def test_an_unknown_column_is_refused_and_names_the_properties(scored):
    with pytest.raises(ValueError) as err:
        mlib.layer_to_sources_layers(pmtiles_layer(scored, column="nope"), 0)
    assert "nope" in str(err.value) and "score" in str(err.value)
    assert "Fix:" in str(err.value)


def test_a_raster_archive_takes_no_column():
    raster = _archive([(0, 0, 0, _PNG)], TileType.PNG)
    with pytest.raises(ValueError, match="raster"):
        mlib.layer_to_sources_layers(pmtiles_layer(raster, column="score"), 0)


def test_a_remote_archive_needs_an_explicit_range():
    with pytest.raises(ValueError, match="vmin"):
        mlib.layer_to_sources_layers(
            pmtiles_layer("https://example.com/a.pmtiles", column="score"), 0
        )
    # an explicit range needs no bytes
    _, layers, _ = mlib.layer_to_sources_layers(
        pmtiles_layer(
            "https://example.com/a.pmtiles", column="score", vmin=0.0, vmax=1.0
        ),
        0,
    )
    assert layers is not None


# --- the MapLibre layer ------------------------------------------------------------------


def _fill(layers):
    return next(lyr for lyr in layers if lyr["type"] == "fill")


def _stops(expr):
    """(value, colour) pairs of the interpolate expression inside a data-driven fill."""
    node = expr
    while node[0] != "interpolate":
        node = next(
            n
            for n in node
            if isinstance(n, list) and n and n[0] in ("interpolate", "case")
        )
        if node[0] == "case":
            node = next(n for n in node[2:] if isinstance(n, list))
    flat = node[3:]
    return list(zip(flat[0::2], flat[1::2]))


def test_the_fill_colour_follows_the_column_over_the_given_range(scored):
    src, layers, _ = mlib.layer_to_sources_layers(
        pmtiles_layer(scored, column="score", cmap="magma", vmin=0.0, vmax=100.0), 0
    )
    expr = _fill(layers)["paint"]["fill-color"]
    assert isinstance(expr, list)
    stops = _stops(expr)
    assert stops[0][0] == 0.0 and stops[-1][0] == 100.0 and len(stops) == 9
    cm = matplotlib.colormaps["magma"]
    assert stops[0][1] == matplotlib.colors.to_hex(cm(0.0))
    assert stops[-1][1] == matplotlib.colors.to_hex(cm(1.0))
    assert "score" in repr(expr)
    # a legend for the ramp
    lg = src["gbx0"]["_gbx_legend"]
    assert lg["vmin"] == 0.0 and lg["vmax"] == 100.0 and len(lg["stops"]) == 9


def test_the_default_range_is_the_2nd_to_98th_percentile_of_the_column(scored):
    _, layers, _ = mlib.layer_to_sources_layers(
        pmtiles_layer(scored, column="score"), 0
    )
    stops = _stops(_fill(layers)["paint"]["fill-color"])
    lo, hi = np.percentile(VALUES, [2, 98])
    assert stops[0][0] == pytest.approx(lo) and stops[-1][0] == pytest.approx(hi)


def test_a_missing_property_gets_a_neutral_colour(scored):
    _, layers, _ = mlib.layer_to_sources_layers(
        pmtiles_layer(scored, column="score", vmin=0.0, vmax=1.0), 0
    )
    expr = _fill(layers)["paint"]["fill-color"]
    assert expr[0] == "case" and expr[-1] == "#cccccc"


def test_outlines_follow_the_fill_so_no_flat_line_covers_the_ramp(scored):
    _, layers, _ = mlib.layer_to_sources_layers(
        pmtiles_layer(scored, column="score", vmin=0.0, vmax=1.0), 0
    )
    line = next(lyr for lyr in layers if lyr["type"] == "line")
    assert line["paint"]["line-color"] == _fill(layers)["paint"]["fill-color"]


def test_no_column_keeps_one_colour_per_source_layer(scored):
    _, layers, _ = mlib.layer_to_sources_layers(pmtiles_layer(scored), 0)
    assert isinstance(_fill(layers)["paint"]["fill-color"], str)


def test_plot_pmtiles_interactive_carries_the_ramp(scored, returns_html):
    html = p.plot_pmtiles(scored, column="score", vmin=0.0, vmax=100.0)
    assert isinstance(html, str) and "interpolate" in html and "score" in html


def test_a_budget_reduction_keeps_the_column():
    pyramid = _archive(
        [(5, 5, 10, _scored_tile(VALUES)), (6, 10, 20, _scored_tile(VALUES))]
    )
    layer = pmtiles_layer(pyramid, column="score", cmap="magma", vmin=0.0, vmax=9.0)
    reduced, changed = mlib._autofit_pmtiles_layer(layer, 1e-6)
    assert changed
    assert (reduced.column, reduced.cmap, reduced.vmin, reduced.vmax) == (
        "score",
        "magma",
        0.0,
        9.0,
    )


# --- the static fallback -----------------------------------------------------------------


def test_the_static_fallback_draws_the_column_with_the_given_range(
    scored, returns_html
):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ax = p.plot_pmtiles(
            scored, max_embed_mb=0, column="score", cmap="magma", vmin=2.0, vmax=9.0
        )
    coll = next(c for c in ax.collections if c.get_array() is not None)
    assert sorted(np.asarray(coll.get_array()).tolist()) == VALUES
    assert coll.get_clim() == (2.0, 9.0)
    assert coll.get_cmap().name == "magma"


def test_the_static_fallback_defaults_to_the_percentile_range(scored, returns_html):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ax = p.plot_pmtiles(scored, max_embed_mb=0, column="score")
    coll = next(c for c in ax.collections if c.get_array() is not None)
    lo, hi = np.percentile(VALUES, [2, 98])
    assert coll.get_clim() == pytest.approx((lo, hi))


def test_the_static_fallback_reads_the_finest_zoom_within_the_tile_budget(returns_html):
    # z6 holds one tile, z8 holds four: both are within budget, so z8 is drawn.
    tiles = [(6, 10, 20, _scored_tile([1.0]))] + [
        (8, 40 + i, 80 + j, _scored_tile([float(i + 2 * j + 10)]))
        for i in range(2)
        for j in range(2)
    ]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        ax = p.plot_pmtiles(_archive(tiles), max_embed_mb=0, column="score")
    coll = next(c for c in ax.collections if c.get_array() is not None)
    assert sorted(np.asarray(coll.get_array()).tolist()) == [10.0, 11.0, 12.0, 13.0]


def test_an_archive_with_no_tiles_is_refused_with_a_fix(monkeypatch):
    import databricks.labs.gbx.pmtiles._directory as directory

    monkeypatch.setattr(directory, "iter_tiles", lambda raw: iter(()))
    with pytest.raises(ValueError, match="Fix:"):
        p._decode_column(b"PMTiles", "score")
