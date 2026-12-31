"""pmtiles_series_layer: steps chosen, budget held, slider HTML, folder steps packed."""

import builtins
import datetime as dt
import io
import json
import os

import pytest

from databricks.labs.gbx.vizx import plot_interactive, pmtiles_series_layer

UTC = dt.timezone.utc


def _no_display(monkeypatch):
    """Both notebook display channels off, so plot_interactive returns the HTML string."""
    import databricks.labs.gbx.vizx._interactive as itx

    monkeypatch.setattr(itx, "_notebook_display_html", lambda: None)
    real_import = builtins.__import__

    def _no_ipython_display(name, *args, **kwargs):
        if name == "IPython.display":
            raise ImportError("IPython.display disabled for test")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _no_ipython_display)


def _html(layer, monkeypatch, **kw):
    _no_display(monkeypatch)
    out = plot_interactive(layer, **kw)
    assert isinstance(out, str), "the interactive map should be returned as HTML"
    return out


@pytest.fixture
def root(tmp_path):
    """A 30-step PMTiles series written with the series helpers (no Spark)."""
    from databricks.labs.gbx.tiles import _series as S

    from ..tiles.test_series_root import archive, settings  # the series test helpers

    s = settings(period="PT1H")
    touched = dict(
        archive(
            tmp_path, dt.datetime(2026, 6, 1, tzinfo=UTC) + dt.timedelta(hours=h), s
        )
        for h in range(30)
    )
    S.publish(str(tmp_path), s, base={"name": "msl"}, touched=touched)
    return tmp_path


@pytest.fixture
def folder_root(tmp_path):
    """A 3-step folder series (z/x/y tiles per step)."""
    from databricks.labs.gbx.tiles import _series as S

    from ..tiles.test_series_root import folder

    s = S.Settings(layout="folder", kind="utc", unit="hour", ext="png", period="PT1H")
    touched = dict(
        folder(
            str(tmp_path),
            dt.datetime(2026, 6, 1, tzinfo=UTC) + dt.timedelta(hours=h),
            s,
        )
        for h in range(3)
    )
    S.publish(str(tmp_path), s, base={"name": "msl"}, touched=touched)
    return tmp_path


def test_latest_max_steps(root):
    layer = pmtiles_series_layer(
        str(root), max_steps=6
    )  # the latest six of 30 hourly steps
    assert [t for t, _ in layer.data["steps"]] == [f"20260602T0{h}Z" for h in range(6)]


def test_chosen_steps_and_unknown_refused(root):
    layer = pmtiles_series_layer(str(root), steps=["20260601T00Z", "20260601T12Z"])
    assert [t for t, _ in layer.data["steps"]] == ["20260601T00Z", "20260601T12Z"]
    by_value = pmtiles_series_layer(str(root), steps=["2026-06-01T12:00:00Z"])
    assert [t for t, _ in by_value.data["steps"]] == ["20260601T12Z"]
    with pytest.raises(ValueError, match="20990101T00Z.*Fix:"):
        pmtiles_series_layer(str(root), steps=["20990101T00Z"])
    with pytest.raises(ValueError, match="steps= is empty.*Fix:"):
        pmtiles_series_layer(str(root), steps=[])


def test_chosen_steps_keep_time_order(root):
    layer = pmtiles_series_layer(str(root), steps=["20260601T12Z", "20260601T00Z"])
    assert [t for t, _ in layer.data["steps"]] == ["20260601T00Z", "20260601T12Z"]


def test_root_refusals_carry_a_fix(tmp_path, root):
    with pytest.raises(ValueError, match="no series.json or tilejson.json.*Fix:"):
        pmtiles_series_layer(str(tmp_path / "nowhere"))
    with pytest.raises(ValueError, match="max_steps.*Fix:"):
        pmtiles_series_layer(str(root), max_steps=0)
    with pytest.raises(ValueError, match="vmin.*Fix:"):
        pmtiles_series_layer(str(root), vmin=1)
    os.remove(root / "20260602T05Z.pmtiles")
    with pytest.raises(ValueError, match="20260602T05Z.*missing.*Fix:"):
        pmtiles_series_layer(str(root), max_steps=3)


def test_html_has_slider_and_one_source_per_step(root, monkeypatch):
    html = _html(pmtiles_series_layer(str(root), max_steps=4), monkeypatch)
    assert html.count('type="range"') == 1 and "2026-06-02T05:00:00Z" in html
    assert sum(1 for k in range(4) if f"_s{k}" in html) == 4  # four step sources
    assert "ipywidgets" not in html and "anywidget" not in html


def test_only_the_newest_step_starts_visible(root, monkeypatch):
    from databricks.labs.gbx.vizx._maplibre import layer_to_sources_layers

    sources, layers, eb, meta = layer_to_sources_layers(
        pmtiles_series_layer(str(root), max_steps=4), 0
    )
    assert [ly["layout"]["visibility"] for ly in layers] == ["none"] * 3 + ["visible"]
    assert list(sources) == [f"gbx0_s{k}" for k in range(4)]
    assert meta["series"]["shown"] == 4 and meta["series"]["total"] == 4
    assert meta["series"]["values"][-1] == "2026-06-02T05:00:00Z"
    assert eb > 0


def test_slider_block_is_plain_html_over_the_map(root, monkeypatch):
    html = _html(pmtiles_series_layer(str(root), max_steps=4), monkeypatch)
    assert (
        'class="gbx-series"' in html and "setLayoutProperty" in html and "_play" in html
    )
    assert 'value="3"' in html and 'max="3"' in html


def test_slider_sits_in_a_corner_the_legend_and_controls_leave_free(root, monkeypatch):
    """The legend is bottom-right, the scale bar bottom-left and the zoom control top-right: a map 500 px wide put the
    bottom-left slider (about 400 px) over the legend (rendered in a browser), so the slider takes the top-left.
    """
    import re

    html = _html(pmtiles_series_layer(str(root), max_steps=4, column=None), monkeypatch)
    style = re.search(r'class="gbx-series" style="([^"]*)"', html).group(1)
    assert "top:" in style and "left:" in style
    assert "bottom:" not in style and "right:" not in style


def test_budget_thins_steps_and_says_so(root, capsys):
    out = plot_interactive(
        pmtiles_series_layer(str(root), max_steps=30), dry_run=True, max_embed_mb=0.03
    )
    assert 0 < out["series_shown"] < 30 and out["series_total"] == 30
    assert (
        f"showing {out['series_shown']} of 30 steps, embed budget"
        in capsys.readouterr().out
    )


def test_roomy_budget_shows_every_step(root, capsys):
    out = plot_interactive(
        pmtiles_series_layer(str(root), max_steps=30), dry_run=True, max_embed_mb=3
    )
    assert (
        out["series_shown"] == out["series_total"] == 30 and out["verdict"] == "embed"
    )
    assert "embed budget" not in capsys.readouterr().out


def test_audit_layers_reports_series_shown(root):
    from databricks.labs.gbx.vizx import audit_layers

    audit = audit_layers([pmtiles_series_layer(str(root), max_steps=5)], max_embed_mb=3)
    assert audit["series_shown"] == audit["series_total"] == 5


@pytest.mark.filterwarnings("ignore:.*falling back to static render")
def test_a_budget_below_one_step_falls_back_to_static(root, monkeypatch):
    """The archives here hold a stub PNG, so the decode is stubbed; what is checked is the wiring."""
    from databricks.labs.gbx.vizx import _maplibre as ml
    from databricks.labs.gbx.vizx._layers import vector_layer

    decoded = []

    def fake_decode(layer):
        decoded.append(layer)
        return vector_layer(None)

    seen = {}
    import databricks.labs.gbx.vizx._static_map as sm

    monkeypatch.setattr(ml, "_decode_pmtiles_for_static", fake_decode)
    monkeypatch.setattr(
        sm, "plot_static", lambda layers, **kw: seen.setdefault("layers", layers)
    )
    with pytest.warns(UserWarning, match="newest step"):
        plot_interactive(
            pmtiles_series_layer(str(root), max_steps=3),
            max_embed_mb=0.001,
            debug_mode=0,
        )
    newest = (root / "20260602T05Z.pmtiles").read_bytes()
    assert [d.data for d in decoded] == [newest] and len(seen["layers"]) == 1


def test_folder_steps_are_packed_into_archives(folder_root, monkeypatch):
    from databricks.labs.gbx.pmtiles import pmtiles_info
    from databricks.labs.gbx.vizx._maplibre import _pack_folder

    layer = pmtiles_series_layer(str(folder_root))
    assert layer.data["folder"] and len(layer.data["steps"]) == 3
    raw = _pack_folder(layer.data["steps"][0][1])
    info = pmtiles_info(raw)
    assert info["tile_type"] == "png" and (info["min_zoom"], info["max_zoom"]) == (0, 0)
    html = _html(layer, monkeypatch)
    assert html.count('type="range"') == 1 and "_s2" in html


def test_a_tms_folder_is_packed_with_y_flipped(tmp_path):
    from databricks.labs.gbx.pmtiles._directory import iter_tiles
    from databricks.labs.gbx.vizx._maplibre import _pack_folder

    from ..tiles.test_series_root import PNG

    step = tmp_path / "step"
    (step / "1" / "0").mkdir(parents=True)
    (step / "1" / "0" / "0.png").write_bytes(PNG)  # TMS y=0 is the southern row
    (step / ".gbx-xyz.json").write_text(
        json.dumps({"scheme": "tms", "tile_type": "png"})
    )
    assert [k for k, _ in iter_tiles(_pack_folder(str(step)))] == [(1, 0, 1)]


def test_a_geojson_folder_is_refused_with_a_fix(tmp_path):
    from databricks.labs.gbx.vizx._maplibre import _pack_folder

    step = tmp_path / "step"
    (step / "0" / "0").mkdir(parents=True)
    (step / "0" / "0" / "0.geojson").write_text("{}")
    with pytest.raises(ValueError, match="geojson.*Fix:"):
        _pack_folder(str(step))


def test_a_zero_budget_asks_for_static_without_a_warning(root, monkeypatch):
    """max_embed_mb=0 is the caller choosing static: the series fallback stays quiet, like other layers."""
    import warnings

    from databricks.labs.gbx.vizx import _maplibre as ml
    from databricks.labs.gbx.vizx._layers import vector_layer

    monkeypatch.setattr(
        ml, "_decode_pmtiles_for_static", lambda layer: vector_layer(None)
    )
    res = ml.prepare_layers(
        [pmtiles_series_layer(str(root), max_steps=3)], max_embed_mb=0
    )
    assert res["mode"] == "static" and res["warnings"] == []
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        ml.prepare_layers(
            [pmtiles_series_layer(str(root), max_steps=3)], max_embed_mb=0
        )


def test_a_vector_series_shares_one_colour_range_and_one_legend(tmp_path):
    """A column-coloured MVT series: one range over every shown step, the legend drawn once."""
    import mapbox_vector_tile as mvt
    import numpy as np
    import shapely
    from pmtiles.tile import Compression, TileType, zxy_to_tileid
    from pmtiles.writer import Writer

    from databricks.labs.gbx.vizx._maplibre import layer_to_sources_layers

    steps = {
        "20260601T00Z": [1.0, 2.0, 3.0],
        "20260601T01Z": [10.0, 20.0, 30.0],
        "20260601T02Z": [100.0, 200.0, 300.0],
    }
    for tok, values in steps.items():
        feats = [
            {
                "geometry": shapely.box(100 + 200 * i, 1000, 250 + 200 * i, 1150),
                "properties": {"score": v},
            }
            for i, v in enumerate(values)
        ]
        tile = mvt.encode(
            {"name": "fields", "features": feats},
            default_options={"extents": 4096, "y_coord_down": True},
        )
        buf = io.BytesIO()
        w = Writer(buf)
        w.write_tile(zxy_to_tileid(0, 0, 0), tile)
        w.finalize(
            {
                "tile_type": TileType.MVT,
                "tile_compression": Compression.NONE,
                "internal_compression": Compression.GZIP,
                "min_zoom": 0,
                "max_zoom": 0,
                "min_lon_e7": int(-100 * 1e7),
                "min_lat_e7": int(30 * 1e7),
                "max_lon_e7": int(-90 * 1e7),
                "max_lat_e7": int(40 * 1e7),
                "center_zoom": 0,
                "center_lon_e7": int(-95 * 1e7),
                "center_lat_e7": int(35 * 1e7),
            },
            {"name": "demo", "vector_layers": [{"id": "fields"}]},
        )
        (tmp_path / f"{tok}.pmtiles").write_bytes(buf.getvalue())
    toks = list(steps)
    (tmp_path / "series.json").write_text(
        json.dumps(
            {
                "tilejson": "3.0.0",
                "time": {
                    "tokens": toks,
                    "values": [f"2026-06-01T0{h}:00:00Z" for h in range(len(toks))],
                },
            }
        )
    )
    layer = pmtiles_series_layer(str(tmp_path), column="score")
    sources, layers, _eb, meta = layer_to_sources_layers(layer, 0)
    assert meta["series"]["shown"] == 3
    legends = [s["_gbx_legend"] for s in sources.values() if "_gbx_legend" in s]
    assert len(legends) == 1
    lo, hi = np.percentile([v for vs in steps.values() for v in vs], [2, 98])
    assert legends[0]["vmin"] == pytest.approx(lo) and legends[0][
        "vmax"
    ] == pytest.approx(hi)
    fills = [ly["paint"]["fill-color"] for ly in layers if ly["type"] == "fill"]
    assert len(fills) == 3 and all(f == fills[0] for f in fills)


STOPS = [(950, "#5a0f82"), (980, "#b428a0"), (1000, "#4678dc"), (1020, "#e6f0fa")]


def test_a_raster_series_draws_one_legend_with_value_labels(root, monkeypatch):
    """Colour stops with value labels and a title: one legend on the map, whatever the number of steps (0.6.2)."""
    html = _html(
        pmtiles_series_layer(
            str(root),
            max_steps=4,
            legend_title="Mean sea level pressure (hPa)",
            legend_stops=STOPS,
        ),
        monkeypatch,
    )
    assert html.count("Mean sea level pressure (hPa)") == 1
    for text in ("950", "980", "1000", "1020"):
        assert f">{text}</span>" in html
    assert "#5a0f82" in html and "linear-gradient" in html


def test_the_legend_labels_sit_where_their_values_fall_on_the_bar(root, monkeypatch):
    from databricks.labs.gbx.vizx._maplibre import _legend_html

    html = _legend_html(
        [
            {
                "label": "hPa",
                "marks": [
                    {"pos": 0.0, "text": "950", "color": "#000000"},
                    {"pos": 30 / 70, "text": "980", "color": "#808080"},
                    {"pos": 1.0, "text": "1020", "color": "#ffffff"},
                ],
            }
        ]
    )
    assert "left:42.9%" in html and "#808080 42.9%" in html
    assert html.count("hPa") == 1


def test_a_legend_stop_may_carry_its_own_text(root):
    layer = pmtiles_series_layer(
        str(root),
        max_steps=2,
        legend_stops=[(0, "#000000", "low"), (1, "#ffffff", "high")],
    )
    assert [m["text"] for m in layer.legend["marks"]] == ["low", "high"]


def test_legend_refusals_carry_a_fix(root):
    with pytest.raises(ValueError, match="at least two.*Fix:"):
        pmtiles_series_layer(str(root), legend_stops=[(1, "#000000")])
    with pytest.raises(ValueError, match="ascending.*Fix:"):
        pmtiles_series_layer(str(root), legend_stops=[(2, "#000000"), (1, "#ffffff")])
    with pytest.raises(ValueError, match="legend_title.*legend_stops.*Fix:"):
        pmtiles_series_layer(str(root), legend_title="hPa")


def test_the_root_attribution_reaches_every_step_source(tmp_path, root, monkeypatch):
    """The credit in the root's metadata is the map's attribution (a data licence can require it)."""
    from databricks.labs.gbx.vizx._maplibre import layer_to_sources_layers

    doc = json.loads((root / "series.json").read_text())
    doc["attribution"] = "ERA5 (Copernicus C3S), via ARCO-ERA5 (Google)"
    (root / "series.json").write_text(json.dumps(doc))
    layer = pmtiles_series_layer(str(root), max_steps=3)
    sources, *_ = layer_to_sources_layers(layer, 0)
    assert len(sources) == 3 and all(
        s["attribution"] == "ERA5 (Copernicus C3S), via ARCO-ERA5 (Google)"
        for s in sources.values()
    )
    html = _html(layer, monkeypatch)
    assert "ERA5 (Copernicus C3S), via ARCO-ERA5 (Google)" in html


def test_the_legend_rises_over_a_long_credit_line_that_wraps(root, monkeypatch):
    """A credit line can wrap to two lines on a narrow map (rendered at 500 px): the legend leaves room for them."""
    import re

    plain = _html(
        pmtiles_series_layer(str(root), max_steps=2, legend_stops=STOPS), monkeypatch
    )
    doc = json.loads((root / "series.json").read_text())
    doc["attribution"] = "ERA5 (Copernicus C3S), via ARCO-ERA5 (Google)"
    (root / "series.json").write_text(json.dumps(doc))
    credited = _html(
        pmtiles_series_layer(str(root), max_steps=2, legend_stops=STOPS), monkeypatch
    )

    def bottom(html):
        return int(
            re.search(
                r"position:absolute;bottom:(\d+)px;[^\"]*z-index:2;background", html
            ).group(1)
        )

    assert bottom(plain) == 44 and bottom(credited) >= 66


def test_a_root_without_attribution_adds_none(root):
    from databricks.labs.gbx.vizx._maplibre import layer_to_sources_layers

    sources, *_ = layer_to_sources_layers(
        pmtiles_series_layer(str(root), max_steps=2), 0
    )
    assert all("attribution" not in s for s in sources.values())


def test_slider_gives_way_to_the_zoom_control_on_a_narrow_map(root, monkeypatch):
    """The zoom control is top-right: on a map about 400 px wide a 400 px slider met it (rendered in a browser). The
    block is capped to the map's width less the control, and the range input shrinks to fit.
    """
    import re

    html = _html(pmtiles_series_layer(str(root), max_steps=4, column=None), monkeypatch)
    style = re.search(r'class="gbx-series" style="([^"]*)"', html).group(1)
    assert "max-width:calc(100% - 70px)" in style
    rng = re.search(r'<input type="range"[^>]*style="([^"]*)"', html).group(1)
    assert "min-width" in rng and "flex" in rng
