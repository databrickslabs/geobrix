"""The cube viewer: level by budget, sliders per dimension, frame cap, warped frames, percentiles."""

import numpy as np
import pytest

pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx import vizx  # noqa: E402
from databricks.labs.gbx.vizx import _maplibre, _zarr_cube  # noqa: E402
from databricks.labs.gbx.zarr import gbx_zarr_pyramid  # noqa: E402


@pytest.fixture
def pyramid(spark_delta, tmp_path):
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=6)), out
    )
    return out


def _html(layers, **kw):
    """The page ``plot_interactive`` builds: ``prepare_layers`` then ``build_html``, at the budget
    its default call resolves (the raised cell cap's 6 MB)."""
    prepared = _maplibre.prepare_layers(layers, max_embed_mb=6, **kw)
    assert prepared["mode"] == "interactive"
    return _maplibre.build_html(prepared["prepared"])


def test_pick_level_is_the_finest_that_fits():
    levels = [("3", (768, 1024)), ("2", (512, 512)), ("1", (256, 256))]
    assert _zarr_cube.pick_level(levels, 6, 6 * 768 * 1024 * 4) == "3"
    assert _zarr_cube.pick_level(levels, 6, 6 * 512 * 512 * 4) == "2"
    assert _zarr_cube.pick_level(levels, 48, 1) == "1"  # the coarsest when nothing fits


def test_pick_level_does_not_depend_on_the_order_given():
    levels = [("1", (256, 256)), ("3", (768, 1024)), ("2", (512, 512))]
    assert _zarr_cube.pick_level(levels, 6, 6 * 512 * 512 * 4) == "2"


def test_layer_frames_and_a_time_slider(spark_delta, pyramid):
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    assert layer.kind == "zarr_cube" and layer.data.frames.shape[0] == 6
    assert layer.data.frames.dtype == np.float32
    assert [d["name"] for d in layer.data.dims] == ["time"]
    assert layer.data.dims[0]["role"] == "time"
    assert len(layer.data.dims[0]["values"]) == 6
    lo, hi = np.nanpercentile(layer.data.frames, [2, 98])
    assert (layer.vmin, layer.vmax) == pytest.approx((lo, hi))


def test_too_many_frames_is_refused(spark_delta, pyramid):
    with pytest.raises(ValueError, match="6 frames.*max_frames=4.*Fix:.*sel"):
        vizx.zarr_cube_layer(
            pyramid, "mean_sea_level_pressure", max_frames=4, spark=spark_delta
        )


def test_sel_pins_a_dimension(spark_delta, pyramid):
    layer = vizx.zarr_cube_layer(
        pyramid,
        "mean_sea_level_pressure",
        sel={"time": "2021-08-26T02"},
        spark=spark_delta,
    )
    assert layer.data.frames.shape[0] == 1 and layer.data.dims == []


def test_native_frames_are_warped_to_3857(spark_delta, tmp_path):
    out = str(tmp_path / "n.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=2)),
        out,
        tms="native",
    )
    layer = vizx.zarr_cube_layer(out, "mean_sea_level_pressure", spark=spark_delta)
    (w, n), _, (e, s), _ = layer.data.corners
    assert w == pytest.approx(-100.0, abs=0.3) and n == pytest.approx(35.0, abs=0.3)
    assert e == pytest.approx(-75.0, abs=0.3) and s == pytest.approx(15.0, abs=0.3)


def test_a_plain_store_and_several_sliders(spark_delta, tmp_path):
    layer = vizx.zarr_cube_layer(
        str(H.forecast_store(tmp_path / "f.zarr")), "t2m", spark=spark_delta
    )
    assert [d["role"] for d in layer.data.dims] == ["init", "lead"]
    assert layer.data.frames.shape[0] == 10
    # C order over the sliders: the lead runs fastest, and the values say which frame is which
    assert layer.data.frames[:, 0, 0].tolist() == list(range(10))
    assert layer.data.dims[1]["values"][:2] == ["PT0S", "PT6H"]


def test_the_html_embeds_values_and_fetches_nothing(spark_delta, pyramid):
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    html = _html([layer])
    assert "Float32Array" in html and "fetch(" not in html
    assert html.count('type="range"') == 1
    assert "_play" in html  # a play button on the time slider
    assert "mousemove" in html  # hover reads the value under the cursor
    # the map shows an image source that the script repaints, so nothing relies on a canvas texture
    assert '"type": "image"' in html and "updateImage" in html


def test_two_sliders_and_one_play_button(spark_delta, tmp_path):
    layer = vizx.zarr_cube_layer(
        str(H.forecast_store(tmp_path / "f.zarr")), "t2m", spark=spark_delta
    )
    html = _html([layer])
    assert html.count('type="range"') == 2
    assert html.count('type="button"') == 1  # on the init (time-role) slider only


def test_ascending_latitude_is_flipped_north_up(spark_delta, tmp_path):
    import zarr

    g = zarr.open_group(str(tmp_path / "a.zarr"), mode="w", zarr_format=3)
    for name, vals, units in (
        ("latitude", np.arange(4.0), "degrees_north"),
        ("longitude", np.arange(6.0), "degrees_east"),
    ):
        a = g.create_array(
            name,
            shape=vals.shape,
            chunks=vals.shape,
            dtype="f8",
            dimension_names=(name,),
            attributes={"units": units},
        )
        a[:] = vals
    v = g.create_array(
        "v",
        shape=(4, 6),
        chunks=(4, 6),
        dtype="f4",
        dimension_names=("latitude", "longitude"),
    )
    v[:] = np.arange(4, dtype="f4")[:, None] * np.ones((1, 6), "f4")
    layer = vizx.zarr_cube_layer(str(tmp_path / "a.zarr"), "v", spark=spark_delta)
    assert layer.data.dims == []
    assert layer.data.frames.shape[0] == 1
    # the corners come back as the grid's: the north edge is the first row of the picture
    (w, n), (e, _), (_, s), _ = layer.data.corners
    assert n > s and e > w
    top = layer.data.frames[0][0]
    bottom = layer.data.frames[0][-1]
    assert np.nanmax(top) > np.nanmax(bottom)


def test_dims_must_cover_every_slider(spark_delta, tmp_path):
    path = str(H.forecast_store(tmp_path / "f.zarr"))
    with pytest.raises(ValueError, match="lead_time.*Fix:"):
        vizx.zarr_cube_layer(path, "t2m", dims=["init_time"], spark=spark_delta)
    with pytest.raises(ValueError, match="nope.*Fix:"):
        vizx.zarr_cube_layer(path, "t2m", dims=["nope"], spark=spark_delta)
    one = vizx.zarr_cube_layer(
        path, "t2m", sel={"lead_time": "PT6H"}, dims=["init_time"], spark=spark_delta
    )
    assert [d["name"] for d in one.data.dims] == ["init_time"]


def test_a_bad_range_or_argument_ends_in_a_fix(spark_delta, pyramid):
    with pytest.raises(ValueError, match="vmin.*vmax.*Fix:"):
        vizx.zarr_cube_layer(
            pyramid,
            "mean_sea_level_pressure",
            vmin=2.0,
            vmax=1.0,
            spark=spark_delta,
        )
    with pytest.raises(ValueError, match="max_frames.*Fix:"):
        vizx.zarr_cube_layer(
            pyramid, "mean_sea_level_pressure", max_frames=0, spark=spark_delta
        )
    with pytest.raises(ValueError, match="nope.*Fix:"):
        vizx.zarr_cube_layer(pyramid, "nope", spark=spark_delta)


def test_over_budget_falls_back_to_a_static_frame(spark_delta, pyramid):
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    out = _maplibre.prepare_layers([layer], max_embed_mb=0)
    assert out["mode"] == "static"
    (static,) = out["prepared"]
    assert static.kind == "raster" and static.extent is not None
    assert (
        static.data.ndim == 3 and static.data.shape[-1] == 4
    )  # the newest frame, coloured


def test_the_audit_names_the_level_and_the_frames(spark_delta, pyramid):
    layer = vizx.zarr_cube_layer(
        pyramid, "mean_sea_level_pressure", label="Pressure", spark=spark_delta
    )
    audit = vizx.audit_layers([layer], max_embed_mb=6)
    assert audit["verdict"] == "embed"
    assert "6 frames" in audit["layers"][0]["label"]
    assert "level" in audit["layers"][0]["label"]
    assert audit["layers"][0]["embed_bytes"] >= layer.data.embed_bytes


def _value_at(layer, k, lon, lat):
    """The value of frame ``k`` under ``lon``/``lat``, found as the page's script finds it."""
    cube = layer.data
    (w, n), _, (e, s), _ = cube.corners

    def merc(x):
        return np.log(np.tan(np.pi / 4 + np.radians(x) / 2))

    fx = (lon - w) / (e - w)
    fy = (merc(n) - merc(lat)) / (merc(n) - merc(s))
    ny, nx = cube.frames.shape[1:]
    return float(cube.frames[k, int(fy * ny), int(fx * nx)])


def _msl(lat, lon, hour):
    return (
        100000.0
        + 50.0 * np.sin(np.radians(lat)) * np.cos(np.radians(lon))
        + 10.0 * hour
    )


def test_the_value_under_a_point_is_the_stores_native_frames(spark_delta, tmp_path):
    out = str(tmp_path / "n.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=3)),
        out,
        tms="native",
    )
    layer = vizx.zarr_cube_layer(out, "mean_sea_level_pressure", spark=spark_delta)
    for k, (lat, lon) in ((0, (20.1, -80.3)), (2, (28.4, -90.6)), (1, (31.9, -97.2))):
        # nearest neighbour: the value is that of the 0.25 degree cell holding the point
        i, j = int((35.0 - lat) / 0.25), int((lon + 100.0) / 0.25)
        want = _msl(34.875 - 0.25 * i, -100.0 + 0.125 + 0.25 * j, k)
        assert _value_at(layer, k, lon, lat) == pytest.approx(want, abs=0.05)


def test_the_value_under_a_point_on_a_web_mercator_level(spark_delta, pyramid):
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    for k, (lat, lon) in ((0, (20.1, -80.3)), (5, (28.4, -90.6))):
        # a coarser level averages the cells, and the field is smooth: close to the point's own value
        assert _value_at(layer, k, lon, lat) == pytest.approx(
            _msl(lat, lon, k), abs=3.0
        )


def _x(lon):
    """Web Mercator metres of a longitude (a pyramid level's x labels)."""
    return float(np.radians(lon) * 6378137.0)


def _y(lat):
    return float(6378137.0 * np.log(np.tan(np.pi / 4 + np.radians(lat) / 2)))


def test_a_region_the_caller_cut_is_left_as_cut(spark_delta, tmp_path):
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=12)), out
    )
    whole = vizx.zarr_cube_layer(out, "mean_sea_level_pressure", spark=spark_delta)
    cut = vizx.zarr_cube_layer(
        out,
        "mean_sea_level_pressure",
        sel={"y": slice(_y(25.0), _y(20.0)), "x": slice(_x(-95.0), _x(-90.0))},
        spark=spark_delta,
    )
    assert (
        whole.data.crop == "recorded" and cut.data.crop == ""
    )  # the caller's cut stands
    assert cut.data.frames.shape[0] == 12
    assert cut.data.frames.shape[1] * cut.data.frames.shape[2] < (
        whole.data.frames.shape[1] * whole.data.frames.shape[2]
    )
    assert int(cut.data.level) >= int(whole.data.level)


def test_the_audit_line_is_printed_once_and_by_plot_interactive(
    spark_delta, pyramid, capsys
):
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    assert capsys.readouterr().out == ""  # building the layer says nothing
    vizx.plot_interactive(layer, dry_run=True)
    lines = [ln for ln in capsys.readouterr().out.splitlines() if "[vizx]" in ln]
    assert len(lines) == 1 and "level" in lines[0] and "6 frames" in lines[0]


def _no_read(monkeypatch):
    """Make any read of the store fail, to show a refusal comes before one."""
    from databricks.labs.gbx.zarr import _read as R

    def boom(*a, **k):
        raise AssertionError("a cell was read before the budget refused the frames")

    monkeypatch.setattr(R, "gbx_zarr_read", boom)


@pytest.fixture
def pyramid24(spark_delta, tmp_path):
    out = str(tmp_path / "p24.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.era5_box_store(tmp_path / "s24.zarr", hours=24)), out
    )
    return out


def test_frames_that_cannot_fit_the_budget_are_refused_before_any_read(
    spark_delta, pyramid24, monkeypatch
):
    # 24 float32 frames of the coarsest level, cut to the data (about 17 x 19 cells), are 30 KB: over a 0.1 MB page
    _no_read(monkeypatch)
    with pytest.raises(
        ValueError,
        match=r"24 frames.*cut to the data box.*as float32.*at most \d+ frames? fit.*Fix:.*stride=2.*sel=.*precision='uint16'.*max_embed_mb",
    ):
        vizx.zarr_cube_layer(
            pyramid24,
            "mean_sea_level_pressure",
            precision="float32",
            max_embed_mb=0.1,
            spark=spark_delta,
        )


def test_an_explicit_level_that_cannot_fit_is_refused_too(
    spark_delta, pyramid, monkeypatch
):
    _no_read(monkeypatch)
    with pytest.raises(ValueError, match="level 3.*Fix:.*sel=.*max_embed_mb"):
        vizx.zarr_cube_layer(
            pyramid,
            "mean_sea_level_pressure",
            level=3,
            max_embed_mb=0.1,
            spark=spark_delta,
        )


def test_a_higher_max_embed_mb_lets_the_frames_in(spark_delta, pyramid24):
    layer = vizx.zarr_cube_layer(
        pyramid24,
        "mean_sea_level_pressure",
        max_embed_mb=20,
        precision="float32",
        spark=spark_delta,
    )
    assert layer.data.frames.shape[0] == 24
    page = _maplibre.prepare_layers([layer], max_embed_mb=20)
    assert page["mode"] == "interactive"
    # the default plot_interactive budget is lower: the same layer then draws one frame
    assert _maplibre.prepare_layers([layer], max_embed_mb=1)["mode"] == "static"


def test_max_embed_mb_is_checked(spark_delta, pyramid):
    with pytest.raises(ValueError, match="max_embed_mb.*Fix:"):
        vizx.zarr_cube_layer(
            pyramid, "mean_sea_level_pressure", max_embed_mb=0, spark=spark_delta
        )


def test_the_driver_memory_guard_refuses_before_reading(
    spark_delta, pyramid, monkeypatch
):
    from databricks.labs.gbx.zarr import _read as R
    from databricks.labs.gbx.zarr.errors import ZarrError

    _no_read(monkeypatch)
    monkeypatch.setattr(R, "_budget_bytes", lambda: 1000)
    with pytest.raises(ZarrError, match="peak.*Fix:"):
        vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)


def test_the_static_fallback_warns_with_a_fix_and_names_every_slider(
    spark_delta, tmp_path
):
    layer = vizx.zarr_cube_layer(
        str(H.forecast_store(tmp_path / "f.zarr")), "t2m", spark=spark_delta
    )
    with pytest.warns(UserWarning) as seen:
        out = _maplibre.prepare_layers([layer], max_embed_mb=0.001)
    assert out["mode"] == "static"
    text = " ".join(str(w.message) for w in seen)
    assert "init_time=" in text and "lead_time=P1D" in text and "Fix:" in text


def test_plot_static_draws_one_frame_and_refuses_a_cube_with_a_fix(
    spark_delta, pyramid
):
    from databricks.labs.gbx.vizx import plot_static

    many = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    with pytest.raises(ValueError, match="6 frames.*Fix:.*plot_interactive"):
        plot_static(many, basemap=False)
    one = vizx.zarr_cube_layer(
        pyramid,
        "mean_sea_level_pressure",
        sel={"time": "2021-08-26T02"},
        spark=spark_delta,
    )
    import matplotlib.pyplot as plt

    try:
        plot_static(one, basemap=False)
    finally:
        plt.close("all")  # no figure is left for the tests that count them


def _hostile_layer(text):
    """A cube layer whose label, dimension name and value are all ``text``."""
    from databricks.labs.gbx.vizx._layers import Layer

    frames = np.arange(2 * 4 * 4, dtype="f4").reshape(2, 4, 4)
    cube = _zarr_cube.CubeFrames(
        frames=frames,
        corners=[[-1.0, 1.0], [1.0, 1.0], [1.0, -1.0], [-1.0, -1.0]],
        dims=[{"name": text, "role": "time", "values": [text, text + "2"]}],
        level="0",
        embed_bytes=1,
    )
    return Layer("zarr_cube", cube, label=text, vmin=0.0, vmax=31.0)


def test_hostile_text_cannot_break_out_of_the_page():
    hostile = '</script><img src=x onerror=alert(1)>"'
    plain = _maplibre.build_html(
        _maplibre.prepare_layers([_hostile_layer("a")], max_embed_mb=6)["prepared"]
    )
    html = _maplibre.build_html(
        _maplibre.prepare_layers([_hostile_layer(hostile)], max_embed_mb=6)["prepared"]
    )
    assert "<img src=x" not in html
    assert html.count("</script>") == plain.count(
        "</script>"
    )  # the page's own tags only


def test_a_template_marker_in_a_label_does_not_corrupt_the_script():
    from databricks.labs.gbx.vizx import _maplibre as M

    for text in ("__FRAMES__", "x__SPEC__y", 'a\\"__FRAMES__'):
        html = M.build_html(
            M.prepare_layers([_hostile_layer(text)], max_embed_mb=6)["prepared"]
        )
        # the frames come once, in the one place the script reads them
        assert html.count("atob(") == 2  # the frames and the colour table
        assert "const C = {" in html
        start = html.index("const C = ")
        # the spec is valid JSON up to its closing brace
        import json

        spec_text = html[start + len("const C = ") : html.index(";\n", start)]
        spec = json.loads(spec_text)
        assert spec["label"] == text


# --- precision: uint16 codes by default, float32 on request ---------------------------------------


def test_quantize_round_trips_within_half_a_step_and_keeps_missing_cells():
    rng = np.random.default_rng(7)
    frames = (rng.random((3, 20, 30)) * 400.0 + 99_900.0).astype("f4")
    frames[1, 4:8, 3:9] = np.nan
    frames[2, 0, 0] = np.inf  # not a value either
    codes, offset, step = _zarr_cube.quantize(frames)
    assert codes.dtype == np.uint16 and step > 0
    assert (codes[~np.isfinite(frames)] == 0).all() and (
        codes[np.isfinite(frames)] >= 1
    ).all()
    back = _zarr_cube.dequantize(codes, offset, step)
    assert np.array_equal(np.isnan(back), ~np.isfinite(frames))
    ok = np.isfinite(frames)
    assert np.abs(back[ok] - frames[ok].astype("f8")).max() <= step / 2 * (1 + 1e-9)
    assert codes[ok].min() == 1 and codes[ok].max() == 65535  # the whole range is used
    assert step == pytest.approx((frames[ok].max() - frames[ok].min()) / 65534)


def test_quantize_a_constant_field_does_not_divide_by_its_zero_step():
    frames = np.full((2, 5, 5), 273.15, dtype="f4")
    frames[0, 0, 0] = np.nan
    with np.errstate(all="raise"):
        codes, offset, step = _zarr_cube.quantize(frames)
        back = _zarr_cube.dequantize(codes, offset, step)
    assert step == 0.0 and codes[0, 0, 0] == 0
    assert np.nanmax(np.abs(back - np.float32(273.15))) == 0.0
    assert np.isnan(back[0, 0, 0])
    none = _zarr_cube.quantize(np.full((1, 2, 2), np.nan, dtype="f4"))
    assert (none[0] == 0).all() and none[2] == 0.0


def _page_values(html):
    """The values the page's script decodes: its first ``atob("...")`` string, as bytes."""
    import base64
    import re

    first = re.search(r'atob\("([A-Za-z0-9+/=]+)"\)', html).group(1)
    return base64.b64decode(first)


def test_the_page_holds_uint16_codes_that_read_back_within_half_a_step(
    spark_delta, pyramid
):
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    cube = layer.data
    assert cube.precision == "uint16" and cube.step > 0
    raw = _page_values(_html([layer]))
    assert len(raw) == cube.frames.size * 2
    codes = np.frombuffer(raw, dtype="<u2").reshape(cube.frames.shape)
    back = _zarr_cube.dequantize(codes, cube.offset, cube.step)
    ok = np.isfinite(cube.frames)
    assert np.array_equal(np.isnan(back), ~ok)
    assert np.abs(back[ok] - cube.frames[ok]).max() <= cube.step / 2 * (1 + 1e-6)


def test_float32_is_exact_and_twice_the_bytes(spark_delta, pyramid):
    exact = vizx.zarr_cube_layer(
        pyramid, "mean_sea_level_pressure", precision="float32", spark=spark_delta
    )
    packed = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    assert exact.data.precision == "float32" and exact.data.step == 0.0
    raw = _page_values(_html([exact]))
    assert np.array_equal(
        np.frombuffer(raw, dtype="<f4").reshape(exact.data.frames.shape),
        exact.data.frames,
        equal_nan=True,
    )
    assert exact.data.embed_bytes == pytest.approx(
        2 * packed.data.embed_bytes, rel=0.001
    )


def test_the_colour_scale_is_the_same_in_both_precisions(spark_delta, pyramid):
    a = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    b = vizx.zarr_cube_layer(
        pyramid, "mean_sea_level_pressure", precision="float32", spark=spark_delta
    )
    assert (a.vmin, a.vmax) == (b.vmin, b.vmax)
    assert np.array_equal(a.data.frames, b.data.frames, equal_nan=True)
    ha, hb = _html([a]), _html([b])
    import re

    def legend(h):
        return re.findall(r"background:linear-gradient\([^)]*\)", h)

    assert legend(ha) == legend(hb) != []
    assert '"precision": "uint16"' in ha and '"precision": "float32"' in hb


def test_the_hover_text_carries_the_step(spark_delta, pyramid):
    import json
    import re

    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    html = _html([layer])
    spec = json.loads(re.search(r"const C = (\{.*?\});\n", html, re.S).group(1))
    assert spec["step"] == pytest.approx(layer.data.step) and spec["step"] > 0
    assert spec["offset"] == pytest.approx(layer.data.offset)
    # the script writes the value, then half the step (the largest error) beside it
    assert "(C.step / 2).toPrecision" in html and "u00b1" in html


def test_a_fit_in_uint16_is_not_a_fit_in_float32(spark_delta, pyramid24):
    kw = {"max_embed_mb": 0.1}  # a page of 29 KB of values
    packed = vizx.zarr_cube_layer(
        pyramid24, "mean_sea_level_pressure", spark=spark_delta, **kw
    )
    assert packed.data.frames.shape[0] == 24  # 24 x 17 x 19 x 2 B fits
    with pytest.raises(ValueError, match="as float32.*Fix:"):
        vizx.zarr_cube_layer(
            pyramid24,
            "mean_sea_level_pressure",
            precision="float32",
            spark=spark_delta,
            **kw,
        )


def test_precision_and_stride_are_checked(spark_delta, pyramid):
    for kw, word in (
        ({"precision": "float16"}, "precision"),
        ({"stride": 0}, "stride"),
        ({"stride": 1.5}, "stride"),
        ({"stride": True}, "stride"),
    ):
        with pytest.raises(ValueError, match=f"{word}.*Fix:"):
            vizx.zarr_cube_layer(
                pyramid, "mean_sea_level_pressure", spark=spark_delta, **kw
            )


# --- stride: thin the time axis before anything is read -------------------------------------------


def test_stride_reads_only_the_strided_frames(spark_delta, pyramid24, monkeypatch):
    from databricks.labs.gbx.zarr import _read as R

    seen = {}
    real = R.gbx_zarr_read

    class Counting:
        def __init__(self, df):
            self.df = df

        def collect(self):
            rows = self.df.collect()
            seen["rows"] = list(
                rows
            )  # the reader empties its own list as it places blocks
            return rows

    def spy(*a, **k):
        seen["isel"] = k.get("isel")
        seen["sel"] = k.get("sel")
        return Counting(real(*a, **k))

    monkeypatch.setattr(R, "gbx_zarr_read", spy)
    layer = vizx.zarr_cube_layer(
        pyramid24, "mean_sea_level_pressure", stride=5, spark=spark_delta
    )
    assert seen["isel"]["time"] == [0, 5, 10, 15, 20]
    assert set(seen["isel"]) == {
        "time",
        "y",
        "x",
    }  # and the data box, as a cut of both spatial axes
    # the blocks hold only those hours: time is the first axis of the array
    read = {k for r in seen["rows"] for k in range(r["start"][0], r["stop"][0])}
    assert read == {0, 5, 10, 15, 20}
    assert layer.data.frames.shape[0] == 5
    assert layer.data.dims[0]["values"] == [
        f"2021-08-26T{h:02d}:00" for h in (0, 5, 10, 15, 20)
    ]


def test_stride_counts_from_the_first_step_of_the_selection(spark_delta, pyramid24):
    layer = vizx.zarr_cube_layer(
        pyramid24,
        "mean_sea_level_pressure",
        sel={"time": slice("2021-08-26T02", "2021-08-26T20")},
        stride=4,
        spark=spark_delta,
    )
    assert layer.data.dims[0]["values"] == [
        f"2021-08-26T{h:02d}:00" for h in (2, 6, 10, 14, 18)
    ]
    # a frame is the hour it says: the field grows 10 Pa an hour
    first, last = layer.data.frames[0], layer.data.frames[-1]
    assert np.nanmean(last) - np.nanmean(first) == pytest.approx(160.0, abs=1.0)


def test_stride_is_in_the_fit_and_the_refusal_names_it(spark_delta, pyramid24):
    kw = {"precision": "float32", "max_embed_mb": 0.1}
    # 24 float32 frames do not fit the page; every 2nd (12 frames) do
    with pytest.raises(ValueError, match=r"stride=2 "):
        vizx.zarr_cube_layer(
            pyramid24, "mean_sea_level_pressure", spark=spark_delta, **kw
        )
    layer = vizx.zarr_cube_layer(
        pyramid24, "mean_sea_level_pressure", stride=2, spark=spark_delta, **kw
    )
    assert layer.data.frames.shape[0] == 12


def test_stride_needs_a_time_axis(spark_delta, pyramid):
    with pytest.raises(ValueError, match="stride=2.*no time or init slider.*Fix:"):
        vizx.zarr_cube_layer(
            pyramid,
            "mean_sea_level_pressure",
            sel={"time": "2021-08-26T02"},
            stride=2,
            spark=spark_delta,
        )


def test_a_single_frame_is_never_refused_and_a_zero_fit_points_to_plot_static(
    spark_delta, pyramid, monkeypatch
):
    one = vizx.zarr_cube_layer(
        pyramid,
        "mean_sea_level_pressure",
        sel={"time": "2021-08-26T02"},
        max_embed_mb=0.01,  # the page is smaller than a frame
        spark=spark_delta,
    )
    assert one.data.frames.shape[0] == 1
    assert _maplibre.prepare_layers([one], max_embed_mb=0.001)["mode"] == "static"
    _no_read(monkeypatch)
    with pytest.raises(
        ValueError, match=r"not even one frame fits.*Fix:.*sel=.*plot_static"
    ) as err:
        vizx.zarr_cube_layer(
            pyramid, "mean_sea_level_pressure", max_embed_mb=0.01, spark=spark_delta
        )
    # a stride that leaves one frame is the way a long range reaches the static map
    assert "stride=" in str(err.value).split("Fix:")[1]


# --- the data box: every level is cut to the cells the data covers --------------------------------


def _spy(monkeypatch):
    """Record the keywords of every ``gbx_zarr_read`` call (and run it)."""
    from databricks.labs.gbx.zarr import _read as R

    calls, real = [], R.gbx_zarr_read

    def spy(*a, **k):
        calls.append(k)
        return real(*a, **k)

    monkeypatch.setattr(R, "gbx_zarr_read", spy)
    return calls


def _extent(path):
    import json

    with open(f"{path}/zarr.json") as fh:
        return json.load(fh)["attributes"]["gbx:cube"].get("extent")


def test_the_pyramid_records_the_box_of_its_data(spark_delta, pyramid, tmp_path):
    ext = _extent(pyramid)
    assert "3857" in ext["crs"]
    assert ext["bbox"] == pytest.approx(
        [_x(-100.0), _y(15.0), _x(-75.0), _y(35.0)], rel=1e-6
    )
    native = str(tmp_path / "n.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=2)),
        native,
        tms="native",
    )
    ext = _extent(native)
    assert "4326" in ext["crs"]
    assert ext["bbox"] == pytest.approx([-100.0, 15.0, -75.0, 35.0])


def test_the_box_comes_from_metadata_and_no_frame_is_read_for_it(
    spark_delta, pyramid, monkeypatch
):
    calls = _spy(monkeypatch)
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    assert layer.data.crop == "recorded"
    assert len(calls) == 1  # the frames themselves: nothing was read to find the box
    assert calls[0]["isel"]["y"].stop - calls[0]["isel"]["y"].start < 256
    assert "measured" not in _zarr_cube.audit_label(layer)


def test_every_level_is_cut_to_the_box_and_one_cell_more(spark_delta, pyramid):
    import zarr

    from databricks.labs.gbx.zarr import _read as R

    src = R._open_source(spark_delta, pyramid, "path", None, None)
    ms = R.multiscales_of(src)
    box = [_x(-100.0), _y(15.0), _x(-75.0), _y(35.0)]
    root = zarr.open_group(pyramid, mode="r")
    assert len(ms.levels) == 4
    for lv in ms.levels:
        (r0, r1), (c0, c1) = _zarr_cube._crop_window(
            src, "mean_sea_level_pressure", lv, box
        )
        cell = ms.cells[lv]
        # the box in cells plus a margin of one on each side (a cell is kept when the box touches it)
        assert (c1 - c0) == pytest.approx((box[2] - box[0]) / cell + 2, abs=1.5)
        assert (r1 - r0) == pytest.approx((box[3] - box[1]) / cell + 2, abs=1.5)
        # every cell with a value is inside, whatever the level
        have = np.isfinite(root[f"{lv}/mean_sea_level_pressure"][0])
        rows, cols = np.flatnonzero(have.any(1)), np.flatnonzero(have.any(0))
        assert r0 <= rows.min() and rows.max() < r1
        assert c0 <= cols.min() and cols.max() < c1


def test_a_box_outside_a_level_cuts_nothing(spark_delta, pyramid):
    from databricks.labs.gbx.zarr import _read as R

    src = R._open_source(spark_delta, pyramid, "path", None, None)
    far = [_x(100.0), _y(-60.0), _x(110.0), _y(-50.0)]
    assert _zarr_cube._crop_window(src, "mean_sea_level_pressure", "3", far) is None


def _without_extent(src_path, dst):
    """A copy of a pyramid whose ``gbx:cube`` has no ``extent``, as one built before the extent was recorded."""
    import json
    import shutil

    shutil.copytree(src_path, dst)
    with open(f"{dst}/zarr.json") as fh:
        doc = json.load(fh)
    del doc["attributes"]["gbx:cube"]["extent"]
    with open(f"{dst}/zarr.json", "w") as fh:
        json.dump(doc, fh)
    return dst


def test_a_pyramid_with_no_recorded_box_is_measured_at_its_coarsest_level(
    spark_delta, pyramid, tmp_path, monkeypatch
):
    old = _without_extent(pyramid, str(tmp_path / "old.zarr"))
    recorded = vizx.zarr_cube_layer(
        pyramid, "mean_sea_level_pressure", spark=spark_delta
    )
    calls = _spy(monkeypatch)
    measured = vizx.zarr_cube_layer(old, "mean_sea_level_pressure", spark=spark_delta)
    assert measured.data.crop == "measured"
    assert "data box measured" in _zarr_cube.audit_label(measured)
    # one read of the coarsest level for the box (blocks), then the frames
    assert len(calls) == 2 and calls[0]["level"] == "0" and calls[1]["level"] == "3"
    # nothing with a value is lost, and the cells that never had one at its edge are dropped
    assert (
        np.isfinite(measured.data.frames).sum()
        == np.isfinite(recorded.data.frames).sum()
    )
    assert measured.data.frames.shape[1:] < recorded.data.frames.shape[1:]


def test_the_finest_level_whose_cut_frames_fit_is_chosen(spark_delta, pyramid24):
    roomy = vizx.zarr_cube_layer(
        pyramid24, "mean_sea_level_pressure", spark=spark_delta
    )
    assert roomy.data.level == "3"
    tight = vizx.zarr_cube_layer(
        pyramid24, "mean_sea_level_pressure", max_embed_mb=0.25, spark=spark_delta
    )
    lv = int(tight.data.level)
    assert lv < 3
    with pytest.raises(ValueError, match=f"level {lv + 1}.*Fix:"):
        vizx.zarr_cube_layer(
            pyramid24,
            "mean_sea_level_pressure",
            level=lv + 1,
            max_embed_mb=0.25,
            spark=spark_delta,
        )


def test_the_fit_counts_the_cut_shape_not_the_levels(spark_delta, pyramid24):
    layer = vizx.zarr_cube_layer(
        pyramid24, "mean_sea_level_pressure", spark=spark_delta
    )
    # the whole of level 3 is 256 x 512: 24 frames of it do not fit a 6 MB page, but its cut does
    assert 24 * 256 * 512 * 2 > _zarr_cube._frame_budget_bytes(6.0)
    assert layer.data.level == "3" and layer.data.frames.shape[0] == 24
    assert layer.data.frames.shape[1] < 256 and layer.data.frames.shape[2] < 512


def test_the_whole_storm_plays_at_the_finest_level_that_fits(
    spark_delta, tmp_path, capsys
):
    out = str(tmp_path / "ida.zarr")
    # the Ida cut: a full 0.25 degree box (no empty corner), 144 hours, the default pyramid z0 to z3
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=144, nan_box=False)),
        out,
    )
    # the plain call: no max_frames, sel, stride or level. All 144 hours in one page at the finest level that fits
    whole = vizx.zarr_cube_layer(out, "mean_sea_level_pressure", spark=spark_delta)
    assert whole.data.frames.shape[0] == 144 and whole.data.level == "2"
    assert _maplibre.prepare_layers([whole], max_embed_mb=6)["mode"] == "interactive"
    capsys.readouterr()
    vizx.plot_interactive(whole, dry_run=True)
    line = capsys.readouterr().out
    assert "level 2, 144 of 144 frames" in line and "embedding inline" in line
    # the honest 0.25 degree level takes every other hour, and the audit line says why 72 play
    fine = vizx.zarr_cube_layer(
        out, "mean_sea_level_pressure", stride=2, spark=spark_delta
    )
    assert fine.data.frames.shape[0] == 72 and fine.data.level == "3"
    assert "72 of 144 frames, stride 2" in _zarr_cube.audit_label(fine)
    assert _maplibre.prepare_layers([fine], max_embed_mb=6)["mode"] == "interactive"
    # a number still caps the frames
    with pytest.raises(ValueError, match="144 frames.*max_frames=48.*Fix:"):
        vizx.zarr_cube_layer(
            out, "mean_sea_level_pressure", max_frames=48, spark=spark_delta
        )


def test_the_budget_caps_the_frames_when_max_frames_is_unset(spark_delta, pyramid24):
    # no max_frames, but 24 float32 frames do not fit the page: refused, with how many do
    with pytest.raises(ValueError, match=r"at most \d+ frames? fit.*Fix:.*stride="):
        vizx.zarr_cube_layer(
            pyramid24,
            "mean_sea_level_pressure",
            precision="float32",
            max_embed_mb=0.1,
            spark=spark_delta,
        )


def test_a_global_grid_keeps_every_column_and_the_page_spans_the_world(
    spark_delta, tmp_path
):
    from databricks.labs.gbx.zarr import _read as R

    out = str(tmp_path / "g.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.global_0_360_store(tmp_path / "g_src.zarr", deg=5.0)), out
    )
    ext = _extent(out)
    # the seam: a store that runs 0 to 360 is rolled onto -180..180, a whole circle, so no column is cut
    assert ext["bbox"][0] == pytest.approx(-20037508.34, rel=1e-6)
    assert ext["bbox"][2] == pytest.approx(20037508.34, rel=1e-6)
    src = R._open_source(spark_delta, out, "path", None, None)
    ms = R.multiscales_of(src)
    for lv in ms.levels:
        (_, _), (c0, c1) = _zarr_cube._crop_window(src, "t", lv, ext["bbox"])
        assert c0 == 0 and c1 == src.arrays[f"{lv}/t"].shape[-1]
    layer = vizx.zarr_cube_layer(out, "t", spark=spark_delta)
    (w, _), _, (e, _), _ = layer.data.corners
    assert w == pytest.approx(-180.0, abs=1.0) and e == pytest.approx(180.0, abs=1.0)


# --- round 4: infinite cells, the extent's CRS, the extent after an append, an ascending y axis ------


def _inf_store(path):
    """A plain 8 x 10 latitude/longitude store of one frame whose cells hold +inf and -inf as well as values."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    for name, vals, units in (
        ("latitude", 30.0 - np.arange(8.0), "degrees_north"),
        ("longitude", -90.0 + np.arange(10.0), "degrees_east"),
    ):
        a = g.create_array(
            name,
            shape=vals.shape,
            chunks=vals.shape,
            dtype="f8",
            dimension_names=(name,),
            attributes={"units": units},
        )
        a[:] = vals
    data = np.arange(80, dtype="f4").reshape(8, 10)
    data[0, :5] = (
        np.inf
    )  # far more than 2 percent of the cells: the percentiles must not see them
    data[1, :5] = -np.inf
    v = g.create_array(
        "v",
        shape=(8, 10),
        chunks=(8, 10),
        dtype="f4",
        dimension_names=("latitude", "longitude"),
    )
    v[:] = data
    return str(path)


def test_an_infinite_cell_is_no_value_in_both_precisions(spark_delta, tmp_path):
    path = _inf_store(tmp_path / "inf.zarr")
    q = vizx.zarr_cube_layer(path, "v", spark=spark_delta)
    f = vizx.zarr_cube_layer(path, "v", precision="float32", spark=spark_delta)
    # the frames hold no infinity: an infinite cell is a cell with no value, as NaN is
    for layer in (q, f):
        assert not np.isinf(layer.data.frames).any()
        assert np.isnan(layer.data.frames).sum() == 10
        assert np.isfinite([layer.vmin, layer.vmax]).all()
    assert (q.vmin, q.vmax) == (f.vmin, f.vmax)
    gone = np.isnan(q.data.frames)
    assert np.array_equal(gone, np.isnan(f.data.frames))
    codes = np.frombuffer(_page_values(_html([q])), dtype="<u2").reshape(
        q.data.frames.shape
    )
    assert (codes[gone] == 0).all() and (codes[~gone] > 0).all()
    html = _html([f])
    values = np.frombuffer(_page_values(html), dtype="<f4").reshape(f.data.frames.shape)
    assert np.isnan(values[gone]).all() and np.isfinite(values[~gone]).all()
    # the page draws and hovers any value that is not finite as no value, whatever the precision
    assert "Number.isFinite(v)" in html and "v !== v" not in html


def _with_extent(src_path, dst, extent):
    """A copy of a pyramid whose ``gbx:cube`` ``extent`` is ``extent``."""
    import json
    import shutil

    shutil.copytree(src_path, dst)
    with open(f"{dst}/zarr.json") as fh:
        doc = json.load(fh)
    doc["attributes"]["gbx:cube"]["extent"] = extent
    with open(f"{dst}/zarr.json", "w") as fh:
        json.dump(doc, fh)
    return dst


def test_an_extent_in_another_crs_is_moved_to_the_levels_crs(
    spark_delta, pyramid, tmp_path
):
    same = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    # the same box written in degrees: the viewer moves it to the levels' metres before it cuts
    lonlat = _with_extent(
        pyramid,
        str(tmp_path / "ll.zarr"),
        {"crs": "EPSG:4326", "bbox": [-100.0, 15.0, -75.0, 35.0]},
    )
    moved = vizx.zarr_cube_layer(lonlat, "mean_sea_level_pressure", spark=spark_delta)
    assert moved.data.crop == "recorded"
    assert moved.data.frames.shape == same.data.frames.shape
    assert np.array_equal(moved.data.frames, same.data.frames, equal_nan=True)
    # a CRS that cannot be read is not guessed at: the box is measured instead
    bad = _with_extent(
        pyramid,
        str(tmp_path / "bad.zarr"),
        {"crs": "not a crs", "bbox": [-100.0, 15.0, -75.0, 35.0]},
    )
    assert (
        vizx.zarr_cube_layer(
            bad, "mean_sea_level_pressure", spark=spark_delta
        ).data.crop
        == "measured"
    )


def test_an_extent_is_moved_with_its_edges_not_only_its_corners():
    from databricks.labs.gbx.core.crs import get_transformer
    from databricks.labs.gbx.zarr import _geozarr

    box = [-10.0, 40.0, 30.0, 70.0]
    got = _geozarr.extent_box_in({"crs": "EPSG:4326", "bbox": box}, "EPSG:3035")
    xs, ys = get_transformer("EPSG:4326", "EPSG:3035").transform(
        [box[0], box[2], box[2], box[0]], [box[1], box[1], box[3], box[3]]
    )
    # the south edge bows south of its corners in a Lambert azimuthal grid: corners alone would cut it off
    assert got[1] < min(ys) - 10_000.0
    assert got[0] <= min(xs) and got[2] >= max(xs) and got[3] >= max(ys)
    assert _geozarr.extent_box_in({"crs": "EPSG:3035", "bbox": got}, "EPSG:3035") == got
    assert _geozarr.extent_box_in({"crs": "no such", "bbox": box}, "EPSG:3035") is None
    assert (
        _geozarr.extent_box_in({"crs": "EPSG:4326", "bbox": [1, 2]}, "EPSG:4326")
        is None
    )


def test_an_append_records_the_union_of_the_extents(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    assert _extent(out)["bbox"] == pytest.approx([-100.0, 15.0, -75.0, 35.0])
    # what the pyramid recorded before (an earlier build's box) and what the appended source covers
    _edit_extent(out, {**_extent(out), "bbox": [-110.0, 10.0, -95.0, 30.0]})
    H.extend_plain_hours(src, hours=1)
    gbx_zarr_pyramid(spark_delta, str(src), out, mode="append")
    after = _extent(out)
    assert "4326" in after["crs"]
    assert after["bbox"] == pytest.approx([-110.0, 10.0, -75.0, 35.0])


def _edit_extent(path, extent):
    import json

    with open(f"{path}/zarr.json") as fh:
        doc = json.load(fh)
    doc["attributes"]["gbx:cube"]["extent"] = extent
    with open(f"{path}/zarr.json", "w") as fh:
        json.dump(doc, fh)


def _flip_y(src_path, dst):
    """A copy of a native pyramid with every level's ``y`` running south to north (rows and labels flipped)."""
    import shutil

    import zarr

    shutil.copytree(src_path, dst)
    root = zarr.open_group(dst, mode="r+")
    flipped = 0
    for lv in root.group_keys():
        for name in root[lv].array_keys():
            a = root[lv][name]
            dims = list(a.metadata.dimension_names or ())
            if "y" in dims:
                a[...] = np.flip(a[...], axis=dims.index("y"))
                flipped += 1
    assert flipped
    return dst


def test_an_ascending_y_axis_is_cut_to_the_same_box(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import _read as R

    out = str(tmp_path / "n.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=2)),
        out,
        tms="native",
    )
    up = _flip_y(out, str(tmp_path / "up.zarr"))
    src_down = R._open_source(spark_delta, out, "path", None, None)
    src_up = R._open_source(spark_delta, up, "path", None, None)
    ms = R.multiscales_of(src_up)
    box = [-95.0, 20.0, -80.0, 30.0]  # inside the data, so every level is cut
    for lv in ms.levels:
        down_win = _zarr_cube._crop_window(src_down, "mean_sea_level_pressure", lv, box)
        up_win = _zarr_cube._crop_window(src_up, "mean_sea_level_pressure", lv, box)
        ny = src_up.arrays[f"{lv}/mean_sea_level_pressure"].shape[1]
        (r0, r1), cols = down_win
        # the same rows, counted from the other end
        assert up_win == ((ny - r1, ny - r0), cols)
    _edit_extent(out, {**_extent(out), "bbox": box})
    _edit_extent(up, {**_extent(up), "bbox": box})
    down = vizx.zarr_cube_layer(out, "mean_sea_level_pressure", spark=spark_delta)
    rise = vizx.zarr_cube_layer(up, "mean_sea_level_pressure", spark=spark_delta)
    assert rise.data.crop == "recorded" and rise.data.level == down.data.level
    assert (
        rise.data.frames.shape[1]
        < src_up.arrays[f"{rise.data.level}/mean_sea_level_pressure"].shape[1]
    )
    # north up either way: the same picture on the same place
    assert np.array_equal(rise.data.frames, down.data.frames, equal_nan=True)
    np.testing.assert_allclose(rise.data.corners, down.data.corners)
