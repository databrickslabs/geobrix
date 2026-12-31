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


def test_layer_frames_and_a_time_slider(spark_delta, pyramid, capsys):
    layer = vizx.zarr_cube_layer(pyramid, "mean_sea_level_pressure", spark=spark_delta)
    assert layer.kind == "zarr_cube" and layer.data.frames.shape[0] == 6
    assert layer.data.frames.dtype == np.float32
    assert [d["name"] for d in layer.data.dims] == ["time"]
    assert layer.data.dims[0]["role"] == "time"
    assert len(layer.data.dims[0]["values"]) == 6
    lo, hi = np.nanpercentile(layer.data.frames, [2, 98])
    assert (layer.vmin, layer.vmax) == pytest.approx((lo, hi))
    out = capsys.readouterr().out
    assert (
        "level" in out and "6 frames" in out
    )  # the audit line names the level and frames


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


def test_a_cut_region_keeps_a_finer_level(spark_delta, tmp_path):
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
    # 12 frames of the whole level do not fit but 12 of the cut do: the cut is drawn finer
    assert int(cut.data.level) > int(whole.data.level)
    assert cut.data.frames.shape[0] == 12
