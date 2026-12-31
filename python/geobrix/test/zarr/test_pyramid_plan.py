"""2x reductions for every resampling, NaN-aware; the plan's refusals."""

import numpy as np
import pytest

pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _pyramid as P  # noqa: E402

B = np.array([[1.0, 2.0, 5.0], [3.0, np.nan, 7.0], [np.nan, np.nan, 9.0]], dtype="f4")


@pytest.mark.parametrize(
    "method, want",
    [
        ("average", [[2.0, 6.0], [np.nan, 9.0]]),
        ("min", [[1.0, 5.0], [np.nan, 9.0]]),
        ("max", [[3.0, 7.0], [np.nan, 9.0]]),
        ("sum", [[6.0, 12.0], [np.nan, 9.0]]),
        ("nearest", [[1.0, 5.0], [np.nan, 9.0]]),
    ],
)
def test_reduce2x_numeric(method, want):
    np.testing.assert_array_equal(P.reduce2x(B, method), np.array(want, dtype="f4"))


def test_reduce2x_keeps_leading_axes():
    block = np.stack([B, B * 2])
    assert P.reduce2x(block, "average").shape == (2, 2, 2)
    np.testing.assert_array_equal(
        P.reduce2x(block, "average")[1], P.reduce2x(B, "average") * 2
    )


def test_mode_ties_go_to_the_lowest_and_fill_never_wins():
    cls = np.array([[3, 3, 1, 2], [1, 1, 2, 1], [0, 0, 7, 7], [0, 5, 7, 0]], dtype="u1")
    got = P.reduce2x(cls, "mode", fill=0)
    np.testing.assert_array_equal(got, np.array([[1, 1], [5, 7]], dtype="u1"))


def test_mode_against_a_loop():
    rng = np.random.default_rng(7)
    cls = rng.integers(0, 4, size=(64, 66)).astype("u1")
    got = P.reduce2x(cls, "mode", fill=0)
    for r in range(got.shape[0]):
        for c in range(got.shape[1]):
            vals = cls[2 * r : 2 * r + 2, 2 * c : 2 * c + 2].ravel()
            vals = vals[vals != 0]
            if vals.size == 0:
                assert got[r, c] == 0
            else:
                u, n = np.unique(vals, return_counts=True)
                assert got[r, c] == u[n == n.max()].min()


def test_integer_average_gives_float32_and_nan_fill():
    ints = np.array([[1, 3], [-9999, 4]], dtype="i2")
    got = P.reduce2x(ints, "average", fill=-9999)
    assert got.dtype == np.float32 and got[0, 0] == pytest.approx(8 / 3)


def test_flag_values_refuse_average_bilinear_sum():
    metas = {"lc": H.meta_with(attrs={"flag_values": [1, 2, 3]}, dtype="uint8")}
    for m in ("average", "bilinear", "sum"):
        with pytest.raises(ValueError, match="flag_values.*Fix:.*mode"):
            P.resampling_for(["lc"], metas, m)
    assert P.resampling_for(["lc"], metas, "mode") == {"lc": "mode"}
    with pytest.raises(ValueError, match="'cubic'.*Fix:"):
        P.resampling_for(["lc"], metas, "cubic")


def test_plan_of_the_era5_box_store(tmp_path):
    from databricks.labs.gbx.zarr import _tms

    src = H.era5_box_store(tmp_path / "box.zarr", hours=6)
    plan = P.plan_pyramid(None, str(src), **P.defaults())
    assert plan.tms == "WebMercatorQuad" and plan.time_dim == "time"
    assert plan.dims == ("time", "latitude", "longitude")
    assert plan.variables == ["mean_sea_level_pressure"]
    assert plan.roles == {"time": "time"} and plan.wrap is True
    assert plan.src_crs == "EPSG:4326" and plan.src_shape == H.ERA5_BOX_SHAPE
    np.testing.assert_allclose(plan.src_transform, H.ERA5_BOX_TRANSFORM)
    # 0.25 degrees at 15-35 N is about 27 km: zoom 3 (19.6 km) is the first no coarser, zoom 2 (39 km) is not
    assert [lv.name for lv in plan.levels] == ["3", "2", "1", "0"]
    want = _tms.tile_levels(
        "WebMercatorQuad", "EPSG:4326", H.ERA5_BOX_TRANSFORM, H.ERA5_BOX_SHAPE
    )
    assert plan.levels == want
    assert (
        len(plan.steps) == 6
        and plan.steps[0].isoformat() == "2021-08-26T00:00:00+00:00"
    )
    assert plan.positions["time"].tolist() == list(range(6))
    assert plan.positions["latitude"].tolist() == list(
        range(80)
    )  # stored north to south
    assert plan.resampling == {"mean_sea_level_pressure": "average"}
    assert plan.dtypes == {"mean_sea_level_pressure": "float32"}


def test_time_and_retain_pick_the_steps(tmp_path):
    src = str(H.era5_box_store(tmp_path / "box.zarr", hours=6))
    kw = {**P.defaults(), "tms": "native"}
    last3 = P.plan_pyramid(None, src, **{**kw, "retain": 3})
    assert last3.positions["time"].tolist() == [3, 4, 5]
    two = P.plan_pyramid(
        None, src, **{**kw, "time": ("2021-08-26T01", "2021-08-26T02")}
    )
    assert two.positions["time"].tolist() == [1, 2] and len(two.steps) == 2
    tail = P.plan_pyramid(None, src, **{**kw, "time": "latest", "retain": "all"})
    assert tail.positions["time"].tolist() == [5]


def test_a_selection_of_the_other_dimensions_and_of_the_area(tmp_path):
    src = str(H.era5_box_store(tmp_path / "box.zarr", hours=6))
    sel = {
        "time": slice("2021-08-26T02", "2021-08-26T03"),
        "latitude": slice(30, 20),
        "longitude": slice(-90, -80),
    }
    plan = P.plan_pyramid(None, src, **{**P.defaults(), "tms": "native", "sel": sel})
    assert plan.positions["time"].tolist() == [2, 3] and len(plan.steps) == 2
    # latitude 30 .. 20 is rows 20 .. 59 at 0.25 degrees; longitude -90 .. -80 is columns 40 .. 79
    assert plan.positions["latitude"].tolist() == list(range(20, 60))
    assert plan.positions["longitude"].tolist() == list(range(40, 80))
    assert plan.src_shape == (40, 40)
    np.testing.assert_allclose(plan.src_transform, (0.25, 0.0, -90.0, 0.0, -0.25, 30.0))


def test_a_south_to_north_axis_is_listed_north_first(tmp_path):
    import zarr

    path = H.era5_box_store(tmp_path / "box.zarr", hours=2)
    lat = zarr.open_array(str(path / "latitude"), mode="r+")
    lat[:] = lat[:][::-1]
    v = zarr.open_array(str(path / "mean_sea_level_pressure"), mode="r+")
    v[:] = v[:][:, ::-1, :]
    plan = P.plan_pyramid(None, str(path), **{**P.defaults(), "tms": "native"})
    assert plan.positions["latitude"].tolist() == list(range(79, -1, -1))
    np.testing.assert_allclose(plan.src_transform, H.ERA5_BOX_TRANSFORM)


def test_a_store_without_a_time_dimension_refuses_time_and_retain(tmp_path):
    path = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    for kw in ({"time": "latest"}, {"retain": 3}):
        with pytest.raises(ValueError, match="time-role dimension.*Fix:"):
            P.plan_pyramid(None, path, **{**P.defaults(), **kw})


def test_mode_keeps_an_odd_edge_and_never_counts_the_padding():
    cls = np.array([[1, 1, 2], [1, 3, 2], [4, 4, 4]], dtype="u1")
    got = P.reduce2x(cls, "mode", fill=None)  # no fill: the padded zeros must not win
    np.testing.assert_array_equal(got, np.array([[1, 2], [4, 4]], dtype="u1"))


def test_integer_levels_keep_their_dtype_unless_averaged():
    ints = np.array([[1, 3], [5, 7]], dtype="i2")
    assert (
        P.level_dtype("i2", "average") == np.float32
        and P.level_dtype("i2", "max") == np.int16
    )
    for m in ("min", "max", "nearest"):
        got = P.reduce2x(ints, m, fill=-1)
        assert got.dtype == np.int16 and got.shape == (1, 1)
    assert P.reduce2x(ints, "bilinear").tolist() == [[4.0]]


def test_plan_refusals(tmp_path):
    src = str(H.era5_box_store(tmp_path / "box.zarr"))
    cases = [
        ({"tms": "native", "max_zoom": 2}, "drop max_zoom"),
        ({"tms": "WebMercatorQuad", "levels": 3}, "levels is for tms='native'"),
        (
            {
                "time": ["2021-08-26T00"],
                "retain": None,
                "sel": {"time": "2021-08-26T00"},
            },
            "time=",
        ),
    ]
    for kw, match in cases:
        with pytest.raises(ValueError, match=match):
            P.plan_pyramid(None, src, **{**P.defaults(), **kw})


def test_a_global_0_360_grid_is_refused_until_the_longitude_wraps(era5_v3_sharded):
    with pytest.raises(Exception, match="Fix:.*wrap_longitude"):
        P.plan_pyramid(None, str(era5_v3_sharded), **P.defaults())


def test_projected_store_without_a_crs_needs_grid_crs(tmp_path):
    path = str(H.projected_store(tmp_path / "p.zarr"))
    with pytest.raises(Exception, match="pass grid_crs"):
        P.plan_pyramid(None, path, **P.defaults())
    assert (
        P.plan_pyramid(None, path, **{**P.defaults(), "grid_crs": "EPSG:5070"}).src_crs
        == "EPSG:5070"
    )
