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
    # stored north to south
    assert plan.positions["latitude"].tolist() == list(range(80))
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


@pytest.fixture
def box(tmp_path):
    return str(H.era5_box_store(tmp_path / "box.zarr"))


@pytest.mark.parametrize(
    "kw, match",
    [
        ({"tms": "native", "max_zoom": 2}, "drop max_zoom"),
        ({"tms": "WebMercatorQuad", "levels": 3}, "levels is for tms='native'"),
        ({"tms": "nope"}, "'nope'.*Fix:.*WebMercatorQuad"),
        (
            {"time": ["2021-08-26T00"], "sel": {"time": "2021-08-26T00"}},
            "sel and time= both select 'time'.*Fix:",
        ),
        ({"sel": {"latitude": []}}, "no cells along 'latitude'.*Fix:"),
        ({"resampling": {"nope": "mode"}}, "nope.*Fix:.*name only these"),
        ({"resampling": "cubic"}, "'cubic'.*Fix:"),
    ],
)
def test_plan_refusals(box, kw, match):
    with pytest.raises(ValueError, match=match):
        P.plan_pyramid(None, box, **{**P.defaults(), **kw})


def test_a_list_of_labels_is_not_a_seam(box):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    sel = {"longitude": [-99.875, -90.125]}
    with pytest.raises(ZarrUnsupported, match="separate ranges.*Fix:.*one slice") as e:
        P.plan_pyramid(None, box, **{**P.defaults(), "sel": sel})
    assert "seam" not in str(e.value)


def test_a_selection_across_the_seam_says_so(era5_v3_sharded):
    sel = {"longitude": slice(350.0, 10.0)}
    with pytest.raises(Exception, match="crosses the seam.*Fix:.*wrap_longitude"):
        P.plan_pyramid(
            None,
            str(era5_v3_sharded),
            **{**P.defaults(), "tms": "native", "sel": sel},
        )


def test_variables_on_different_grids_or_crs_are_refused(tmp_path):
    import zarr

    from databricks.labs.gbx.zarr.errors import ZarrGridMismatch

    path = H.era5_box_store(tmp_path / "box.zarr")
    g = zarr.open_group(str(path), mode="r+")
    dims = ("time", "latitude", "longitude")
    short = g.create_array("short", shape=(6, 40, 100), chunks=(1, 40, 50), dtype="f4", dimension_names=dims)  # fmt: skip
    short[:] = 1.0
    with pytest.raises(ZarrGridMismatch, match="same grid.*Fix: pass variables="):
        P.plan_pyramid(
            None,
            str(path),
            **{**P.defaults(), "variables": ["mean_sea_level_pressure", "short"]},
        )
    for name, wkt in (("a", "EPSG:4326"), ("b", "EPSG:4269")):
        m = g.create_array(f"ref_{name}", shape=(), dtype="i4", attributes={"crs_wkt": wkt})  # fmt: skip
        m[...] = 0
        v = g.create_array(f"v_{name}", shape=(6, 80, 100), chunks=(1, 40, 50), dtype="f4", dimension_names=dims, attributes={"grid_mapping": f"ref_{name}"})  # fmt: skip
        v[:] = 1.0
    with pytest.raises(ZarrGridMismatch, match="one CRS.*Fix: pass variables="):
        P.plan_pyramid(None, str(path), **{**P.defaults(), "variables": ["v_a", "v_b"]})


def test_a_time_role_dimension_that_is_not_a_time_is_refused(tmp_path):
    path = str(H.forecast_store(tmp_path / "f.zarr"))
    roles = {"init_time": "dimension", "lead_time": "time"}
    with pytest.raises(ValueError, match="does not decode to times.*Fix:"):
        P.plan_pyramid(None, path, **{**P.defaults(), "roles": roles})


def test_a_dict_of_resampling_names_the_rest_average():
    metas = {"a": H.meta_with(), "b": H.meta_with()}
    assert P.resampling_for(["a", "b"], metas, {"a": "max"}) == {
        "a": "max",
        "b": "average",
    }
    assert P.resampling_for(["a", "b"], metas, None) == {"a": "average", "b": "average"}


def test_a_global_0_360_grid_wraps_into_minus_180_180_by_default(era5_v3_sharded):
    plan = P.plan_pyramid(None, str(era5_v3_sharded), **P.defaults())
    assert plan.wrap is True
    step, left = plan.src_transform[0], plan.src_transform[2]
    right = left + step * plan.src_shape[1]
    # the cell centred on 180 keeps its centre, so the grid may pass 180 by half a cell
    assert -180 - step / 2 <= left < 0 < right <= 180 + step / 2
    cols = plan.positions[plan.dims[-1]]
    assert sorted(cols.tolist()) == list(range(plan.src_shape[1]))  # every column once
    assert cols.tolist() != sorted(cols.tolist())  # in west to east order, rolled
    assert plan.levels[0].x0 == 0  # the level starts at the west edge of the world


def test_a_global_0_360_grid_keeps_its_longitudes_for_a_native_pyramid(
    era5_v3_sharded,
):
    kept = P.plan_pyramid(
        None, str(era5_v3_sharded), **{**P.defaults(), "tms": "native"}
    )
    step = kept.src_transform[0]
    assert kept.wrap is False and kept.src_transform[2] == pytest.approx(-step / 2)
    with pytest.raises(ValueError, match="leave wrap_longitude unset"):
        P.plan_pyramid(
            None, str(era5_v3_sharded), **{**P.defaults(), "wrap_longitude": False}
        )


def test_projected_store_without_a_crs_needs_grid_crs(tmp_path):
    path = str(H.projected_store(tmp_path / "p.zarr"))
    with pytest.raises(Exception, match="pass grid_crs"):
        P.plan_pyramid(None, path, **P.defaults())
    assert (
        P.plan_pyramid(None, path, **{**P.defaults(), "grid_crs": "EPSG:5070"}).src_crs
        == "EPSG:5070"
    )


# --- the dtype and fill each level has, and what a task may hold ---------------------------


@pytest.mark.parametrize("method", ["mode", "nearest", "min", "max"])
def test_integer_categories_keep_their_dtype_and_fill(tmp_path, method):
    src = str(H.categorical_store(tmp_path / "c.zarr"))
    plan = P.plan_pyramid(None, src, **{**P.defaults(), "resampling": method})
    assert plan.dtypes == {"land_cover": "uint8"} and plan.stored == {
        "land_cover": True
    }
    assert plan.fills == {"land_cover": 255} and plan.missing == {"land_cover": 255}
    assert plan.attrs["land_cover"]["flag_values"] == [1, 2, 3, 4]


def test_an_integer_mean_is_float32_with_nan(tmp_path):
    src = str(H.categorical_store(tmp_path / "c.zarr", flags=False))
    for method in ("average", "sum", "bilinear"):
        plan = P.plan_pyramid(None, src, **{**P.defaults(), "resampling": method})
        assert (
            plan.dtypes == {"land_cover": "float32"} and not plan.stored["land_cover"]
        )
        assert np.isnan(plan.fills["land_cover"])


def test_an_integer_without_a_fill_keeps_zero_and_no_missing_value(tmp_path):
    src = str(H.categorical_store(tmp_path / "c.zarr", fill_attr=False))
    plan = P.plan_pyramid(None, src, **{**P.defaults(), "resampling": "mode"})
    assert plan.fills == {"land_cover": 0} and plan.missing == {"land_cover": None}


def test_use_zarr_fill_value_as_mask_reaches_the_plan(tmp_path):
    src = str(H.categorical_store(tmp_path / "c.zarr", fill_attr=False, zarr_fill=255))
    kw = {**P.defaults(), "resampling": "mode"}
    assert P.plan_pyramid(None, src, **kw).missing == {"land_cover": None}
    masked = P.plan_pyramid(None, src, **{**kw, "use_zarr_fill_value_as_mask": True})
    assert masked.missing == {"land_cover": 255} and masked.fills == {"land_cover": 255}
    assert masked.flag is True


@pytest.mark.parametrize("method", ["mode", "min", "max", "nearest"])
def test_a_fill_outside_the_dtype_is_refused(method):
    block = np.array([[1, 2], [3, 4]], dtype="u1")
    with pytest.raises(ValueError, match="-1 is not a uint8 value.*Fix:"):
        P.reduce2x(block, method, fill=-1)
    assert P.reduce2x(block, method, fill=255).dtype == np.uint8


def test_a_cf_fill_outside_the_stored_dtype_is_refused_by_the_plan(tmp_path):
    import zarr

    path = H.categorical_store(tmp_path / "c.zarr")
    zarr.open_array(str(path / "land_cover"), mode="r+").attrs["_FillValue"] = -1
    with pytest.raises(ValueError, match="not a uint8 value.*Fix:"):
        P.plan_pyramid(None, str(path), **{**P.defaults(), "resampling": "mode"})


def test_a_multiscale_source_names_its_variables_bare(tmp_path):
    src = str(H.multiscale_store(tmp_path / "m.zarr"))
    plan = P.plan_pyramid(None, src, **P.defaults())
    assert plan.variables == ["t2m"] and plan.paths == {"t2m": "0/t2m"}
    assert plan.resampling == {"t2m": "average"} and plan.dtypes == {"t2m": "float32"}
    assert P.plan_pyramid(
        None, src, **{**P.defaults(), "variables": ["t2m"]}
    ).paths == {"t2m": "0/t2m"}


def test_the_window_shrinks_for_mode_on_uint8():
    budget = 64 << 20
    mode = P.window_cells("mode", "uint8", budget)
    # mode sorts the children: argsort returns int64 indices, 8 B a cell whatever the dtype
    assert mode < P.window_cells("nearest", "uint8", budget)
    assert mode < P.window_cells("max", "uint8", budget)
    # the window of a plan that counted the block and a few copies of it
    assert mode < budget // 4
    assert P.window_cells("mode", "uint8", budget // 2) < mode


@pytest.mark.parametrize("dtype", ["u1", "f4"])
@pytest.mark.parametrize("method", P.RESAMPLING)
def test_the_cost_model_covers_the_measured_peak(method, dtype):
    import tracemalloc

    rng = np.random.default_rng(1)
    block = (rng.random((512, 512)) * 50).astype(dtype)
    fill = 0 if dtype == "u1" else np.nan
    tracemalloc.start()
    P.reduce2x(block, method, fill=fill)
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert peak <= P.reduce_cost(method, dtype) * block.size


def test_variables_that_collide_once_the_level_prefix_is_dropped_are_refused(tmp_path):
    import zarr

    path = H.multiscale_store(tmp_path / "m.zarr")
    g = zarr.open_group(str(path), mode="r+")
    # "g/t2m" keeps its group; "0/g/t2m" loses the level prefix: both are "g/t2m" in the pyramid
    for name in ("g/t2m", "0/g/t2m"):
        g.require_group(name.rpartition("/")[0]).create_array(
            "t2m", shape=(2, 2), dtype="f4", dimension_names=("y", "x")
        )
    with pytest.raises(ValueError, match="same name in the pyramid.*Fix:"):
        P.plan_pyramid(
            None, str(path), **{**P.defaults(), "variables": ["g/t2m", "0/g/t2m"]}
        )


def test_a_padded_integer_with_no_missing_value_is_costed_as_the_float_it_reduces_as():
    budget = 64 << 20
    assert P._work_dtype("uint8", None, True) == np.float32
    assert P._work_dtype("int32", None, True) == np.float64
    # no padding, a missing value, or a float: the dtype itself
    assert P._work_dtype("uint8", None, False) == np.uint8
    assert P._work_dtype("uint8", 255, True) == np.uint8
    assert P._work_dtype("float32", None, True) == np.float32
    assert P.window_cells("mode", P._work_dtype("uint8", None, True), budget) < (
        P.window_cells("mode", "uint8", budget)
    )


@pytest.mark.parametrize("method", ["nearest", "mode", "max", "min"])
def test_the_cost_model_covers_a_padded_integer_with_no_missing_value(method):
    import tracemalloc

    rng = np.random.default_rng(2)
    block = (rng.random((1, 510, 510)) * 4).astype("u1")
    tracemalloc.start()
    P._pad_cells(block, (1, 1, 1, 1), method, None, 0, np.uint8)
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    work = P._work_dtype("uint8", None, True)
    budget = 1 << 30
    per_cell = budget // P.window_cells(method, work, budget)
    assert peak <= per_cell * block.size


def test_a_coarser_level_is_laid_out_at_the_float_cost_of_an_integer_with_no_missing_value(
    tmp_path,
):
    src = str(H.categorical_store(tmp_path / "c.zarr", fill_attr=False, flags=False))
    plan = P.plan_pyramid(None, src, **{**P.defaults(), "resampling": "mode"})
    assert plan.dtypes["land_cover"] == "uint8" and plan.missing["land_cover"] is None
    work = np.dtype("float32")
    assert P._level_bytes(plan, 1, "land_cover", 1000) == 1000 * (
        4 * (work.itemsize + P.reduce_cost("mode", work)) + 1
    )
    assert P._level_bytes(plan, 1, "land_cover", 1000) > 1000 * (
        4 * (1 + P.reduce_cost("mode", "uint8")) + 1
    )


def test_the_source_ratio_is_the_most_under_a_cell_not_the_mean():
    """A geographic source on Web Mercator has the most cells under a level cell at the equator; the level's extent
    over its cells gives about half of that."""
    import types

    from databricks.labs.gbx.zarr import _tms

    t = (0.25, 0.0, -180.0, 0.0, -0.25, 90.0)
    (lv,) = _tms.tile_levels(
        "WebMercatorQuad", "EPSG:4326", t, (720, 1440), min_zoom=0, max_zoom=0
    )
    plan = types.SimpleNamespace(
        src_crs="EPSG:4326", src_transform=t, src_shape=(720, 1440)
    )
    rx, ry = P._cells_under(lv, "EPSG:4326", t, 0.0, 0.0)  # the equator
    assert rx == pytest.approx(5.6, rel=0.02) and ry == pytest.approx(5.6, rel=0.02)
    mean = 1440 * 720 / (256 * 256)
    assert mean < 0.6 * rx * ry
    assert P._source_ratio(plan, lv) == pytest.approx(rx * ry, rel=0.05)
