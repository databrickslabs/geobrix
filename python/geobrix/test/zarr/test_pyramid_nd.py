"""Native pyramids equal the source; 0..360 sources wrap; N-D dims keep roles, labels and the forecast blocks."""

import json

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import gbx_zarr_pyramid, gbx_zarr_sample  # noqa: E402
from databricks.labs.gbx.zarr._pyramid import RESAMPLING  # noqa: E402

forecast_store = H.forecast_store


def _cube(path):
    return json.load(open(f"{path}/zarr.json"))["attributes"]["gbx:cube"]


def _layout0(path):
    root = json.load(open(f"{path}/zarr.json"))["attributes"]
    return root["multiscales"]["layout"][0]


# --- native pyramids ------------------------------------------------------------------


def test_native_level_0_equals_the_source(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=3)
    out = str(tmp_path / "n.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    assert list(got["levels"]) == ["0"] and got["levels"]["0"] == [80, 100]
    a = zarr.open_array(f"{src}/mean_sea_level_pressure", mode="r")[:]
    b = zarr.open_array(f"{out}/0/mean_sea_level_pressure", mode="r")[:]
    np.testing.assert_array_equal(a, b)


def test_sampling_native_level_0_equals_sampling_the_source(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=3)
    out = str(tmp_path / "n.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    pts = spark_delta.createDataFrame(
        [("POINT (-90.1 29.9)",), ("POINT (-80.0 25.0)",)], "geom STRING"
    )
    a = sorted(
        r["mean_sea_level_pressure"]
        for r in gbx_zarr_sample(spark_delta, pts, str(src)).collect()
    )
    b = sorted(
        r["mean_sea_level_pressure"]
        for r in gbx_zarr_sample(spark_delta, pts, out, level=0).collect()
    )
    assert a == b


# --- the longitude wrap ---------------------------------------------------------------


def test_wrap_longitude_seam_has_no_gap(spark_delta, tmp_path):
    """A 0..360 global source into WebMercatorQuad: the seam column is filled and equals a rolled reference."""
    src = H.global_0_360_store(
        tmp_path / "g.zarr"
    )  # 1-degree, lon 0.5..359.5, a field continuous across 180
    out = str(tmp_path / "w.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, max_zoom=1)
    z1 = zarr.open_array(f"{out}/1/t", mode="r")[0]
    mid = z1.shape[1] // 2
    assert not np.isnan(z1[z1.shape[0] // 2, mid - 2 : mid + 2]).any()
    ref = H.reference_web_warp(H.rolled_minus180(src), z=1)
    np.testing.assert_allclose(z1, ref, rtol=1e-5, equal_nan=True)


def test_wrap_false_on_a_0_360_source_is_refused(spark_delta, tmp_path):
    with pytest.raises(ValueError, match="leave wrap_longitude unset"):
        gbx_zarr_pyramid(
            spark_delta,
            str(H.global_0_360_store(tmp_path / "g.zarr")),
            str(tmp_path / "w.zarr"),
            wrap_longitude=False,
        )


def test_native_keeps_0_360_unless_asked(spark_delta, tmp_path):
    src = str(H.global_0_360_store(tmp_path / "g.zarr"))
    keep = gbx_zarr_pyramid(
        spark_delta, src, str(tmp_path / "k.zarr"), tms="native", levels=1
    )
    roll = gbx_zarr_pyramid(
        spark_delta,
        src,
        str(tmp_path / "r.zarr"),
        tms="native",
        levels=1,
        wrap_longitude=True,
    )
    tk = _layout0(tmp_path / "k.zarr")["spatial:transform"]
    tr = _layout0(tmp_path / "r.zarr")["spatial:transform"]
    assert tk[2] == pytest.approx(0.0) and tr[2] == pytest.approx(-180.0)
    assert keep["levels"] == roll["levels"]


def test_a_rolled_native_level_is_the_source_rolled(spark_delta, tmp_path, monkeypatch):
    """Level 0 of a rolled native pyramid is the source with its columns rolled by the first centre above 180,
    and a cut of the work into many units (the roll is applied a chunk window at a time) changes nothing.
    """
    from databricks.labs.gbx.zarr import _read

    src = H.global_0_360_store(tmp_path / "g.zarr", steps=2, deg=0.5, noisy=True)
    out = str(tmp_path / "r.zarr")
    with monkeypatch.context() as m:
        m.setattr(_read, "_budget_bytes", lambda: 1 << 20)
        gbx_zarr_pyramid(
            spark_delta,
            str(src),
            out,
            tms="native",
            levels=2,
            wrap_longitude=True,
            shards=False,
        )
    a = zarr.open_array(f"{src}/t", mode="r")[:]
    b = zarr.open_array(f"{out}/0/t", mode="r")[:]
    np.testing.assert_array_equal(np.roll(a, -360, axis=2), b)
    x = zarr.open_array(f"{out}/0/x", mode="r")[:]
    assert x[0] == pytest.approx(-179.75) and x[-1] == pytest.approx(179.75)


def test_a_seam_selection_builds_across_the_stored_seam(spark_delta, tmp_path):
    """The labels -20..20 of a 0..360 store are two stored ranges (340..360 and 0..20); the wrapped pyramid is one
    block around longitude 0 and equals the same box cut from the rolled grid."""
    src = H.global_0_360_store(tmp_path / "g.zarr")
    out = str(tmp_path / "s.zarr")
    sel = {"longitude": slice(-20.0, 20.0), "latitude": slice(60.0, -10.0)}
    got = gbx_zarr_pyramid(
        spark_delta, str(src), out, sel=sel, tms="native", wrap_longitude=True
    )
    a = zarr.open_array(f"{src}/t", mode="r")[0]
    rows = slice(30, 100)  # latitude 59.5 .. -9.5
    want = np.concatenate([a[rows, 340:], a[rows, :20]], axis=1)
    b = zarr.open_array(f"{out}/0/t", mode="r")[0]
    assert got["levels"]["0"] == list(want.shape) == [70, 40]
    np.testing.assert_array_equal(b, want)
    x = zarr.open_array(f"{out}/0/x", mode="r")[:]
    assert x[0] == pytest.approx(-19.5) and x[-1] == pytest.approx(19.5)


def test_a_regional_source_east_of_180_is_shifted_not_rolled(spark_delta, tmp_path):
    src = H.global_0_360_store(tmp_path / "g.zarr")
    out = str(tmp_path / "e.zarr")
    sel = {"longitude": slice(200.0, 250.0)}
    gbx_zarr_pyramid(
        spark_delta, str(src), out, sel=sel, tms="native", wrap_longitude=True
    )
    a = zarr.open_array(f"{src}/t", mode="r")[0, :, 200:250]
    np.testing.assert_array_equal(zarr.open_array(f"{out}/0/t", mode="r")[0], a)
    x = zarr.open_array(f"{out}/0/x", mode="r")[:]
    assert x[0] == pytest.approx(200.5 - 360) and x[-1] == pytest.approx(249.5 - 360)
    assert _layout0(out)["spatial:transform"][2] == pytest.approx(200.0 - 360)


@pytest.mark.parametrize("atom_bytes", [None, 1 << 17], ids=["chunks", "bands"])
def test_the_wrapped_pyramid_is_the_same_bytes_however_the_work_is_cut(
    spark_delta, tmp_path, monkeypatch, atom_bytes
):
    """Cut independence across the stored seam. A 0.5 degree global 0..360 store, one variable a resampling method,
    four steps with different NaN masks. Every level has tiles whose source windows read both ends of the stored
    longitude axis (a window passes its tile by two cells, and zoom 0 is one tile over the seam). A default build and
    a build of a unit a chunk with a 1 or 2 MiB budget are equal in every bit."""
    from databricks.labs.gbx.zarr import _pyramid, _read

    names = [f"v_{m}" for m in RESAMPLING]
    src = H.global_0_360_store(
        tmp_path / "g.zarr", steps=4, deg=0.5, variables=names, noisy=True
    )
    kw = {"variables": names, "resampling": {f"v_{m}": m for m in RESAMPLING}}
    if atom_bytes:
        monkeypatch.setattr(_pyramid, "_ATOM_BYTES", atom_bytes)
    whole = str(tmp_path / "whole.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), whole, **kw)
    assert list(got["levels"])[-1] == "0" and len(got["levels"]) >= 3
    for mib in (2, 1):
        cut = str(tmp_path / f"cut{mib}.zarr")
        with monkeypatch.context() as m:
            m.setattr(_read, "_budget_bytes", lambda mib=mib: mib << 20)
            gbx_zarr_pyramid(spark_delta, str(src), cut, shards=False, **kw)
        for lv in got["levels"]:
            for n in names:
                np.testing.assert_array_equal(
                    zarr.open_array(f"{cut}/{lv}/{n}", mode="r")[:],
                    zarr.open_array(f"{whole}/{lv}/{n}", mode="r")[:],
                    err_msg=f"{n} at zoom {lv}, budget {mib} MiB",
                )
    # the test is about the stored seam: atoms of the finest level read both ends of the longitude axis
    from databricks.labs.gbx.zarr import _pyramid as P

    plan = P.plan_pyramid(None, str(src), **{**P.defaults(), **kw})
    arrays = P._arrays(plan, None, None, 2 << 20, 1)
    b = P._build_of(plan, arrays, str(tmp_path / "x"), 2 << 20)
    arr = arrays[(b.order[0], names[0])]
    lv = b.levels[b.order[0]]
    ny, nx = arr.meta.shape[-2:]
    across = [
        a
        for a in P._atoms(b, arr, lv, 0, ny, 0, nx, 12)
        if len(P._x_runs(b, a.window[2], a.window[3])) == 2
    ]
    assert across, "no finest-level atom reads across the stored seam"
    # the seam is data, not fill, in the finest level of every step
    top = got["levels"][next(iter(got["levels"]))]
    arr = zarr.open_array(f"{whole}/{next(iter(got['levels']))}/v_average", mode="r")
    mid = top[1] // 2
    assert np.isfinite(arr[0, top[0] // 2, mid - 2 : mid + 2]).any()


def _lon_store(path, lon, lat0=10.5, ny=10):
    """``t`` over ``(latitude, longitude)`` on a 1 degree grid whose longitude centres are ``lon``."""
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    lat = lat0 - np.arange(ny, dtype="f8")
    for name, vals, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", np.asarray(lon, "f8"), "degrees_east"),
    ):
        a = g.create_array(name, shape=vals.shape, chunks=vals.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("t", shape=(ny, len(lon)), chunks=(ny, len(lon)), dtype="f4",
                       dimension_names=("latitude", "longitude"))  # fmt: skip
    v[:] = np.arange(ny * len(lon), dtype="f4").reshape(ny, len(lon))
    return path


def _plan(path, **kw):
    from databricks.labs.gbx.zarr import _pyramid as P

    return P.plan_pyramid(None, str(path), **{**P.defaults(), **kw})


@pytest.mark.parametrize(
    "lon, left, cols, first",
    [
        # 1 degree, 0.5 .. 359.5: the centres past 180 move west, the roll starts at stored column 180
        (np.arange(360) + 0.5, -180.0, 360, 180),
        # ERA5: 0.25 degree, 0 .. 359.75; the centre at 180 stays, so the grid runs -179.875 .. 180.125
        (np.arange(1440) * 0.25, -179.875, 1440, 721),
        # stored 0..360 inclusive: the last centre is the first again and is dropped
        (np.arange(361) * 1.0, -179.5, 360, 181),
        # wholly east of 180: shifted by 360, not rolled
        (np.arange(60) + 190.5, 190.0 - 360, 60, 0),
    ],
    ids=["0.5..359.5", "era5", "inclusive", "east-of-180"],
)
def test_the_plan_puts_longitudes_into_minus_180_180(tmp_path, lon, left, cols, first):
    plan = _plan(_lon_store(tmp_path / "s.zarr", lon))
    assert plan.wrap is True and plan.src_shape[1] == cols
    assert plan.src_transform[2] == pytest.approx(left)
    xpos = plan.positions[plan.dims[-1]]
    assert xpos[0] == first and len(xpos) == cols
    assert sorted(xpos.tolist()) == sorted(set(xpos.tolist()))  # no column twice
    z = plan.levels[0]  # the tiles are inside the world
    assert 0 <= z.x0 <= z.x1 < 2**z.z


def test_a_grid_inside_180_is_left_alone(tmp_path):
    plan = _plan(_lon_store(tmp_path / "s.zarr", np.arange(360) - 179.5))
    assert plan.src_transform[2] == pytest.approx(-180.0)
    assert plan.positions[plan.dims[-1]].tolist() == list(range(360))


def test_a_source_that_crosses_180_without_the_whole_circle_is_refused(tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    path = _lon_store(tmp_path / "s.zarr", np.arange(30) + 170.5)
    with pytest.raises(ZarrUnsupported, match="cross 180 without covering.*Fix:"):
        _plan(path)
    # as a native pyramid it stays as it is
    assert _plan(path, tms="native").src_transform[2] == pytest.approx(170.0)


def test_longitudes_past_360_are_refused(tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    path = _lon_store(tmp_path / "s.zarr", np.arange(60) + 340.5)
    with pytest.raises(ZarrUnsupported, match="beyond \\+-180.*Fix:.*from -180 to 360"):
        _plan(path)


def test_a_selection_across_the_antimeridian_is_refused(tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    path = _lon_store(tmp_path / "s.zarr", np.arange(360) - 179.5)
    with pytest.raises(ZarrUnsupported, match="crosses the antimeridian.*Fix:"):
        _plan(path, sel={"longitude": slice(170.0, -170.0)})


def test_wrap_false_is_fine_for_a_source_inside_180(tmp_path):
    plan = _plan(
        _lon_store(tmp_path / "s.zarr", np.arange(360) - 179.5), wrap_longitude=False
    )
    assert plan.wrap is False and plan.src_transform[2] == pytest.approx(-180.0)


def test_wrap_false_with_a_regional_source_east_of_180_is_refused(tmp_path):
    path = _lon_store(tmp_path / "s.zarr", np.arange(60) + 190.5)
    with pytest.raises(ValueError, match="leave wrap_longitude unset"):
        _plan(path, wrap_longitude=False)
    assert _plan(path, tms="native", wrap_longitude=False).wrap is False


def test_a_window_across_the_stored_seam_is_two_runs_in_plan_order(tmp_path):
    from databricks.labs.gbx.zarr import _pyramid as P

    plan = _plan(_lon_store(tmp_path / "s.zarr", np.arange(360) + 0.5))
    arrays = P._arrays(plan, None, None, 64 << 20, 1)
    b = P._build_of(plan, arrays, str(tmp_path / "x"), 64 << 20)
    assert P._x_runs(b, 100, 200) == [(280, 360, False), (0, 20, False)]
    assert P._x_runs(b, 0, 10) == [(180, 190, False)]
    assert P._x_runs(b, 175, 185) == [(355, 360, False), (0, 5, False)]
    assert P._runs([4, 3, 2, 9, 10]) == [(2, 5, True), (9, 11, False)]
    assert P._runs([7]) == [(7, 8, False)] and P._runs([]) == []


def test_a_registered_table_over_a_0_360_grid_builds_the_same_pyramid(
    spark_delta, tmp_path, monkeypatch
):
    """The rows a unit carries cover both runs of columns an atom window reads across the stored seam."""
    from databricks.labs.gbx.zarr import _read
    from databricks.labs.gbx.zarr._access import FUSE

    src = H.global_0_360_store(tmp_path / "g.zarr", steps=2, deg=1.0, noisy=True)
    reg = H.registered_source(monkeypatch, src)
    monkeypatch.setattr(_read, "_open_source", lambda *a, **k: reg)
    monkeypatch.setattr(_read, "source_access", lambda *a, **k: FUSE)
    a, b = str(tmp_path / "plain.zarr"), str(tmp_path / "table.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), a)
    gbx_zarr_pyramid(spark_delta, "cat.sch.t", b, source_type="table")
    for lv in got["levels"]:
        np.testing.assert_array_equal(
            zarr.open_array(f"{a}/{lv}/t", mode="r")[:],
            zarr.open_array(f"{b}/{lv}/t", mode="r")[:],
        )


# --- N-D roles, labels and the forecast blocks ----------------------------------------


def test_forecast_cube_roles_lead_and_valid(spark_delta, tmp_path):
    out = str(tmp_path / "f.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(forecast_store(tmp_path / "s.zarr")), out, tms="native"
    )
    cube = _cube(out)
    assert [d["role"] for d in cube["dimensions"]] == ["init", "lead"]
    assert cube["lead"] == {
        "name": "lead_time",
        "values": ["PT0S", "PT6H", "PT12H", "PT18H", "P1D"],
        "period": "PT6H",
    }
    assert cube["valid"] == {
        "min": "2024-09-24T00:00:00Z",
        "max": "2024-09-26T00:00:00Z",
    }
    assert len(cube["time"]["values"]) == 2  # the time-role axis is init
    lead = zarr.open_array(f"{out}/0/lead_time", mode="r")
    assert (
        lead.attrs["standard_name"] == "forecast_period"
        and lead.attrs["units"] == "hours"
    )
    assert lead.dtype == np.dtype("int64")
    init = zarr.open_array(f"{out}/0/init_time", mode="r")
    assert init.attrs["standard_name"] == "forecast_reference_time"
    assert init.attrs["units"].startswith("hours since")
    assert [d["kind"] for d in cube["dimensions"]] == ["time", "duration"]


def test_irregular_leads_have_no_period(spark_delta, tmp_path):
    path = forecast_store(tmp_path / "s.zarr")
    zarr.open_array(f"{path}/lead_time", mode="r+")[:] = [0, 3, 6, 12, 18]
    gbx_zarr_pyramid(spark_delta, str(path), str(tmp_path / "f.zarr"), tms="native")
    assert _cube(tmp_path / "f.zarr")["lead"]["period"] is None


def test_a_cube_with_no_lead_has_no_lead_or_valid_blocks(spark_delta, tmp_path):
    out = str(tmp_path / "e.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.era5_box_store(tmp_path / "s.zarr")), out, tms="native"
    )
    cube = _cube(out)
    assert cube["lead"] is None and cube["valid"] is None
    assert [d["kind"] for d in cube["dimensions"]] == ["time"]


def test_valid_spans_the_selected_runs_and_leads(spark_delta, tmp_path):
    """Valid time is the first run plus the first lead to the last run plus the last lead, of what is selected."""
    out = str(tmp_path / "f.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(forecast_store(tmp_path / "s.zarr")),
        out,
        tms="native",
        sel={"lead_time": slice("PT6H", "PT12H")},
    )
    cube = _cube(out)
    assert cube["lead"]["values"] == ["PT6H", "PT12H"]
    assert cube["valid"] == {
        "min": "2024-09-24T06:00:00Z",
        "max": "2024-09-25T12:00:00Z",
    }


def test_labels_and_members(spark_delta, tmp_path):
    out = str(tmp_path / "l.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.labelled_store(tmp_path / "s.zarr")),
        out,
        tms="native",
        roles={"scenario": "scenario"},
    )
    dim = _cube(out)["dimensions"][0]
    assert dim == {
        "name": "scenario",
        "role": "scenario",
        "size": 3,
        "kind": "label",
        "values": ["ssp126", "ssp245", "ssp585"],
    }
    s = zarr.open_array(f"{out}/0/scenario", mode="r")
    assert s.dtype == np.dtype("int32")
    assert s.attrs["gbx:labels"] == ["ssp126", "ssp245", "ssp585"]
    np.testing.assert_array_equal(s[:], [0, 1, 2])


def test_selected_labels_are_renumbered_with_their_labels(spark_delta, tmp_path):
    out = str(tmp_path / "l.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.labelled_store(tmp_path / "s.zarr")),
        out,
        tms="native",
        roles={"scenario": "scenario"},
        sel={"scenario": ["ssp245", "ssp585"]},
    )
    s = zarr.open_array(f"{out}/0/scenario", mode="r")
    assert s.attrs["gbx:labels"] == ["ssp245", "ssp585"]
    np.testing.assert_array_equal(s[:], [0, 1])
    v = zarr.open_array(f"{out}/0/v", mode="r")[:]
    src = zarr.open_array(f"{tmp_path / 's.zarr'}/v", mode="r")[:]
    np.testing.assert_array_equal(v, src[1:])
    assert _cube(out)["dimensions"][0]["values"] == ["ssp245", "ssp585"]


def test_members_keep_their_numbers(spark_delta, tmp_path):
    src = tmp_path / "m.zarr"
    g = zarr.open_group(str(src), mode="w", zarr_format=3)
    n = g.create_array("number", shape=(3,), chunks=(3,), dtype="i8", dimension_names=("number",),
                       attributes={"standard_name": "realization"})  # fmt: skip
    n[:] = [0, 5, 9]
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(name, shape=(2,), chunks=(2,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("t", shape=(3, 2, 2), chunks=(3, 2, 2), dtype="f4",
                       dimension_names=("number", "latitude", "longitude"))  # fmt: skip
    v[:] = np.arange(12, dtype="f4").reshape(3, 2, 2)
    out = str(tmp_path / "o.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    dim = _cube(out)["dimensions"][0]
    assert dim == {
        "name": "number",
        "role": "member",
        "size": 3,
        "kind": "number",
        "values": [0, 5, 9],
    }
    num = zarr.open_array(f"{out}/0/number", mode="r")
    np.testing.assert_array_equal(num[:], [0, 5, 9])
    assert num.attrs["standard_name"] == "realization"


def test_dimension_order_spatial_last(spark_delta, tmp_path):
    out = str(tmp_path / "f.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(forecast_store(tmp_path / "s.zarr")), out, tms="native"
    )
    assert zarr.open_array(f"{out}/0/t2m", mode="r").metadata.dimension_names == (
        "init_time",
        "lead_time",
        "y",
        "x",
    )
    x = zarr.open_array(f"{out}/0/x", mode="r")
    assert x.attrs["standard_name"] == "longitude"


def test_every_level_group_carries_each_leading_coordinate(spark_delta, tmp_path):
    out = str(tmp_path / "f.zarr")
    src = forecast_store(tmp_path / "s.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, tms="native")
    for name in ("init_time", "lead_time"):
        a = zarr.open_array(f"{src}/{name}", mode="r")
        b = zarr.open_array(f"{out}/0/{name}", mode="r")
        np.testing.assert_array_equal(a[:], b[:])
        assert dict(a.attrs) == dict(b.attrs)


def test_a_forecast_cube_builds_as_a_web_pyramid_with_its_coordinates_in_every_level(
    spark_delta, tmp_path
):
    src = forecast_store(tmp_path / "s.zarr")
    out = str(tmp_path / "w.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), out)
    assert got["steps_written"] == 2 and len(got["levels"]) >= 1
    for lv in got["levels"]:
        t2m = zarr.open_array(f"{out}/{lv}/t2m", mode="r")
        assert t2m.shape[:2] == (2, 5) and t2m.metadata.dimension_names == (
            "init_time",
            "lead_time",
            "y",
            "x",
        )
        for name in ("init_time", "lead_time"):
            np.testing.assert_array_equal(
                zarr.open_array(f"{out}/{lv}/{name}", mode="r")[:],
                zarr.open_array(f"{src}/{name}", mode="r")[:],
            )
    # run 1, lead 3 is value 8 everywhere the source has data
    finest = zarr.open_array(f"{out}/{next(iter(got['levels']))}/t2m", mode="r")
    cells = finest[1, 3][np.isfinite(finest[1, 3])]
    assert cells.size and np.all(cells == 8.0)
    assert _cube(out)["lead"]["period"] == "PT6H"
