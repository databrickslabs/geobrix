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


@pytest.mark.parametrize("method", ["average", "bilinear", "nearest"])
def test_wrap_longitude_seam_has_no_gap(spark_delta, tmp_path, method):
    """A 0..360 global source into WebMercatorQuad: the seam column is filled and equals a rolled reference. The
    reference is padded with columns from across the dateline, so a kernel at the world's edge sees its neighbours.
    """
    src = H.global_0_360_store(
        tmp_path / "g.zarr"
    )  # 1-degree, lon 0.5..359.5, a field continuous across 180
    out = str(tmp_path / "w.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), out, max_zoom=1, resampling=method)
    z1 = zarr.open_array(f"{out}/1/t", mode="r")[0]
    mid = z1.shape[1] // 2
    assert not np.isnan(z1[z1.shape[0] // 2, mid - 2 : mid + 2]).any()
    ref = H.reference_web_warp(
        H.rolled_minus180(src, pad=4),
        z=1,
        layout=H.rolled_minus180(src),
        method=method,
    )
    np.testing.assert_allclose(z1, ref, rtol=1e-5, equal_nan=True)
    # the west and east columns of the world are the ones a missing margin would change
    assert np.isfinite(z1[100:-100, [0, -1]]).all()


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


def _east_to_west(src, out):
    """A copy of the global 0..360 store ``src`` with its longitude stored east to west (359.75 .. 0.25)."""
    g = zarr.open_group(str(src), mode="r")
    h = zarr.open_group(str(out), mode="w", zarr_format=3)
    for name in ("time", "latitude"):
        a = h.create_array(name, shape=g[name].shape, chunks=g[name].chunks, dtype=g[name].dtype,
                           dimension_names=(name,), attributes=dict(g[name].attrs))  # fmt: skip
        a[:] = g[name][:]
    lon = np.asarray(g["longitude"][:])[::-1]
    a = h.create_array("longitude", shape=lon.shape, chunks=lon.shape, dtype="f8", dimension_names=("longitude",),
                       attributes=dict(g["longitude"].attrs))  # fmt: skip
    a[:] = lon
    t = g["t"]
    v = h.create_array("t", shape=t.shape, chunks=t.chunks, dtype=t.dtype, fill_value=float("nan"),
                       dimension_names=("time", "latitude", "longitude"))  # fmt: skip
    v[:] = np.asarray(t[:])[:, :, ::-1]
    return out


def test_a_wrapped_pyramid_of_a_descending_global_longitude_reads_across_the_seam(
    spark_delta, tmp_path
):
    """A source stored east to west is rolled to -180..180 like the ascending one: the level's values, the columns on
    either side of the dateline included, equal an independent numpy reading of the source by label.
    """
    up = H.global_0_360_store(tmp_path / "g.zarr", steps=2, deg=0.5, noisy=True)
    down = _east_to_west(up, tmp_path / "d.zarr")
    lon = zarr.open_array(f"{down}/longitude", mode="r")[:]
    assert lon[0] > lon[-1]  # stored east to west
    out = str(tmp_path / "r.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(down),
        out,
        tms="native",
        levels=2,
        wrap_longitude=True,
        shards=False,
    )
    b = zarr.open_array(f"{out}/0/t", mode="r")[:]
    x = zarr.open_array(f"{out}/0/x", mode="r")[:]
    assert x[0] == pytest.approx(-179.75) and x[-1] == pytest.approx(179.75)
    a = zarr.open_array(f"{down}/t", mode="r")[:]
    want = np.empty_like(b)
    for j, xj in enumerate(
        x
    ):  # the stored column whose label is this longitude, found by label
        want[..., j] = a[..., int(np.argmin(np.abs(lon - (xj % 360.0))))]
    np.testing.assert_array_equal(b, want)
    west, east = int(np.argmin(np.abs(x + 179.75))), int(np.argmin(np.abs(x - 179.75)))
    for col, label in ((west, 180.25), (east, 179.75)):  # either side of the dateline
        np.testing.assert_array_equal(
            b[..., col], a[..., int(np.argmin(np.abs(lon - label)))]
        )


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


_FLOAT_METHODS = list(RESAMPLING)
_CLASS_METHODS = [
    "nearest",
    "mode",
    "min",
    "max",
]  # the methods that keep a uint8 class


def _warp_ref(lv, array, transform, method, dtype, nodata=True):
    """A whole-level warp of a periodically padded source onto level ``lv`` (what a kernel at the dateline sees).
    ``nodata=False`` leaves NaN unmarked: GDAL's sum with NaN as nodata fills and empties cells by the window it is
    given, so a source with no NaN is warped without it."""
    from rasterio.warp import Resampling, reproject

    from databricks.labs.gbx.core.crs import resolve_crs

    floaty = np.dtype(dtype).kind == "f"
    out = np.full(lv.shape, np.nan if floaty else 0, dtype)
    reproject(
        array.astype(dtype),
        out,
        src_transform=H.rasterio.Affine(*transform),
        src_crs=resolve_crs("EPSG:4326"),
        dst_transform=lv.transform_affine,
        dst_crs=resolve_crs(lv.crs),
        resampling=Resampling[method],
        src_nodata=float("nan") if floaty and nodata else None,
        dst_nodata=float("nan") if floaty and nodata else None,
    )
    return out


def _coarser_ref(fine, fine_lv, lv, method, arr):
    """The level ``lv`` from the finer ``fine`` as a task makes it (``_coarser_unit``), over the whole level."""
    from databricks.labs.gbx.zarr import _pyramid as P

    oy, ox = P._offsets(fine_lv, lv)
    cy, cx = lv.shape
    fy0, fy1, fx0, fx1 = oy, 2 * cy + oy, ox, 2 * cx + ox
    ry0, ry1 = max(fy0, 0), min(fy1, fine.shape[0])
    rx0, rx1 = max(fx0, 0), min(fx1, fine.shape[1])
    pad = (ry0 - fy0, fy1 - ry1, rx0 - fx0, fx1 - rx1)
    block = fine[None, ry0:ry1, rx0:rx1]
    dtype = np.dtype(arr.meta.dtype)
    return P._pad_cells(block, pad, arr.method, arr.missing, arr.fill, dtype)[0]


@pytest.mark.parametrize(
    "tms, finest", [("WebMercatorQuad", "3"), ("WorldCRS84Quad", "2")]
)
def test_the_dateline_columns_of_an_era5_grid_match_a_periodic_reference(
    spark_delta, tmp_path, tms, finest
):
    """ARCO-ERA5's layout: 0.25 degrees, longitudes 0..359.75 (a centre at exactly 180), latitudes 90..-90 with the
    poles. The cell at 180 covers the west edge of the world as much as the east one, so a kernel at either edge
    must see across the dateline. Every method on a float variable and every class-keeping method on a uint8 variable
    with no fill, at every level: the first and last columns equal a warp of the source padded with columns from the
    other side (the levels below the finest are the reductions of that reference)."""
    from databricks.labs.gbx.zarr import _pyramid as P

    names = [f"f_{m}" for m in _FLOAT_METHODS] + [f"u_{m}" for m in _CLASS_METHODS]
    src = H.global_0_360_store(
        tmp_path / "g.zarr",
        deg=0.25,
        lon0=0.0,
        poles=True,
        variables=[n for n in names if n.startswith("f_")],
        classes=[n for n in names if n.startswith("u_")],
        flat=("f_sum",),
    )
    how = {n: n[2:] for n in names}
    out = str(tmp_path / "w.zarr")
    got = gbx_zarr_pyramid(
        spark_delta, str(src), out, tms=tms, variables=names, resampling=how
    )
    assert list(got["levels"])[0] == finest
    plan = P.plan_pyramid(
        None,
        str(src),
        **{**P.defaults(), "tms": tms, "variables": names, "resampling": how},
    )
    arrays = P._arrays(plan, None, None, 64 << 20, 1)
    width = 2 ** (
        len(plan.levels) - 1
    )  # the finest columns the coarsest level's first column reduces
    edge = {"west": slice(0, width), "east": slice(-width, None)}
    for n in names:
        kind = n[0]
        ref_first = None
        for i, lv in enumerate(plan.levels):
            have = zarr.open_array(f"{out}/{lv.name}/{n}", mode="r")[0]
            arr = arrays[(lv.name, n)]
            if i == 0:
                g = zarr.open_group(str(src), mode="r")
                lon = np.asarray(g["longitude"][:])
                first = int(np.argmax(lon > 180.0))
                pad = 8
                data = np.roll(np.asarray(g[n][0]), -first, axis=1)
                data = np.concatenate([data[:, -pad:], data, data[:, :pad]], axis=1)
                step = float(lon[1] - lon[0])
                tr = (
                    step,
                    0.0,
                    float(lon[first]) - 360 - step / 2 - pad * step,
                    0.0,
                    -step,
                    90.0 + step / 2,
                )
                full = _warp_ref(
                    lv, data, tr, arr.method, arr.meta.dtype, nodata=arr.method != "sum"
                )
                ref = have.copy()
                for sl in edge.values():
                    ref[:, sl] = full[:, sl]
            else:
                ref = _coarser_ref(ref_first, plan.levels[i - 1], lv, arr.method, arr)
            ref_first = ref
            w = max(1, width >> i)
            for side, sl in (("west", slice(0, w)), ("east", slice(-w, None))):
                msg = f"{tms} {n} level {lv.name} {side}"
                if arr.method == "sum":
                    # GDAL's sum has no whole-level reference here (what a cell holds follows the window it was given),
                    # so the variable is the same in every column: the edge columns must equal the ones beside them
                    inner = (
                        have[:, w + 1 : w + 2]
                        if side == "west"
                        else have[:, -w - 2 : -w - 1]
                    )
                    assert np.isfinite(have[:, sl]).all(), msg
                    np.testing.assert_allclose(
                        have[:, sl],
                        np.broadcast_to(inner, have[:, sl].shape),
                        rtol=2e-3,
                        err_msg=msg,
                    )  # GDAL sums to ~1e-3 of the same area at a window edge
                elif arr.method == "bilinear":
                    np.testing.assert_allclose(
                        have[:, sl], ref[:, sl], rtol=1e-5, equal_nan=True, err_msg=msg
                    )
                else:
                    np.testing.assert_array_equal(have[:, sl], ref[:, sl], err_msg=msg)
            if kind == "u":
                assert set(np.unique(have)) <= {0, 1, 2, 3, 4}
                col = have[:, 0]
                inside = (
                    np.abs(np.arange(have.shape[0]) - have.shape[0] / 2)
                    < have.shape[0] / 4
                )
                assert (
                    col[inside] != 0
                ).all(), f"{n} level {lv.name}: class 0 on the dateline"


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
    "lon, left, cols, first, periodic",
    [
        # 1 degree, 0.5 .. 359.5: the centres past 180 move west, the roll starts at stored column 180
        (np.arange(360) + 0.5, -180.0, 360, 180, True),
        # ERA5: 0.25 degree, 0 .. 359.75; the centre at 180 stays, so the grid runs -179.875 .. 180.125
        (np.arange(1440) * 0.25, -179.875, 1440, 721, True),
        # stored 0..360 inclusive: the last centre is the first again and is dropped
        (np.arange(361) * 1.0, -179.5, 360, 181, True),
        # wholly east of 180: shifted by 360, not rolled
        (np.arange(60) + 190.5, 190.0 - 360, 60, 0, False),
    ],
    ids=["0.5..359.5", "era5", "inclusive", "east-of-180"],
)
def test_the_plan_puts_longitudes_into_minus_180_180(
    tmp_path, lon, left, cols, first, periodic
):
    plan = _plan(_lon_store(tmp_path / "s.zarr", lon))
    assert plan.wrap is True and plan.src_shape[1] == cols
    assert (
        plan.periodic is periodic
    )  # a grid round the whole circle is read modulo its columns
    assert plan.src_transform[2] == pytest.approx(left)
    xpos = plan.positions[plan.dims[-1]]
    assert xpos[0] == first and len(xpos) == cols
    assert sorted(xpos.tolist()) == sorted(set(xpos.tolist()))  # no column twice
    z = plan.levels[0]  # the tiles are inside the world
    assert 0 <= z.x0 <= z.x1 < 2**z.z


def test_a_window_past_the_edge_of_a_full_circle_grid_reads_the_other_side(tmp_path):
    """ERA5's layout: plan column -1 is the cell at 180 (the last plan column), -2 the one before it, and plan column
    1440 is the first stored column. The 180 cell and the one east of it are stored next to each other, so the
    margin and the first columns are one run."""
    from databricks.labs.gbx.zarr import _pyramid as P

    plan = _plan(_lon_store(tmp_path / "s.zarr", np.arange(1440) * 0.25))
    arrays = P._arrays(plan, None, None, 64 << 20, 1)
    b = P._build_of(plan, arrays, str(tmp_path / "x"), 64 << 20)
    assert P._x_runs(b, -2, 2) == [(719, 723, False)]
    assert P._x_runs(b, 1438, 1442) == [(719, 723, False)]
    w = P._source_window(b, plan.levels[0], 0, 256, 0, 256)
    assert w[2] < 0  # the window is not cut at the first plan column


def test_a_grid_inside_180_is_left_alone(tmp_path):
    plan = _plan(_lon_store(tmp_path / "s.zarr", np.arange(360) - 179.5))
    assert plan.src_transform[2] == pytest.approx(-180.0)
    assert plan.positions[plan.dims[-1]].tolist() == list(range(360))


def test_a_source_that_crosses_180_without_the_whole_circle_gets_a_full_circle_grid(
    tmp_path,
):
    """170.5..199.5 is data on both sides of the dateline: the plan grid is the whole circle, and the columns the
    source does not have are not stored columns (-1) that a build fills."""
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    path = _lon_store(tmp_path / "s.zarr", np.arange(30) + 170.5)
    plan = _plan(path)
    cols = plan.positions[plan.dims[-1]]
    assert plan.src_shape[1] == 360 and plan.periodic
    assert plan.src_transform[2] == pytest.approx(-180.0)
    assert (cols >= 0).sum() == 30 and (cols < 0).sum() == 330
    # 170.5 .. 179.5 are the last plan columns, 180.5 .. 199.5 (= -179.5 .. -160.5) the first
    assert cols[:20].tolist() == list(range(10, 30)) and cols[-10:].tolist() == list(
        range(10)
    )
    assert plan.levels[0].x0 == 0 and plan.levels[0].x1 == 2 ** plan.levels[0].z - 1
    # a native level would be 360 degrees wide and empty: it is refused, with the way out
    with pytest.raises(
        ZarrUnsupported, match="cross 180 without covering.*Fix:.*tile matrix set"
    ):
        _plan(path, tms="native", wrap_longitude=True)
    assert _plan(path, tms="native").src_transform[2] == pytest.approx(170.0)


def test_a_pacific_box_is_a_full_circle_grid_in_either_tile_matrix_set(tmp_path):
    for tms in ("WebMercatorQuad", "WorldCRS84Quad"):
        plan = _plan(
            _lon_store(tmp_path / f"{tms}.zarr", np.arange(120) + 120.5), tms=tms
        )
        cols = plan.positions[plan.dims[-1]]
        assert plan.src_shape[1] == 360 and (cols >= 0).sum() == 120
        # 120.5 .. 179.5 then -179.5 .. -120.5: stored 0..59 are plan 300..359, stored 60..119 plan 0..59
        assert (
            cols[0] == 60
            and cols[59] == 119
            and cols[60] == -1
            and cols[300] == 0
            and cols[-1] == 59
        )


def test_longitudes_past_360_are_refused(tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    path = _lon_store(tmp_path / "s.zarr", np.arange(60) + 340.5)
    with pytest.raises(ZarrUnsupported, match="beyond \\+-180.*Fix:.*from -180 to 360"):
        _plan(path)


def test_a_selection_across_the_antimeridian_is_a_full_circle_grid(tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    path = _lon_store(tmp_path / "s.zarr", np.arange(360) - 179.5)
    sel = {"longitude": slice(170.0, -170.0)}
    plan = _plan(path, sel=sel)
    cols = plan.positions[plan.dims[-1]]
    assert plan.src_shape[1] == 360 and (cols >= 0).sum() == 20
    with pytest.raises(ZarrUnsupported, match="cross 180 without covering.*Fix:"):
        _plan(path, sel=sel, tms="native", wrap_longitude=True)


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


# --- a source that crosses the dateline without covering the circle -------------------

BOXES = [(170.0, 200.0), (120.0, 240.0)]
BOX_IDS = ["170..200", "pacific"]


@pytest.mark.parametrize("box", BOXES, ids=BOX_IDS)
@pytest.mark.parametrize("tms", ["WebMercatorQuad", "WorldCRS84Quad"])
def test_a_box_across_the_dateline_builds_and_equals_a_reference(
    spark_delta, tmp_path, box, tms
):
    """The labels lo..hi of a 0..360 store, a box with data on both sides of the dateline. The plan grid is the whole
    circle, the columns the box lacks are filled, and every method equals a warp of the same data placed on -180..180
    (periodic padding, NaN outside the box) onto the same level. Chunks with no data are not written.
    """
    from databricks.labs.gbx.zarr import _pyramid as P

    names = [f"v_{m}" for m in RESAMPLING]
    src = H.global_0_360_store(
        tmp_path / "g.zarr", deg=1.0, variables=names, noisy=True
    )
    how = {n: n[2:] for n in names}
    sel = {"longitude": slice(*box)}
    out = str(tmp_path / "w.zarr")
    got = gbx_zarr_pyramid(
        spark_delta, str(src), out, tms=tms, variables=names, resampling=how, sel=sel
    )
    plan = P.plan_pyramid(
        None,
        str(src),
        **{
            **P.defaults(),
            "tms": tms,
            "variables": names,
            "resampling": how,
            "sel": sel,
        },
    )
    lv = plan.levels[0]
    assert list(got["levels"])[0] == lv.name and plan.src_shape[1] == 360
    for n in names:
        rolled, tr = H.rolled_minus180(src, n, pad=8, box=box)
        ref = _warp_ref(lv, rolled, tr, n[2:], "f4")
        have = zarr.open_array(f"{out}/{lv.name}/{n}", mode="r")[0]
        if n == "v_sum":
            # GDAL's sum with NaN as nodata fills and empties cells by the window it is given, so there is no
            # whole-level reference for it: the cells with data hold finite sums, and the cut test holds its bytes
            assert np.isfinite(have).any() and np.isnan(have).any()
            continue
        np.testing.assert_allclose(
            have, ref, rtol=1e-5, atol=1e-9, equal_nan=True, err_msg=n
        )
        assert np.isfinite(have).any() and np.isnan(have).any()


@pytest.mark.parametrize("box", BOXES, ids=BOX_IDS)
@pytest.mark.parametrize("atom_bytes", [None, 1 << 17], ids=["chunks", "bands"])
def test_a_box_across_the_dateline_is_the_same_bytes_however_the_work_is_cut(
    spark_delta, tmp_path, monkeypatch, box, atom_bytes
):
    """Cut independence for a box that crosses the dateline and the stored seam: a default build and a build of a unit
    a chunk with a 1 MiB budget are equal in every bit, every method, steps with different NaN masks.
    """
    from databricks.labs.gbx.zarr import _pyramid, _read

    names = [f"v_{m}" for m in RESAMPLING]
    src = H.global_0_360_store(
        tmp_path / "g.zarr", steps=3, deg=0.5, variables=names, noisy=True
    )
    kw = {
        "variables": names,
        "resampling": {f"v_{m}": m for m in RESAMPLING},
        "sel": {"longitude": slice(*box)},
    }
    if atom_bytes:
        monkeypatch.setattr(_pyramid, "_ATOM_BYTES", atom_bytes)
    whole = str(tmp_path / "whole.zarr")
    got = gbx_zarr_pyramid(spark_delta, str(src), whole, **kw)
    cut = str(tmp_path / "cut.zarr")
    with monkeypatch.context() as m:
        m.setattr(_read, "_budget_bytes", lambda: 1 << 20)
        gbx_zarr_pyramid(spark_delta, str(src), cut, shards=False, **kw)
    assert len(got["levels"]) >= 3
    for lv in got["levels"]:
        for n in names:
            np.testing.assert_array_equal(
                zarr.open_array(f"{cut}/{lv}/{n}", mode="r")[:],
                zarr.open_array(f"{whole}/{lv}/{n}", mode="r")[:],
                err_msg=f"{n} at zoom {lv}",
            )


@pytest.mark.parametrize("method", _CLASS_METHODS)
def test_classes_with_no_fill_across_the_dateline_keep_their_classes(
    spark_delta, tmp_path, method
):
    """A uint8 variable with no fill value has nothing to say 'no data' with, so the columns a box lacks are empty
    in the warp (as a float route) and become the output fill. Class 0 is not a class here and must not appear
    inside the box, nor move a class at its edge."""
    from databricks.labs.gbx.zarr import _pyramid as P

    src = H.global_0_360_store(tmp_path / "g.zarr", classes=["u"], variables=["t"])
    box = BOXES[0]
    out = str(tmp_path / "c.zarr")
    sel = {"longitude": slice(*box)}
    gbx_zarr_pyramid(
        spark_delta, str(src), out, variables=["u"], resampling=method, sel=sel
    )
    plan = P.plan_pyramid(
        None,
        str(src),
        **{**P.defaults(), "variables": ["u"], "resampling": method, "sel": sel},
    )
    lv = plan.levels[0]
    rolled, tr = H.rolled_minus180(src, "u", pad=8, box=box)
    ref = _warp_ref(lv, rolled, tr, method, "f4")
    want = np.where(np.isnan(ref), 0, ref).astype("u1")
    have = zarr.open_array(f"{out}/{lv.name}/u", mode="r")[0]
    assert have.dtype == np.dtype("u1")
    np.testing.assert_array_equal(have, want)
    assert set(np.unique(have)) <= {0, 1, 2, 3, 4} and (have > 0).any()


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


@pytest.mark.parametrize("fmt", [3, 2], ids=["v3 string", "v2 object"])
def test_a_string_coordinate_becomes_an_int_index_with_labels(
    spark_delta, tmp_path, fmt
):
    """The spec's main label case: scenario names stored as text. The pyramid writes an int32 index and the names in
    `gbx:labels`, keeps the coordinate's other attributes, and the result reads and samples back with the names.
    """
    from databricks.labs.gbx.zarr import gbx_zarr_read

    src = str(H.text_labelled_store(tmp_path / "t.zarr", fmt))
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta, src, out, tms="native", roles={"scenario": "scenario"}
    )
    s = zarr.open_array(f"{out}/0/scenario", mode="r")
    assert s.dtype == np.dtype("int32") and s.attrs["gbx:labels"] == [
        "ssp126",
        "ssp245",
        "ssp585",
    ]
    assert s.attrs["long_name"] == "emissions scenario"
    np.testing.assert_array_equal(s[:], [0, 1, 2])
    dim = _cube(out)["dimensions"][0]
    assert dim["kind"] == "label" and dim["values"] == ["ssp126", "ssp245", "ssp585"]
    rows = gbx_zarr_read(spark_delta, out, level=0, output="table").collect()
    assert sorted({r["scenario"] for r in rows}) == ["ssp126", "ssp245", "ssp585"]
    pts = spark_delta.createDataFrame([("POINT (10.0 41.0)",)], "geom STRING")
    a = sorted(
        (r["scenario"], r["v"])
        for r in gbx_zarr_sample(spark_delta, pts, src).collect()
    )
    b = sorted(
        (r["scenario"], r["v"])
        for r in gbx_zarr_sample(spark_delta, pts, out, level=0).collect()
    )
    assert a == b and len(a) == 3


def test_selected_text_labels_are_renumbered(spark_delta, tmp_path):
    src = str(H.text_labelled_store(tmp_path / "t.zarr"))
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        src,
        out,
        tms="native",
        sel={"scenario": ["ssp245", "ssp585"]},
    )
    s = zarr.open_array(f"{out}/0/scenario", mode="r")
    assert s.attrs["gbx:labels"] == ["ssp245", "ssp585"]
    np.testing.assert_array_equal(s[:], [0, 1])


def test_a_lead_that_does_not_decode_is_a_store_problem_unless_roles_said_so(tmp_path):
    from databricks.labs.gbx.zarr.errors import ZarrError, ZarrUnsupported

    path = forecast_store(tmp_path / "s.zarr")
    lead = zarr.open_array(f"{path}/lead_time", mode="r+")
    lead.attrs.update({"units": "hours since 2024-09-24T00:00:00"})
    with pytest.raises(ZarrUnsupported, match="lead_time.*Fix:.*days.*no 'since'") as e:
        _plan(path)
    assert isinstance(e.value, ZarrError)
    # asked for with roles=, a value the caller gave: an argument error
    plain = forecast_store(tmp_path / "p.zarr")
    zarr.open_array(f"{plain}/lead_time", mode="r+").attrs.update({"units": "1"})
    del zarr.open_array(f"{plain}/lead_time", mode="r+").attrs["standard_name"]
    with pytest.raises(ValueError, match="lead_time.*Fix:.*days"):
        _plan(plain, roles={"lead_time": "lead"})
    # days are a duration like hours
    days = forecast_store(tmp_path / "d.zarr")
    zarr.open_array(f"{days}/lead_time", mode="r+").attrs.update({"units": "days"})
    assert _plan(days).durations["lead_time"][1] == 6 * 86_400_000_000


def test_wrap_longitude_true_on_a_projected_grid_is_refused(tmp_path):
    path = str(H.projected_store(tmp_path / "p.zarr"))
    with pytest.raises(ValueError, match="wrap_longitude=True.*projected.*Fix:"):
        _plan(path, grid_crs="EPSG:5070", wrap_longitude=True)
    assert (
        _plan(path, grid_crs="EPSG:5070").wrap is True
    )  # the default is not an argument
    assert _plan(path, grid_crs="EPSG:5070", wrap_longitude=False).wrap is False


# --- the memory model counts the work dtype -------------------------------------------


@pytest.mark.parametrize(
    "dtype, gaps, work",
    [
        ("uint8", True, 4),
        ("int16", True, 4),
        ("int32", True, 8),
        ("uint32", True, 8),
        ("int32", False, 4),
        ("float64", False, 8),
    ],
)
def test_the_finest_memory_model_counts_the_work_dtype(tmp_path, dtype, gaps, work):
    """An integer with no missing marker, from a grid with columns the source lacks, is warped as float32 (itemsize 2
    or less) or float64: the model holds three such cells for each cell of the block, the window and the atom.
    """
    import dataclasses

    from databricks.labs.gbx.zarr import _pyramid as P

    src = H.era5_box_store(tmp_path / "s.zarr", hours=1)
    plan = _plan(src, tms="native")
    v = plan.variables[0]
    xdim = plan.dims[-1]
    pos = plan.positions[xdim].copy()
    if gaps:
        pos[3] = -1
    plan = dataclasses.replace(
        plan,
        dtypes={v: dtype},
        missing={v: None},
        positions={**plan.positions, xdim: pos},
    )
    cells = 256 * 256
    want = 3 * max(work, np.dtype(dtype).itemsize) * (cells + cells + 256 * 256)
    assert P._level_bytes(plan, 0, v, cells) == want


# --- a periodic grid is periodic whatever wrap_longitude says -------------------------


def test_a_global_source_is_periodic_with_wrap_longitude_false(tmp_path):
    """-180..180 whole: its edge columns are neighbours, so the plan is periodic however the wrap is asked for."""
    src = H.global_0_360_store(tmp_path / "g.zarr", deg=1.0, lon0=-179.5)
    assert _plan(src).periodic and _plan(src, wrap_longitude=True).periodic
    assert _plan(src, wrap_longitude=False).periodic
    assert _plan(src, tms="native", wrap_longitude=False).periodic
    # a regional source is not
    box = H.era5_box_store(tmp_path / "b.zarr", hours=1)
    assert not _plan(box, wrap_longitude=False).periodic
    # and a projected grid never is, whatever its x numbers span
    proj = H.projected_store(tmp_path / "p.zarr")
    assert not _plan(proj, grid_crs="EPSG:5070", wrap_longitude=False).periodic


@pytest.mark.parametrize("method", ["average", "bilinear", "nearest"])
def test_wrap_longitude_false_on_a_global_source_has_no_dateline_gap(
    spark_delta, tmp_path, method
):
    src = H.global_0_360_store(
        tmp_path / "g.zarr", deg=1.0, lon0=-179.5, variables=("t",), noisy=True
    )
    kw = {"resampling": method, "tms": "WorldCRS84Quad"}
    a = str(tmp_path / "a.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), a, **kw)
    b = str(tmp_path / "b.zarr")
    gbx_zarr_pyramid(spark_delta, str(src), b, wrap_longitude=False, **kw)
    for lv in _cube_levels(a):
        np.testing.assert_array_equal(
            zarr.open_array(f"{a}/{lv}/t", mode="r")[:],
            zarr.open_array(f"{b}/{lv}/t", mode="r")[:],
            err_msg=f"zoom {lv}",
        )


def _cube_levels(path):
    root = json.load(open(f"{path}/zarr.json"))["attributes"]
    return [item["asset"] for item in root["multiscales"]["layout"]]


# --- sum: an area-weighted total, and no number where nothing is --------------------


def _overlap(lo, hi, edges):
    """(cells, len(lo)): the fraction of each of the intervals lo..hi that each cell between ``edges`` covers."""
    got = np.minimum(edges[1:, None], hi[None]) - np.maximum(edges[:-1, None], lo[None])
    return np.clip(got, 0, None) / (hi - lo)[None]


def _sum_reference(vals, lat, lon, level):
    """The area-weighted sum of ``vals`` (NaN holes dropped) over each cell of a CRS84 ``level``, and the source cells
    that count under each (a source cell's fraction inside the level cell), in numpy: separable in longitude and
    latitude. A cell with no valid source under it has coverage 0."""
    ny, nx = level.shape
    a, _, c, _, e, f = level.transform
    xe = c + a * np.arange(nx + 1)
    ye = (f + e * np.arange(ny + 1))[::-1]
    sx, sy = abs(lon[1] - lon[0]), abs(lat[1] - lat[0])
    # a global source is periodic: its cells count again 360 degrees either side
    wx = sum(
        _overlap(lon - sx / 2 + s, lon + sx / 2 + s, xe) for s in (-360.0, 0.0, 360.0)
    )
    wy = _overlap((lat - sy / 2)[::-1], (lat + sy / 2)[::-1], ye)[::-1][:, ::-1]
    valid = ~np.isnan(vals)
    total = wy @ np.where(valid, vals, 0.0).astype("f8") @ wx.T
    return total, wy @ valid.astype("f8") @ wx.T


def _holey(shape, seed):
    rng = np.random.default_rng(seed)
    vals = (rng.random(shape) * 10 + 1).astype("f4")
    holes = rng.random(shape) < 0.15
    holes[10:30, 20:55] = True
    vals[holes] = np.nan
    return vals


def _latlon_store(path, vals, lat, lon):
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    for name, v, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", lon, "degrees_east"),
    ):
        a = g.create_array(name, shape=v.shape, chunks=v.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = v
    a = g.create_array("v", shape=vals.shape, chunks=(61, 90), dtype="f4", fill_value=float("nan"),
                       dimension_names=("latitude", "longitude"))  # fmt: skip
    a[:] = vals
    return path


def test_sum_in_crs84_is_the_area_weighted_total_of_the_source(spark_delta, tmp_path):
    """Every level of a CRS84 pyramid, at ratios of 0.9, 1.8, 3.6 and 7.2 source cells a level cell, equals an
    independent numpy area-weighted sum of the source (NaN holes dropped) within 2e-3 where there is data, and is NaN
    where there is none. (A Mercator level is not compared above 79 degrees: GDAL's footprint model of a cell there
    differs from its true area by up to 3 %.)"""
    lat = 35.0 - 0.1 * np.arange(100) - 0.05
    lon = -100.0 + 0.1 * np.arange(100) + 0.05
    vals = _holey((100, 100), 4)
    src = _latlon_store(tmp_path / "s.zarr", vals, lat, lon)
    out = str(tmp_path / "p.zarr")
    got = gbx_zarr_pyramid(
        spark_delta,
        str(src),
        out,
        tms="WorldCRS84Quad",
        variables=["v"],
        resampling="sum",
    )
    plan = _plan(src, tms="WorldCRS84Quad", variables=["v"], resampling="sum")
    assert len(plan.levels) == 4 and len(got["levels"]) == 4
    for lv in plan.levels:
        z = zarr.open_array(f"{out}/{lv.name}/v", mode="r")[:].astype("f8")
        total, cover = _sum_reference(vals, lat, lon, lv)
        has = cover > 1e-9
        assert has.sum() > 100, lv.name
        np.testing.assert_allclose(
            z[has], total[has], rtol=2e-3, err_msg=f"zoom {lv.name}"
        )
        assert not np.isfinite(z[~has]).any(), f"zoom {lv.name}: a number with no data"


def test_sum_leaves_no_number_in_a_cell_with_no_valid_source(spark_delta, tmp_path):
    """A level cell whose edge is a source cell's edge, to the last bit, may read a sliver of the valid cell on the
    other side: a sum of about 1e-14 is not a total of anything. 1 degree cells (a level cell of 0.703125 degrees
    ends exactly on 67.5 N) with holes on the cells beside it."""
    lat = 90.0 - np.arange(181, dtype="f8")
    lon = np.arange(360, dtype="f8")
    rng = np.random.default_rng(8)
    vals = (rng.random((181, 360)) * 10 + 1).astype("f4")
    holes = np.zeros(vals.shape, bool)
    holes[40:70, 100:220] = True
    holes[110:, 300:] = True
    holes[:, 175:182] = rng.random((181, 7)) < 0.3
    vals[holes] = np.nan
    src = _latlon_store(tmp_path / "e.zarr", vals, lat, lon)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(src),
        out,
        tms="WorldCRS84Quad",
        variables=["v"],
        resampling="sum",
    )
    plan = _plan(src, tms="WorldCRS84Quad", variables=["v"], resampling="sum")
    lv = plan.levels[0]
    z = zarr.open_array(f"{out}/{lv.name}/v", mode="r")[:].astype("f8")
    total, cover = _sum_reference(vals, lat, lon, lv)
    has = cover > 1e-9
    assert np.isfinite(z[has]).all()
    stray = np.isfinite(z) & ~has
    assert (
        not stray.any()
    ), f"{int(stray.sum())} cells hold a number with no valid source, up to {np.abs(z[stray]).max():g}"


def test_sum_of_an_integer_source_with_a_missing_marker_leaves_no_stray_number(
    spark_delta, tmp_path
):
    """An integer source whose holes are its ``_FillValue`` (-999, as an int16 file has them): ``sum`` reads it decoded,
    the marker a NaN, so the holes are holes to the validity warp too. Every cell with data is the area-weighted total
    and no cell without any holds a number (the residue of an edge)."""
    lat = 90.0 - np.arange(181, dtype="f8")
    lon = np.arange(360, dtype="f8")
    rng = np.random.default_rng(11)
    ints = rng.integers(1, 11, (181, 360)).astype("i2")
    holes = np.zeros(ints.shape, bool)
    holes[40:70, 100:220] = True
    holes[110:, 300:] = True
    holes[:, 175:182] = rng.random((181, 7)) < 0.3
    ints[holes] = -999
    g = zarr.open_group(str(tmp_path / "i.zarr"), mode="w", zarr_format=3)
    for name, v, units in (("latitude", lat, "degrees_north"), ("longitude", lon, "degrees_east")):  # fmt: skip
        a = g.create_array(name, shape=v.shape, chunks=v.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = v
    a = g.create_array("v", shape=ints.shape, chunks=(61, 90), dtype="i2", fill_value=-999,
                       dimension_names=("latitude", "longitude"), attributes={"_FillValue": -999})  # fmt: skip
    a[:] = ints
    out = str(tmp_path / "p.zarr")
    src = str(tmp_path / "i.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, tms="WorldCRS84Quad", variables=["v"], resampling="sum")  # fmt: skip
    plan = _plan(src, tms="WorldCRS84Quad", variables=["v"], resampling="sum")
    vals = np.where(holes, np.nan, ints.astype("f8"))
    for lv in plan.levels[:2]:
        z = zarr.open_array(f"{out}/{lv.name}/v", mode="r")[:].astype("f8")
        assert z.dtype.kind == "f"
        total, cover = _sum_reference(vals, lat, lon, lv)
        has = cover > 1e-9
        np.testing.assert_allclose(z[has], total[has], rtol=2e-3, err_msg=lv.name)
        stray = np.isfinite(z) & ~has
        assert not stray.any(), f"{lv.name}: {int(stray.sum())} cells hold a number with no valid source"  # fmt: skip


# --- the two refusals of wrap_longitude=True, through the public function ---------------


def test_wrap_longitude_true_refusals_leave_nothing_behind(spark_delta, tmp_path):
    import os

    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    g = H.global_0_360_store(tmp_path / "g.zarr", deg=1.0)
    out = str(tmp_path / "n.zarr")
    sel = {"longitude": slice(170.0, 200.0)}
    with pytest.raises(ZarrUnsupported, match="cross 180 without covering.*Fix:"):
        gbx_zarr_pyramid(
            spark_delta, str(g), out, sel=sel, tms="native", wrap_longitude=True
        )
    # native keeps 0..360, so the partial crossing builds without the wrap
    gbx_zarr_pyramid(spark_delta, str(g), out, sel=sel, tms="native")
    proj = str(H.projected_store(tmp_path / "p.zarr"))
    out2 = str(tmp_path / "p.pyr")
    with pytest.raises(ValueError, match="wrap_longitude=True.*projected.*Fix:"):
        gbx_zarr_pyramid(
            spark_delta, proj, out2, grid_crs="EPSG:5070", wrap_longitude=True
        )
    assert not os.path.exists(out2)
