"""``sum`` levels of a lon/lat source are exact area-weighted totals, also where a source cell edge is a level cell edge.

GDAL's sum warp clips each source cell against each level cell as a polygon whenever the transform is not a plain
affine one, which is always the case for a geographic source. Where a source cell's west edge is the level cell's
west edge, that clip can lose about half of the cell. ERA5's 0.25 degree cells have edges on odd multiples of 0.125,
and so do many WorldCRS84Quad and WebMercatorQuad level edges. The references here are independent of the code under
test: exact rational weights along each axis for CRS84 (``fractions.Fraction``), and per-cell overlaps in Mercator
metres for Web Mercator.
"""

import math
from fractions import Fraction

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import gbx_zarr_pyramid  # noqa: E402

_reference = H.exact_sum_reference
_merc_y = H.merc_y

R_3857 = H.R_3857
# float32 levels: a total of a few hundred source values holds ~1e-7 of rounding
RTOL = 1e-5


def _plan(path, **kw):
    from databricks.labs.gbx.zarr import _pyramid as P

    return P.plan_pyramid(None, str(path), **{**P.defaults(), **kw})


def _store(path, vals, lat, lon, dtype="f4", fill=float("nan")):
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    for name, v, units in (("latitude", lat, "degrees_north"), ("longitude", lon, "degrees_east")):  # fmt: skip
        a = g.create_array(name, shape=v.shape, chunks=v.shape, dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = v
    a = g.create_array("v", shape=vals.shape, chunks=(60, 120), dtype=dtype, fill_value=fill,
                       dimension_names=("latitude", "longitude"))  # fmt: skip
    a[:] = vals
    return str(path)


def _holey(shape, seed):
    rng = np.random.default_rng(seed)
    vals = (rng.random(shape) * 10 + 1).astype("f4")
    holes = rng.random(shape) < 0.1
    holes[20:50, 40:100] = (
        True  # a hole wider than a level cell: level cells with no valid source
    )
    vals[holes] = np.nan
    return vals


def _check_levels(out, plan, vals, lat, lon, periodic=False, levels=None):
    """Every level equals the exact reference where a valid source cell counts, and is NaN where none does."""
    checked = 0
    for lv in plan.levels if levels is None else plan.levels[:levels]:
        z = zarr.open_array(f"{out}/{lv.name}/v", mode="r")[:].astype("f8")
        total, cover = _reference(vals.astype("f8"), lat, lon, lv, periodic)
        has = cover > 1e-9
        assert has.sum() > 100, lv.name
        bad = ~np.isclose(z[has], total[has], rtol=RTOL, atol=0)
        worst = float(np.nanmin(z[has] / np.where(total[has] == 0, 1, total[has])))
        assert not bad.any(), f"level {lv.name}: {int(bad.sum())} of {int(has.sum())} cells off (lowest ratio {worst:.3f})"  # fmt: skip
        stray = np.isfinite(z) & ~has
        assert (
            not stray.any()
        ), f"level {lv.name}: {int(stray.sum())} cells hold a number with no valid source"
        assert np.isnan(z[~has]).all(), lv.name
        checked += 1
    return checked


# an ERA5 box: 0.25 degree cells, centres on multiples of 0.25, so edges on odd multiples of 0.125
ERA5_LAT = 60.0 - 0.25 * np.arange(240)
ERA5_LON = -120.0 + 0.25 * np.arange(480)


@pytest.mark.parametrize("tms", ["WorldCRS84Quad", "WebMercatorQuad"])
def test_sum_is_exact_where_source_and_level_edges_coincide(spark_delta, tmp_path, tms):
    """ERA5 cells on a level whose edges meet theirs: every level is the exact total, NaN holes dropped, and NaN
    where a hole covers a whole level cell."""
    vals = _holey((240, 480), 3)
    src = _store(tmp_path / "s.zarr", vals, ERA5_LAT, ERA5_LON)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, tms=tms, variables=["v"], resampling="sum")
    plan = _plan(src, tms=tms, variables=["v"], resampling="sum")
    assert _check_levels(out, plan, vals, ERA5_LAT, ERA5_LON) == len(plan.levels)


def test_sum_is_exact_at_the_partial_cells_of_the_source_edge(spark_delta, tmp_path):
    """A box whose edges fall inside level cells: those cells hold the part of the total the source covers."""
    lat = 35.03 - 0.1 * np.arange(100)
    lon = -100.07 + 0.1 * np.arange(130)
    vals = _holey((100, 130), 5)
    src = _store(tmp_path / "s.zarr", vals, lat, lon)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, tms="WorldCRS84Quad", variables=["v"], resampling="sum")  # fmt: skip
    plan = _plan(src, tms="WorldCRS84Quad", variables=["v"], resampling="sum")
    lv = plan.levels[0]
    _, cover = _reference(vals.astype("f8"), lat, lon, lv)
    full = cover.max()
    assert (
        (cover > 1e-9) & (cover < 0.99 * full)
    ).sum() > 50  # the partial cells are there to check
    assert _check_levels(out, plan, vals, lat, lon) == len(plan.levels)


@pytest.mark.parametrize("tms", ["WorldCRS84Quad", "WebMercatorQuad"])
def test_sum_of_a_global_grid_with_rows_past_the_poles_is_exact(
    spark_delta, tmp_path, tms
):
    """ERA5's layout at 1 degree: centres on the poles (edges at 90.5 and -90.5) and 0..359 longitudes across the
    dateline. A Mercator level takes the rows below 85.05 degrees only, each at its share in Mercator metres.
    """
    lat = 90.0 - np.arange(181, dtype="f8")
    lon = np.arange(360, dtype="f8")
    vals = _holey((181, 360), 7)
    src = _store(tmp_path / "s.zarr", vals, lat, lon)
    out = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(spark_delta, src, out, tms=tms, variables=["v"], resampling="sum")
    plan = _plan(src, tms=tms, variables=["v"], resampling="sum")
    assert _check_levels(out, plan, vals, lat, lon, periodic=True) == len(plan.levels)


@pytest.mark.parametrize("tms", ["WorldCRS84Quad", "WebMercatorQuad"])
def test_sum_of_a_global_grid_is_the_same_bytes_when_the_work_is_cut(
    spark_delta, tmp_path, monkeypatch, tms
):
    """A 0.5 degree 0..360 grid with holes: one build, and one cut into many small atoms with a small budget. The
    cut's windows cross the seam (columns read from the other end), and the bytes are still the same at every
    level, each the exact total."""
    from databricks.labs.gbx.zarr import _pyramid, _read

    lat = 90.0 - 0.5 * np.arange(361)
    lon = 0.5 * np.arange(720)
    vals = _holey((361, 720), 11)
    src = _store(tmp_path / "s.zarr", vals, lat, lon)
    kw = {"tms": tms, "variables": ["v"], "resampling": "sum"}
    whole = str(tmp_path / "whole.zarr")
    got = gbx_zarr_pyramid(spark_delta, src, whole, **kw)
    cut = str(tmp_path / "cut.zarr")
    with monkeypatch.context() as m:
        m.setattr(_pyramid, "_ATOM_BYTES", 1 << 15)
        m.setattr(_read, "_budget_bytes", lambda: 2 << 20)
        gbx_zarr_pyramid(spark_delta, src, cut, shards=False, **kw)
    for lv in got["levels"]:
        np.testing.assert_array_equal(
            zarr.open_array(f"{cut}/{lv}/v", mode="r")[:],
            zarr.open_array(f"{whole}/{lv}/v", mode="r")[:],
            err_msg=f"zoom {lv}",
        )
    plan = _plan(src, **kw)
    assert _check_levels(cut, plan, vals, lat, lon, periodic=True) == len(plan.levels)


def test_the_exact_sum_applies_to_lonlat_sources_on_crs84_and_mercator_levels_only():
    from databricks.labs.gbx.zarr import _exact_sum as X

    t, era5 = (0.25, 0.0, -180.125, 0.0, -0.25, 90.125), (721, 1440)  # ERA5, wrapped
    assert X.separable_kind("EPSG:4326", "OGC:CRS84", t, era5) == "crs84"
    assert X.separable_kind("OGC:CRS84", "OGC:CRS84", t, era5) == "crs84"
    assert X.separable_kind("EPSG:4326", "EPSG:3857", t, era5) == "3857"
    utm = (1000.0, 0, 0, 0, -1000.0, 0)
    assert X.separable_kind("EPSG:32633", "EPSG:3857", utm, (10, 10)) is None
    # another datum: GDAL shifts it
    assert X.separable_kind("EPSG:4269", "OGC:CRS84", t, era5) is None
    assert X.separable_kind("EPSG:4326", "EPSG:5070", t, era5) is None
    skewed = (0.25, 0.01, -180.0, 0.0, -0.25, 90.0)
    assert X.separable_kind("EPSG:4326", "OGC:CRS84", skewed, era5) is None


@pytest.mark.parametrize(
    "transform, shape, why",
    [
        (
            (0.25, 0.0, -0.125, 0.0, -0.25, 90.125),
            (721, 1440),
            "outside -180..180",
        ),  # 0..360, not wrapped
        (
            (0.25, 0.0, 170.0, 0.0, -0.25, 10.0),
            (40, 60),
            "outside -180..180",
        ),  # runs past 180
        (
            (-0.25, 0.0, -170.0, 0.0, -0.25, 10.0),
            (40, 60),
            "outside -180..180",
        ),  # east to west, past -180
        (
            (0.25, 0.0, -180.125, 0.0, -0.25, 90.125),
            (721, 1441),
            "more than 360",
        ),  # -180 and 180 both
    ],
    ids=["0..360", "past 180", "west past -180", "wider than 360"],
)
def test_the_exact_sum_refuses_a_grid_outside_one_turn_of_longitude(
    caplog, transform, shape, why
):
    """The weights follow the level's -180..180: a 0..360 grid that was not wrapped would lose every column east of
    180, and a grid wider than 360 degrees would count a place twice. Refused with the reason (GDAL warps it).
    """
    from databricks.labs.gbx.zarr import _exact_sum as X

    assert why in X.lon_range_refusal(transform, shape)
    with caplog.at_level("WARNING", logger=X.__name__):
        assert X.separable_kind("EPSG:4326", "OGC:CRS84", transform, shape) is None
        assert X.separable_kind("EPSG:4326", "EPSG:3857", transform, shape) is None
    assert why in caplog.text
    # the same grids, wrapped into one turn, take it
    assert (
        X.lon_range_refusal((0.25, 0.0, -180.125, 0.0, -0.25, 90.125), (721, 1440))
        is None
    )
    assert (
        X.lon_range_refusal((0.25, 0.0, -180.0, 0.0, -0.25, 90.0), (720, 1440)) is None
    )
    assert (
        X.lon_range_refusal((-0.25, 0.0, 180.0, 0.0, -0.25, 90.0), (720, 1440)) is None
    )


@pytest.mark.parametrize(
    "nodata",
    [
        float("nan"),
        np.float32("nan"),
        np.float64("nan"),
        None,
        -9999.0,
        np.float32(-9999.0),
        -9999,
    ],
    ids=["nan", "f4 nan", "f8 nan", "none", "number", "f4 number", "int"],
)
def test_a_numeric_nodata_is_a_hole_like_nan(nodata):
    """Any NaN (of any float type) or None adds no hole beyond the NaNs; a number marks its cells as holes."""
    from databricks.labs.gbx.zarr import _exact_sum as X

    src_t, lv_t = (0.3, 0.0, 1.07, 0.0, -0.3, 9.91), (0.71, 0.0, 1.5, 0.0, -0.71, 9.5)
    rng = np.random.default_rng(4)
    vals = rng.uniform(1, 10, (20, 24))
    vals[rng.random(vals.shape) < 0.1] = np.nan
    marked = rng.random(vals.shape) < 0.15
    w = X.weights(src_t, (0, 0), vals.shape, lv_t, (0, 0), (7, 8), "crs84")
    if nodata is None or np.isnan(np.float64(nodata)):
        got, want = X.sum_step(w, vals, nodata), X.sum_step(w, vals)
    else:
        got = X.sum_step(w, np.where(marked, nodata, vals), nodata)
        want = X.sum_step(w, np.where(marked, np.nan, vals))
    np.testing.assert_array_equal(got, want)


def _brute(vals, src_t, dst_t, dshape, kind):
    """sum and cover by every source cell against every level cell: Fractions for CRS84, floats in Mercator metres."""
    ny, nx = vals.shape
    a, _, c, _, e, f = src_t
    A, _, C, _, E, F = dst_t
    num = Fraction if kind == "crs84" else float
    sx = [c + a * i for i in range(nx + 1)]
    sy = [f + e * i for i in range(ny + 1)]
    if kind == "3857":
        sx = [R_3857 * math.radians(v) for v in sx]
        sy = [_merc_y(v) for v in sy]
    dx = [C + A * i for i in range(dshape[1] + 1)]
    dy = [F + E * i for i in range(dshape[0] + 1)]

    def share(p, q, r, s):
        lo, hi = min(p, q), max(p, q)
        got = min(num(hi), num(max(r, s))) - max(num(lo), num(min(r, s)))
        return got / (num(hi) - num(lo)) if got > 0 else 0

    S, Cv = np.zeros(dshape), np.zeros(dshape)
    for i in range(ny):
        if not (math.isfinite(sy[i]) and math.isfinite(sy[i + 1])):
            continue
        for j in range(nx):
            for d in range(dshape[0]):
                wy = share(sy[i], sy[i + 1], dy[d], dy[d + 1])
                if not wy:
                    continue
                for k in range(dshape[1]):
                    wx = share(sx[j], sx[j + 1], dx[k], dx[k + 1])
                    if wx and not np.isnan(vals[i, j]):
                        S[d, k] += float(wy * wx * num(float(vals[i, j])))
                        Cv[d, k] += float(wy * wx)
    return S, Cv


_M = 2 * 20037508.342789244 / 512
UNIT_CASES = {
    # 1 degree cells, edges on half degrees, level edges at -180 + 0.703125 k: aligned every 32 cells
    "crs84 aligned, partly outside": ((9, 11), (1.0, 0, -68.5, 0, -1.0, 23.5), (0.703125, 0, -70.3125, 0, -0.703125, 25.3125), (16, 20), "crs84"),  # fmt: skip
    "crs84 random": ((7, 9), (1.317, 0, 3.21, 0, -0.9, 4.4), (0.287, 0, 2.5, 0, -0.287, 5.0), (13, 12), "crs84"),  # fmt: skip
    "3857 aligned": ((12, 14), (1.0, 0, -68.5, 0, -1.0, 30.5), (_M, 0, -20037508.342789244 + 160 * _M, 0, -_M, 20037508.342789244 - 200 * _M), (20, 24), "3857"),  # fmt: skip
    "3857 rows past the pole": ((30, 20), (0.25, 0, 20.125, 0, -0.25, 90.125), (_M, 0, -20037508.342789244 + 288 * _M, 0, -_M, 20037508.342789244), (6, 12), "3857"),  # fmt: skip
}


@pytest.mark.parametrize("case", list(UNIT_CASES))
def test_the_exact_sum_equals_a_brute_force_overlap(case):
    """Holes, partial cells, a level cell with no valid source (NaN), rows past the pole (no share)."""
    from databricks.labs.gbx.zarr import _exact_sum as X

    shape, src_t, dst_t, dshape, kind = UNIT_CASES[case]
    rng = np.random.default_rng(1)
    vals = rng.uniform(0, 100, shape)
    vals[rng.random(shape) < 0.15] = np.nan
    vals[: shape[0] // 2, : shape[1] // 2] = np.nan  # a corner with no data at all
    S, Cv = _brute(vals, src_t, dst_t, dshape, kind)
    w = X.weights(src_t, (0, 0), shape, dst_t, (0, 0), dshape, kind)
    got = X.sum_step(w, vals, nodata=float("nan"), fill=float("nan"), dtype=np.float64)
    empty = Cv <= X.SUM_EMPTY
    assert empty.any() and (~empty).any()
    assert np.isnan(got[empty]).all()
    np.testing.assert_allclose(got[~empty], S[~empty], rtol=1e-12, atol=1e-12)


def test_the_weights_of_a_window_are_the_same_numbers_as_those_of_the_whole():
    """A cell's weights come from ``c + a * index`` of the whole grid, so a window gives bit-equal sums (the pyramid's
    results do not follow how the work is cut)."""
    from databricks.labs.gbx.zarr import _exact_sum as X

    src_t = (0.25, 0.0, -180.125, 0.0, -0.25, 90.125)
    lv_t = (0.17578125, 0.0, -180.0, 0.0, -0.17578125, 90.0)
    rng = np.random.default_rng(2)
    vals = rng.uniform(0, 10, (200, 300))
    whole = X.sum_step(
        X.weights(src_t, (0, 0), vals.shape, lv_t, (0, 0), (256, 384), "crs84"), vals
    )
    r0, c0, ya, xa = 37, 61, 64, 96
    part = X.sum_step(
        X.weights(src_t, (r0, c0), (120, 150), lv_t, (ya, xa), (128, 128), "crs84"),
        vals[r0 : r0 + 120, c0 : c0 + 150],
    )
    inner = slice(8, 120), slice(8, 120)  # level cells the window covers whole
    np.testing.assert_array_equal(
        part[inner], whole[ya : ya + 128, xa : xa + 128][inner]
    )


GDAL_CASES = [(kind, r) for kind in ("crs84", "3857") for r in (5.6, 2.8, 1.4, 0.7)]


@pytest.mark.parametrize(
    "kind, ratio", GDAL_CASES, ids=[f"{k}-{r}" for k, r in GDAL_CASES]
)
def test_the_exact_sum_is_gdals_sum_where_no_edges_meet(kind, ratio):
    """GDAL's ``sum`` is the spec where it is right: no source edge on a level edge. Random edges, holes, ``ratio``
    source cells a level cell (the pyramid's finest levels take 0.7 to 5.6)."""
    from rasterio import Affine
    from rasterio.warp import Resampling, reproject

    from databricks.labs.gbx.zarr import _exact_sum as X

    rng = np.random.default_rng(int(ratio * 10) + (kind == "3857"))
    a = 0.1 + 0.05 * rng.random()
    shape = (90, 110)
    src_t = (a, 0.0, -30.0 - rng.random(), 0.0, -a * (0.9 + 0.2 * rng.random()), 50.0 + rng.random())  # fmt: skip
    west, north = src_t[2] + 3.1 * a, src_t[5] - 2.9 * abs(src_t[4])
    if kind == "crs84":
        A = a * ratio * (1 + 0.013 * rng.random())
        dst_t, dst_crs = (
            A,
            0.0,
            west + 0.37 * A,
            0.0,
            -A,
            north - 0.41 * A,
        ), "OGC:CRS84"
    else:
        A = R_3857 * math.radians(a) * ratio * (1 + 0.013 * rng.random())
        x0, y0 = R_3857 * math.radians(west) + 0.37 * A, _merc_y(north) - 0.41 * A
        dst_t, dst_crs = (A, 0.0, x0, 0.0, -A, y0), "EPSG:3857"
    nx = int((shape[1] - 6) / ratio)
    dshape = (
        int(nx * 0.8),
        nx,
    )  # inside the source: GDAL's own edge handling is not the question here
    vals = rng.uniform(1, 10, shape)
    vals[rng.random(shape) < 0.1] = np.nan
    got = X.sum_step(X.weights(src_t, (0, 0), shape, dst_t, (0, 0), dshape, kind), vals, dtype=np.float64)  # fmt: skip
    ref = np.full(dshape, np.nan)
    scale = repr(1.0 / ratio)  # GDAL's XSCALE / YSCALE: level cells a source cell
    reproject(vals, ref, src_transform=Affine(*src_t), src_crs="OGC:CRS84", dst_transform=Affine(*dst_t),
              dst_crs=dst_crs, resampling=Resampling.sum, src_nodata=np.nan, dst_nodata=np.nan,
              XSCALE=scale, YSCALE=scale)  # fmt: skip
    assert np.isnan(ref).sum() < ref.size // 2
    np.testing.assert_array_equal(np.isnan(got), np.isnan(ref))
    np.testing.assert_allclose(got, ref, rtol=1e-9, atol=0, equal_nan=True)


def test_a_sum_that_gdal_warps_warns_once_a_build(spark_delta, tmp_path):
    """A projected source's ``sum`` goes through GDAL's sum warp, which can come out short where a level cell edge is
    a source cell edge (GDAL #15847; 3.14 fixes only exactly rectangular pixels): one warning a build, as the VRT
    mosaic gives. A lon/lat source takes the exact sum and a native pyramid copies the cells: no warning.
    """
    import warnings

    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    with pytest.warns(UserWarning, match=r"resampling='sum'.*GDAL.*15847") as got:
        gbx_zarr_pyramid(spark_delta, src, str(tmp_path / "w.zarr"), resampling="sum")
    assert len([w for w in got if "resampling='sum'" in str(w.message)]) == 1
    lonlat = _store(tmp_path / "s.zarr", _holey((240, 480), 3), ERA5_LAT, ERA5_LON)
    for path, kw in ((lonlat, {}), (src, {"tms": "native"})):
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter("always")
            gbx_zarr_pyramid(spark_delta, path, str(tmp_path / f"q{len(kw)}.zarr"), resampling="sum", **kw)  # fmt: skip
        assert not [w for w in seen if "resampling='sum'" in str(w.message)], path
