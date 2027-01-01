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


def test_the_exact_sum_applies_to_lonlat_sources_on_crs84_and_mercator_levels_only():
    from databricks.labs.gbx.zarr import _exact_sum as X

    t = (0.25, 0.0, -180.125, 0.0, -0.25, 90.125)
    assert X.separable_kind("EPSG:4326", "OGC:CRS84", t) == "crs84"
    assert X.separable_kind("OGC:CRS84", "OGC:CRS84", t) == "crs84"
    assert X.separable_kind("EPSG:4326", "EPSG:3857", t) == "3857"
    assert (
        X.separable_kind("EPSG:32633", "EPSG:3857", (1000.0, 0, 0, 0, -1000.0, 0))
        is None
    )
    assert (
        X.separable_kind("EPSG:4269", "OGC:CRS84", t) is None
    )  # another datum: GDAL shifts it
    assert X.separable_kind("EPSG:4326", "EPSG:5070", t) is None
    assert (
        X.separable_kind(
            "EPSG:4326", "OGC:CRS84", (0.25, 0.01, -180.0, 0.0, -0.25, 90.0)
        )
        is None
    )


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
