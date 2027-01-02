"""Bilinear points against scipy's RegularGridInterpolator and a brute-force reference, masked neighbours
renormalised, edge clamp, refusals.

The first half runs ``_Grid.bilinear`` and the weighted core without Spark, over grids built in the test (north-up
and south-up, ascending and falling, a 0..360 seam, an uneven axis, a projected grid). The second half runs the
function on a local Spark session, one test per route (driver, tasks, tasks with the points mapped on executors).
"""

import numpy as np
import pytest

pytest.importorskip("zarr")
scipy_interp = pytest.importorskip("scipy.interpolate")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _sample  # noqa: E402
from databricks.labs.gbx.zarr import gbx_zarr_sample  # noqa: E402
from databricks.labs.gbx.zarr import _weighted as W  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrUnsupported  # noqa: E402

RTOL = 1e-12


# --- the grid and the reference -------------------------------------------------------


def _grid(
    lat, lon, crs="EPSG:4326", chunks=(3, 4), y_dim="latitude", x_dim="longitude"
):
    geographic = crs == "EPSG:4326"
    ya = {"units": "degrees_north"} if geographic else None
    xa = {"units": "degrees_east"} if geographic else None
    return _sample._Grid(
        _sample._axis_map("v", y_dim, np.asarray(lat, "f8"), ya),
        _sample._axis_map("v", x_dim, np.asarray(lon, "f8"), xa),
        crs,
        chunks,
        -(-len(lon) // chunks[1]),
    )


def _wkt(xy):
    return [f"POINT ({float(x)!r} {float(y)!r})" for x, y in xy]


def _mean_at(grid, field, geoms, crs=None):
    """The bilinear value at each geometry, as the sampler computes it: weights, gather, renormalised mean."""
    w = grid.bilinear(geoms, crs)
    vals = field[w.row, w.col].astype("f8")[:, None]
    vals[w.uid < 0] = np.nan  # a row with no cell reads nothing (the sampler's NULL)
    return W.finish(W.partials(vals, w, len(geoms)), "mean")[:, 0]


def _brute(lat, lon, field, x, y, periodic=False):
    """The textbook answer, written as a scan over the axes with no shared code: the four surrounding centres,
    NaN ones dropped and the rest renormalised; half a cell beyond the outermost centre clamps to the edge;
    further is NaN."""

    def bracket(labels, v, wrap):
        n = len(labels)
        if wrap:
            v = labels[0] + (v - labels[0]) % 360.0
            ext = list(labels) + [labels[0] + 360.0]
            for i in range(n):
                if ext[i] <= v <= ext[i + 1]:
                    t = (v - ext[i]) / (ext[i + 1] - ext[i])
                    return [(i, 1 - t), ((i + 1) % n, t)]
            raise AssertionError("unreachable")
        pairs = sorted(enumerate(labels), key=lambda p: p[1])
        lo, hi = pairs[0][1], pairs[-1][1]
        half_lo = (pairs[1][1] - pairs[0][1]) / 2
        half_hi = (pairs[-1][1] - pairs[-2][1]) / 2
        if v < lo - half_lo * (1 + 1e-9) or v > hi + half_hi * (1 + 1e-9):
            return None
        if v <= lo:
            return [(pairs[0][0], 1.0)]
        if v >= hi:
            return [(pairs[-1][0], 1.0)]
        for (ia, a), (ib, b) in zip(pairs, pairs[1:]):
            if a <= v <= b:
                t = (v - a) / (b - a)
                return [(ia, 1 - t), (ib, t)]
        raise AssertionError("unreachable")

    by, bx = bracket(lat, y, False), bracket(lon, x, periodic)
    if by is None or bx is None:
        return np.nan
    num = den = 0.0
    for i, wy in by:
        for j, wx in bx:
            v = field[i, j]
            if not np.isnan(v) and wy * wx > 0:
                num += wy * wx * v
                den += wy * wx
    return num / den if den > 0 else np.nan


def _smooth(lat, lon):
    return (
        100.0
        + 7.0 * np.sin(np.radians(lat))[:, None] * np.cos(np.radians(lon))[None, :]
        + 0.01 * np.arange(len(lat))[:, None] * np.arange(len(lon))[None, :]
    )


# --- weights against scipy -------------------------------------------------------------


@pytest.mark.parametrize("south_up", [False, True], ids=["north-up", "south-up"])
def test_matches_scipy_across_the_grid(south_up):
    lat = np.arange(10.0, 22.0, 0.75)  # 16 rows; ascending is south-up
    lon = np.arange(-30.0, -10.0, 1.25)  # 16 columns
    lat = lat if south_up else lat[::-1]
    field = _smooth(lat, lon)
    asc = slice(None) if south_up else slice(None, None, -1)
    ref = scipy_interp.RegularGridInterpolator(
        (lat[asc], lon), field[asc], method="linear"
    )
    rng = np.random.default_rng(1)
    xs = rng.uniform(lon.min(), lon.max(), 300)
    ys = rng.uniform(lat.min(), lat.max(), 300)
    got = _mean_at(_grid(lat, lon), field, _wkt(zip(xs, ys)))
    np.testing.assert_allclose(got, ref(np.column_stack([ys, xs])), rtol=RTOL)


def test_uneven_axes_match_scipy():
    lat = np.array([40.0, 38.0, 37.5, 33.0, 30.0, 29.0])  # falling, uneven
    lon = np.array([0.0, 1.0, 1.5, 4.0, 8.0, 8.5, 12.0])
    field = _smooth(lat, lon)
    ref = scipy_interp.RegularGridInterpolator(
        (lat[::-1], lon), field[::-1], method="linear"
    )
    rng = np.random.default_rng(2)
    xs, ys = rng.uniform(0, 12, 200), rng.uniform(29, 40, 200)
    np.testing.assert_allclose(
        _mean_at(_grid(lat, lon), field, _wkt(zip(xs, ys))),
        ref(np.column_stack([ys, xs])),
        rtol=RTOL,
    )


def test_cell_centres_edges_and_corners():
    lat = 30.0 - 0.5 * np.arange(8)  # centres 30 .. 26.5
    lon = 10.0 + 0.5 * np.arange(8)  # 10 .. 13.5
    field = _smooth(lat, lon)
    g = _grid(lat, lon)
    # every centre reads its own cell, including the four corners of the grid
    cc = [(lon[j], lat[i]) for i in range(8) for j in range(8)]
    np.testing.assert_allclose(_mean_at(g, field, _wkt(cc)), field.ravel(), rtol=RTOL)
    # the middle of an edge between two centres is their mean; the middle of four is the mean of four
    np.testing.assert_allclose(
        _mean_at(g, field, _wkt([(10.25, 30.0), (10.0, 29.75), (10.25, 29.75)])),
        [field[0, :2].mean(), field[:2, 0].mean(), field[:2, :2].mean()],
        rtol=RTOL,
    )
    # a quarter of the way: 3/4 and 1/4
    want = 0.75 * field[3, 4] + 0.25 * field[3, 5]
    assert _mean_at(g, field, _wkt([(12.125, 28.5)]))[0] == pytest.approx(
        want, rel=RTOL
    )
    # exactly half a step beyond the first and last centre is still the grid (it is the edge of the cell)
    edge = _mean_at(
        g,
        field,
        _wkt([(10.0 - 0.25, 30.0), (13.5 + 0.25, 26.5), (10.0 - 0.25, 30.0 + 0.25)]),
    )
    np.testing.assert_allclose(edge, [field[0, 0], field[7, 7], field[0, 0]], rtol=RTOL)


def test_points_outside_the_grid_are_nan_not_an_error():
    lat = 30.0 - 0.5 * np.arange(8)
    lon = 10.0 + 0.5 * np.arange(8)
    field = _smooth(lat, lon)
    g = _grid(lat, lon)
    outside = [(9.7, 28.0), (13.8, 28.0), (12.0, 30.3), (12.0, 26.2), (-170.0, 80.0)]
    assert np.isnan(_mean_at(g, field, _wkt(outside))).all()
    w = g.bilinear(_wkt(outside), None)
    assert (w.uid < 0).all() and (
        w.weight == 0
    ).all()  # no cell, no weight; the uid spreads over pseudo-chunks
    assert len(np.unique(w.uid)) > 1
    none = g.bilinear([None, "POINT EMPTY", _wkt([(11.0, 29.0)])[0]], None)
    assert (none.uid[:8] < 0).all() and (none.uid[8:] >= 0).all()


def test_masked_neighbours_renormalise_or_give_nan():
    lat = 30.0 - 0.5 * np.arange(6)
    lon = 10.0 + 0.5 * np.arange(6)
    field = _smooth(lat, lon)
    field[0:2, 0:2] = np.nan  # a masked corner
    field[3, 3] = np.nan
    g = _grid(lat, lon)
    pts = [
        (10.25, 29.5),
        (10.6, 29.75),
        (10.6, 29.4),
        (11.25, 28.25),
        (11.55, 28.5),
        (12.1, 28.4),
    ]
    got = _mean_at(g, field, _wkt(pts))
    want = [_brute(lat, lon, field, x, y) for x, y in pts]
    np.testing.assert_allclose(got, want, rtol=RTOL, equal_nan=True)
    assert (
        np.isnan(got[0]) and not np.isnan(got[1:]).any()
    )  # all four masked: NaN; some masked: the rest
    # the rule by hand for one point: weights of the masked corners drop out, the rest sum to one
    x, y = pts[1]  # cells (0,1) and (1,1) are NaN, (0,2) and (1,2) are not
    tx, ty = (x - 10.5) / 0.5, (30.0 - y) / 0.5
    num = (1 - ty) * tx * field[0, 2] + ty * tx * field[1, 2]
    assert got[1] == pytest.approx(num / ((1 - ty) * tx + ty * tx), rel=RTOL)


def test_a_point_on_a_masked_centre_is_nan_unless_it_has_weight_elsewhere():
    lat = 30.0 - 0.5 * np.arange(4)
    lon = 10.0 + 0.5 * np.arange(4)
    field = _smooth(lat, lon)
    field[1, 1] = np.nan
    g = _grid(lat, lon)
    assert np.isnan(
        _mean_at(g, field, _wkt([(10.5, 29.5)]))[0]
    )  # the centre of the masked cell: all its weight
    assert not np.isnan(
        _mean_at(g, field, _wkt([(10.55, 29.5)]))[0]
    )  # a little east: the other cell has weight


# --- a 0..360 grid wraps ----------------------------------------------------------------


@pytest.mark.parametrize("lon0", [0.5, 0.0, -179.5])
def test_a_global_longitude_wraps_at_the_seam(lon0):
    lat = 89.5 - np.arange(180.0)
    lon = lon0 + np.arange(360.0)
    field = _smooth(lat, lon)
    field[10, 5] = np.nan
    g = _grid(lat, lon, chunks=(60, 90))
    rng = np.random.default_rng(4)
    seam = lon0 + np.array(
        [-0.4, -0.001, 0.0, 359.0, 359.5, 359.999, 360.0, 360.3, 719.7, -359.6]
    )
    xs = np.concatenate([seam, rng.uniform(-720, 720, 200), [lon0 + 5.2, lon0 + 4.9]])
    ys = np.concatenate(
        [
            rng.uniform(-89, 89, len(seam)),
            rng.uniform(-89, 89, 200),
            [lat[10] + 0.1] * 2,
        ]
    )
    got = _mean_at(g, field, _wkt(zip(xs, ys)))
    want = [_brute(lat, lon, field, x, y, periodic=True) for x, y in zip(xs, ys)]
    np.testing.assert_allclose(got, want, rtol=RTOL, atol=1e-9, equal_nan=True)
    # across the seam it reads the last and the first column: the same as a grid padded by one wrapped column
    pad_lon = np.concatenate([[lon[-1] - 360.0], lon, [lon[0] + 360.0]])
    pad = np.concatenate([field[:, -1:], field, field[:, :1]], axis=1)
    ref = scipy_interp.RegularGridInterpolator(
        (lat[::-1], pad_lon), pad[::-1], method="linear"
    )
    wrapped = lon0 + (xs[:200] - lon0) % 360.0  # into one turn
    inside = (np.abs(ys[:200]) < 89) & ~np.isnan(
        ref(np.column_stack([ys[:200], wrapped]))
    )
    np.testing.assert_allclose(
        got[:200][inside], ref(np.column_stack([ys[:200], wrapped]))[inside], rtol=RTOL
    )


def test_an_axis_stored_0_to_360_inclusive_wraps_without_dividing_by_zero():
    lat = 10.0 - np.arange(5.0)
    lon = np.arange(0.0, 361.0, 10.0)  # 37 labels, the last one the first again
    field = _smooth(lat, lon)
    field[:, -1] = field[:, 0]
    g = _grid(lat, lon, chunks=(5, 37))
    xs = np.array([0.0, 355.0, 360.0, 365.0, -3.0, 359.9, 5.0])
    ys = np.full(xs.shape, 8.4)
    got = _mean_at(g, field, _wkt(zip(xs, ys)))
    want = [_brute(lat, lon, field, x, y, periodic=True) for x, y in zip(xs, ys)]
    assert np.isfinite(got).all()
    np.testing.assert_allclose(got, want, rtol=RTOL)


# --- grid_crs differing from the points' CRS ----------------------------------------------


def test_points_in_another_crs_than_the_grid():
    from pyproj import Transformer

    ys = 5_000_000.0 - 1000.0 * np.arange(30)  # a 1 km grid in Web Mercator, north-up
    xs = 600_000.0 + 1000.0 * np.arange(30)
    field = _smooth(np.linspace(40, 41, 30), np.linspace(5, 6, 30))
    g = _grid(ys, xs, crs="EPSG:3857", chunks=(10, 10), y_dim="y", x_dim="x")
    rng = np.random.default_rng(6)
    px, py = rng.uniform(600_000 + 100, 629_000 - 100, 80), rng.uniform(
        4_971_000 + 100, 5_000_000 - 100, 80
    )
    lon, lat = Transformer.from_crs(3857, 4326, always_xy=True).transform(px, py)
    ref = scipy_interp.RegularGridInterpolator(
        (ys[::-1], xs), field[::-1], method="linear"
    )
    want = ref(np.column_stack([py, px]))
    kw = dict(rtol=1e-9)  # the round trip through degrees is good to about a micrometre
    np.testing.assert_allclose(
        _mean_at(g, field, _wkt(zip(lon, lat)), crs=4326), want, **kw
    )
    np.testing.assert_allclose(
        _mean_at(
            g,
            field,
            [f"SRID=4326;POINT ({float(a)!r} {float(b)!r})" for a, b in zip(lon, lat)],
        ),
        want,
        **kw,
    )
    np.testing.assert_allclose(
        _mean_at(g, field, _wkt(zip(px, py))), want, rtol=RTOL
    )  # no SRID: the grid's own
    far = _mean_at(
        g, field, _wkt([(lon[0], lat[0])])
    )  # degrees read as metres: nowhere near the grid
    assert np.isnan(far[0])


# --- the plan of the reads ----------------------------------------------------------------


def test_four_rows_a_point_and_zero_weight_rows_stay_in_the_cell_they_share():
    lat = 30.0 - 0.5 * np.arange(8)
    lon = 10.0 + 0.5 * np.arange(8)
    g = _grid(lat, lon, chunks=(4, 4))  # chunks of 4 x 4 cells, two by two of them
    pts = [(10.5, 29.5), (11.75, 28.25), (11.75, 29.75), (10.25, 29.75), (13.5, 26.5)]
    w = g.bilinear(_wkt(pts), None)
    assert (
        len(w.key) == 4 * len(pts)
        and (w.key == np.repeat(np.arange(len(pts)), 4)).all()
    )
    assert (
        w.key.dtype == np.int64 and w.row.dtype == np.int32 and w.col.dtype == np.int32
    )
    assert w.weight.dtype == np.float64 and w.uid.dtype == np.int64
    np.testing.assert_allclose(w.weight.reshape(-1, 4).sum(axis=1), 1.0, rtol=RTOL)
    uids = w.uid.reshape(-1, 4)
    assert len(set(uids[0])) == 1  # on a centre: all four rows are that cell
    assert len(set(uids[1])) == 4  # the middle of four chunks
    assert len(set(uids[2])) == 2 and len(set(uids[3])) == 1
    assert len(set(uids[4])) == 1  # the last cell: clamped, it reads nothing outside
    # a row is a real cell of the grid: an unclamped index would read past the array
    assert w.row.max() < 8 and w.col.max() < 8 and w.row.min() >= 0 and w.col.min() >= 0
    assert (w.uid == (w.row // 4) * g.n_chunks_x + w.col // 4).all()


# --- the function ----------------------------------------------------------------------


def _pts(spark, xy):
    return spark.createDataFrame(
        [(i, f"POINT ({x} {y})") for i, (x, y) in enumerate(xy)], "id INT, geom STRING"
    )


def _field(src, name="mean_sea_level_pressure"):
    import zarr

    a = zarr.open_array(f"{src}/{name}", mode="r")[0].astype("f8")
    lat = zarr.open_array(f"{src}/latitude", mode="r")[:]
    lon = zarr.open_array(f"{src}/longitude", mode="r")[:]
    return a, lat, lon


def test_bilinear_matches_scipy_inside_the_grid(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False)
    a, lat, lon = _field(src)
    ref = scipy_interp.RegularGridInterpolator(
        (lat[::-1], lon), a[::-1], method="linear"
    )
    xy = [(-90.13, 29.97), (-80.01, 20.5), (-99.8, 34.8), (-75.2, 15.2)]
    rows = {r["id"]: r["mean_sea_level_pressure"] for r in gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), str(src), method="bilinear").collect()}  # fmt: skip
    for i, (x, y) in enumerate(xy):
        assert rows[i] == pytest.approx(float(ref([y, x])[0]), rel=1e-9)


def test_bilinear_masked_neighbours_renormalise(spark_delta, tmp_path):
    src = H.era5_box_store(
        tmp_path / "s.zarr", hours=1, nan_box=True
    )  # rows 0-9 and cols 0-9 are NaN
    a, lat, lon = _field(src)
    x, y = (lon[9] + lon[10]) / 2, (
        lat[10] + lat[11]
    ) / 2  # between a NaN column and a valid one
    got = gbx_zarr_sample(
        spark_delta, _pts(spark_delta, [(x, y)]), str(src), method="bilinear"
    ).collect()[0]
    assert got["mean_sea_level_pressure"] == pytest.approx(
        (a[10, 10] + a[11, 10]) / 2, rel=1e-9
    )
    inside = (lon[3] + lon[4]) / 2, (lat[3] + lat[4]) / 2  # all four neighbours NaN
    assert (
        gbx_zarr_sample(
            spark_delta, _pts(spark_delta, [inside]), str(src), method="bilinear"
        ).collect()[0]["mean_sea_level_pressure"]
        is None
    )


def test_bilinear_edge_clamp_and_outside(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False)
    a, lat, lon = _field(src)
    near_edge = (
        lon[-1] + 0.1,
        (lat[40] + lat[41]) / 2,
    )  # within half a cell east of the last centre
    beyond = (lon[-1] + 0.2, lat[40])  # more than half a cell
    rows = {r["id"]: r["mean_sea_level_pressure"] for r in gbx_zarr_sample(
        spark_delta, _pts(spark_delta, [near_edge, beyond]), str(src), method="bilinear").collect()}  # fmt: skip
    assert (
        rows[0] == pytest.approx((a[40, -1] + a[41, -1]) / 2, rel=1e-9)
        and rows[1] is None
    )


def test_bilinear_wraps_a_global_longitude(spark_delta, tmp_path):
    src = H.global_0_360_store(tmp_path / "g.zarr")
    got = gbx_zarr_sample(
        spark_delta, _pts(spark_delta, [(0.0, 0.5)]), str(src), method="bilinear"
    ).collect()[0]["t"]
    assert got == pytest.approx(
        np.cos(np.radians(0.5)) * 1.0, rel=1e-6
    )  # between 359.5 and 0.5: sin terms cancel


def test_bilinear_output_is_double_and_nearest_is_unchanged(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    pts = _pts(spark_delta, [(-90.0, 30.0)])
    assert gbx_zarr_sample(spark_delta, pts, src, method="bilinear").schema["mean_sea_level_pressure"].dataType.simpleString() == "double"  # fmt: skip
    assert gbx_zarr_sample(spark_delta, pts, src).schema["mean_sea_level_pressure"].dataType.simpleString() == "float"  # fmt: skip


def test_nearest_results_are_bit_identical_to_a_plain_gather(spark_delta, tmp_path):
    """The nearest path is untouched: the same cells, the same float32 bits as numpy's own gather."""
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=True)
    a, lat, lon = _field(src)
    rng = np.random.default_rng(9)
    xy = list(zip(rng.uniform(-99.9, -75.1, 40), rng.uniform(15.1, 34.9, 40)))
    got = {(r["id"], r["time"]): r["mean_sea_level_pressure"] for r in gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), str(src)).collect()}  # fmt: skip
    import zarr

    full = zarr.open_array(f"{src}/mean_sea_level_pressure", mode="r")[:]
    times = sorted({t for _, t in got})
    for i, (x, y) in enumerate(xy):
        r, c = np.abs(lat - y).argmin(), np.abs(lon - x).argmin()
        for k, t in enumerate(times):
            want = full[k, r, c]
            v = got[(i, t)]
            assert (v is None and np.isnan(want)) or np.float32(
                v
            ).tobytes() == np.float32(want).tobytes()


def test_bilinear_at_a_cell_centre_is_that_cell(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False)
    a, lat, lon = _field(src)
    xy = [
        (lon[12], lat[30]),
        (lon[0], lat[0]),
        (lon[-1], lat[-1]),
        (lon[-1], lat[0]),
        (lon[0], lat[-1]),
    ]
    rows = {r["id"]: r["mean_sea_level_pressure"] for r in gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), str(src), method="bilinear").collect()}  # fmt: skip
    for i, (r, c) in enumerate([(30, 12), (0, 0), (-1, -1), (0, -1), (-1, 0)]):
        assert rows[i] == pytest.approx(float(a[r, c]), rel=1e-12)


def test_bilinear_refuses_flag_values(spark_delta, tmp_path):
    src = str(
        H.categorical_store(tmp_path / "c.zarr")
    )  # land_cover: uint8 with flag_values
    with pytest.raises(ZarrUnsupported, match="flag_values.*Fix:.*nearest"):
        gbx_zarr_sample(spark_delta, _pts(spark_delta, [(-90.0, 25.0)]), src, method="bilinear", variables=["land_cover"])  # fmt: skip


def test_an_unknown_method_is_a_value_error_with_a_fix(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    with pytest.raises(ValueError, match="'cubic' is not a sampling method.*Fix: pass method='nearest' or method='bilinear'"):  # fmt: skip
        gbx_zarr_sample(
            spark_delta, _pts(spark_delta, [(-90.0, 30.0)]), src, method="cubic"
        )


def test_an_integer_variable_blends_to_double_and_two_variables_ride_together(
    spark_delta, tmp_path
):
    src = str(
        H.global_0_360_store(
            tmp_path / "g.zarr", steps=3, variables=("t", "u"), classes=("c",)
        )
    )
    df = gbx_zarr_sample(
        spark_delta,
        _pts(spark_delta, [(10.0, 20.5), (200.0, -33.5)]),
        src,
        method="bilinear",
    )
    assert [f.dataType.simpleString() for f in df.schema.fields][-3:] == ["double"] * 3
    rows = sorted(df.collect(), key=lambda r: (r["id"], r["time"]))
    assert len(rows) == 6  # a point, a row per step
    for r in rows:
        assert r["t"] == pytest.approx(r["u"], rel=1e-12)  # the same field
    by = {(r["id"], k): r for k, r in zip([0, 1, 2] * 2, rows)}
    assert by[(0, 1)]["t"] - by[(0, 0)]["t"] == pytest.approx(
        1.0, rel=1e-5
    )  # steps move by one
    assert 1.0 <= rows[0]["c"] <= 4.0  # a class number blended: a number, not a class


def test_bilinear_keeps_every_step_and_the_points_own_columns(spark_delta, tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=3, nan_box=False)
    a, lat, lon = _field(src)
    df = gbx_zarr_sample(
        spark_delta,
        _pts(spark_delta, [(-90.13, 29.97), (-80.01, 20.5)]),
        str(src),
        method="bilinear",
    )
    assert df.columns == ["id", "geom", "time", "mean_sea_level_pressure"]
    rows = sorted(df.collect(), key=lambda r: (r["id"], r["time"]))
    assert len(rows) == 6
    ref = scipy_interp.RegularGridInterpolator(
        (lat[::-1], lon), a[::-1], method="linear"
    )
    for r, k in zip(rows, [0, 1, 2] * 2):
        x, y = {0: (-90.13, 29.97), 1: (-80.01, 20.5)}[r["id"]]
        assert r["mean_sea_level_pressure"] == pytest.approx(
            float(ref([y, x])[0]) + 10.0 * k, rel=1e-9
        )


def _rows_of(df):
    return sorted(
        (r["id"], r["time"], r["mean_sea_level_pressure"]) for r in df.collect()
    )


def _count_stages(monkeypatch, df):
    """Count the ``mapInArrow`` stages the session's DataFrames are given."""
    calls, real = [], type(df).mapInArrow
    monkeypatch.setattr(
        type(df),
        "mapInArrow",
        lambda self, *a, **k: calls.append(1) or real(self, *a, **k),
    )
    return calls


def test_a_small_job_starts_no_spark_stage(spark_delta, tmp_path, monkeypatch):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    xy = [(-99.0 + 0.37 * i, 16.0 + 0.17 * i) for i in range(50)]
    calls = _count_stages(monkeypatch, _pts(spark_delta, xy))
    assert (
        len(
            _rows_of(
                gbx_zarr_sample(
                    spark_delta, _pts(spark_delta, xy), src, method="bilinear"
                )
            )
        )
        == 100
    )
    assert not calls


def test_large_point_path_agrees_with_the_driver_path(
    spark_delta, tmp_path, monkeypatch
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    xy = [(-99.0 + 0.37 * i, 16.0 + 0.17 * i) for i in range(50)]
    small = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 10)
    calls = _count_stages(monkeypatch, _pts(spark_delta, xy))
    large = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert small == large
    assert (
        len(calls) == 4
    )  # a pass to plan, a pass to map the cells, the read of points inside a chunk, of those across


def test_tasks_agree_with_the_driver_and_a_point_split_over_chunks_merges(
    spark_delta, tmp_path, monkeypatch
):
    """Points on chunk seams (the cells of one point in up to four chunks) with nan cells, through tasks."""
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=True))
    a, lat, lon = _field(src)
    seams = [  # chunks are 40 rows x 50 columns: the seam is between rows 39/40 and columns 49/50
        ((lon[49] + lon[50]) / 2, (lat[39] + lat[40]) / 2),
        (lon[49] + 0.01, lat[39] - 0.02),
        (lon[50] - 0.01, lat[40] + 0.02),
        ((lon[9] + lon[10]) / 2, (lat[10] + lat[11]) / 2),  # on the masked corner
        (-91.3, 28.4),
    ]
    first = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, seams), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    calls = _count_stages(monkeypatch, _pts(spark_delta, seams))
    tasks = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, seams), src, method="bilinear")
    )
    assert (
        len(calls) == 3
    )  # the cells of the points, the read of points inside a chunk, of those across
    assert first == tasks
    assert len(first) == 2 * len(seams)
    ref = scipy_interp.RegularGridInterpolator(
        (lat[::-1], lon), a[::-1], method="linear"
    )
    x, y = seams[0]
    assert first[0][2] == pytest.approx(
        float(ref([y, x])[0]), rel=1e-9
    )  # point 0, the first hour


def test_time_slabs_through_tasks_agree_with_the_driver(
    spark_delta, tmp_path, monkeypatch
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=4, nan_box=False))
    xy = [(-99.0 + 0.9 * i, 16.0 + 0.4 * i) for i in range(20)]
    want = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    real = _sample._split_steps
    monkeypatch.setattr(
        _sample, "_split_steps", lambda *a: (real(*a)[0], ((0, 1), (1, 3), (3, 4)))
    )
    seen, through = [], _sample._bilinear_through_spark
    monkeypatch.setattr(_sample, "_bilinear_through_spark", lambda df, cfg, units, schema, *more: seen.append(cfg.n_slabs) or through(df, cfg, units, schema, *more))  # fmt: skip
    got = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert seen == [3]  # a slab of one hour, of two and of one: three units a chunk
    assert got == want and len(got) == 20 * 4


# --- fix round 1: what is folded, what is merged, how a point is keyed ---------------------


def _plan(src):
    """``(source, cfg)`` of a bilinear sample of the plain store ``src``, as ``gbx_zarr_sample`` plans it."""
    from databricks.labs.gbx.zarr import _read

    s = _read._open_source(None, str(src), "path", None, None)
    names = _read._choose_variables(None, s)
    sel, isel, valid = _read._cube_selection(s, names, None, None, "table", True, None)
    return s, _sample._check_bilinear(
        s, _sample._plan_sample(s, names, sel, None, None, isel=isel, valid=valid)
    )


def _seam_and_inner_points(a_lat, a_lon, n_inner=30):
    """Points on the seams of the era5 box's chunks (40 rows x 50 columns) and points well inside one."""
    seams = [
        ((a_lon[49] + a_lon[50]) / 2, (a_lat[39] + a_lat[40]) / 2),
        (a_lon[49] + 0.01, a_lat[20]),
        (a_lon[70], (a_lat[39] + a_lat[40]) / 2 + 0.01),
        (a_lon[50] - 0.02, a_lat[60] + 0.02),
    ]
    rng = np.random.default_rng(12)
    inner = list(
        zip(
            rng.uniform(a_lon[12], a_lon[36], n_inner),
            rng.uniform(a_lat[28], a_lat[12], n_inner),
        )
    )
    return seams, inner


def test_the_fold_runs_only_the_fields_a_mean_needs(spark_delta, tmp_path, monkeypatch):
    """The driver route folds ``sum_wv`` and ``sum_w``: min and max cost most of the fold and a mean never reads them."""
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False)
    seen = []
    real = W.partials
    monkeypatch.setattr(W, "partials", lambda *a, **k: seen.append(tuple(a[3]) if len(a) > 3 else k.get("fields", "default")) or real(*a, **k))  # fmt: skip
    rows = gbx_zarr_sample(spark_delta, _pts(spark_delta, [(-90.13, 29.97), (-80.0, 20.5)]), str(src), method="bilinear").collect()  # fmt: skip
    assert len(rows) == 4 and seen
    assert set(seen) == {W.MEAN_STATE}


def test_sample_weighted_yields_the_fields_asked_for_and_all_by_default(tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False)
    s, cfg = _plan(src)
    a, lat, lon = _field(src)
    w = cfg.grid.bilinear(_wkt([(-90.13, 29.97), (-80.0, 20.5)]), None)
    units = _sample._units(s, cfg, np.unique(w.uid[w.uid >= 0]))
    lean = list(W.sample_weighted(cfg, w, 2, units, "auto", W.MEAN_STATE))
    full = list(W.sample_weighted(cfg, w, 2, units, "auto"))
    assert lean and all(
        tuple(st["mean_sea_level_pressure"]) == W.MEAN_STATE for _, _, st in lean
    )
    assert all(tuple(st["mean_sea_level_pressure"]) == W.STATE for _, _, st in full)


def test_sample_weighted_folds_a_second_weight_and_can_split_a_key(tmp_path):
    """``second`` (a weight per row) comes back as ``sum_fv``; ``whole=False`` lets a batch cut inside a key and the
    pieces still merge to the one-pass state."""
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False)
    s, cfg = _plan(src)
    a, lat, lon = _field(src)
    w = cfg.grid.bilinear(_wkt([(-90.13, 29.97), (-80.0, 20.5)]), None)
    units = _sample._units(s, cfg, np.unique(w.uid[w.uid >= 0]))
    name = "mean_sea_level_pressure"
    whole = list(
        W.sample_weighted(cfg, w, 2, units, "auto", W.MEAN_STATE, second=3.0 * w.weight)
    )
    for _, _, st in whole:
        np.testing.assert_allclose(
            st[name]["sum_fv"], 3.0 * st[name]["sum_wv"], rtol=1e-12
        )
    small = dataclasses_replace(cfg, batch_cells=1)
    pieces = list(
        W.sample_weighted(
            small, w, 2, units, "auto", W.MEAN_STATE, second=3.0 * w.weight, whole=False
        )
    )
    assert len(pieces) > len(whole)  # a batch of one cell cut inside the keys
    total = {f: np.zeros((2, cfg.n_steps)) for f in ("sum_wv", "sum_w", "sum_fv")}
    ref = {f: np.zeros((2, cfg.n_steps)) for f in total}
    for out, acc in ((pieces, total), (whole, ref)):
        for keys, steps, st in out:
            for f in acc:
                acc[f][np.ix_(keys, steps)] += st[name][f]
    for f in total:
        np.testing.assert_allclose(total[f], ref[f], rtol=1e-12)


def test_the_task_ships_two_state_columns_a_variable(tmp_path):
    src = H.global_0_360_store(tmp_path / "g.zarr", variables=("t", "u"))
    _, cfg = _plan(src)
    names = _sample._state_names(cfg)
    assert [(v, f) for v, f, _ in names] == [
        (v, f) for v in ("t", "u") for f in W.MEAN_STATE
    ]


def test_batch_budget_counts_the_folds_working_memory(tmp_path):
    src = H.era5_box_store(tmp_path / "s.zarr", hours=1)
    from databricks.labs.gbx.zarr import _read

    s = _read._open_source(None, str(src), "path", None, None)
    names = _read._choose_variables(None, s)
    sel, isel, valid = _read._cube_selection(s, names, None, None, "table", True, None)
    nearest = _sample._plan_sample(s, names, sel, None, None, isel=isel, valid=valid)
    bilinear = _sample._check_bilinear(s, nearest)
    assert bilinear.batch_cells < nearest.batch_cells
    assert bilinear.batch_cells == nearest.batch_cells * _sample._CELL_BYTES // (_sample._CELL_BYTES + _sample._FOLD_BYTES)  # fmt: skip


@pytest.mark.parametrize("which", ["apart", "shared"])
def test_a_chunk_with_seam_points_sends_its_few_inner_points_to_the_merge(
    spark_delta, tmp_path, monkeypatch, which
):
    """A chunk with no seam point is finished in its task. A chunk with one, whose inner points as state rows cost
    less than its read (``_merge_limit``; a few points here), sends all its points to the merge, so it is read once.
    """
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=3, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon)
    if which == "apart":
        seams = seams[
            2:
        ]  # they touch the chunks (0, 1), (1, 0) and (1, 1); the inner points lie in (0, 0)
    xy = seams + inner
    _, cfg = _plan(src)
    w = cfg.grid.bilinear(_wkt(xy), None)
    spans = np.array([len(set(u)) > 1 for u in w.uid.reshape(-1, 4)])
    assert spans[: len(seams)].all() and not spans[len(seams) :].any()
    want = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    entered = []
    real = _sample._merge_seam

    def spy(states, *a, **k):
        entered.append(
            (
                states.count(),
                states.select(_sample._KEY, _sample._KEY2).distinct().count(),
                states.columns,
            )
        )
        return real(states, *a, **k)

    monkeypatch.setattr(_sample, "_merge_seam", spy)
    got = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert got == want and len(got) == 3 * len(xy)
    ((rows, keys, columns),) = entered
    if which == "apart":
        assert keys == len(seams)  # the merge saw the seam points only
        assert (
            len(seams) * 3 <= rows <= 4 * len(seams) * 3
        )  # a piece of each seam point in each chunk it touches, a step each
    else:  # the first two seam points share chunk (0, 0) with the inner points
        assert keys == len(xy)
    assert (
        sum(c.startswith("__gbx_p") for c in columns) == 2
    )  # sum_wv and sum_w of the one variable


@pytest.mark.parametrize("limit", [None, 10], ids=["tasks", "large"])
def test_the_tasks_agree_with_the_driver_for_outside_masked_and_seam_points(
    spark_delta, tmp_path, monkeypatch, limit
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=True))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon, n_inner=12)
    xy = seams + inner + [
        (-120.0, 20.0), (-90.0, 50.0), ((lon[9] + lon[10]) / 2, (lat[10] + lat[11]) / 2),
        ((lon[3] + lon[4]) / 2, (lat[3] + lat[4]) / 2), (lon[0] - 0.1, lat[0]),
    ]  # fmt: skip
    want = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    if limit:
        monkeypatch.setattr(_sample, "_POINT_LIMIT", limit)
    got = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert got == want and len(got) == 2 * len(xy)
    assert (
        sum(v is None for _, _, v in got) >= 2 * 4
    )  # outside and all-masked points are NULL


def test_a_read_batch_never_splits_a_points_cells(tmp_path):
    """A point finished in its task needs all its cells in one batch: cuts fall between keys, however small a batch is."""
    src = H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False)
    s, cfg = _plan(src)
    a, lat, lon = _field(src)
    _, inner = _seam_and_inner_points(lat, lon, n_inner=40)
    w = cfg.grid.bilinear(_wkt(inner + [(-120.0, 20.0)] * 3), None)
    units = _sample._units(s, cfg, np.unique(w.uid[w.uid >= 0]))
    for cells in (1, 5, 9):
        small = dataclasses_replace(cfg, batch_cells=cells)
        emitted = [
            keys.tolist()
            for keys, _, _ in W.sample_weighted(small, w, None, units, "auto")
        ]
        flat = [k for batch in emitted for k in batch]
        assert len(flat) == len(set(flat)) == 43  # each point is yielded once, whole
        assert (
            max(len(b) for b in emitted) >= 1 and len(emitted) > 3
        )  # and the batches really were small


def dataclasses_replace(obj, **kw):
    import dataclasses

    return dataclasses.replace(obj, **kw)


def test_merge_of_states_with_different_fields_is_refused_with_a_fix():
    w = W.Weighted(
        np.array([0]),
        np.zeros(1, "i4"),
        np.zeros(1, "i4"),
        np.array([1.0]),
        np.zeros(1, "i8"),
    )
    full, lean = W.partials(np.array([[1.0]]), w, 1), W.partials(
        np.array([[1.0]]), w, 1, W.MEAN_STATE
    )
    for parts in ([full, lean], [lean, full]):
        with pytest.raises(ValueError, match=r"different fields.*Fix: "):
            W.merge(parts)


# --- a point is keyed by what it holds ------------------------------------------------------


def _big(spark, xy, extra=()):
    rows = [(i, f"POINT ({x} {y})") for i, (x, y) in enumerate(xy)]
    return spark.createDataFrame([*rows, *extra], "id INT, geom STRING")


def _tally(df):
    from collections import Counter

    return Counter(
        (r["id"], r["time"], r["mean_sea_level_pressure"]) for r in df.collect()
    )


@pytest.mark.parametrize("route", ["tasks", "large"])
def test_identical_input_rows_each_get_their_rows(
    spark_delta, tmp_path, monkeypatch, route
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon, n_inner=14)
    xy = seams + inner
    dup = [(2, f"POINT ({xy[2][0]} {xy[2][1]})")] * 2 + [
        (6, f"POINT ({xy[6][0]} {xy[6][1]})")
    ] * 3  # seam and inner
    df = _big(spark_delta, xy, dup)
    want = _tally(
        gbx_zarr_sample(spark_delta, df, src, method="bilinear")
    )  # the driver route
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    if route == "large":
        monkeypatch.setattr(_sample, "_POINT_LIMIT", 10)
    got = _tally(gbx_zarr_sample(spark_delta, df, src, method="bilinear"))
    assert got == want
    assert sum(got.values()) == (len(xy) + len(dup)) * 2  # every copy has its rows
    assert sum(n for (i, _, _), n in got.items() if i == 2) == 3 * 2 and sum(n for (i, _, _), n in got.items() if i == 6) == 4 * 2  # fmt: skip


def test_a_shuffled_re_read_of_the_same_points_gives_the_same_rows(
    spark_delta, tmp_path, monkeypatch
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon, n_inner=30)
    xy = seams + inner
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 10)
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    ordered = _big(spark_delta, xy)
    from pyspark.sql import functions as F

    shuffled = ordered.orderBy(F.rand(7)).repartition(
        5
    )  # another order, other partitions, the same rows
    assert _tally(
        gbx_zarr_sample(spark_delta, ordered, src, method="bilinear")
    ) == _tally(gbx_zarr_sample(spark_delta, shuffled, src, method="bilinear"))


def test_a_key_column_replaces_the_content_hash(spark_delta, tmp_path, monkeypatch):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon, n_inner=20)
    df = _big(spark_delta, seams + inner)
    want = _tally(gbx_zarr_sample(spark_delta, df, src, method="bilinear"))
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 10)
    assert (
        _tally(gbx_zarr_sample(spark_delta, df, src, method="bilinear", key_col="id"))
        == want
    )
    twice = _big(
        spark_delta, seams + inner, [(3, "POINT (-90.0 30.0)")]
    )  # id 3 again, another place
    with pytest.raises(ValueError, match=r"key_col 'id' is not unique.*Fix: "):
        gbx_zarr_sample(spark_delta, twice, src, method="bilinear", key_col="id")
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 100_000)
    with pytest.raises(ValueError, match=r"key_col 'id' is not unique.*Fix: "):
        gbx_zarr_sample(spark_delta, twice, src, method="bilinear", key_col="id")


def test_key_col_is_checked_and_belongs_to_bilinear(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    pts = _pts(spark_delta, [(-90.0, 30.0)])
    with pytest.raises(ValueError, match=r"key_col 'nope'.*Fix: "):
        gbx_zarr_sample(spark_delta, pts, src, method="bilinear", key_col="nope")
    with pytest.raises(ValueError, match=r"key_col.*method='bilinear'.*Fix: "):
        gbx_zarr_sample(spark_delta, pts, src, key_col="id")


def test_reserved_column_names_are_refused_with_the_prefix_named(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    pts = _pts(spark_delta, [(-90.0, 30.0)]).withColumnRenamed("id", "__gbx_k")
    for method in ("nearest", "bilinear"):
        with pytest.raises(ValueError, match=r"__gbx_k.*reserved.*__gbx_.*Fix: "):
            gbx_zarr_sample(spark_delta, pts, src, method=method)


# --- a longitude axis that falls goes round like one that rises -------------------------------


def test_a_descending_global_longitude_wraps_as_the_pyramid_does():
    lat = 89.5 - np.arange(180.0)
    up = 0.5 + np.arange(360.0)
    field = _smooth(lat, up)
    down_field = field[:, ::-1]
    down = up[::-1]
    from databricks.labs.gbx.zarr import _tms

    assert _tms.goes_round(
        up, 1.0
    )  # the rule the pyramid applies, to the stored axis read west to east
    g_up, g_down = _grid(lat, up, chunks=(60, 90)), _grid(lat, down, chunks=(60, 90))
    rng = np.random.default_rng(15)
    xs = np.concatenate(
        [[0.0, 359.999, 360.2, -0.3, 0.2, 719.9], rng.uniform(-400, 800, 200)]
    )
    ys = rng.uniform(-80, 80, xs.size)
    np.testing.assert_allclose(
        _mean_at(g_down, down_field, _wkt(zip(xs, ys))),
        _mean_at(g_up, field, _wkt(zip(xs, ys))),
        rtol=RTOL,
    )
    # nearest: the same cell (by label) on both, away from the ties (a tie goes to the cell stored first, so which
    # of two cells that is depends on the storage: test_a_tie_goes_to_the_lowest_stored_index_on_every_axis)
    keep = np.abs(xs - np.round(xs)) > 1e-9
    xs, ys = xs[keep], ys[keep]
    for gx, f in ((g_up, field), (g_down, down_field)):
        _, r, c = gx.map(_wkt(zip(xs, ys)), None)
        if gx is g_up:
            ref = f[r, c]
        else:
            np.testing.assert_array_equal(f[r, c], ref)
    # a regional descending axis stays a regional one
    reg = _grid(lat, np.arange(100.0, 120.0)[::-1], chunks=(60, 20))
    assert np.isnan(
        _mean_at(
            reg, _smooth(lat, np.arange(100.0, 120.0))[:, ::-1], _wkt([(130.0, 0.5)])
        )
    ).all()


# --- grid_crs end to end ----------------------------------------------------------------------


def _projected_no_mapping(path):
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    ys = 5_000_000.0 - 1000.0 * np.arange(30)
    xs = 400_000.0 + 1000.0 * np.arange(30)
    for name, vals in (("y", ys), ("x", xs)):
        a = g.create_array(
            name, shape=(30,), chunks=(30,), dtype="f8", dimension_names=(name,)
        )
        a[:] = vals
    v = g.create_array(
        "v",
        shape=(30, 30),
        chunks=(15, 15),
        dtype="f8",
        dimension_names=("y", "x"),
        fill_value=float("nan"),
    )
    field = 100.0 + 0.5 * np.arange(30)[:, None] + 0.25 * np.arange(30)[None, :] ** 1.5
    v[:] = field
    return path, ys, xs, field


def test_grid_crs_end_to_end_for_bilinear(spark_delta, tmp_path):
    from pyproj import Transformer

    store, ys, xs, field = _projected_no_mapping(tmp_path / "p.zarr")
    rng = np.random.default_rng(3)
    px, py = rng.uniform(xs[0] + 50, xs[-1] - 50, 12), rng.uniform(
        ys[-1] + 50, ys[0] - 50, 12
    )
    lon, lat = Transformer.from_crs(32633, 4326, always_xy=True).transform(px, py)
    pts = _pts(spark_delta, list(zip(lon, lat)))
    with pytest.raises(
        ZarrUnsupported, match="Fix:"
    ):  # no grid_mapping and no grid_crs
        gbx_zarr_sample(spark_delta, pts, str(store), method="bilinear", crs=4326)
    got = {r["id"]: r["v"] for r in gbx_zarr_sample(spark_delta, pts, str(store), method="bilinear", crs=4326, grid_crs="EPSG:32633").collect()}  # fmt: skip
    ref = scipy_interp.RegularGridInterpolator(
        (ys[::-1], xs), field[::-1], method="linear"
    )
    np.testing.assert_allclose(
        [got[i] for i in range(12)], ref(np.column_stack([py, px])), rtol=1e-9
    )


# --- the tie rule of nearest, and read and sample agree on a descending global longitude -------------------------


def _tie_cell(labels, x, lat_attrs=None):
    """The stored index ``nearest`` gives a longitude ``x`` on the longitude ``labels``."""
    ax = _sample._axis_map(
        "longitude", "longitude", np.asarray(labels, "f8"), {"units": "degrees_east"}
    )
    index, ok = ax.nearest(np.array([x]))
    assert ok.all()
    return int(index[0])


def test_a_tie_goes_to_the_lowest_stored_index_on_every_axis():
    """One rule: a coordinate midway between two cells takes the one stored first (argmin's rule, and ``sel``'s)."""
    # a regional axis, either way round
    up = np.arange(100.0, 110.0)
    ax = _sample._axis_map("x", "x", up, None)
    assert ax.nearest(np.array([104.5]))[0].tolist() == [4]  # 104 is stored first
    ax = _sample._axis_map("x", "x", up[::-1], None)
    assert ax.nearest(np.array([104.5]))[0].tolist() == [
        4
    ]  # 105 is stored first (index 4 of 109..100)
    # a global axis, west to east: 99.5 is stored before 100.5, and across the seam 0.5 before 359.5
    west_east = 0.5 + np.arange(360.0)
    assert _tie_cell(west_east, 100.0) == 99
    assert [_tie_cell(west_east, x) for x in (0.0, 360.0, -360.0)] == [0, 0, 0]
    # a global axis stored east to west: 100.5 is stored (index 259) before 99.5 (260); across the seam 359.5 first
    east_west = west_east[::-1]
    assert _tie_cell(east_west, 100.0) == 259
    assert [_tie_cell(east_west, x) for x in (0.0, 360.0, -360.0)] == [0, 0, 0]
    # a coordinate that is not a tie goes to the nearer cell, either way round
    assert _tie_cell(west_east, 99.8) == 99 and _tie_cell(east_west, 99.8) == 260
    assert _tie_cell(west_east, 100.2) == 100 and _tie_cell(east_west, 100.2) == 259


def test_read_and_sample_pick_the_same_cell_on_a_global_longitude_either_way_round():
    """``gbx_zarr_read``'s ``sel`` and the sampler agree: wrapped, and on a tie, for an axis stored either way round."""
    from databricks.labs.gbx.zarr._select import _sel_axis

    rng = np.random.default_rng(6)
    xs = np.concatenate(
        [
            [0.0, 100.0, 180.0, 359.999, 360.0, 360.2, -0.3, 0.2, 719.9, -179.75],
            rng.uniform(-400, 800, 120),
        ]
    )
    for labels in (
        0.5 + np.arange(360.0),
        (0.5 + np.arange(360.0))[::-1],
        -179.5 + np.arange(360.0),
        (-179.5 + np.arange(360.0))[::-1],
    ):
        ax = _sample._axis_map(
            "longitude", "longitude", labels, {"units": "degrees_east"}
        )
        got, ok = ax.nearest(xs)
        assert ok.all()
        for x, g in zip(xs, got):
            picked = _sel_axis(
                "longitude", labels.size, labels, float(x), {"units": "degrees_east"}
            ).ranges
            assert picked == ((int(g), int(g) + 1),), (labels[0], labels[-1], x)


def test_a_regional_descending_longitude_is_not_wrapped_by_sel():
    from databricks.labs.gbx.zarr._select import _sel_axis

    labels = np.arange(100.0, 120.0)[::-1]
    with pytest.raises(ValueError, match="not found"):
        _sel_axis("longitude", labels.size, labels, 460.0, {"units": "degrees_east"})


# --- the large route keys a row by what it holds ----------------------------------------------------------------


def _maps_frame(spark, xy):
    """Points with a MAP nested in a STRUCT, in an ARRAY, as a MAP value, and at the top level."""
    rows = [
        (
            i,
            f"POINT ({x} {y})",
            ({"a": i, "b": 2},),
            [{"k": "v"}, {"j": str(i)}],
            {"x": {"y": i}},
            {"p": 1, "q": 2},
        )
        for i, (x, y) in enumerate(xy)
    ]
    schema = (
        "id INT, geom STRING, s STRUCT<tags: MAP<STRING, INT>>, a ARRAY<MAP<STRING, STRING>>, "
        "m MAP<STRING, MAP<STRING, INT>>, top MAP<STRING, INT>"
    )
    return spark.createDataFrame(rows, schema)


@pytest.mark.parametrize("limit", [10, None], ids=["large", "tasks"])
def test_a_map_nested_in_a_struct_or_array_does_not_stop_the_large_route(
    spark_delta, tmp_path, monkeypatch, limit
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon, n_inner=14)
    xy = seams + inner
    df = _maps_frame(spark_delta, xy)
    want = _tally(
        gbx_zarr_sample(spark_delta, df, src, method="bilinear")
    )  # the driver route
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    if limit:
        monkeypatch.setattr(_sample, "_POINT_LIMIT", limit)
    out = gbx_zarr_sample(spark_delta, df, src, method="bilinear")
    assert _tally(out) == want and sum(want.values()) == len(xy) * 2
    one = out.where("id = 3").collect()[0]
    assert one["s"]["tags"] == {"a": 3, "b": 2} and one["m"] == {"x": {"y": 3}} and one["top"] == {"p": 1, "q": 2}  # fmt: skip


def test_maps_that_differ_only_in_their_order_are_the_same_row_and_other_maps_are_not(
    spark_delta,
):
    rows = [
        (0, "POINT (-90.0 30.0)", {"a": 1, "b": 2}),
        (
            0,
            "POINT (-90.0 30.0)",
            {"b": 2, "a": 1},
        ),  # the same map, built the other way round
        (0, "POINT (-90.0 30.0)", {"a": 1, "b": 3}),  # another map
    ]
    df = spark_delta.createDataFrame(rows, "id INT, geom STRING, m MAP<STRING, INT>")
    keyed = _sample._keyed(df, None)
    folded = {tuple(sorted(r["m"].items())): r[_sample._N] for r in keyed.collect()}
    assert folded == {(("a", 1), ("b", 2)): 2, (("a", 1), ("b", 3)): 1}


def test_a_column_that_cannot_be_hashed_is_refused_with_a_fix(
    spark_delta, tmp_path, monkeypatch
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    monkeypatch.setattr(
        _sample, "_POINT_LIMIT", 0
    )  # the large route keys a point by its row
    df = spark_delta.createDataFrame(
        [(0, "POINT (-90.0 30.0)")], "id INT, geom STRING"
    ).selectExpr("id", "geom", "parse_json('{\"a\": 1}') AS v")
    with pytest.raises(ValueError, match=r"column 'v'.*Fix: pass key_col"):
        gbx_zarr_sample(spark_delta, df, src, method="bilinear")
    # an explicit key_col needs no hash of the row
    gbx_zarr_sample(spark_delta, df, src, method="bilinear", key_col="id").collect()


def test_identical_rows_are_folded_with_a_count_and_no_window(spark_delta):
    rows = (
        [(0, "POINT (-90.0 30.0)")] * 1000
        + [(1, "POINT (-91.0 30.0)")] * 5
        + [(2, "POINT (-92.0 30.0)")]
    )
    df = spark_delta.createDataFrame(rows, "id INT, geom STRING")
    keyed = _sample._keyed(df, None)
    assert (
        "Window" not in keyed._jdf.queryExecution().executedPlan().toString()
    )  # a rank over identical rows skews
    got = {r["id"]: r[_sample._N] for r in keyed.collect()}
    assert got == {0: 1000, 1: 5, 2: 1}
    assert keyed.columns == [*df.columns, _sample._KEY, _sample._KEY2, _sample._N]
    assert keyed.select(_sample._KEY, _sample._KEY2).distinct().count() == 3


def test_a_row_repeated_many_times_gets_every_copys_rows_on_the_large_route(
    spark_delta, tmp_path, monkeypatch
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    many = spark_delta.range(3000).selectExpr("0 AS id", "'POINT (-90.0 30.0)' AS geom")
    others = _big(spark_delta, [(-95.5, 22.25), (-91.9, 28.1)], [])
    df = many.unionByName(others.where("id > 0"))
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 10)
    got = _tally(gbx_zarr_sample(spark_delta, df, src, method="bilinear"))
    assert sum(n for (i, _, _), n in got.items() if i == 0) == 3000 * 2
    assert sum(got.values()) == (3000 + 1) * 2
    one = {(i, t): v for (i, t, v) in got}
    assert (
        len({v for (i, _), v in one.items() if i == 0}) == 2
    )  # the same two values (one a step) in every copy


# --- one evaluation of the parse and the weights ----------------------------------------------------------------


def test_the_parse_and_weights_run_once_for_the_solo_and_seam_branches(
    spark_delta, tmp_path, monkeypatch
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=3, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon)
    xy = seams + inner
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    out = gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    plan = out._jdf.queryExecution().executedPlan().toString()
    # the weights stage, then one read stage a branch (solo and seam): 3, where the weights ran again in the second branch (4)
    assert plan.count("MapInArrow") == 3 and "ReusedExchange" in plan
    assert len(out.collect()) == 3 * len(xy)


@pytest.mark.parametrize("limit", [None, 10], ids=["tasks", "large"])
def test_a_chunk_with_seam_and_few_inner_points_is_read_once(
    spark_delta, tmp_path, monkeypatch, limit
):
    """Inner points finish in one chunk, seam points span chunks. A chunk that holds both is still read once when its
    inner points cost less to merge than its read (``_merge_limit``), as these few do.
    """
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon)
    xy = seams + inner
    want = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    if limit:
        monkeypatch.setattr(_sample, "_POINT_LIMIT", limit)
    reads = H.log_unit_reads(monkeypatch, _sample, tmp_path / "reads.log")
    got = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert got == want
    opened = reads()
    assert len(set(opened)) >= 2  # the seam points touch more than one chunk
    assert len(opened) == len(set(opened))  # each chunk read once, not once a branch


@pytest.mark.parametrize("kind", ["inner", "seam"])
def test_a_unit_of_more_rows_than_an_arrow_batch_is_read_once(
    spark_delta, tmp_path, monkeypatch, kind
):
    """A task takes its rows in Arrow batches of 10,000. A unit whose cells fill more than one batch is still opened
    once: the task holds the unit's rows together, up to 4 x ``_ROWS_A_TASK`` rows and its share of the memory budget
    (past that, once for each part it holds). Inner points fill one unit; seam points fill two.
    """
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    a, lat, lon = _field(src)
    rng = np.random.default_rng(3)
    n = (
        3_000 if kind == "inner" else 6_000
    )  # 12,000 cells in one unit, or in each of two
    ys = rng.uniform(lat[30], lat[5], n)
    if kind == "inner":
        xy = list(zip(rng.uniform(lon[5], lon[40], n), ys))
    else:
        xy = list(zip(rng.uniform(lon[49] + 0.01, lon[50] - 0.01, n), ys))
    want = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    reads = H.log_unit_reads(monkeypatch, _sample, tmp_path / "reads.log")
    got = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert [(i, t) for i, t, _ in got] == [(i, t) for i, t, _ in want]
    assert np.allclose([v for *_, v in got], [v for *_, v in want], rtol=1e-12)
    opened = reads()
    assert len(set(opened)) == (1 if kind == "inner" else 2)
    assert len(opened) == len(set(opened))  # not once for each Arrow batch


def test_a_unit_whose_merge_would_cost_more_than_its_read_keeps_the_split(
    spark_delta, tmp_path, monkeypatch
):
    """The merge saves a unit's second read at the cost of shuffling its solo points. A unit of 1,200 inner points
    and one seam point would shuffle far more than its chunk (40 x 50 cells, one hour), so its inner points finish in
    their task and only the seam point enters the merge: the unit is read by both branches.
    """
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    a, lat, lon = _field(src)
    rng = np.random.default_rng(5)
    inner = list(
        zip(rng.uniform(lon[5], lon[40], 1_200), rng.uniform(lat[30], lat[5], 1_200))
    )
    seam = [(lon[49] + 0.05, lat[20])]
    xy = seam + inner
    want = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    entered, real = [], _sample._merge_seam
    monkeypatch.setattr(_sample, "_merge_seam", lambda states, *a, **k: entered.append(states.select(_sample._KEY, _sample._KEY2).distinct().count()) or real(states, *a, **k))  # fmt: skip
    got = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert got == want
    assert entered == [1]  # the seam point only


@pytest.mark.parametrize("limit", [None, 10], ids=["tasks", "large"])
def test_a_wide_carried_column_is_weighed_by_its_real_bytes_and_keeps_the_split(
    spark_delta, tmp_path, monkeypatch, limit
):
    """The state rows carry every column of the points. The rule once counted a string as 20 bytes, so a table of long
    text looked cheap to merge. The same 30 inner points and one seam point: with a short ``id`` and ``geom`` the unit
    is merged and read once; with a 2,000-character column beside them the solo rows weigh more than the unit's chunk
    and the unit is read by both branches (the seam point alone is merged). The values are the same.
    """
    from pyspark.sql import functions as F

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    a, lat, lon = _field(src)
    seams, inner = _seam_and_inner_points(lat, lon, n_inner=30)
    xy = (
        seams[1:2] + inner
    )  # one seam point across the east edge of the unit with the inner points
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    if limit:
        monkeypatch.setattr(_sample, "_POINT_LIMIT", limit)

    def run(pad):
        df = _pts(spark_delta, xy)
        if pad:
            df = df.withColumn("note", F.lit("x" * pad))
        reads = H.log_unit_reads(monkeypatch, _sample, tmp_path / f"reads{pad}.log")
        got = _rows_of(gbx_zarr_sample(spark_delta, df, src, method="bilinear"))
        return got, reads()

    narrow, opened_narrow = run(0)
    assert len(opened_narrow) == len(set(opened_narrow))  # merged: each unit once
    wide, opened_wide = run(2_000)
    assert wide == narrow
    assert len(opened_wide) > len(
        set(opened_wide)
    )  # split: the inner unit by both branches


def test_the_width_of_a_carried_column_is_its_mean_over_the_rows_seen():
    from pyspark.sql import types as T

    fields = [
        T.StructField("id", T.IntegerType()),
        T.StructField("geom", T.StringType()),
        T.StructField("note", T.StringType()),
        T.StructField("blob", T.BinaryType()),
        T.StructField("tags", T.ArrayType(T.StringType())),
        T.StructField("short", T.StringType()),
    ]
    rows = [
        (i, "POINT (1 2)", "n" * 1000, b"b" * 500, ["ab"] * 100, "s") for i in range(50)
    ]
    w = _sample._carry_widths(rows, fields)
    assert (
        "id" not in w and "short" not in w
    )  # a fixed width, or no wider than its default
    assert w["note"] == 1000 and w["blob"] == 500
    assert w["tags"] >= 200  # 100 strings of 2 bytes
    assert "geom" not in w  # 11 bytes is under the 20 of its default
    assert _sample._carry_widths([], fields) == {}  # nothing seen: the defaults stand
    assert _sample._carry_widths(rows[:1], fields[:1]) == {}


@pytest.mark.parametrize("limit", [None, 10], ids=["tasks", "large"])
def test_plain_nearest_holds_a_unit_together_and_reads_it_once(
    spark_delta, tmp_path, monkeypatch, limit
):
    """A task holds a unit's rows together on the default route too (``method="nearest"``, no ``at_cols``), not only on
    the weighted one: 12,000 points inside one chunk are more than one Arrow batch (10,000), and the chunk is opened
    once. The values are the driver route's."""
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    a, lat, lon = _field(src)
    rng = np.random.default_rng(21)
    n = 12_000
    xy = list(zip(rng.uniform(lon[5], lon[40], n), rng.uniform(lat[30], lat[5], n)))
    want = _rows_of(gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src))
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    if limit:
        monkeypatch.setattr(_sample, "_POINT_LIMIT", limit)
    reads = H.log_unit_reads(monkeypatch, _sample, tmp_path / "reads.log")
    got = _rows_of(gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src))
    assert got == want and len(got) == n
    opened = reads()
    assert len(set(opened)) == 1  # the one chunk the points lie in
    assert len(opened) == 1  # opened once, not once for each Arrow batch


@pytest.mark.parametrize("points, opens", [(19_000, 1), (20_100, 2)])
def test_a_unit_past_the_held_cap_is_opened_once_for_each_piece(
    spark_delta, tmp_path, monkeypatch, points, opens
):
    """The cap is 4 x ``_ROWS_A_TASK`` = 80,000 rows held of one unit (``_whole_units``). A bilinear point is 4 rows, so
    19,000 points in one chunk (76,000 rows) are opened once, and 20,100 (80,400 rows) twice, with no seam row at all.
    This is why a one-chunk shape can show more opens than units (notebook 01: 3 units, 6 opens).
    """
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    a, lat, lon = _field(src)
    rng = np.random.default_rng(23)
    xy = list(
        zip(rng.uniform(lon[5], lon[40], points), rng.uniform(lat[30], lat[5], points))
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    reads = H.log_unit_reads(monkeypatch, _sample, tmp_path / "reads.log")
    out = gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    assert out.count() == points
    opened = reads()
    assert len(set(opened)) == 1  # one chunk, no seam point
    assert len(opened) == opens


def _plan_one():
    import tempfile

    d = tempfile.mkdtemp()
    return _plan(H.era5_box_store(f"{d}/s.zarr", hours=2, nan_box=False))[1]


def test_the_merge_limit_weighs_the_solo_rows_against_the_units_read():
    """The rule: a unit with seam rows goes to the merge whole when its solo rows, as state rows, hold no more bytes
    than the unit's decoded chunk. 40 x 50 float32 cells over 2 hours is 16,000 bytes; a state row here is 48 bytes
    and a bilinear point has 4 cells, so up to 16,000 * 4 // (2 * 48) = 666 solo cell rows.
    """
    from pyspark.sql import types as T

    cfg = _plan_one()
    state = T.StructType(
        [T.StructField(f"c{i}", T.LongType()) for i in range(6)]
    )  # 48 bytes a row
    assert _sample._unit_bytes(cfg) == 40 * 50 * 2 * 4
    assert _sample._merge_limit(cfg, state, cells_a_state=4) == 16_000 * 4 // (2 * 48)
    assert _sample._merge_limit(cfg, state, cells_a_state=1) == 16_000 // (2 * 48)
