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
    assert len(calls) == 3  # a pass to plan, a pass to map the cells, the read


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
    assert len(calls) == 2  # the cells of the points, the read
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
    monkeypatch.setattr(_sample, "_bilinear_through_spark", lambda df, cfg, units, schema: seen.append(cfg.n_slabs) or through(df, cfg, units, schema))  # fmt: skip
    got = _rows_of(
        gbx_zarr_sample(spark_delta, _pts(spark_delta, xy), src, method="bilinear")
    )
    assert seen == [3]  # a slab of one hour, of two and of one: three units a chunk
    assert got == want and len(got) == 20 * 4
