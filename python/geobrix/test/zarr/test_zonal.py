"""Zonal stats: area-weighted mean against shapely on a projected grid and spherical areas on a geographic one."""

import numpy as np
import pytest

pytest.importorskip("zarr")
shapely = pytest.importorskip("shapely")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import gbx_zarr_zonal_stats  # noqa: E402


def _zones(spark, wkts):
    return spark.createDataFrame(
        [(i, w) for i, w in enumerate(wkts)], "zone INT, geom STRING"
    )


def test_projected_mean_is_the_area_weighted_mean(spark_delta, tmp_path):
    src = str(
        H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070")
    )  # 4 x 4 cells of 1 km, t = 0..15
    poly = "POLYGON ((100500 1997500, 102500 1997500, 102500 1999000, 100500 1999000, 100500 1997500))"
    got = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [poly]), src, crs="EPSG:5070"
    ).collect()[0]
    t = np.arange(16, dtype="f8").reshape(4, 4)
    zone = shapely.from_wkt(poly)
    num = den = 0.0
    for r in range(4):
        for c in range(4):
            x0, y1 = 100_000 + 1000 * c, 2_000_000 - 1000 * r
            a = shapely.box(x0, y1 - 1000, x0 + 1000, y1).intersection(zone).area
            num, den = num + a * t[r, c], den + a
    assert got["t_mean"] == pytest.approx(num / den) and got["cells"] == 6
    assert (
        got["t_min"] == 4.0
        and got["t_max"] == 10.0
        and got["t_coverage"] == pytest.approx(1.0)
    )


def test_geographic_weights_use_spherical_cell_areas(spark_delta, tmp_path):
    src = str(
        H.lat_band_store(tmp_path / "g.zarr")
    )  # 1-degree cells, lat 0..60, v = latitude centre
    poly = "POLYGON ((0 0, 1 0, 1 60, 0 60, 0 0))"
    got = gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, [poly]), src).collect()[
        0
    ]
    lat = np.arange(60) + 0.5
    area = np.sin(np.radians(lat + 0.5)) - np.sin(np.radians(lat - 0.5))
    assert got["v_mean"] == pytest.approx(
        float((area * lat).sum() / area.sum()), rel=1e-6
    )
    assert got["v_mean"] < 30.0  # cells shrink toward the pole


def test_coverage_with_masked_cells(spark_delta, tmp_path):
    src = str(
        H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070", nan_cols=[0, 1])
    )
    poly = "POLYGON ((100000 1996000, 104000 1996000, 104000 2000000, 100000 2000000, 100000 1996000))"
    got = gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, [poly]), src, crs="EPSG:5070",
                               stats=("coverage", "count")).collect()[0]  # fmt: skip
    assert got["t_coverage"] == pytest.approx(0.5) and got["t_count"] == 8


def test_small_zone_inside_one_cell(spark_delta, tmp_path):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    poly = "POLYGON ((101100 1998100, 101300 1998100, 101300 1998300, 101100 1998300, 101100 1998100))"
    got = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [poly]), src, crs="EPSG:5070"
    ).collect()[0]
    assert (
        got["cells"] == 1 and got["t_mean"] == 5.0
    )  # y 1998100..1998300 lies in row 1 (1998000..1999000), column 1


def test_sum_uses_coverage_fractions(spark_delta, tmp_path):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    half = "POLYGON ((100000 1999500, 101000 1999500, 101000 2000000, 100000 2000000, 100000 1999500))"
    got = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [half]), src, crs="EPSG:5070", stats=("sum",)
    ).collect()[0]
    assert got["t_sum"] == pytest.approx(0.0 * 0.5)  # cell 0 holds 0
    half2 = "POLYGON ((101000 1999500, 102000 1999500, 102000 2000000, 101000 2000000, 101000 1999500))"
    assert gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [half2]), src, crs="EPSG:5070", stats=("sum",)
    ).collect()[0]["t_sum"] == pytest.approx(0.5)


def test_through_time_and_epsg5070_zones_on_a_4326_cube(spark_delta, tmp_path):
    """A field in EPSG:5070 over a 4326 cube: each hour's mean and the cells it touches are those of the zone with
    its edges densified finely (100 m) and then moved to the cube's CRS, weighed by brute force.
    """
    import zarr

    from databricks.labs.gbx.core.crs import get_transformer

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=3, nan_box=False))
    fwd, back = get_transformer("EPSG:4326", "EPSG:5070"), get_transformer(
        "EPSG:5070", "EPSG:4326"
    )
    ring = [
        fwd.transform(x, y)
        for x, y in [(-91, 30), (-90, 30), (-90.5, 31), (-91, 31), (-91, 30)]
    ]
    zone5070 = shapely.Polygon(ring)
    poly = zone5070.wkt
    fine = shapely.transform(
        shapely.segmentize(zone5070, 100.0),
        lambda c: np.column_stack(back.transform(c[:, 0], c[:, 1])),
    )
    data = zarr.open_array(f"{src}/mean_sea_level_pressure", mode="r")[:]
    lat = 34.875 - 0.25 * np.arange(data.shape[1])
    lon = -99.875 + 0.25 * np.arange(data.shape[2])
    rows = gbx_zarr_zonal_stats(
        spark_delta,
        _zones(spark_delta, [poly]),
        src,
        crs="EPSG:5070",
        stats=("mean", "count"),
    ).collect()
    assert len(rows) == 3
    for r in rows:
        want = _reference(lat, lon, data[r["time"].hour], fine)
        assert (
            r["cells"] == want["cells"]
            and r["mean_sea_level_pressure_count"] == want["count"]
        )
        assert r["mean_sea_level_pressure_mean"] == pytest.approx(
            want["mean"], rel=1e-6
        )


def test_a_zone_over_several_chunks_merges(spark_delta, tmp_path, monkeypatch):
    from databricks.labs.gbx.zarr import _sample

    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=1, nan_box=False, chunks=(1, 20, 20)
        )
    )
    poly = "POLYGON ((-99 16, -76 16, -76 34, -99 34, -99 16))"
    one = gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, [poly]), src).collect()[
        0
    ]
    monkeypatch.setattr(
        _sample, "_POINT_LIMIT", 0
    )  # force the Spark path and the groupBy merge
    two = gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, [poly]), src).collect()[
        0
    ]
    assert one["mean_sea_level_pressure_mean"] == pytest.approx(
        two["mean_sea_level_pressure_mean"], rel=1e-12
    )


@pytest.mark.parametrize(
    "wkt, kw, match",
    [
        ("LINESTRING (0 0, 1 1)", {}, "POLYGON.*Fix:.*gbx_zarr_sample_lines"),
        ("POLYGON ((0 0, 1 0, 1 1, 0 0))", {"stats": ("median",)}, "'median'.*Fix:"),
    ],
)
def test_zonal_refusals(spark_delta, tmp_path, wkt, kw, match):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    with pytest.raises(ValueError, match=match):
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, [wkt]), src, **kw)


def test_sum_on_flag_values_is_refused(spark_delta, tmp_path):
    with pytest.raises(Exception, match="flag_values.*Fix:.*count"):
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, ["POLYGON ((-94 21, -92 21, -92 23, -94 21))"]),
                             str(H.categorical_store(tmp_path / "c.zarr")), variables=["land_cover"], stats=("sum",))  # fmt: skip


# --- the rest of the contract ----------------------------------------------------------------------------------------


def _by_zone(rows, *extra):
    return {(r["zone"], *(r[c] for c in extra)): r for r in rows}


def _same(a, b, cols):
    """Two result rows agree on ``cols`` (None equals None, numbers to 1e-12)."""
    for c in cols:
        if a[c] is None or b[c] is None:
            assert a[c] is None and b[c] is None, c
        elif isinstance(a[c], (int, float)):
            assert a[c] == pytest.approx(b[c], rel=1e-12, abs=1e-12), c
        else:
            assert a[c] == b[c], c


def _grid_of(path):
    """The ``_Grid`` the sampler plans for the store at ``path``."""
    from databricks.labs.gbx.zarr import _read, _sample

    src = _read._open_source(None, str(path), "path", None, None)
    names = _read._choose_variables(None, src, level=None)
    sel, isel, valid = _read._cube_selection(
        src, names, None, None, "table", True, None, grid_crs=None, valid_time=False
    )
    return _sample._plan_sample(
        src, names, sel, None, None, None, None, isel=isel, valid=valid
    ).grid


def test_cell_areas_are_spherical_on_a_geographic_grid_and_constant_on_a_projected_one(
    tmp_path,
):
    from databricks.labs.gbx.zarr import _zonal

    geo = _grid_of(H.lat_band_store(tmp_path / "g.zarr"))
    a = _zonal.cell_areas(geo, np.array([0, 59, 30]))  # latitude 59.5, 0.5, 29.5
    lat = np.array([59.5, 0.5, 29.5])
    want = (
        6371008.8**2
        * np.radians(1.0)
        * (np.sin(np.radians(lat + 0.5)) - np.sin(np.radians(lat - 0.5)))
    )
    np.testing.assert_allclose(a, want, rtol=1e-9)
    proj = _grid_of(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    np.testing.assert_array_equal(_zonal.cell_areas(proj, np.array([0, 3])), [1.0, 1.0])


def test_zone_weights_are_the_cells_a_zone_touches(tmp_path):
    from databricks.labs.gbx.zarr import _zonal

    grid = _grid_of(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    poly = "POLYGON ((100500 1997500, 102500 1997500, 102500 1999000, 100500 1999000, 100500 1997500))"
    w, f = _zonal.zone_weights(grid, [poly, "POLYGON EMPTY", None], "EPSG:5070")
    real = w.uid >= 0
    assert (
        set(w.key[real]) == {0} and real.sum() == 6
    )  # the zone holds six cells; the others hold none
    assert sorted(w.key[~real]) == [1, 2] and (w.weight[~real] == 0).all()
    assert f[real].sum() == pytest.approx(
        3.0
    )  # .5 1 .5 over the row above, .25 .5 .25 over the one below
    np.testing.assert_allclose(w.weight[real], f[real])  # a projected cell has area 1


def test_a_zone_on_a_0_360_cube_wraps_the_seam(spark_delta, tmp_path):
    """A zone across longitude 0 on a grid stored 0..360 takes the cells on both sides of the seam."""
    src = H.global_0_360_store(tmp_path / "g.zarr")
    poly = shapely.from_wkt(
        "POLYGON ((-2.5 10.25, 3 10.25, 3 12.75, -2.5 12.75, -2.5 10.25))"
    )
    got = gbx_zarr_zonal_stats(
        spark_delta,
        _zones(spark_delta, [poly.wkt]),
        str(src),
        stats=("mean", "count", "sum"),
    ).collect()[0]
    import zarr

    a = zarr.open_array(f"{src}/t", mode="r")[0]
    lat = 89.5 - np.arange(180.0)
    num = den = fv = 0.0
    n = 0
    for i, la in enumerate(lat):
        if abs(la - 11.5) > 3:
            continue
        for j in range(360):
            lon = 0.5 + j
            for shift in (0.0, -360.0):
                box = shapely.box(
                    lon - 0.5 + shift, la - 0.5, lon + 0.5 + shift, la + 0.5
                )
                f = box.intersection(poly).area
                if f > 0:
                    area = np.sin(np.radians(la + 0.5)) - np.sin(np.radians(la - 0.5))
                    num, den, fv, n = (
                        num + f * area * a[i, j],
                        den + f * area,
                        fv + f * a[i, j],
                        n + 1,
                    )
    assert got["cells"] == n and got["t_count"] == n
    assert got["t_mean"] == pytest.approx(num / den, rel=1e-5)
    assert got["t_sum"] == pytest.approx(fv, rel=1e-5)


def test_a_zone_outside_the_grid_or_missing_has_nulls_and_no_cells(
    spark_delta, tmp_path
):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    far = "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))"
    rows = gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, [far, "POLYGON EMPTY", None]), src, crs="EPSG:5070",
                                stats=("mean", "count", "coverage")).collect()  # fmt: skip
    assert len(rows) == 3
    for r in rows:
        assert r["cells"] == 0 and r["t_mean"] is None and r["t_count"] == 0
    by = {r["zone"]: r for r in rows}
    assert by[0]["t_coverage"] == 0.0  # all of its area is outside the grid: no data
    assert by[1]["t_coverage"] is None and by[2]["t_coverage"] is None  # no area


def test_stats_the_zone_has_no_data_for_are_null(spark_delta, tmp_path):
    src = str(
        H.projected_store(
            tmp_path / "p.zarr", mapping="EPSG:5070", nan_cols=[0, 1, 2, 3]
        )
    )
    poly = "POLYGON ((100000 1996000, 104000 1996000, 104000 2000000, 100000 2000000, 100000 1996000))"
    r = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [poly]), src, crs="EPSG:5070", stats=STATS_ALL
    ).collect()[0]
    assert r["cells"] == 16 and r["t_count"] == 0 and r["t_coverage"] == 0.0
    assert all(r[f"t_{s}"] is None for s in ("mean", "min", "max", "sum"))


STATS_ALL = ("mean", "min", "max", "sum", "count", "coverage")


def _wide_store(path, n=200, chunk=100):
    """``v`` (float32, 10 % NaN) over ``n`` x ``n`` cells of 0.1 degree, lat 49.95 down, lon -99.95 up."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    lat = 49.95 - 0.1 * np.arange(n)
    lon = -99.95 + 0.1 * np.arange(n)
    for name, vals, units in (
        ("latitude", lat, "degrees_north"),
        ("longitude", lon, "degrees_east"),
    ):
        a = g.create_array(name, shape=(n,), chunks=(n,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    rng = np.random.default_rng(3)
    data = rng.random((n, n)).astype("f4") * 100
    data[rng.random((n, n)) < 0.1] = np.nan
    v = g.create_array("v", shape=(n, n), chunks=(chunk, chunk), dtype="f4", fill_value=float("nan"),
                       dimension_names=("latitude", "longitude"))  # fmt: skip
    v[:] = data
    return path, lat, lon, data


def _reference(lat, lon, data, zone):
    """Every statistic of ``zone`` over a geographic grid, brute force with shapely and spherical areas."""
    dl = abs(lat[1] - lat[0])
    boxes = shapely.box(
        lon[None, :] - dl / 2,
        lat[:, None] - dl / 2,
        lon[None, :] + dl / 2,
        lat[:, None] + dl / 2,
    )
    f = shapely.area(shapely.intersection(boxes, zone)) / dl**2
    area = (
        np.sin(np.radians(lat + dl / 2))[:, None]
        - np.sin(np.radians(lat - dl / 2))[:, None]
    )
    w = f * area
    use = f > 1e-9
    has = use & ~np.isnan(data)
    return {
        "cells": int(use.sum()),
        "mean": float((w[has] * data[has]).sum() / w[has].sum()),
        "min": float(data[has].min()),
        "max": float(data[has].max()),
        "sum": float((f[has] * data[has]).sum()),
        "count": int(has.sum()),
        "coverage": float(w[has].sum() / w[use].sum()),
    }


def test_a_big_zone_with_a_hole_matches_a_brute_force_reference(spark_delta, tmp_path):
    src, lat, lon, data = _wide_store(tmp_path / "w.zarr")
    zone = (
        shapely.Point(-90.03, 40.07)
        .buffer(9.0, quad_segs=24)
        .difference(shapely.Point(-92.0, 41.0).buffer(2.0))
    )
    got = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [zone.wkt]), str(src), stats=STATS_ALL
    ).collect()[0]
    want = _reference(lat, lon, data, zone)
    assert got["cells"] == want["cells"]
    for s in STATS_ALL:
        assert got[f"v_{s}"] == pytest.approx(want[s], rel=1e-5), s


def test_the_dense_form_of_a_big_zone_equals_the_row_form(
    spark_delta, tmp_path, monkeypatch
):
    """A 200 x 200 grid with a zone over most of it: the weights travel as one array per chunk piece, or as a row a cell;
    the results agree and equal the reference."""
    import pyspark.sql.functions as F

    from databricks.labs.gbx.zarr import _sample, _zonal

    src, lat, lon, data = _wide_store(tmp_path / "w.zarr")
    zone = (
        shapely.Point(-90.03, 40.07)
        .buffer(9.0, quad_segs=24)
        .difference(shapely.Point(-92.0, 41.0).buffer(2.0))
    )
    small = shapely.Polygon(
        [(-99.5, 49.4), (-99.2, 49.4), (-99.2, 49.1), (-99.5, 49.4)]
    )  # a few cells
    zones = _zones(spark_delta, [zone.wkt, small.wkt])
    monkeypatch.setattr(
        _sample, "_POINT_LIMIT", 0
    )  # the Spark route, where weights travel
    seen = {}
    inner = _zonal._through_spark

    def tap(df, *a, **k):
        seen["blocks"] = df.where(F.size(F.col(_zonal._BF)) > 1).count()
        seen["pieces"] = df.count()
        return inner(df, *a, **k)

    monkeypatch.setattr(_zonal, "_through_spark", tap)
    dense = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, str(src), stats=STATS_ALL).collect()
    )
    assert seen["blocks"] > 0, "the big zone did not travel as boxes"
    assert seen["pieces"] < 20_000  # boxes, not a row per cell
    with monkeypatch.context() as m:
        m.setattr(_zonal, "_DENSE", 2.0)  # no piece is ever dense
        rows = _by_zone(
            gbx_zarr_zonal_stats(
                spark_delta, zones, str(src), stats=STATS_ALL
            ).collect()
        )
        assert seen["blocks"] == 0 and seen["pieces"] > 20_000
    cols = ["cells"] + [f"v_{s}" for s in STATS_ALL]
    for k in dense:
        _same(dense[k], rows[k], cols)
    want = _reference(lat, lon, data, zone)
    assert dense[(0,)]["cells"] == want["cells"]
    assert dense[(0,)]["v_mean"] == pytest.approx(want["mean"], rel=1e-5)


def test_the_spark_route_equals_the_driver_route(spark_delta, tmp_path, monkeypatch):
    """Zones in one chunk, across chunks, across the seam, missing, outside, and a repeated row: the same answers."""
    from databricks.labs.gbx.zarr import _sample

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=3, chunks=(1, 20, 25)))
    wkts = [
        "POLYGON ((-99.1 16.1, -98.4 16.1, -98.4 17.0, -99.1 17.0, -99.1 16.1))",  # inside one chunk
        "POLYGON ((-95 20, -84 20, -84 30, -95 30, -95 20))",  # across chunks
        "POLYGON ((-99 33, -92 33, -92 36, -99 36, -99 33))",  # over the NaN corner and the northern edge
        "POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10))",  # outside
        "POLYGON ((-95 20, -84 20, -84 30, -95 30, -95 20))",  # the same polygon again, zone 4
        None,
    ]
    zones = _zones(spark_delta, wkts)
    cols = ["cells"] + [f"mean_sea_level_pressure_{s}" for s in STATS_ALL]
    driver = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, stats=STATS_ALL).collect(), "time"
    )
    assert len(driver) == 6 * 3
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    spark = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, stats=STATS_ALL).collect(), "time"
    )
    assert spark.keys() == driver.keys()
    for k in driver:
        _same(driver[k], spark[k], cols)
    monkeypatch.undo()
    monkeypatch.setattr(
        _sample, "_DRIVER_BYTES", -1
    )  # many zones' worth of work: through Spark with the driver's plan
    mid = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, stats=STATS_ALL).collect(), "time"
    )
    for k in driver:
        _same(driver[k], mid[k], cols)


def test_zones_read_at_their_own_time(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=4, nan_box=False))
    poly = "POLYGON ((-95 20, -90 20, -90 25, -95 25, -95 20))"
    df = spark_delta.createDataFrame(
        [(0, poly, "2021-08-26 02:00:00")], "zone INT, geom STRING, t STRING"
    ).selectExpr("zone", "geom", "CAST(t AS TIMESTAMP) AS obs")
    got = gbx_zarr_zonal_stats(
        spark_delta, df, src, at_cols={"time": "obs"}, stats=("mean", "count")
    ).collect()
    every = gbx_zarr_zonal_stats(
        spark_delta, df.drop("obs"), src, stats=("mean", "count")
    ).collect()
    assert len(got) == 1 and len(every) == 4
    two = [r for r in every if r["time"].hour == 2][0]
    assert got[0]["mean_sea_level_pressure_mean"] == pytest.approx(
        two["mean_sea_level_pressure_mean"], rel=1e-12
    )
    assert got[0]["time"] == two["time"] and got[0]["cells"] == two["cells"]


def test_linear_time_blends_the_sums_and_means_only(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=4, nan_box=False))
    poly = "POLYGON ((-95 20, -90 20, -90 25, -95 25, -95 20))"
    df = spark_delta.createDataFrame(
        [(0, poly, "2021-08-26 01:30:00")], "zone INT, geom STRING, t STRING"
    ).selectExpr("zone", "geom", "CAST(t AS TIMESTAMP) AS obs")
    got = gbx_zarr_zonal_stats(
        spark_delta,
        df,
        src,
        at_cols={"time": "obs"},
        at_method="linear",
        stats=("mean",),
    ).collect()[0]
    hours = {
        r["time"].hour: r["mean_sea_level_pressure_mean"]
        for r in gbx_zarr_zonal_stats(
            spark_delta, df.drop("obs"), src, stats=("mean",)
        ).collect()
    }
    assert got["mean_sea_level_pressure_mean"] == pytest.approx(
        (hours[1] + hours[2]) / 2, rel=1e-12
    )
    with pytest.raises(ValueError, match="linear.*min.*Fix:"):
        gbx_zarr_zonal_stats(
            spark_delta,
            df,
            src,
            at_cols={"time": "obs"},
            at_method="linear",
            stats=("min",),
        )


def test_version_col_and_the_cells_column_name(spark_delta, tmp_path):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    poly = "POLYGON ((100500 1997500, 102500 1997500, 102500 1999000, 100500 1999000, 100500 1997500))"
    df = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [poly]), src, crs="EPSG:5070", version_col="v"
    )
    assert df.columns == [
        "zone",
        "geom",
        "cells",
        "t_mean",
        "t_min",
        "t_max",
        "t_coverage",
        "v",
    ]
    assert (
        df.schema["cells"].dataType.simpleString() == "bigint"
        and df.schema["t_mean"].dataType.simpleString() == "double"
    )
    assert df.collect()[0]["v"] is None  # a plain store has no versions
    cnt = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [poly]), src, crs="EPSG:5070", stats=("count",)
    )
    assert cnt.schema["t_count"].dataType.simpleString() == "bigint"


def test_a_zone_column_that_clashes_with_an_output_is_refused(spark_delta, tmp_path):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    df = spark_delta.createDataFrame(
        [(1, "POLYGON ((0 0, 1 0, 1 1, 0 0))")], "cells INT, geom STRING"
    )
    with pytest.raises(ValueError, match="cells.*Fix:"):
        gbx_zarr_zonal_stats(spark_delta, df, src)


def test_zonal_argument_refusals(spark_delta, tmp_path):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    z = _zones(spark_delta, ["POLYGON ((0 0, 1 0, 1 1, 0 0))"])
    with pytest.raises(ValueError, match="no column 'shape'.*Fix:"):
        gbx_zarr_zonal_stats(spark_delta, z, src, geom_col="shape")
    with pytest.raises(ValueError, match="stats.*Fix:"):
        gbx_zarr_zonal_stats(spark_delta, z, src, stats=())
    with pytest.raises(ValueError, match="at_method.*at_cols.*Fix:"):
        gbx_zarr_zonal_stats(spark_delta, z, src, at_method="linear")


def test_zones_cut_into_time_slabs_and_two_variables_agree_with_the_driver(
    spark_delta, tmp_path, monkeypatch
):
    """Few spatial chunks and many steps are cut into time slabs, a task each; two variables each get their columns."""
    from databricks.labs.gbx.pyrx.core import budget
    from databricks.labs.gbx.zarr import _sample, _zonal

    src = str(
        H.global_0_360_store(
            tmp_path / "g.zarr", steps=6, deg=5.0, variables=("t", "u"), noisy=True
        )
    )
    wkts = [
        "POLYGON ((-12 -20, 18 -20, 18 30, -12 30, -12 -20))",
        "POLYGON ((100 10, 130 10, 130 40, 100 40, 100 10))",
    ]
    zones = _zones(spark_delta, wkts)
    cols = ["cells"] + [f"{v}_{s}" for v in "tu" for s in STATS_ALL]
    driver = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, stats=STATS_ALL).collect(), "time"
    )
    assert len(driver) == 2 * 6
    per = 1 * 36 * 72 * 4  # one chunk of one variable, decoded
    monkeypatch.setattr(budget, "ZARR_READ_UNIT_FLOOR", 1)
    monkeypatch.setattr(budget, "ZARR_READ_UNIT_TARGET", 2 * per)
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    monkeypatch.setattr(_sample, "_task_slots", lambda spark: 1)
    seen = []
    inner = _zonal._through_spark

    def tap(df, cfg, units, stats):
        seen.append(cfg.n_slabs)
        return inner(df, cfg, units, stats)

    monkeypatch.setattr(_zonal, "_through_spark", tap)
    spark = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, stats=STATS_ALL).collect(), "time"
    )
    assert seen and seen[0] > 1
    assert spark.keys() == driver.keys()
    for k in driver:
        _same(driver[k], spark[k], cols)


@pytest.mark.parametrize("method", ["nearest", "linear"])
def test_zones_at_their_own_time_through_spark_equal_the_driver(
    spark_delta, tmp_path, monkeypatch, method
):
    from databricks.labs.gbx.zarr import _sample

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=4, nan_box=False))
    big = "POLYGON ((-97 18, -85 18, -85 30, -97 30, -97 18))"
    small = "POLYGON ((-95 20, -94.5 20, -94.5 20.5, -95 20.5, -95 20))"
    rows = [
        (0, big, "2021-08-26 01:30:00"),
        (1, small, "2021-08-26 02:10:00"),
        (2, big, "2021-08-26 03:00:00"),
        (3, small, None),
    ]
    df = spark_delta.createDataFrame(
        rows, "zone INT, geom STRING, t STRING"
    ).selectExpr("zone", "geom", "CAST(t AS TIMESTAMP) AS obs")
    stats = ("mean", "sum", "coverage")
    kw = dict(at_cols={"time": "obs"}, at_method=method, stats=stats)
    driver = _by_zone(gbx_zarr_zonal_stats(spark_delta, df, src, **kw).collect())
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    spark = _by_zone(gbx_zarr_zonal_stats(spark_delta, df, src, **kw).collect())
    assert spark.keys() == driver.keys() == {(0,), (1,), (2,), (3,)}
    for k in driver:
        _same(
            driver[k],
            spark[k],
            ["cells", "time"] + [f"mean_sea_level_pressure_{s}" for s in stats],
        )
    assert (
        driver[(3,)]["mean_sea_level_pressure_mean"] is None
        and driver[(3,)]["time"] is None
    )  # no label, no value


def test_groups_cut_a_list_of_sizes_by_a_cap():
    from databricks.labs.gbx.zarr._zonal import _groups

    assert _groups([3, 3, 3, 10, 1], 7) == [
        (0, 2),
        (2, 3),
        (3, 4),
        (4, 5),
    ]  # an item over the cap is a slice alone
    assert _groups([], 7) == [] and _groups([5], 1) == [(0, 1)]


def test_a_small_cell_cap_cuts_the_work_and_changes_nothing(
    spark_delta, tmp_path, monkeypatch
):
    """Zones weighed and pieces expanded a few cells at a time (a tiny cap): the answers are those of the driver."""
    from databricks.labs.gbx.zarr import _sample, _zonal

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, chunks=(1, 20, 25)))
    wkts = [
        "POLYGON ((-95 20, -84 20, -84 30, -95 30, -95 20))",
        "POLYGON ((-99.1 16.1, -98.4 16.1, -98.4 17.0, -99.1 17.0, -99.1 16.1))",
        "POLYGON ((-92 22, -90 22, -90 24, -92 24, -92 22))",
    ]
    zones = _zones(spark_delta, wkts)
    cols = ["cells"] + [f"mean_sea_level_pressure_{s}" for s in STATS_ALL]
    driver = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, stats=STATS_ALL).collect(), "time"
    )
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    monkeypatch.setattr(_zonal, "_cell_cap", lambda: 40)
    spark = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, stats=STATS_ALL).collect(), "time"
    )
    assert spark.keys() == driver.keys()
    for k in driver:
        _same(driver[k], spark[k], cols)


# --- fix round 1: the antimeridian, the pole, the whole zone's area, refusals from tasks, huge zones ---------------


def _sphere_rect_area(lon0, lon1, lat0, lat1):
    return (
        6371008.8**2
        * np.radians(lon1 - lon0)
        * (np.sin(np.radians(lat1)) - np.sin(np.radians(lat0)))
    )


def _global_reference(src, poly):
    """``(cells, mean, area)`` of ``poly`` (lon/lat, longitudes may pass 180) over a global store, brute force."""
    import zarr

    a = zarr.open_array(f"{src}/t", mode="r")[0]
    lat = zarr.open_array(f"{src}/latitude", mode="r")[:]
    lon = zarr.open_array(f"{src}/longitude", mode="r")[:]
    num = den = 0.0
    n = 0
    for i, la in enumerate(lat):
        if la + 0.5 <= poly.bounds[1] or la - 0.5 >= poly.bounds[3]:
            continue
        area = np.sin(np.radians(la + 0.5)) - np.sin(np.radians(la - 0.5))
        for j, lo in enumerate(lon):
            for shift in (-360.0, 0.0, 360.0):
                f = (
                    shapely.box(lo - 0.5 + shift, la - 0.5, lo + 0.5 + shift, la + 0.5)
                    .intersection(poly)
                    .area
                )
                if f > 1e-9:
                    num, den, n = num + f * area * a[i, j], den + f * area, n + 1
    return n, num / den, den * 6371008.8**2 * np.radians(1.0)  # a cell is 1 degree wide


SEAM_RECT = shapely.box(
    179.2, 10.25, 180.8, 12.75
)  # 1.6 x 2.5 degrees across longitude 180


def _across_the_seam(spark, src, wkt, crs=None):
    rows = gbx_zarr_zonal_stats(
        spark,
        _zones(spark, [wkt]),
        str(src),
        crs=crs,
        stats=("mean", "count", "coverage"),
    ).collect()
    assert len(rows) == 1
    return rows[0]


@pytest.mark.parametrize("lon0", [None, -179.5])
def test_a_projected_zone_across_the_antimeridian_has_its_analytic_area(
    spark_delta, tmp_path, lon0
):
    """A UTM 60N rectangle at lon 179.2..180.8 comes out of the transform as two pieces at the two ends of the
    longitude range; it is one zone of 1.6 x 2.5 degrees (six cells), not 720 cells."""
    from databricks.labs.gbx.core.crs import get_transformer
    from databricks.labs.gbx.zarr import _zonal

    src = H.global_0_360_store(tmp_path / "g.zarr", lon0=lon0)
    tr = get_transformer("EPSG:4326", "EPSG:32660")
    wkt = shapely.transform(
        shapely.segmentize(SEAM_RECT, 0.01),
        lambda c: np.column_stack(tr.transform(c[:, 0], c[:, 1])),
    ).wkt
    n, mean, area = _global_reference(src, SEAM_RECT)
    assert n == 6 and area == pytest.approx(
        _sphere_rect_area(179.2, 180.8, 10.25, 12.75), rel=2e-3
    )
    got = _across_the_seam(spark_delta, src, wkt, "EPSG:32660")
    assert got["cells"] == 6 and got["t_count"] == 6
    assert got["t_mean"] == pytest.approx(mean, rel=1e-5) and got[
        "t_coverage"
    ] == pytest.approx(1.0)
    w, _ = _zonal.zone_weights(_grid_of(src), [wkt], "EPSG:32660")
    assert w.weight[w.uid >= 0].sum() == pytest.approx(area, rel=1e-4)


@pytest.mark.parametrize("lon0", [None, -179.5])
def test_a_ring_that_jumps_from_179_to_minus_179_is_a_zone_across_the_seam(
    spark_delta, tmp_path, lon0
):
    src = H.global_0_360_store(tmp_path / "g.zarr", lon0=lon0)
    wkt = (
        "POLYGON ((179.2 10.25, -179.2 10.25, -179.2 12.75, 179.2 12.75, 179.2 10.25))"
    )
    n, mean, _ = _global_reference(src, SEAM_RECT)
    got = _across_the_seam(spark_delta, src, wkt)
    assert got["cells"] == n == 6 and got["t_count"] == 6
    assert got["t_mean"] == pytest.approx(mean, rel=1e-5)
    two = "MULTIPOLYGON (((179.2 10.25, 180 10.25, 180 12.75, 179.2 12.75, 179.2 10.25)), ((-180 10.25, -179.2 10.25, -179.2 12.75, -180 12.75, -180 10.25)))"
    assert _across_the_seam(spark_delta, src, two)["t_mean"] == pytest.approx(
        mean, rel=1e-5
    )


def test_the_pole_row_of_a_grid_that_starts_on_the_pole_weighs_the_whole_cap(tmp_path):
    from databricks.labs.gbx.zarr import _zonal

    grid = _grid_of(
        H.global_0_360_store(tmp_path / "g.zarr", poles=True)
    )  # lat 90, 89, ... -90
    cap = _sphere_rect_area(0, 1, 89.5, 90)
    w, f = _zonal.zone_weights(
        grid,
        [
            "POLYGON ((0 89.5, 1 89.5, 1 90, 0 90, 0 89.5))",
            "POLYGON ((0 88.5, 1 88.5, 1 90, 0 90, 0 88.5))",
        ],
        None,
    )
    real = w.uid >= 0
    one, two = real & (w.key == 0), real & (w.key == 1)
    assert one.sum() == 1 and f[one][0] == pytest.approx(1.0)
    assert w.weight[one].sum() == pytest.approx(cap, rel=1e-9)
    assert w.weight[two].sum() == pytest.approx(
        _sphere_rect_area(0, 1, 88.5, 90), rel=1e-9
    )


def test_coverage_is_the_share_of_the_whole_zone_that_has_data(spark_delta, tmp_path):
    """A field half off the edge of a regional cube has coverage 0.5, so ``coverage > 0.8`` leaves it out."""
    proj = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    half = "POLYGON ((103000 1997000, 105000 1997000, 105000 1999000, 103000 1999000, 103000 1997000))"
    out = "POLYGON ((105000 1997000, 106000 1997000, 106000 1999000, 105000 1999000, 105000 1997000))"
    rows = gbx_zarr_zonal_stats(
        spark_delta,
        _zones(spark_delta, [half, out]),
        proj,
        crs="EPSG:5070",
        stats=("mean", "coverage"),
    ).collect()
    by = {r["zone"]: r for r in rows}
    assert by[0]["cells"] == 2 and by[0]["t_mean"] == pytest.approx(
        9.0
    )  # cells 7 and 11
    assert by[0]["t_coverage"] == pytest.approx(0.5)
    assert by[1]["cells"] == 0 and by[1]["t_coverage"] == 0.0
    geo = str(
        H.lat_band_store(tmp_path / "g.zarr")
    )  # one column of 1 degree cells, lat 0..60
    top = "POLYGON ((0 59, 1 59, 1 61, 0 61, 0 59))"
    r = gbx_zarr_zonal_stats(
        spark_delta, _zones(spark_delta, [top]), geo, stats=("coverage", "mean")
    ).collect()[0]
    s = lambda d: np.sin(np.radians(d))  # noqa: E731
    assert r["v_coverage"] == pytest.approx((s(60) - s(59)) / (s(61) - s(59)), rel=1e-9)
    assert r["v_mean"] == pytest.approx(59.5)  # the mean is over the cells that exist


@pytest.mark.parametrize("route", ["driver", "spark"])
def test_a_zone_with_unprojectable_vertices_has_null_cells_and_an_outside_zone_has_none(
    spark_delta, tmp_path, monkeypatch, route
):
    from databricks.labs.gbx.zarr import _sample

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=2, nan_box=False))
    if route == "spark":
        monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    zones = _zones(spark_delta, [
        "SRID=5070;POLYGON ((1000000000000000 1000000000000000, 1100000000000000 1000000000000000, 1100000000000000 1100000000000000, 1000000000000000 1000000000000000))",
        "SRID=4326;POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10))",
        "SRID=4326;POLYGON ((-95 20, -94 20, -94 21, -95 21, -95 20))",
    ])  # fmt: skip
    rows = gbx_zarr_zonal_stats(
        spark_delta, zones, src, stats=("mean", "count", "coverage")
    ).collect()
    by = {(r["zone"], r["time"].hour): r for r in rows}
    assert len(rows) == 6
    for h in (0, 1):
        bad, off, ok = by[(0, h)], by[(1, h)], by[(2, h)]
        assert bad["cells"] is None and bad["mean_sea_level_pressure_mean"] is None
        assert (
            bad["mean_sea_level_pressure_count"] is None
            and bad["mean_sea_level_pressure_coverage"] is None
        )
        assert off["cells"] == 0 and off["mean_sea_level_pressure_mean"] is None
        assert off["mean_sea_level_pressure_count"] == 0
        assert ok["cells"] == 16 and ok[
            "mean_sea_level_pressure_coverage"
        ] == pytest.approx(1.0)


def test_refusals_raised_in_tasks_come_back_as_value_errors_with_their_fix(
    spark_delta, tmp_path, monkeypatch
):
    """Above the point limit the zones are read on executors; their ``ValueError`` reaches the caller as one."""
    from databricks.labs.gbx.zarr import _sample

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    with pytest.raises(
        ValueError,
        match=r"^gbx_zarr_zonal_stats takes POLYGON.*got LINESTRING\. Fix: .*gbx_zarr_sample_lines",
    ):
        gbx_zarr_zonal_stats(
            spark_delta, _zones(spark_delta, ["LINESTRING (0 0, 1 1)"]), src
        )


def test_a_huge_zone_is_weighed_in_blocks_that_fit_the_memory_budget(
    tmp_path, monkeypatch
):
    """The cells of a zone of tens of thousands of cells are weighed and boxed a band at a time, never all at once,
    and the pieces are those of the unbounded run."""
    from types import SimpleNamespace

    from databricks.labs.gbx.zarr import _read, _zonal

    grid = _grid_of(_wide_store(tmp_path / "w.zarr")[0])
    zone = shapely.Point(-90.0, 40.0).buffer(9.0, quad_segs=24)
    cfg = SimpleNamespace(grid=grid, at=None)
    zones, _ = _zonal._zone_geoms(grid, [zone.wkt], None)
    want, _ = _zonal._zone_pieces(cfg, zones, None, 0.1, 16)
    sizes = []
    inner = _zonal._piece_parts

    def spy(grid_, key, row, col, f, *a):
        sizes.append(len(key))
        return inner(grid_, key, row, col, f, *a)

    monkeypatch.setattr(_zonal, "_piece_parts", spy)
    monkeypatch.setattr(_read, "_budget_bytes", lambda: 2**20)
    got, _ = _zonal._zone_pieces(cfg, zones, None, 0.1, 16)
    assert want.cells[0] > 20_000 and got.cells[0] == want.cells[0]
    assert (
        len(sizes) > 10 and max(sizes) <= 1024
    )  # a quarter of a mebibyte at 256 bytes a cell
    (w1, f1), (w2, f2) = want.expand(grid), got.expand(grid)
    o1, o2 = np.lexsort((w1.col, w1.row)), np.lexsort((w2.col, w2.row))
    np.testing.assert_array_equal(w1.row[o1], w2.row[o2])
    np.testing.assert_array_equal(w1.col[o1], w2.col[o2])
    np.testing.assert_allclose(f1[o1], f2[o2], rtol=1e-12)


def test_the_ratified_refusals_end_in_a_fix(spark_delta, tmp_path):
    cat = str(H.categorical_store(tmp_path / "c.zarr"))
    zone = _zones(spark_delta, ["POLYGON ((-94 21, -92 21, -92 23, -94 21))"])
    with pytest.raises(Exception, match=r"flag_values.*mean.*Fix: .*count"):
        gbx_zarr_zonal_stats(
            spark_delta, zone, cat, variables=["land_cover"], stats=("mean",)
        )


# --- task 18 carries: a ring round a pole, the weight outside the grid on every route ---------------------------------


def _ring(lat, lons):
    return "POLYGON ((" + ", ".join(f"{x} {lat}" for x in [*lons, lons[0]]) + "))"


@pytest.mark.parametrize("lat", [80.0, -80.0])
@pytest.mark.parametrize(
    "lons",
    [
        (0, 45, 90, 135, 180, 225, 270, 315),  # 0..360, eastward
        (0, 90, 180, -90),  # -180..180, eastward, one seam jump
        (0, -90, 180, 90),  # westward
    ],
    ids=["east-0-360", "east-pm180", "west"],
)
def test_a_ring_round_a_pole_with_no_seam_jump_is_the_polar_cap(
    spark_delta, tmp_path, lat, lons
):
    """A ring whose longitude winds a full turn is the cap around the pole nearer to it (its vertices sit at one
    latitude, so its edges are straight on the lon/lat plane and the cap is exact): the whole cap's cells, the analytic
    cap area, the mean of a brute force. It used to give 0 cells and NULL, as if the zone were off the grid.
    """
    from databricks.labs.gbx.zarr import _zonal

    src = H.global_0_360_store(tmp_path / "g.zarr")
    south = lat < 0
    cap = shapely.box(-180, -90, 180, lat) if south else shapely.box(-180, lat, 180, 90)
    n, mean, _ = _global_reference(src, cap)
    assert n == 3600
    wkt = _ring(lat, lons)
    got = _across_the_seam(spark_delta, src, wkt)
    assert got["cells"] == 3600 and got["t_count"] == 3600
    assert got["t_mean"] == pytest.approx(mean, rel=1e-5)
    assert got["t_coverage"] == pytest.approx(1.0)
    w, _ = _zonal.zone_weights(_grid_of(src), [wkt], None)
    area = 2 * np.pi * 6371008.8**2 * (1 - np.sin(np.radians(abs(lat))))
    assert w.weight[w.uid >= 0].sum() == pytest.approx(area, rel=1e-9)


def _outside_cases():
    half = "POLYGON ((-100.5 20, -99.5 20, -99.5 21, -100.5 21, -100.5 20))"  # half off the west edge
    top = "POLYGON ((-99 34.75, -98 34.75, -98 35.25, -99 35.25, -99 34.75))"  # over the northern edge
    off = "POLYGON ((10 10, 11 10, 11 11, 10 11, 10 10))"  # wholly off
    inside = "POLYGON ((-95 20, -90 20, -90 25, -95 25, -95 20))"  # crosses chunks
    s = lambda d: np.sin(np.radians(d))  # noqa: E731
    want = [0.5, (s(35) - s(34.75)) / (s(35.25) - s(34.75)), 0.0, 1.0]
    return [half, top, off, inside], want


@pytest.mark.parametrize("route", ["driver", "spark", "seam"])
@pytest.mark.parametrize("at", [None, "nearest", "linear"])
def test_the_weight_outside_the_grid_is_the_same_on_every_route(
    spark_delta, tmp_path, monkeypatch, route, at
):
    """Coverage is the share of the whole zone over cells with data. The part off the grid is weight the reading tasks
    never see, so it travels with the zone's first piece: on the driver, through one task, and through the merge of a
    zone's partial states, with ``at_cols`` too (a linear blend scales it by the step's share).
    """
    from databricks.labs.gbx.zarr import _sample, _zonal

    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=4, nan_box=False, chunks=(1, 20, 25)
        )
    )
    wkts, want = _outside_cases()
    kw = dict(stats=("mean", "coverage"))
    if at is None:
        zones = _zones(spark_delta, wkts)
    else:
        zones = spark_delta.createDataFrame(
            [(i, w, "2021-08-26 01:30:00") for i, w in enumerate(wkts)], "zone INT, geom STRING, t STRING"
        ).selectExpr("zone", "geom", "CAST(t AS TIMESTAMP) AS obs")  # fmt: skip
        kw.update(at_cols={"time": "obs"}, at_method=at)
    cols = ["cells", "mean_sea_level_pressure_mean", "mean_sea_level_pressure_coverage"]
    base = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, **kw).collect(), "time"
    )
    for (z, _), r in base.items():
        assert r["mean_sea_level_pressure_coverage"] == pytest.approx(
            want[z], rel=1e-9
        ), z
    if route != "driver":
        monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    if route == "seam":
        monkeypatch.setattr(
            _zonal, "_SOLO_CELLS", 0
        )  # no zone is finished in one task: all merge
    got = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, zones, src, **kw).collect(), "time"
    )
    assert got.keys() == base.keys()
    for k in base:
        _same(base[k], got[k], ["time", *cols])


def test_a_chunk_with_a_zone_across_chunks_and_a_small_zone_inside_is_read_once(
    spark_delta, tmp_path, monkeypatch
):
    """One zone spans two chunks (the merge), one lies inside the second chunk (finished in its task). The chunk that
    holds both is still read once, as the inner zone costs less to merge than the chunk's read (``_merge_limit``):
    the spec's measure is that the chunks read equal the distinct chunks needed.
    """
    from databricks.labs.gbx.zarr import _sample, _zonal

    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=1, nan_box=False, chunks=(1, 20, 20)
        )
    )
    wkts = [
        "POLYGON ((-96 26, -94 26, -94 29, -96 29, -96 26))",  # across lon -95, a chunk edge
        "POLYGON ((-93 26, -92 26, -92 27, -93 27, -93 26))",  # inside the chunk east of it
    ]
    cols = ["cells", "mean_sea_level_pressure_mean"]
    driver = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, wkts), src).collect(),
        "time",
    )
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    reads = H.log_unit_reads(monkeypatch, _zonal, tmp_path / "reads.log")
    spark = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, wkts), src).collect(),
        "time",
    )
    for k in driver:
        _same(driver[k], spark[k], cols)
    opened = reads()
    assert len(set(opened)) == 2  # the two chunks the zones touch
    assert len(opened) == len(set(opened))  # each read once, not once a branch


def test_a_chunk_with_a_zone_across_chunks_and_many_zones_inside_keeps_the_split(
    spark_delta, tmp_path, monkeypatch
):
    """The rule through the zonal window: one zone spans two chunks, and 300 zones lie inside the second. Shuffling
    those 300 pieces would cost more than the chunk's read (``_merge_limit``), so they finish in their
    task and only the spanning zone's pieces merge. The second chunk is read by both branches (twice), the first by
    the merge only (once); the values are the driver's.
    """
    from databricks.labs.gbx.zarr import _sample, _zonal

    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=1, nan_box=False, chunks=(1, 20, 20)
        )
    )
    rng = np.random.default_rng(31)
    x0, y0 = rng.uniform(-93.0, -92.1, 300), rng.uniform(26.05, 26.9, 300)
    wkts = [
        "POLYGON ((-96 26, -94 26, -94 29, -96 29, -96 26))"  # across lon -95, a chunk edge
    ] + [
        f"POLYGON (({x} {y}, {x + 0.02} {y}, {x + 0.02} {y + 0.02}, {x} {y + 0.02}, {x} {y}))"
        for x, y in zip(x0, y0)
    ]
    cols = ["cells", "mean_sea_level_pressure_mean"]
    driver = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, wkts), src).collect(),
        "time",
    )
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    reads = H.log_unit_reads(monkeypatch, _zonal, tmp_path / "reads.log")
    spark = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, wkts), src).collect(),
        "time",
    )
    assert spark.keys() == driver.keys() and len(spark) == 301
    for k in driver:
        _same(driver[k], spark[k], cols)
    opened = reads()
    assert len(set(opened)) == 2  # the two chunks the zones touch
    assert (
        len(opened) == 3
    )  # the chunk of the small zones by both branches, the other by the merge only


def test_a_unit_of_more_pieces_than_an_arrow_batch_is_read_once(
    spark_delta, tmp_path, monkeypatch
):
    """12,000 small zones inside one chunk are 12,000 pieces, more than one Arrow batch (10,000): the chunk is still
    opened once, as the task holds a unit's rows together up to 4 x ``_ROWS_A_TASK`` and its share of the budget.
    """
    from databricks.labs.gbx.zarr import _sample, _zonal

    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=1, nan_box=False, chunks=(1, 40, 50)
        )
    )
    rng = np.random.default_rng(9)
    x0, y0 = rng.uniform(-97.0, -90.0, 12_000), rng.uniform(26.0, 33.0, 12_000)
    wkts = [
        f"POLYGON (({x} {y}, {x + 0.01} {y}, {x + 0.01} {y + 0.01}, {x} {y + 0.01}, {x} {y}))"
        for x, y in zip(x0, y0)
    ]
    cols = ["cells", "mean_sea_level_pressure_mean"]
    driver = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, wkts), src).collect(),
        "time",
    )
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    reads = H.log_unit_reads(monkeypatch, _zonal, tmp_path / "reads.log")
    spark = _by_zone(
        gbx_zarr_zonal_stats(spark_delta, _zones(spark_delta, wkts), src).collect(),
        "time",
    )
    assert spark.keys() == driver.keys()
    for k in driver:
        _same(driver[k], spark[k], cols)
    opened = reads()
    assert len(set(opened)) == 1  # one chunk holds every zone
    assert len(opened) == 1  # not once for each Arrow batch


# --- a zone that goes round the whole globe ---------------------------------------------------------------------------


def _vector_reference(src, poly):
    """``(cells, mean, area)`` of ``poly`` over a 1 degree global store: every cell and its copies a turn east and west,
    intersected with ``poly`` at once (the same brute force as ``_global_reference``, vectorised for a zone of
    tens of thousands of cells)."""
    import zarr

    a = zarr.open_array(f"{src}/t", mode="r")[0].astype("f8")
    lat = zarr.open_array(f"{src}/latitude", mode="r")[:]
    lon = zarr.open_array(f"{src}/longitude", mode="r")[:]
    la, lo = np.meshgrid(lat, lon, indexing="ij")
    f = np.zeros(la.shape)
    for shift in (-360.0, 0.0, 360.0):
        boxes = shapely.box(lo - 0.5 + shift, la - 0.5, lo + 0.5 + shift, la + 0.5)
        f += shapely.area(shapely.intersection(boxes, poly))
    f[f <= 1e-9] = 0.0
    w = f * (np.sin(np.radians(la + 0.5)) - np.sin(np.radians(la - 0.5)))
    return (
        int((f > 0).sum()),
        float((w * a).sum() / w.sum()),
        float(w.sum() * 6371008.8**2 * np.radians(1.0)),
    )


WHOLE_TURN = {
    "globe": (-180.0, -90.0, 180.0, 90.0),
    "band-60": (-180.0, -60.0, 180.0, 60.0),
    "north-cap": (-180.0, 85.0, 180.0, 90.0),
    "south-cap": (-180.0, -90.0, 180.0, -85.0),
}


@pytest.mark.parametrize("lon0", [None, -179.5])
@pytest.mark.parametrize("name", list(WHOLE_TURN))
def test_a_zone_360_degrees_wide_is_the_whole_circle_of_longitude(
    spark_delta, tmp_path, lon0, name
):
    """A box from -180 to 180 is the whole circle between its latitudes (the polar cap where it reaches a pole). Taken
    edge by edge the short way round, it folded onto one meridian: 0 cells and NULL, as if it were off the grid.
    """
    from databricks.labs.gbx.zarr import _zonal

    west, south, east, north = WHOLE_TURN[name]
    src = H.global_0_360_store(tmp_path / "g.zarr", lon0=lon0)
    box = shapely.box(west, south, east, north)
    n, mean, area = _vector_reference(src, box)
    assert n == 360 * round(north - south)
    analytic = _sphere_rect_area(-180.0, 180.0, south, north)
    assert area == pytest.approx(analytic, rel=1e-9)
    got = _across_the_seam(spark_delta, src, box.wkt)
    assert got["cells"] == n and got["t_count"] == n
    assert got["t_mean"] == pytest.approx(mean, rel=1e-5)
    assert got["t_coverage"] == pytest.approx(1.0)
    w, _ = _zonal.zone_weights(_grid_of(src), [box.wkt], None)
    assert w.weight[w.uid >= 0].sum() == pytest.approx(analytic, rel=1e-9)


def test_the_globe_through_spark_equals_the_driver(spark_delta, tmp_path, monkeypatch):
    from databricks.labs.gbx.zarr import _sample

    src = H.global_0_360_store(tmp_path / "g.zarr")
    wkt = shapely.box(*WHOLE_TURN["globe"]).wkt
    driver = _across_the_seam(spark_delta, src, wkt)
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    spark = _across_the_seam(spark_delta, src, wkt)
    assert driver["cells"] == spark["cells"] == 64800
    _same(driver, spark, ["t_mean", "t_count", "t_coverage"])


def test_a_zone_wider_than_a_whole_turn_is_the_whole_circle_once(tmp_path):
    from databricks.labs.gbx.zarr import _zonal

    src = H.global_0_360_store(tmp_path / "g.zarr")
    w, _ = _zonal.zone_weights(_grid_of(src), [shapely.box(-190, -10, 190, 10).wkt], None)  # fmt: skip
    assert (w.uid >= 0).sum() == 360 * 20
    assert w.weight[w.uid >= 0].sum() == pytest.approx(
        _sphere_rect_area(-180.0, 180.0, -10.0, 10.0), rel=1e-9
    )


def test_a_ring_round_a_pole_through_both_seam_meridians_is_still_the_cap(tmp_path):
    """Vertices at -180 and at 180 along one latitude: the ring winds a full turn, so it is the cap, not the line it
    is as written."""
    from databricks.labs.gbx.zarr import _zonal

    src = H.global_0_360_store(tmp_path / "g.zarr")
    wkt = _ring(80.0, (-180, -90, 0, 90, 180))
    w, _ = _zonal.zone_weights(_grid_of(src), [wkt], None)
    assert w.weight[w.uid >= 0].sum() == pytest.approx(
        _sphere_rect_area(-180.0, 180.0, 80.0, 90.0), rel=1e-9
    )


@pytest.mark.parametrize("route", ["driver", "spark"])
def test_a_wide_zone_with_no_area_once_unwrapped_is_refused(
    spark_delta, tmp_path, monkeypatch, route
):
    from databricks.labs.gbx.zarr import _sample

    if route == "spark":
        monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    src = H.global_0_360_store(tmp_path / "g.zarr")
    flat = "POLYGON ((-100 0, 100 0, 100 0, -100 0))"
    with pytest.raises(ValueError, match=r"no area.*Fix:"):
        gbx_zarr_zonal_stats(
            spark_delta, _zones(spark_delta, [flat]), str(src)
        ).collect()
