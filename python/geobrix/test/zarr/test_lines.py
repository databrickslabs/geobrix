"""Lines: cells crossed against dense sampling, geodesic lengths, MULTILINESTRING continuity, spacing mode."""

import numpy as np
import pytest

pytest.importorskip("zarr")
shapely = pytest.importorskip("shapely")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _lines, gbx_zarr_sample_lines  # noqa: E402


def _lines_df(spark, wkts):
    return spark.createDataFrame(
        [(i, w) for i, w in enumerate(wkts)], "line INT, geom STRING"
    )


def test_crossings_match_dense_sampling():
    rng = np.random.default_rng(3)
    xs, ys = rng.uniform(0, 10, 40), rng.uniform(0, 10, 40)
    edges = np.arange(11.0)
    seg, t0, t1, row, col = _lines.crossings(xs, ys, edges, edges[::-1])
    for s in range(39):
        t = np.linspace(0, 1, 20001)[1:-1]
        px, py = xs[s] + t * (xs[s + 1] - xs[s]), ys[s] + t * (ys[s + 1] - ys[s])
        dense = {(int(9 - np.floor(y)), int(np.floor(x))) for x, y in zip(px, py)}
        got = {(int(r), int(c)) for r, c, k in zip(row, col, seg) if k == s}
        assert got == dense
        mine = seg == s
        assert np.isclose(np.sum(t1[mine] - t0[mine]), 1.0)


def test_at_cells_one_sample_per_cell_with_geodesic_lengths(spark_delta, tmp_path):
    from pyproj import Geod

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    wkt = "LINESTRING (-95.0 30.0, -94.0 30.6)"
    rows = sorted(
        gbx_zarr_sample_lines(
            spark_delta, _lines_df(spark_delta, [wkt]), src
        ).collect(),
        key=lambda r: r["sample"],
    )
    total = Geod(ellps="WGS84").geometry_length(shapely.from_wkt(wkt))
    assert sum(r["length_m"] for r in rows) == pytest.approx(total, rel=1e-4)
    assert [r["sample"] for r in rows] == list(range(len(rows)))
    assert all(b["distance_m"] > a["distance_m"] for a, b in zip(rows, rows[1:]))
    assert len(rows) >= 6  # 4 columns and 3 rows crossed at 0.25 degrees


def test_multilinestring_continues_the_sample_numbers(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    wkt = "MULTILINESTRING ((-95.0 30.0, -94.5 30.0), (-93.0 31.0, -92.5 31.0))"
    rows = sorted(
        gbx_zarr_sample_lines(
            spark_delta, _lines_df(spark_delta, [wkt]), src
        ).collect(),
        key=lambda r: r["sample"],
    )
    assert [r["sample"] for r in rows] == list(range(len(rows)))
    assert rows[-1]["distance_m"] > rows[0]["distance_m"]


def test_at_spacing_with_bilinear(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    wkt = "LINESTRING (-95.0 30.0, -94.0 30.0)"
    rows = sorted(gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, [wkt]), src, at="spacing", spacing_m=10_000,
                                        method="bilinear").collect(), key=lambda r: r["sample"])  # fmt: skip
    assert rows[0]["distance_m"] == 0.0 and rows[1]["distance_m"] == pytest.approx(
        10_000
    )
    assert rows[-1]["length_m"] < 10_000 and all(
        r["mean_sea_level_pressure"] is not None for r in rows
    )


def test_projected_lengths_are_planar_metres(spark_delta, tmp_path):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    wkt = "LINESTRING (100200 1999800, 103800 1996200)"
    rows = gbx_zarr_sample_lines(
        spark_delta, _lines_df(spark_delta, [wkt]), src, crs="EPSG:5070"
    ).collect()
    assert sum(r["length_m"] for r in rows) == pytest.approx(
        np.hypot(3600, 3600), rel=1e-9
    )


def test_sample_geom_is_wkb_4326(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    r = gbx_zarr_sample_lines(
        spark_delta,
        _lines_df(spark_delta, ["LINESTRING (-95.0 30.0, -94.9 30.0)"]),
        src,
    ).collect()[0]
    p = shapely.from_wkb(bytes(r["sample_geom"]))
    assert -95.0 <= p.x <= -94.9 and p.y == pytest.approx(30.0)


@pytest.mark.parametrize(
    "wkt, kw, match",
    [
        ("POINT (0 0)", {}, "LINESTRING.*Fix:"),
        ("LINESTRING (0 0, 1 1)", {"at": "vertices"}, "'vertices'.*Fix:"),
        ("LINESTRING (0 0, 1 1)", {"at": "spacing"}, "spacing_m.*Fix:"),
        (
            "LINESTRING (0 0, 1 1)",
            {"at": "spacing", "spacing_m": -5},
            "spacing_m.*Fix:",
        ),
        ("LINESTRING (0 0, 1 1)", {"spacing_m": 100}, "spacing_m.*at='spacing'"),
        (
            "LINESTRING (0 0, 1 1)",
            {"method": "bilinear"},
            "use at='spacing', or method='nearest'",
        ),
    ],
)
def test_line_refusals(spark_delta, tmp_path, wkt, kw, match):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    with pytest.raises(ValueError, match=match):
        gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, [wkt]), src, **kw)


# --- the kernel and the geometry around it ------------------------------------------------------------------------


def test_crossings_of_a_long_line_over_a_wide_grid_hold_the_crossings_not_the_grid():
    """1,000 segments over 1,440 columns: the work is the cells the segments cross (a few thousand), never a
    segments x edges table (1,000 x 1,441 floats a pass would be 11 MB a table, 100 times that for a real batch).
    """
    import tracemalloc

    rng = np.random.default_rng(4)
    xs = np.cumsum(rng.uniform(0.0, 0.5, 1001))  # 0 .. ~250 columns wide of 1,440
    ys = 40.0 + np.cumsum(rng.uniform(-0.05, 0.05, 1001))
    xe, ye = np.linspace(0.0, 360.0, 1441), np.linspace(90.0, -90.0, 721)
    tracemalloc.start()
    seg, t0, t1, row, col = _lines.crossings(xs, ys, xe, ye)
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert seg.size > 1000 and peak < 2_000_000
    for s in (0, 500, 999):
        mine = seg == s
        assert np.isclose(np.sum(t1[mine] - t0[mine]), 1.0)
    # the cells are on the segment: the middle of each piece lies inside the cell it names
    tm = (t0 + t1) / 2
    mx, my = xs[seg] + tm * (xs[seg + 1] - xs[seg]), ys[seg] + tm * (
        ys[seg + 1] - ys[seg]
    )
    assert (xe[col] <= mx).all() and (mx <= xe[col + 1]).all()
    assert (ye[row] >= my).all() and (my >= ye[row + 1]).all()


def test_a_grid_corner_does_not_make_a_phantom_sample():
    """A segment that passes exactly through a corner of four cells crosses two of them, not three."""
    edges = np.arange(5.0)
    seg, t0, t1, row, col = _lines.crossings(
        np.array([0.5, 2.5]), np.array([0.5, 2.5]), edges, edges
    )
    assert sorted(zip(row.tolist(), col.tolist())) == [(0, 0), (1, 1), (2, 2)]
    assert np.isclose((t1 - t0).sum(), 1.0)


def _global_line_store(tmp_path, **kw):
    return str(H.global_0_360_store(tmp_path / "g.zarr", **kw))


def test_a_line_across_the_antimeridian_is_one_line(spark_delta, tmp_path):
    """179.2 to -179.2 at latitude 10.5 is 1.6 degrees along the parallel, through the cells of both sides of 180."""
    from pyproj import Geod

    src = _global_line_store(tmp_path)
    wkt = "LINESTRING (179.2 10.5, -179.2 10.5)"  # a row centred 10.5
    rows = sorted(
        gbx_zarr_sample_lines(
            spark_delta, _lines_df(spark_delta, [wkt]), src
        ).collect(),
        key=lambda r: r["sample"],
    )
    want = Geod(ellps="WGS84").line_length([179.2, 180.8], [10.5, 10.5])
    assert sum(r["length_m"] for r in rows) == pytest.approx(want, rel=1e-4)
    assert (
        len(rows) == 2
    )  # 179.2 to 180.0 in the cell centred 179.5, 180.0 to 180.8 in the one centred 180.5 (-179.5)
    xs = [shapely.from_wkb(bytes(r["sample_geom"])).x for r in rows]
    assert all(abs(abs(x) - 180.0) < 1.0 for x in xs) and min(xs) < 0 < max(xs)
    assert all(r["t"] is not None for r in rows)


def test_a_line_to_the_pole_reaches_the_clipped_pole_row(spark_delta, tmp_path):
    from pyproj import Geod

    src = _global_line_store(tmp_path, poles=True)
    rows = sorted(
        gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, ["LINESTRING (10.2 87.2, 10.2 90)"]), src).collect(),
        key=lambda r: r["sample"],
    )  # fmt: skip
    want = Geod(ellps="WGS84").line_length([10.2, 10.2], [87.2, 90.0])
    assert sum(r["length_m"] for r in rows) == pytest.approx(want, rel=1e-6)
    assert (
        len(rows) == 4
    )  # the rows centred 87 (from 87.2), 88 and 89, and the half row of the pole, 89.5 to 90
    assert all(r["t"] is not None for r in rows)


def test_a_line_moves_to_the_grids_crs_and_keeps_its_length(spark_delta, tmp_path):
    """A field boundary in EPSG:5070 over a 4326 cube: densified, moved, cut by the cells; the geodesic length is the
    one of the moved line."""
    from pyproj import Geod

    from databricks.labs.gbx.core.crs import get_transformer

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    tr = get_transformer("EPSG:5070", "EPSG:4326")
    a, b = (-95.0, 30.0), (-94.0, 30.6)
    inv = get_transformer("EPSG:4326", "EPSG:5070")
    (x0, y0), (x1, y1) = inv.transform(*a), inv.transform(*b)
    rows = gbx_zarr_sample_lines(
        spark_delta, _lines_df(spark_delta, [f"LINESTRING ({x0} {y0}, {x1} {y1})"]), src, crs="EPSG:5070"
    ).collect()  # fmt: skip
    # the straight 5070 line is not the straight lon/lat line: compare with the densified, moved one
    seg = shapely.segmentize(shapely.LineString([(x0, y0), (x1, y1)]), 2_000.0)
    lon, lat = tr.transform(*np.asarray(seg.coords).T)
    want = Geod(ellps="WGS84").line_length(lon, lat)
    assert sum(r["length_m"] for r in rows) == pytest.approx(want, rel=2e-3)
    assert len(rows) >= 6


def test_a_missing_or_empty_line_has_one_row_with_nothing_in_it(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    df = spark_delta.createDataFrame(
        [(0, None), (1, "LINESTRING EMPTY"), (2, "LINESTRING (-95.0 30.0, -94.9 30.0)")], "line INT, geom STRING"
    )  # fmt: skip
    by = {}
    for r in gbx_zarr_sample_lines(spark_delta, df, src).collect():
        by.setdefault(r["line"], []).append(r)
    for k in (0, 1):
        (r,) = by[k]
        assert (
            r["sample"] is None and r["length_m"] is None and r["sample_geom"] is None
        )
        assert r["mean_sea_level_pressure"] is None
    assert all(r["sample"] is not None for r in by[2])


def test_a_line_part_outside_the_grid_is_a_sample_with_no_value(spark_delta, tmp_path):
    """Lengths stay the line's own: the part off the grid reads NULL and is one sample (a run of pieces off the grid)."""
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    rows = sorted(
        gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, ["LINESTRING (-101.0 30.1, -99.5 30.1)"]), src).collect(),
        key=lambda r: r["sample"],
    )  # fmt: skip
    from pyproj import Geod

    assert (
        len(rows) == 3
    )  # one run off the grid (-101 to -100), then the first two columns
    assert [r["mean_sea_level_pressure"] is None for r in rows] == [True, False, False]
    assert rows[0]["length_m"] == pytest.approx(
        Geod(ellps="WGS84").inv(-101.0, 30.1, -100.0, 30.1)[2], rel=1e-9
    )


def test_at_spacing_is_regular_along_the_geodesic_and_ends_on_the_end_point(
    spark_delta, tmp_path
):
    from pyproj import Geod

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    wkt = "LINESTRING (-95.0 30.0, -94.0 31.0)"
    rows = sorted(
        gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, [wkt]), src, at="spacing", spacing_m=25_000).collect(),
        key=lambda r: r["sample"],
    )  # fmt: skip
    geod = Geod(ellps="WGS84")
    total = geod.geometry_length(shapely.from_wkt(wkt))
    d = [r["distance_m"] for r in rows]
    assert d[:-1] == pytest.approx([25_000.0 * k for k in range(len(rows) - 1)])
    assert d[-1] == pytest.approx(total, rel=1e-9)
    assert [r["length_m"] for r in rows[:-1]] == [25_000.0] * (len(rows) - 1)
    assert rows[-1]["length_m"] == pytest.approx(total - d[-2], rel=1e-9)
    pts = [shapely.from_wkb(bytes(r["sample_geom"])) for r in rows]
    assert (pts[0].x, pts[0].y) == pytest.approx((-95.0, 30.0)) and (
        pts[-1].x,
        pts[-1].y,
    ) == pytest.approx((-94.0, 31.0))
    inv = [geod.inv(a.x, a.y, b.x, b.y)[2] for a, b in zip(pts[:-1], pts[1:])]
    assert inv[:-1] == pytest.approx(
        [25_000.0] * (len(rows) - 2), rel=1e-6
    )  # on the geodesic, a spacing apart


def test_at_spacing_on_a_multilinestring_starts_each_part_and_continues_the_numbers(
    spark_delta, tmp_path
):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False))
    wkt = "MULTILINESTRING ((-95.0 30.0, -94.5 30.0), (-93.0 31.0, -92.5 31.0))"
    rows = sorted(
        gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, [wkt]), src, at="spacing", spacing_m=20_000).collect(),
        key=lambda r: r["sample"],
    )  # fmt: skip
    assert [r["sample"] for r in rows] == list(range(len(rows)))
    first = [r["distance_m"] for r in rows]
    assert (
        all(b >= a for a, b in zip(first, first[1:]))
        and first[-1] > first[len(first) // 2 - 1]
    )  # the gap between parts is not counted
    a, b = (shapely.from_wkb(bytes(rows[k]["sample_geom"])) for k in (0, len(rows) - 1))
    assert a.x == pytest.approx(-95.0) and b.x == pytest.approx(-92.5)


def test_projected_spacing_walks_the_planar_line(spark_delta, tmp_path):
    src = str(H.projected_store(tmp_path / "p.zarr", mapping="EPSG:5070"))
    wkt = "LINESTRING (100200 1999800, 103800 1996200)"
    rows = sorted(
        gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, [wkt]), src, crs="EPSG:5070", at="spacing", spacing_m=1000.0).collect(),
        key=lambda r: r["sample"],
    )  # fmt: skip
    total = float(np.hypot(3600, 3600))
    d = [r["distance_m"] for r in rows]
    assert d == pytest.approx([0.0, 1000.0, 2000.0, 3000.0, 4000.0, 5000.0, total])
    assert rows[-1]["length_m"] == pytest.approx(total - 5000.0)


def test_the_tasks_route_equals_the_driver_route(spark_delta, tmp_path, monkeypatch):
    """Lines above the driver's limit are expanded on executors; the rows are the same as the driver's."""
    from databricks.labs.gbx.zarr import _sample

    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=2, nan_box=False, chunks=(1, 20, 25)
        )
    )
    wkts = [
        "LINESTRING (-99.0 20.0, -90.0 24.0, -85.0 30.0)",
        "MULTILINESTRING ((-95.0 30.0, -94.5 30.0), (-93.0 31.0, -92.5 31.0))",
        "LINESTRING (-101.0 30.0, -99.5 30.0)",
        None,
    ]
    df = spark_delta.createDataFrame(
        [(i, w) for i, w in enumerate(wkts)], "line INT, geom STRING"
    )
    for kw in ({}, {"at": "spacing", "spacing_m": 30_000, "method": "bilinear"}):
        want = _by(gbx_zarr_sample_lines(spark_delta, df, src, **kw).collect())
        monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
        got = _by(gbx_zarr_sample_lines(spark_delta, df, src, **kw).collect())
        monkeypatch.undo()
        assert got.keys() == want.keys() and len(want) > 20
        for k in want:
            assert want[k]["sample_geom"] == got[k]["sample_geom"]
            for c in ("distance_m", "length_m", "mean_sea_level_pressure"):
                a, b = want[k][c], got[k][c]
                assert (a is None and b is None) or a == pytest.approx(b, rel=1e-9), (
                    k,
                    c,
                )


def _by(rows):
    return {(r["line"], r["sample"], r["time"]): r for r in rows}


def test_a_refusal_in_the_tasks_route_is_a_value_error(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _sample

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    with pytest.raises(
        ValueError,
        match=r"^gbx_zarr_sample_lines takes LINESTRING or MULTILINESTRING.*got POLYGON\. Fix: ",
    ):
        gbx_zarr_sample_lines(
            spark_delta, _lines_df(spark_delta, ["POLYGON ((0 0, 1 0, 1 1, 0 0))"]), src
        )


def test_lines_read_at_their_own_time_and_carry_the_version(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=4, nan_box=False))
    wkt = "LINESTRING (-95.0 30.0, -94.0 30.0)"
    df = spark_delta.createDataFrame([(0, wkt, "2021-08-26 02:00:00")], "line INT, geom STRING, t STRING").selectExpr(
        "line", "geom", "CAST(t AS TIMESTAMP) AS obs"
    )  # fmt: skip
    every = gbx_zarr_sample_lines(spark_delta, df.drop("obs"), src).collect()
    one = gbx_zarr_sample_lines(
        spark_delta, df, src, at_cols={"time": "obs"}, version_col="v"
    ).collect()
    assert len(every) == 4 * len(one) and {r["v"] for r in one} == {None}
    at2 = {
        r["sample"]: r["mean_sea_level_pressure"] for r in every if r["time"].hour == 2
    }
    assert {r["sample"]: r["mean_sea_level_pressure"] for r in one} == at2


def test_new_columns_may_not_clash_with_the_lines_columns(spark_delta, tmp_path):
    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    df = spark_delta.createDataFrame(
        [(0, "LINESTRING (-95.0 30.0, -94.0 30.0)", 5)],
        "line INT, geom STRING, length_m INT",
    )
    with pytest.raises(ValueError, match=r"lines_df.*length_m.*Fix:"):
        gbx_zarr_sample_lines(spark_delta, df, src)


def test_the_length_weighted_mean_equals_a_dense_walk_of_the_line(
    spark_delta, tmp_path
):
    """The one SQL aggregate the function exists for: per cell, the length the line has in it; the mean of the
    cells' values weighted by it equals a walk of the line in 40,000 steps, read cell by cell with numpy.
    """
    import zarr
    from pyproj import Geod

    src = H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False)
    pts = [(-98.3, 19.1), (-92.7, 22.9), (-88.2, 21.4), (-84.9, 29.7)]
    wkt = "LINESTRING (" + ", ".join(f"{x} {y}" for x, y in pts) + ")"
    rows = gbx_zarr_sample_lines(
        spark_delta, _lines_df(spark_delta, [wkt]), str(src)
    ).collect()
    got = sum(r["mean_sea_level_pressure"] * r["length_m"] for r in rows) / sum(
        r["length_m"] for r in rows
    )
    a = zarr.open_array(f"{src}/mean_sea_level_pressure", mode="r")[0]
    geod = Geod(ellps="WGS84")
    num = den = 0.0
    for (x0, y0), (x1, y1) in zip(pts[:-1], pts[1:]):
        t = (np.arange(20000) + 0.5) / 20000
        x, y = x0 + t * (x1 - x0), y0 + t * (y1 - y0)
        step = geod.inv(x0, y0, x1, y1)[2] / 20000
        r, c = np.floor((35.0 - y) / 0.25).astype(int), np.floor(
            (x + 100.0) / 0.25
        ).astype(int)
        num, den = num + step * a[r, c].sum(), den + step * t.size
    assert got == pytest.approx(num / den, rel=1e-6)
    assert len(rows) > 40


# --- fix round 1: the grid's own longitude, bounded batches, one refusal type, the kernel's degenerate segments -----


def _point_values(spark, src, xs, y):
    """``gbx_zarr_sample`` at the points ``(x, y)`` for each x: the values the lines must read at the same places."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    df = spark.createDataFrame(
        [(i, f"POINT ({x} {y})") for i, x in enumerate(xs)], "i INT, geom STRING"
    )
    return {
        r["i"]: r["mean_sea_level_pressure"]
        for r in gbx_zarr_sample(spark, df, src).collect()
    }


def test_a_regional_store_in_0_360_is_read_where_the_line_is(spark_delta, tmp_path):
    """The store covers 170..195 and does not wrap. A line at 185 is read at 185 (``sample_geom`` says -175, EPSG:4326
    in -180..180, but the read position is the grid's own longitude): the values are those of the points route.
    """
    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=1, nan_box=False, lon0=170.0, nx=100
        )
    )
    rows = sorted(
        gbx_zarr_sample_lines(spark_delta, _lines_df(spark_delta, ["LINESTRING (185.0 30.1, 186.0 30.1)"]), src).collect(),
        key=lambda r: r["sample"],
    )  # fmt: skip
    xs = [shapely.from_wkb(bytes(r["sample_geom"])).x for r in rows]
    assert len(rows) == 4 and all(-180.0 <= x <= -174.0 for x in xs)
    want = _point_values(spark_delta, src, [x + 360.0 for x in xs], 30.1)
    assert all(r["mean_sea_level_pressure"] is not None for r in rows)
    assert [r["mean_sea_level_pressure"] for r in rows] == [want[i] for i in range(4)]


def test_a_line_ending_at_exactly_180_reads_the_cell_at_180(spark_delta, tmp_path):
    """A cell centred on 180 holds a sample at exactly 180.0: canonical longitude would make it -180 (off a regional grid)."""
    src = str(
        H.era5_box_store(
            tmp_path / "s.zarr", hours=1, nan_box=False, lon0=179.875, nx=40
        )
    )
    rows = gbx_zarr_sample_lines(
        spark_delta,
        _lines_df(spark_delta, ["LINESTRING (179.9 30.1, 180.1 30.1)"]),
        src,
    ).collect()
    assert len(rows) == 1 and rows[0]["mean_sea_level_pressure"] is not None
    assert shapely.from_wkb(bytes(rows[0]["sample_geom"])).x == pytest.approx(
        -180.0, abs=1e-9
    ) or shapely.from_wkb(bytes(rows[0]["sample_geom"])).x == pytest.approx(
        180.0, abs=1e-9
    )
    assert (
        rows[0]["mean_sea_level_pressure"]
        == _point_values(spark_delta, src, [180.0], 30.1)[0]
    )


def test_a_wrapping_global_store_reads_what_the_points_route_reads(
    spark_delta, tmp_path
):
    """Unchanged where the grid wraps: across 180, at 0, on a 0..360 and a -180..180 layout."""
    from databricks.labs.gbx.zarr import gbx_zarr_sample

    for lon0 in (None, -179.5):
        src = str(H.global_0_360_store(tmp_path / f"g{lon0}.zarr", lon0=lon0))
        df = _lines_df(
            spark_delta,
            [
                "LINESTRING (178.2 10.5, -176.2 10.5)",
                "LINESTRING (-2.3 40.5, 3.3 40.5)",
            ],
        )
        rows = gbx_zarr_sample_lines(spark_delta, df, src).collect()
        pts = spark_delta.createDataFrame(
            [(i, bytes(r["sample_geom"])) for i, r in enumerate(rows)],
            "i INT, geom BINARY",
        )
        want = {
            r["i"]: r["t"]
            for r in gbx_zarr_sample(spark_delta, pts, src, crs="EPSG:4326").collect()
        }
        assert len(rows) > 6 and [r["t"] for r in rows] == [
            want[i] for i in range(len(rows))
        ]


def _task_batches(spark_delta_rows, task):
    import pyarrow as pa

    batch = pa.RecordBatch.from_pylist(spark_delta_rows)
    return list(task([batch]))


def test_a_task_yields_a_batch_for_each_group_of_lines_under_the_bound(
    tmp_path, monkeypatch
):
    """``_BATCH_SAMPLES`` bounds a batch: many lines of many samples come out as several batches, each under the bound, and
    together the rows of the one-batch run."""
    grid = _grid_of_box(tmp_path)
    lines = [
        {
            "line": i,
            "geom": f"LINESTRING (-99.0 {20.1 + 0.3 * i}, -97.0 {20.1 + 0.3 * i})",
        }
        for i in range(40)
    ]
    one = _task_batches(lines, _lines._lines_task(grid, None, "cells", None, "geom"))
    assert len(one) == 1 and one[0].num_rows > 300
    monkeypatch.setattr(_lines, "_BATCH_SAMPLES", 60)
    got = _task_batches(lines, _lines._lines_task(grid, None, "cells", None, "geom"))
    assert len(got) > 5 and all(b.num_rows <= 60 for b in got)
    assert sum(b.num_rows for b in got) == one[0].num_rows
    assert [r["line"] for b in got for r in b.to_pylist()] == [
        r["line"] for r in one[0].to_pylist()
    ]


def test_a_task_counts_the_width_of_the_line_columns_in_its_bound(
    tmp_path, monkeypatch
):
    """A line's columns repeat for each sample, so a long column weighs on the batch: the bound is bytes, counted as
    samples times the width of the row (``_read._budget_bytes()`` sets it)."""
    grid = _grid_of_box(tmp_path)
    note = "x" * 5_000
    lines = [
        {
            "line": i,
            "note": note,
            "geom": f"LINESTRING (-99.0 {20.1 + 0.3 * i}, -98.0 {20.1 + 0.3 * i})",
        }
        for i in range(12)
    ]
    monkeypatch.setattr(_lines, "_batch_bytes", lambda: 40_000)
    got = _task_batches(lines, _lines._lines_task(grid, None, "cells", None, "geom"))
    assert len(got) >= 6
    assert all(b.nbytes <= 40_000 for b in got), [b.nbytes for b in got]
    assert sum(b.num_rows for b in got) > 40


def test_one_long_line_is_cut_across_batches_under_the_bound(tmp_path, monkeypatch):
    """A single line is not a floor on the batch: its samples are independent rows (``sample`` and ``distance_m`` count
    along the whole line), so a line of many samples with a wide column comes out as several batches, each under the
    byte bound, and together the rows of the unsplit run."""
    grid = _grid_of_box(tmp_path)
    rows = [
        {
            "line": 1,
            "note": "x" * 5_000,
            "geom": "LINESTRING (-99.0 20.1, -98.5 20.6, -97.0 20.1)",
        }
    ]

    def task():
        return _lines._lines_task(grid, None, "spacing", 2_000.0, "geom")

    one = _task_batches(rows, task())
    assert len(one) == 1 and one[0].num_rows > 100
    monkeypatch.setattr(_lines, "_batch_bytes", lambda: 100_000)
    got = _task_batches(rows, task())
    assert len(got) > 5
    assert all(b.nbytes <= 100_000 for b in got), [b.nbytes for b in got]
    assert [r for b in got for r in b.to_pylist()] == one[0].to_pylist()
    assert [r["sample"] for b in got for r in b.to_pylist()] == list(
        range(one[0].num_rows)
    )


def _grid_of_box(tmp_path):
    from databricks.labs.gbx.zarr import _read, _sample

    path = H.era5_box_store(tmp_path / "s.zarr", hours=1, nan_box=False)
    src = _read._open_source(None, str(path), "path", None, None)
    names = _read._choose_variables(None, src, level=None)
    sel, isel, valid = _read._cube_selection(
        src, names, None, None, "table", True, None, grid_crs=None, valid_time=False
    )
    return _sample._plan_sample(
        src, names, sel, None, None, None, None, isel=isel, valid=valid
    ).grid


@pytest.mark.parametrize("large", [False, True])
def test_a_bad_embedded_srid_is_a_value_error_on_both_routes(
    spark_delta, tmp_path, monkeypatch, large
):
    from databricks.labs.gbx.zarr import _sample

    src = str(H.era5_box_store(tmp_path / "s.zarr", hours=1))
    if large:
        monkeypatch.setattr(_sample, "_POINT_LIMIT", 0)
    with pytest.raises(ValueError, match=r"CRS 99999.*Fix: "):
        gbx_zarr_sample_lines(
            spark_delta,
            _lines_df(spark_delta, ["SRID=99999;LINESTRING (-95 30, -94 30)"]),
            src,
        ).collect()


def test_crossings_of_degenerate_segments():
    e = np.arange(5.0)
    # a segment of no length is one piece in its cell
    seg, t0, t1, row, col = _lines.crossings(
        np.array([1.5, 1.5]), np.array([2.5, 2.5]), e, e
    )
    assert (seg.tolist(), t0.tolist(), t1.tolist(), row.tolist(), col.tolist()) == (
        [0],
        [0.0],
        [1.0],
        [2],
        [1],
    )
    # a segment along a vertical edge and one along a horizontal edge: no sliver, tiles 0..1, the same side each time
    for xs, ys in (([2.0, 2.0], [0.5, 3.5]), ([0.5, 3.5], [2.0, 2.0])):
        seg, t0, t1, row, col = _lines.crossings(np.array(xs), np.array(ys), e, e)
        assert np.isclose((t1 - t0).sum(), 1.0) and (t1 > t0).all()
        assert (
            len({(a, b) for a, b in zip(row.tolist(), col.tolist()) if 2 in (a, b)})
            >= 1
        )
    # a duplicate vertex on an edge adds a zero-length segment that is its own one piece
    seg, t0, t1, row, col = _lines.crossings(
        np.array([0.5, 1.0, 1.0, 1.5]), np.array([0.5, 0.5, 0.5, 0.5]), e, e
    )
    assert seg.tolist() == [0, 1, 2] or seg.tolist() == [0, 0, 1, 2, 2]
    # the diagonal through a corner: two cells, not three
    seg, t0, t1, row, col = _lines.crossings(
        np.array([0.5, 1.5]), np.array([0.5, 1.5]), e, e
    )
    assert sorted(zip(row.tolist(), col.tolist())) == [(0, 0), (1, 1)]
    # a line wholly off the grid is flagged by cells outside 0..n-1
    seg, t0, t1, row, col = _lines.crossings(
        np.array([10.5, 12.5]), np.array([10.5, 12.5]), e, e
    )
    assert (
        ((row < 0) | (row >= 4)).all()
        and ((col < 0) | (col >= 4)).all()
        and np.isclose((t1 - t0).sum(), 1.0)
    )
