"""Each row read at its own label: nearest, previous, linear, exact, tolerance; against a per-row loop.

The first half is Spark-free: ``_at.positions`` against hand-computed cases for every method, and ``_at.check_at``'s
refusals. The second half runs ``gbx_zarr_sample(at_cols=...)`` end to end, against numpy.
"""

import datetime as dt

import numpy as np
import pytest

pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _at, _sample, gbx_zarr_sample  # noqa: E402
from databricks.labs.gbx.zarr.errors import ZarrError  # noqa: E402

T0 = dt.datetime(2021, 8, 26, 0, 0)

# --- _at.positions, by hand -------------------------------------------------------------------------------------------

LABELS = np.array([0, 10, 20, 30], dtype=np.int64)


def _pos(method, wanted, tolerance=None, labels=LABELS):
    i0, i1, w1, ok = _at.positions(
        labels, np.asarray(wanted, dtype=labels.dtype), method, tolerance
    )
    return i0.tolist(), i1.tolist(), np.round(w1, 12).tolist(), ok.tolist()


def test_the_methods_are_the_four_the_spec_names():
    assert _at.AT_METHODS == ("nearest", "previous", "linear", "exact")


def test_nearest_on_a_label_between_labels_and_beyond_both_ends():
    # 10 is a label; 14 and 16 fall either side of the middle of 10..20; 15 is the middle; -5 and 99 lie outside
    i0, i1, w1, ok = _pos("nearest", [10, 14, 16, 15, -5, 99])
    assert i0 == [
        1,
        1,
        2,
        1,
        0,
        3,
    ]  # the tie at 15 goes to the earlier label (10, position 1)
    assert (
        i1 == i0 and w1 == [0.0] * 6 and ok == [True] * 6
    )  # beyond the ends: the end label, no tolerance


def test_nearest_beyond_the_tolerance_is_not_ok_and_not_an_error():
    ok = _pos("nearest", [12, 14, -5, 33, 30], tolerance=3)[3]
    assert ok == [
        True,
        False,
        False,
        True,
        True,
    ]  # gaps 2, 4, 5, 3 (a gap equal to the tolerance is inside), 0


def test_previous_is_the_last_label_at_or_before_and_an_exact_label_wins():
    i0, _, _, ok = _pos("previous", [10, 19, 20, 29, -1, 99])
    assert i0[:4] == [1, 1, 2, 2] and ok == [True, True, True, True, False, True]
    assert i0[5] == 3  # after the last label: the last one
    # the label at 20 wins for a time of exactly 20, not the one before it: "at or before"
    assert _pos("previous", [20])[0] == [2]


def test_previous_tolerance_measures_the_gap_back_to_that_label():
    ok = _pos("previous", [19, 99, 10], tolerance=5)[3]
    assert ok == [False, False, True]  # 9 back from 19, 69 from 99, 0 at 10


def test_exact_needs_an_equal_label():
    i0, _, w1, ok = _pos("exact", [10, 11, -1, 99, 30])
    assert (
        ok == [True, False, False, False, True]
        and i0[0] == 1
        and i0[4] == 3
        and w1 == [0.0] * 5
    )


def test_linear_on_a_label_between_labels_and_at_the_ends():
    i0, i1, w1, ok = _pos("linear", [10, 12, 0, 30, 25])
    assert ok == [True] * 5
    assert i0 == [1, 1, 0, 3, 2] and i1 == [1, 2, 0, 3, 3]
    assert w1 == [
        0.0,
        0.2,
        0.0,
        0.0,
        0.5,
    ]  # 12 is 2/10 of the way from 10 to 20; 25 is halfway from 20 to 30


def test_linear_outside_the_labels_is_not_ok():
    assert _pos("linear", [-1, 31])[3] == [False, False]


def test_linear_tolerance_is_the_gap_to_the_nearer_bracketing_label():
    # 12 is 2 from 10 and 8 from 20: a tolerance of 1 refuses it, 2 allows it
    assert _pos("linear", [12], tolerance=1)[3] == [False]
    assert _pos("linear", [12], tolerance=2)[3] == [True]


def test_a_missing_wanted_label_is_not_ok_for_every_method():
    wanted = np.array([10.0, np.nan])
    for method in _at.AT_METHODS:
        ok = _at.positions(np.array([0.0, 10.0, 20.0]), wanted, method, None)[3]
        assert ok.tolist() == [True, False], method
    valid = np.array([True, False])
    ok = _at.positions(LABELS, np.array([10, 10]), "nearest", None, valid=valid)[3]
    assert ok.tolist() == [True, False]


@pytest.mark.parametrize("method", ["nearest", "previous", "linear", "exact"])
def test_a_descending_axis_gives_the_stored_positions(method):
    labels = np.array(
        [30, 20, 10, 0], dtype=np.int64
    )  # stored high to low: position 0 holds 30
    i0, i1, w1, ok = _pos(method, [12, 20, 25], labels=labels)
    if method == "nearest":
        assert (
            i0 == [2, 1, 0] and ok == [True] * 3
        )  # 10 is position 2; 20 position 1; 25 is a tie: the label stored first (30, position 0), as sel takes it
    elif method == "previous":
        assert (
            i0 == [2, 1, 1] and ok == [True] * 3
        )  # last label at or before: 10, 20, 20
    elif method == "exact":
        assert ok == [False, True, False] and i0[1] == 1
    else:
        assert i0 == [2, 1, 1] and i1 == [1, 1, 0] and ok == [True] * 3
        assert w1 == [0.2, 0.0, 0.5]


def test_an_unsorted_axis_maps_back_to_its_own_positions():
    labels = np.array([20, 0, 30, 10], dtype=np.int64)
    i0, i1, w1, ok = _pos("linear", [12], labels=labels)
    assert (i0, i1, w1, ok) == (
        [3],
        [0],
        [0.2],
        [True],
    )  # 10 is stored at 3 and 20 at 0


def test_float_labels_and_a_float_tolerance_for_a_numeric_dimension():
    levels = np.array(
        [1000.0, 850.0, 700.0, 500.0]
    )  # pressure levels, hPa, stored high to low
    i0, i1, w1, ok = _at.positions(
        levels, np.array([925.0, 500.0, 1013.0, 400.0]), "linear", None
    )
    assert ok.tolist() == [True, True, False, False]
    assert (i0[0], i1[0]) == (1, 0) and w1[0] == pytest.approx(
        75.0 / 150.0
    )  # 925 is halfway from 850 to 1000
    assert (i0[1], i1[1], w1[1]) == (3, 3, 0.0)
    near = _at.positions(levels, np.array([860.0, 900.0]), "nearest", 20.0)
    assert near[0].tolist() == [1, 1] and near[3].tolist() == [True, False]


def test_repeated_labels_are_refused_with_a_fix():
    with pytest.raises(ZarrError, match="repeated labels.*Fix:"):
        _at.positions(np.array([0, 10, 10, 20]), np.array([5]), "nearest", None)
    with pytest.raises(ZarrError, match="missing labels.*Fix:"):
        _at.positions(np.array([0.0, np.nan, 20.0]), np.array([5.0]), "nearest", None)


def test_no_labels_means_nothing_is_ok():
    assert _at.positions(np.array([], dtype=np.int64), np.array([1]), "nearest", None)[
        3
    ].tolist() == [False]


def test_a_unit_step_agrees_with_numpy_interp_for_random_labels():
    rng = np.random.default_rng(3)
    labels = np.sort(rng.choice(1000, 40, replace=False)).astype(np.float64)
    values = rng.normal(size=40)
    want = rng.uniform(labels[0], labels[-1], 500)
    i0, i1, w1, ok = _at.positions(labels, want, "linear", None)
    assert ok.all()
    blended = (1 - w1) * values[i0] + w1 * values[i1]
    np.testing.assert_allclose(
        blended, np.interp(want, labels, values), rtol=1e-12, atol=1e-12
    )


# --- gbx_zarr_sample(at_cols=...), end to end --------------------------------------------------------------------------

VAR = "mean_sea_level_pressure"


def _track(spark, rows):
    return spark.createDataFrame(rows, "id INT, geom STRING, obs_time TIMESTAMP_NTZ")


def _wkt(i, j):
    """The centre of cell (row i, column j) of ``era5_box_store``."""
    return f"POINT ({-100.0 + 0.125 + 0.25 * j} {34.875 - 0.25 * i})"


def _cell(src, hour, i, j):
    import zarr

    return float(zarr.open_array(f"{src}/{VAR}", mode="r")[hour, i, j])


def _sample_at(spark, src, rows, **kw):
    kw.setdefault("at_cols", {"time": "obs_time"})
    return gbx_zarr_sample(spark, _track(spark, rows), str(src), **kw)


def _by_id(df):
    return {r["id"]: r for r in df.collect()}


@pytest.fixture
def box(tmp_path):
    return H.era5_box_store(tmp_path / "s.zarr", hours=6, nan_box=False)


def _h(hours, minutes=0):
    return T0 + dt.timedelta(hours=hours, minutes=minutes)


def test_nearest_reads_each_row_at_its_own_time_and_does_not_repeat_it(
    spark_delta, box
):
    rows = [(0, _wkt(20, 39), _h(2, 10)), (1, _wkt(21, 40), _h(2, 40))]
    df = _sample_at(spark_delta, box, rows)
    assert df.columns == ["id", "geom", "obs_time", "time", VAR]
    out = _by_id(df)
    assert df.count() == 2  # a row is not expanded along the time dimension
    assert out[0]["time"] == _h(2) and out[1]["time"] == _h(3)
    # the loop: each row on its own
    assert out[0][VAR] == _cell(box, 2, 20, 39)
    assert out[1][VAR] == _cell(box, 3, 21, 40)
    assert out[0]["obs_time"] == _h(2, 10)  # the row keeps its own column


def test_previous_reads_the_label_at_or_before(spark_delta, box):
    rows = [(0, _wkt(20, 39), _h(2, 40)), (1, _wkt(20, 39), _h(3))]
    out = _by_id(_sample_at(spark_delta, box, rows, at_method="previous"))
    assert out[0]["time"] == _h(2) and out[0][VAR] == _cell(box, 2, 20, 39)
    assert out[1]["time"] == _h(3) and out[1][VAR] == _cell(
        box, 3, 20, 39
    )  # an exact label wins


def test_linear_blends_the_two_hours_and_labels_the_row_with_its_own_time(
    spark_delta, box
):
    rows = [(0, _wkt(20, 39), _h(2, 37)), (1, _wkt(20, 39), _h(4))]
    out = _by_id(_sample_at(spark_delta, box, rows, at_method="linear"))
    w = 37 / 60
    want = (1 - w) * _cell(box, 2, 20, 39) + w * _cell(box, 3, 20, 39)
    assert out[0][VAR] == pytest.approx(want, rel=1e-9)
    assert out[0]["time"] == _h(2, 37)  # linear: the row's own label
    assert out[1][VAR] == pytest.approx(
        _cell(box, 4, 20, 39), rel=1e-12
    )  # on a step: that step


def test_a_tolerance_gives_null_values_and_a_null_label(spark_delta, box):
    rows = [
        (0, _wkt(20, 39), _h(5, 50)),
        (1, _wkt(20, 39), _h(0) + dt.timedelta(days=1)),
        (2, _wkt(20, 39), None),
    ]
    out = _by_id(_sample_at(spark_delta, box, rows, at_tolerance={"time": "PT1H"}))
    assert out[0]["time"] == _h(5) and out[0][VAR] == _cell(box, 5, 20, 39)
    assert out[1]["time"] is None and out[1][VAR] is None
    assert out[2]["time"] is None and out[2][VAR] is None
    # without a tolerance the nearest label is the end label
    far = _by_id(_sample_at(spark_delta, box, rows[1:2]))
    assert far[1]["time"] == _h(5)


def test_exact_reads_a_label_and_nothing_between(spark_delta, box):
    rows = [(0, _wkt(20, 39), _h(3)), (1, _wkt(20, 39), _h(3, 30))]
    out = _by_id(_sample_at(spark_delta, box, rows, at_method="exact"))
    assert out[0]["time"] == _h(3) and out[0][VAR] == _cell(box, 3, 20, 39)
    assert out[1]["time"] is None and out[1][VAR] is None


def test_each_hourly_chunk_is_read_once_for_all_its_rows(spark_delta, box, monkeypatch):
    from databricks.labs.gbx.zarr import _read

    built, real = [], _read._UnitReader.__init__

    def counting(self, cfg, unit, *a, **k):
        built.append(unit.to_json())  # which unit this reader opens
        return real(self, cfg, unit, *a, **k)

    monkeypatch.setattr(_read._UnitReader, "__init__", counting)
    # 50 rows in one spatial chunk (rows 20-24, columns 39-45), spread over the six hours
    rows = [
        (i, _wkt(20 + i % 5, 39 + i % 7), _h(i % 6, (7 * i) % 60)) for i in range(50)
    ]
    out = _sample_at(spark_delta, box, rows)
    assert out.count() == 50
    # a reader a unit, and a unit a chunk of an hour: six, not one a row (50)
    assert len(built) == 6 and len(set(built)) == 6


def test_bilinear_in_space_and_linear_in_time_is_the_weighted_average_of_two_hours(
    spark_delta, box
):
    import scipy.interpolate as si
    import zarr

    lat = zarr.open_array(f"{box}/latitude", mode="r")[:]
    lon = zarr.open_array(f"{box}/longitude", mode="r")[:]

    def field(h):
        a = zarr.open_array(f"{box}/{VAR}", mode="r")[h].astype("f8")
        return si.RegularGridInterpolator((lat[::-1], lon), a[::-1], method="linear")

    x, y, minutes = -90.07, 29.93, 25
    rows = [(0, f"POINT ({x} {y})", _h(2, minutes))]
    out = _by_id(
        _sample_at(spark_delta, box, rows, method="bilinear", at_method="linear")
    )
    w = minutes / 60
    want = (1 - w) * float(field(2)([y, x])[0]) + w * float(field(3)([y, x])[0])
    assert out[0][VAR] == pytest.approx(want, rel=1e-10)
    # the plain average of the two hours, at the half hour
    half = _by_id(_sample_at(spark_delta, box, [(0, f"POINT ({x} {y})", _h(2, 30))], method="bilinear", at_method="linear"))  # fmt: skip
    avg = 0.5 * (float(field(2)([y, x])[0]) + float(field(3)([y, x])[0]))
    assert half[0][VAR] == pytest.approx(avg, rel=1e-10)


def test_nearest_and_exact_agree_with_a_plain_sel_read(spark_delta, box):
    t = _h(4)
    got = _sample_at(
        spark_delta, box, [(0, _wkt(22, 41), t)], at_method="exact"
    ).collect()[0]
    plain = gbx_zarr_sample(
        spark_delta,
        spark_delta.createDataFrame([(0, _wkt(22, 41))], "id INT, geom STRING"),
        str(box),
        sel={"time": "2021-08-26T04:00:00"},
    ).collect()[0]
    assert (got["time"], got[VAR]) == (plain["time"], plain[VAR])
    near = _sample_at(spark_delta, box, [(0, _wkt(22, 41), _h(3, 50))]).collect()[0]
    assert (near["time"], near[VAR]) == (plain["time"], plain[VAR])


def test_an_at_column_that_is_not_a_time_is_refused(spark_delta, box):
    df = spark_delta.createDataFrame(
        [(0, _wkt(1, 1), 7)], "id INT, geom STRING, obs_time INT"
    )
    with pytest.raises(ValueError, match=r"to_timestamp.*Fix:|Fix:.*to_timestamp"):
        gbx_zarr_sample(spark_delta, df, str(box), at_cols={"time": "obs_time"})


def test_the_refusals_end_with_a_fix(spark_delta, box):
    rows = [(0, _wkt(1, 1), _h(1))]
    with pytest.raises(ValueError, match=r"at_cols and sel both.*Fix:"):
        _sample_at(spark_delta, box, rows, sel={"time": "2021-08-26T01:00:00"})
    with pytest.raises(ValueError, match=r"'nope'.*Fix:"):
        _sample_at(spark_delta, box, rows, at_cols={"nope": "obs_time"})
    with pytest.raises(ValueError, match=r"'spline'.*Fix:"):
        _sample_at(spark_delta, box, rows, at_method="spline")
    with pytest.raises(ValueError, match=r"ISO 8601.*Fix:"):
        _sample_at(spark_delta, box, rows, at_tolerance={"time": "1 hour"})
    with pytest.raises(ValueError, match=r"at_cols.*Fix:"):
        gbx_zarr_sample(
            spark_delta,
            spark_delta.createDataFrame([(0, _wkt(1, 1))], "id INT, geom STRING"),
            str(box),
            at_method="linear",
        )
    with pytest.raises(ValueError, match=r"key_col.*Fix:"):
        _sample_at(
            spark_delta, box, rows, key_col="id"
        )  # nearest and not linear: nothing is keyed


def _scenarios(spark, tmp_path, rows):
    src = H.labelled_store(tmp_path / "l.zarr")
    df = spark.createDataFrame(rows, "id INT, geom STRING, scn STRING")
    return src, df


def test_linear_on_text_labels_is_refused_and_exact_reads_a_label(
    spark_delta, tmp_path
):
    src, df = _scenarios(
        spark_delta,
        tmp_path,
        [(0, "POINT (0.0 1.0)", "ssp245"), (1, "POINT (0.0 1.0)", "nope")],
    )
    with pytest.raises(ValueError, match=r"linear.*text labels"):
        gbx_zarr_sample(
            spark_delta, df, str(src), at_cols={"scenario": "scn"}, at_method="linear"
        )
    out = _by_id(
        gbx_zarr_sample(
            spark_delta, df, str(src), at_cols={"scenario": "scn"}, at_method="exact"
        )
    )
    assert out[0]["scenario"] == "ssp245"
    assert out[1]["scenario"] is None and out[1]["v"] is None  # no such label


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


def test_version_col_names_the_version_the_sample_read(spark_delta, drop, tmp_path):
    table, _, v1 = H.managed_cube(spark_delta, drop, tmp_path, hours=2)
    v2 = H.update_hour(spark_delta, table, 1)
    assert v2 != v1
    rows = [(0, _wkt(20, 39), _h(1))]

    def read(**kw):
        return _sample_at(spark_delta, table, rows, version_col="zv", **kw).collect()[0]

    first, second = read(version_as_of=v1), read(version_as_of=v2)
    assert (first["zv"], second["zv"]) == (v1, v2)
    assert second[VAR] == pytest.approx(
        first[VAR] + 1.0
    )  # the update added 1 to the hour
    assert "zv" not in _sample_at(spark_delta, table, rows).columns  # only when asked
    plain = H.era5_box_store(tmp_path / "p.zarr", hours=2, nan_box=False)
    assert (
        _sample_at(spark_delta, plain, rows, version_col="zv").collect()[0]["zv"]
        is None
    )
    with pytest.raises(ValueError, match=r"zv.*Fix:"):
        gbx_zarr_sample(
            spark_delta,
            spark_delta.createDataFrame(
                [(0, _wkt(1, 1), 1)], "id INT, geom STRING, zv INT"
            ),
            str(plain),
            version_col="zv",
        )


def test_version_col_of_a_tag_read_is_the_version_the_tag_holds(
    spark_delta, drop, tmp_path
):
    """A tag read is read at the latest version, through the tag's rows: ``version_col`` (of a sample, of zonal stats)
    and the tiles' ``zarr_version`` name the version the tag copied, so reading at that version gives the tag's data
    again, not the live data."""
    from databricks.labs.gbx.zarr import (
        gbx_zarr_read,
        gbx_zarr_tag,
        gbx_zarr_zonal_stats,
    )

    table, _, v1 = H.managed_cube(spark_delta, drop, tmp_path, hours=2)
    gbx_zarr_tag(spark_delta, table, "first")
    H.update_hour(spark_delta, table, 1)  # the live data moves on: hour 1 is 1 more
    rows = [(0, _wkt(20, 39), _h(1))]

    def sample(**kw):
        return _sample_at(spark_delta, table, rows, version_col="zv", **kw).collect()[0]

    tagged = sample(version_as_of="tag:first")
    assert tagged["zv"] == v1
    again, live = sample(version_as_of=tagged["zv"]), sample()
    assert again[VAR] == tagged[VAR] and live[VAR] == pytest.approx(tagged[VAR] + 1.0)

    zone = "POLYGON ((-95 20, -94 20, -94 21, -95 21, -95 20))"
    zones = spark_delta.createDataFrame([(0, zone)], "zone INT, geom STRING")

    def zonal(**kw):
        got = gbx_zarr_zonal_stats(
            spark_delta, zones, table, version_col="zv", stats=("mean",), **kw
        ).collect()
        return {r["time"].hour: r for r in got}

    tz = zonal(version_as_of="tag:first")
    assert {r["zv"] for r in tz.values()} == {v1}
    tz_again = zonal(version_as_of=v1)
    assert tz_again[1][f"{VAR}_mean"] == pytest.approx(tz[1][f"{VAR}_mean"], rel=1e-12)
    assert zonal()[1][f"{VAR}_mean"] == pytest.approx(tz[1][f"{VAR}_mean"] + 1.0)

    tiles = gbx_zarr_read(
        spark_delta, table, output="tiles", version_as_of="tag:first"
    ).collect()
    assert tiles and {t["tile"]["metadata"]["zarr_version"] for t in tiles} == {str(v1)}


# --- routes, chunk seams, and a second at dimension -----------------------------------------------------------------

ROUTES = {
    "driver": {},
    "tasks": {"_DRIVER_BYTES": -1},
    "large": {"_DRIVER_BYTES": -1, "_POINT_LIMIT": 10},
}


@pytest.fixture(params=list(ROUTES), ids=list(ROUTES))
def route(request, monkeypatch):
    for name, value in ROUTES[request.param].items():
        monkeypatch.setattr(_sample, name, value)
    return request.param


def _reference(box, hours, cells):
    """The numpy value of linear in time over nearest cells: ``cells`` is ``[(i, j)]``, ``hours`` the fractional hours."""
    import zarr

    a = zarr.open_array(f"{box}/{VAR}", mode="r")[:].astype("f8")
    out = []
    for (i, j), h in zip(cells, hours):
        lo = min(int(np.floor(h)), a.shape[0] - 1)
        hi = min(lo + 1, a.shape[0] - 1)
        w = h - lo
        out.append((1 - w) * a[lo, i, j] + w * a[hi, i, j])
    return np.array(out)


def test_every_route_agrees_for_nearest_and_linear_over_chunk_seams(
    spark_delta, box, route
):
    # cells either side of the column chunk seam (49|50), the row seam (39|40) and every hour (one chunk each)
    cells = [(i, j) for i in (38, 39, 40, 41) for j in (48, 49, 50, 51)] * 2
    hours = [(0.37 * k) % 5.0 for k in range(len(cells))]
    rows = [(k, _wkt(i, j), _h(int(h), int(round((h % 1) * 60)))) for k, ((i, j), h) in enumerate(zip(cells, hours))]  # fmt: skip
    # whole minutes, so the reference uses the label the row carries
    hours = [int(h) + int(round((h % 1) * 60)) / 60 for h in hours]
    linear = _by_id(_sample_at(spark_delta, box, rows, at_method="linear"))
    got = np.array([linear[k][VAR] for k in range(len(rows))])
    np.testing.assert_allclose(got, _reference(box, hours, cells), rtol=1e-10)
    near = _by_id(_sample_at(spark_delta, box, rows))
    for k, ((i, j), h) in enumerate(zip(cells, hours)):
        step = (
            min(5, int(np.floor(h + 0.5 - 1e-12))) if h % 1 != 0.5 else int(np.floor(h))
        )
        assert near[k][VAR] == _cell(box, step, i, j), (route, k)
        assert near[k]["time"] == _h(step)


def test_every_route_agrees_for_bilinear_with_linear_over_the_seams(
    spark_delta, box, route
):
    import scipy.interpolate as si
    import zarr

    lat = zarr.open_array(f"{box}/latitude", mode="r")[:]
    lon = zarr.open_array(f"{box}/longitude", mode="r")[:]
    data = zarr.open_array(f"{box}/{VAR}", mode="r")[:].astype("f8")
    fields = [
        si.RegularGridInterpolator((lat[::-1], lon), data[h][::-1], method="linear")
        for h in range(6)
    ]
    pts = [
        (-87.5 + 0.11 * (k % 5) - 0.2, 24.9 + 0.13 * (k % 7)) for k in range(30)
    ]  # x, y: near the column seam
    mins = [(11 * k) % 300 for k in range(30)]
    rows = [
        (k, f"POINT ({x} {y})", _h(m // 60, m % 60))
        for k, ((x, y), m) in enumerate(zip(pts, mins))
    ]
    out = _by_id(
        _sample_at(spark_delta, box, rows, method="bilinear", at_method="linear")
    )
    for k, ((x, y), m) in enumerate(zip(pts, mins)):
        lo, w = m // 60, (m % 60) / 60
        hi = min(lo + 1, 5)
        want = (1 - w) * float(fields[lo]([y, x])[0]) + w * float(fields[hi]([y, x])[0])
        assert out[k][VAR] == pytest.approx(want, rel=1e-10), (route, k)
        assert out[k]["time"] == _h(m // 60, m % 60)


def _levels_store(path):
    """``v = 1000 t + level + 0.1 y + 0.01 x`` over (time 3, level [1000, 850, 500, 200] descending, y 2, x 2),
    chunked one hour and two levels a chunk: a linear blend along time and level is exact.
    """
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    t = g.create_array("time", shape=(3,), chunks=(3,), dtype="i8", dimension_names=("time",),
                       attributes={"units": "hours since 2021-08-26T00:00:00", "calendar": "standard"})  # fmt: skip
    t[:] = [0, 1, 2]
    levels = np.array([1000.0, 850.0, 500.0, 200.0])
    lv = g.create_array("level", shape=(4,), chunks=(4,), dtype="f8", dimension_names=("level",),
                        attributes={"units": "hPa"})  # fmt: skip
    lv[:] = levels
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(name, shape=(2,), chunks=(2,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    y, x = np.meshgrid([0.1, 0.0], [0.0, 0.01], indexing="ij")
    data = (
        1000.0 * np.arange(3)[:, None, None, None]
        + levels[None, :, None, None]
        + (y + x)[None, None]
    )
    v = g.create_array("v", shape=data.shape, chunks=(1, 2, 2, 2), dtype="f8", fill_value=float("nan"),
                       dimension_names=("time", "level", "latitude", "longitude"))  # fmt: skip
    v[:] = data
    return path


def test_linear_on_pressure_levels_and_time_together_is_exact(
    spark_delta, tmp_path, route
):
    src = _levels_store(tmp_path / "lv.zarr")
    spec = [(0, _h(0, 30), 925.0), (1, _h(1, 45), 850.0), (2, _h(0), 1000.0), (3, _h(1), 300.0), (4, _h(2), 500.0), (5, _h(0), 1100.0)]  # fmt: skip
    df = spark_delta.createDataFrame([(i, "POINT (1.0 1.0)", t, float(p)) for i, t, p in spec],
                                     "id INT, geom STRING, t TIMESTAMP_NTZ, p DOUBLE")  # fmt: skip
    out = _by_id(gbx_zarr_sample(spark_delta, df, str(src), at_cols={"time": "t", "level": "p"}, at_method="linear",
                                 at_tolerance={"level": 100.0}))  # fmt: skip
    assert df.columns + ["time", "level", "v"] == list(gbx_zarr_sample(spark_delta, df, str(src), at_cols={"time": "t", "level": "p"}).columns)  # fmt: skip
    for i, t, p in spec[:5]:
        hours = (t - T0).total_seconds() / 3600
        assert out[i]["time"] == t and out[i]["level"] == pytest.approx(
            p
        )  # the row's own labels
        assert out[i]["v"] == pytest.approx(1000.0 * hours + p + 0.11, rel=1e-12), (
            route,
            i,
        )
    # 1100 is 100 hPa beyond the 1000 end; linear needs the label inside the store's range
    assert out[5]["v"] is None and out[5]["level"] is None


@pytest.mark.parametrize("method", ["nearest", "linear"])
def test_time_slabs_with_a_level_read_at_the_rows_own_labels_agree_with_the_driver(spark_delta, tmp_path, monkeypatch, method):  # fmt: skip
    src = _levels_store(tmp_path / "lv.zarr")
    ps = [1000.0, 925.0, 850.0, 700.0, 500.0, 320.0, 200.0, 180.0]
    df = spark_delta.createDataFrame([(i, "POINT (1.0 1.0)", p) for i, p in enumerate(ps)], "id INT, geom STRING, p DOUBLE")  # fmt: skip

    def run():
        out = gbx_zarr_sample(
            spark_delta, df, str(src), at_cols={"level": "p"}, at_method=method
        )
        assert out.columns == [
            "id",
            "geom",
            "p",
            "time",
            "level",
            "v",
        ]  # time is still a step dimension
        return sorted((r["id"], r["time"], r["level"], r["v"]) for r in out.collect())

    want = run()
    assert len(want) == 3 * len(ps)  # the rows repeat along time, not along level
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    real = _sample._split_steps
    monkeypatch.setattr(
        _sample, "_split_steps", lambda *a: (real(*a)[0], ((0, 1), (1, 3)))
    )
    seen = []
    for name in ("_through_spark", "_bilinear_through_spark"):
        inner = getattr(_sample, name)
        monkeypatch.setattr(_sample, name, lambda df, cfg, units, schema, *more, inner=inner: seen.append(cfg.n_slabs) or inner(df, cfg, units, schema, *more))  # fmt: skip
    assert run() == want
    assert seen == [2]  # two slabs of the three hours
    by = {(i, t): v for i, t, _, v in want}
    levels = np.array(
        [1000.0, 850.0, 500.0, 200.0]
    )  # as stored: a tie goes to the lowest stored index, which argmin takes
    for i, p in enumerate(ps):
        use = float(np.clip(p, 200.0, 1000.0))
        if method == "linear":
            expect = use if p == use else None  # outside the labels linear has no value
            if expect is not None:
                assert by[i, T0 + dt.timedelta(hours=1)] == pytest.approx(
                    1000.0 + use + 0.11
                )
            else:
                assert by[i, T0 + dt.timedelta(hours=1)] is None
        else:
            near = levels[np.argmin(np.abs(levels - p))]
            assert by[i, T0 + dt.timedelta(hours=1)] == pytest.approx(
                1000.0 + near + 0.11
            )


# --- the session zone: a TIMESTAMP_NTZ is read as Spark's CAST(ntz AS TIMESTAMP) reads it ----------------------------


def _hourly_store(path, start, hours):
    """``v`` over (time, latitude, longitude) with the value the hour index: hours from ``start`` (a date, 00Z)."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    t = g.create_array("time", shape=(hours,), chunks=(hours,), dtype="i8", dimension_names=("time",),
                       attributes={"units": f"hours since {start}T00:00:00", "calendar": "standard"})  # fmt: skip
    t[:] = np.arange(hours)
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(name, shape=(2,), chunks=(2,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("v", shape=(hours, 2, 2), chunks=(1, 2, 2), dtype="f8", fill_value=float("nan"),
                       dimension_names=("time", "latitude", "longitude"))  # fmt: skip
    v[:] = np.arange(hours, dtype="f8")[:, None, None] * np.ones((1, 2, 2))
    return path


@pytest.fixture
def new_york(spark_delta):
    zone = spark_delta.conf.get("spark.sql.session.timeZone")
    spark_delta.conf.set("spark.sql.session.timeZone", "America/New_York")
    yield spark_delta
    spark_delta.conf.set("spark.sql.session.timeZone", zone)


def test_a_ntz_label_is_read_through_the_session_zone_as_spark_casts_it(new_york, box):
    """02:40 wall clock in New York (UTC-4 in August) is 06:40Z, whose nearest hour is 07Z; a TIMESTAMP says the same."""
    src = H.era5_box_store(box.parent / "e8.zarr", hours=8, nan_box=False)
    ntz = _track(new_york, [(0, _wkt(20, 39), dt.datetime(2021, 8, 26, 2, 40))])
    got = gbx_zarr_sample(
        new_york, ntz, str(src), at_cols={"time": "obs_time"}
    ).collect()[0]
    assert got[VAR] == _cell(src, 7, 20, 39) and got["time"] == _h(7)
    cast = new_york.sql(f"SELECT 0 AS id, '{_wkt(20, 39)}' AS geom, CAST(TIMESTAMP_NTZ'2021-08-26 02:40:00' AS TIMESTAMP) AS obs_time")  # fmt: skip
    ts = gbx_zarr_sample(
        new_york, cast, str(src), at_cols={"time": "obs_time"}
    ).collect()[0]
    assert (ts["time"], ts[VAR]) == (got["time"], got[VAR])
    # linear: the label shown is the row's own, as an instant: it is the cast of the wall clock
    lin = gbx_zarr_sample(
        new_york, ntz, str(src), at_cols={"time": "obs_time"}, at_method="linear"
    ).collect()[0]
    want = new_york.sql(
        "SELECT CAST(TIMESTAMP_NTZ'2021-08-26 02:40:00' AS TIMESTAMP) AS t"
    ).collect()[0]["t"]
    assert lin["time"] == want


@pytest.mark.parametrize(
    "start, wall, utc",
    [
        (
            "2021-03-13",
            "2021-03-14 01:59:00",
            "2021-03-14 06:59:00",
        ),  # EST, the minute before the clocks go forward
        (
            "2021-03-13",
            "2021-03-14 02:30:00",
            "2021-03-14 07:30:00",
        ),  # never on the clock: Spark moves it on an hour
        ("2021-03-13", "2021-03-14 03:30:00", "2021-03-14 07:30:00"),  # EDT
        ("2021-11-06", "2021-11-07 00:59:00", "2021-11-07 04:59:00"),  # EDT
        (
            "2021-11-06",
            "2021-11-07 01:30:00",
            "2021-11-07 05:30:00",
        ),  # on the clock twice: Spark takes the first (EDT)
        (
            "2021-11-06",
            "2021-11-07 02:30:00",
            "2021-11-07 07:30:00",
        ),  # EST, after the clocks go back
    ],
    ids=[
        "spring-before",
        "spring-gap",
        "spring-after",
        "fall-before",
        "fall-twice",
        "fall-after",
    ],
)
def test_clock_changes_follow_spark_in_the_session_zone(
    new_york, tmp_path, start, wall, utc
):
    src = _hourly_store(tmp_path / "h.zarr", start, 72)
    spark = new_york
    # the instant Spark itself makes of the wall clock, and the hand-worked UTC the case documents
    made = spark.sql(f"SELECT CAST(TIMESTAMP_NTZ'{wall}' AS TIMESTAMP) AS t, unix_micros(CAST(TIMESTAMP_NTZ'{wall}' AS TIMESTAMP)) AS us").collect()[0]  # fmt: skip
    from_start = dt.datetime.fromisoformat(start)
    want_hours = (dt.datetime.fromisoformat(utc) - from_start).total_seconds() / 3600
    assert made["us"] == int(
        (dt.datetime.fromisoformat(utc) - dt.datetime(1970, 1, 1)).total_seconds() * 1e6
    )
    df = spark.createDataFrame([(0, "POINT (0.0 1.0)", dt.datetime.fromisoformat(wall))], "id INT, geom STRING, obs_time TIMESTAMP_NTZ")  # fmt: skip
    got = gbx_zarr_sample(
        spark, df, str(src), at_cols={"time": "obs_time"}, at_method="linear"
    ).collect()[0]
    assert got["v"] == pytest.approx(
        want_hours, abs=1e-9
    )  # the value is the hours since the store's start
    assert got["time"] == made["t"]  # the label is the instant Spark made


# --- ties: the lowest stored index, as sel and the spatial rule take it ----------------------------------------------


def test_a_nearest_tie_goes_to_the_lowest_stored_index_on_a_descending_dimension():
    stored = np.array([1000.0, 850.0, 700.0, 500.0])  # pressure, stored high to low
    i0 = _at.positions(stored, np.array([925.0, 775.0, 600.0]), "nearest", None)[
        0
    ].tolist()
    assert i0 == [
        0,
        1,
        2,
    ]  # 925 is 75 from 1000 and 850: the stored-first one (1000), as argmin and sel pick
    asc = np.array([500.0, 700.0, 850.0, 1000.0])
    assert _at.positions(asc, np.array([925.0, 775.0, 600.0]), "nearest", None)[
        0
    ].tolist() == [
        2,
        1,
        0,
    ]  # lower label


def test_at_nearest_and_sel_read_the_same_level_on_a_tie(spark_delta, tmp_path):
    src = _levels_store(
        tmp_path / "lv.zarr"
    )  # levels 1000, 850, 500, 200: 925 is a tie
    df = spark_delta.createDataFrame(
        [(0, "POINT (1.0 1.0)", 925.0)], "id INT, geom STRING, p DOUBLE"
    )
    at = gbx_zarr_sample(spark_delta, df, str(src), sel={"time": "2021-08-26T01:00:00"}, at_cols={"level": "p"}).collect()[0]  # fmt: skip
    plain = gbx_zarr_sample(spark_delta, df.drop("p"), str(src), sel={"time": "2021-08-26T01:00:00", "level": 925.0}).collect()[0]  # fmt: skip
    assert at["level"] == 1000.0 and at["v"] == plain["v"] and plain["level"] == 1000.0


# --- text, float32 and the other dimension kinds -----------------------------------------------------------------


def test_previous_on_text_labels_is_refused_with_a_fix(spark_delta, tmp_path):
    src, df = _scenarios(spark_delta, tmp_path, [(0, "POINT (0.0 1.0)", "ssp245")])
    with pytest.raises(ValueError, match=r"previous.*text labels.*Fix:"):
        gbx_zarr_sample(
            spark_delta, df, str(src), at_cols={"scenario": "scn"}, at_method="previous"
        )
    # nearest on text is an equal label, as the docstring says
    got = gbx_zarr_sample(
        spark_delta, df, str(src), at_cols={"scenario": "scn"}
    ).collect()[0]
    assert got["scenario"] == "ssp245"


def test_exact_compares_in_the_labels_own_dtype_so_float32_labels_match():
    stored = np.array([0.1, 0.2, 0.3], dtype=np.float32)  # 0.1f is 0.10000000149...
    wanted = np.array([0.1, 0.2, 0.3, 0.25])  # float64, as a DOUBLE column holds them
    i0, _, _, ok = _at.positions(stored, wanted, "exact", None)
    assert ok.tolist() == [True, True, True, False] and i0[:3].tolist() == [0, 1, 2]


def test_exact_on_float32_levels_end_to_end(spark_delta, tmp_path):
    import zarr

    g = zarr.open_group(str(tmp_path / "f4.zarr"), mode="w", zarr_format=3)
    lv = g.create_array(
        "level", shape=(3,), chunks=(3,), dtype="f4", dimension_names=("level",)
    )
    lv[:] = np.array([0.1, 0.2, 0.3], dtype="f4")
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(name, shape=(2,), chunks=(2,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("v", shape=(3, 2, 2), chunks=(1, 2, 2), dtype="f8", fill_value=float("nan"),
                       dimension_names=("level", "latitude", "longitude"))  # fmt: skip
    v[:] = np.arange(3.0)[:, None, None] * np.ones((1, 2, 2))
    df = spark_delta.createDataFrame([(0, "POINT (0.0 1.0)", 0.1), (1, "POINT (0.0 1.0)", 0.3), (2, "POINT (0.0 1.0)", 0.25)], "id INT, geom STRING, p DOUBLE")  # fmt: skip
    out = _by_id(
        gbx_zarr_sample(
            spark_delta,
            df,
            str(tmp_path / "f4.zarr"),
            at_cols={"level": "p"},
            at_method="exact",
        )
    )
    assert out[0]["v"] == 0.0 and out[1]["v"] == 2.0 and out[2]["v"] is None


def _lead(spark, rows):
    return spark.createDataFrame(
        rows, "id INT, geom STRING, lead INTERVAL DAY TO SECOND"
    )


def _hours(n):
    return dt.timedelta(hours=n)


def test_a_duration_dimension_is_read_at_each_rows_own_lead(spark_delta, tmp_path):
    src = H.forecast_store(
        tmp_path / "f.zarr"
    )  # leads 0, 6, 12, 18, 24 h; t2m = 5 * run + lead index
    pt = "POINT (0.0 1.0)"

    def run(rows, **kw):
        df = gbx_zarr_sample(
            spark_delta,
            _lead(spark_delta, rows),
            str(src),
            at_cols={"lead_time": "lead"},
            **kw,
        )
        assert df.columns == [
            "id",
            "geom",
            "lead",
            "init_time",
            "lead_time",
            "t2m",
        ]  # init stays a step dimension
        return {
            (r["id"], r["init_time"].day): (r["lead_time"], r["t2m"])
            for r in df.collect()
        }

    rows = [
        (0, pt, _hours(10)),
        (1, pt, _hours(9)),
        (2, pt, _hours(100)),
        (3, pt, _hours(-1)),
    ]
    near = run(rows)
    assert near[0, 24] == (_hours(12), 2.0) and near[0, 25] == (
        _hours(12),
        7.0,
    )  # nearest: 12 h; a run is a step
    assert near[1, 24] == (
        _hours(6),
        1.0,
    )  # 9 h is a tie of 6 and 12: the lowest stored index
    assert near[2, 24] == (_hours(24), 4.0) and near[3, 24] == (
        _hours(0),
        0.0,
    )  # the end labels
    prev = run(rows, at_method="previous")
    assert (
        prev[0, 24] == (_hours(6), 1.0)
        and prev[2, 24] == (_hours(24), 4.0)
        and prev[3, 24] == (None, None)
    )
    exact = run([(0, pt, _hours(12)), (1, pt, _hours(10))], at_method="exact")
    assert exact[0, 24] == (_hours(12), 2.0) and exact[1, 24] == (None, None)
    lin = run([(0, pt, _hours(9)), (1, pt, _hours(30))], at_method="linear")
    assert lin[0, 24] == (_hours(9), pytest.approx(1.5)) and lin[0, 25] == (
        _hours(9),
        pytest.approx(6.5),
    )
    assert lin[1, 24] == (None, None)  # beyond the last lead
    tol = run(
        [(0, pt, _hours(10)), (1, pt, _hours(20)), (2, pt, _hours(100))],
        at_tolerance={"lead_time": "PT3H"},
    )
    assert (
        tol[0, 24] == (_hours(12), 2.0)
        and tol[1, 24] == (_hours(18), 3.0)
        and tol[2, 24] == (None, None)
    )


def test_a_duration_column_of_another_type_is_refused_with_a_fix(spark_delta, tmp_path):
    src = H.forecast_store(tmp_path / "f.zarr")
    df = spark_delta.createDataFrame(
        [(0, "POINT (0.0 1.0)", 6)], "id INT, geom STRING, lead INT"
    )
    with pytest.raises(ValueError, match=r"lead is INT.*duration.*Fix:"):
        gbx_zarr_sample(spark_delta, df, str(src), at_cols={"lead_time": "lead"})


def _flag_store(path):
    """``v = 1 + 10 flag`` over (flag, latitude, longitude): a boolean dimension of False and True."""
    import zarr

    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    f = g.create_array(
        "flag", shape=(2,), chunks=(2,), dtype="bool", dimension_names=("flag",)
    )
    f[:] = np.array([False, True])
    for name, vals, units in (
        ("latitude", [1.0, 0.0], "degrees_north"),
        ("longitude", [0.0, 1.0], "degrees_east"),
    ):
        a = g.create_array(name, shape=(2,), chunks=(2,), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("v", shape=(2, 2, 2), chunks=(1, 2, 2), dtype="f8", fill_value=float("nan"),
                       dimension_names=("flag", "latitude", "longitude"))  # fmt: skip
    v[:] = (1.0 + 10.0 * np.arange(2.0))[:, None, None] * np.ones((1, 2, 2))
    return path


def test_a_boolean_dimension_takes_exact_and_nearest_only(spark_delta, tmp_path):
    src = _flag_store(tmp_path / "b.zarr")
    df = spark_delta.createDataFrame([(0, "POINT (0.0 1.0)", True), (1, "POINT (0.0 1.0)", False), (2, "POINT (0.0 1.0)", None)], "id INT, geom STRING, f BOOLEAN")  # fmt: skip
    for method in ("exact", "nearest"):
        out = _by_id(
            gbx_zarr_sample(
                spark_delta, df, str(src), at_cols={"flag": "f"}, at_method=method
            )
        )
        assert (out[0]["flag"], out[0]["v"]) == (True, 11.0) and (
            out[1]["flag"],
            out[1]["v"],
        ) == (False, 1.0)
        assert (out[2]["flag"], out[2]["v"]) == (None, None)
    for method in ("linear", "previous"):
        with pytest.raises(ValueError, match=rf"at_method='{method}'.*boolean.*Fix:"):
            gbx_zarr_sample(
                spark_delta, df, str(src), at_cols={"flag": "f"}, at_method=method
            )
    with pytest.raises(ValueError, match=r"at_tolerance.*boolean.*Fix:"):
        gbx_zarr_sample(
            spark_delta, df, str(src), at_cols={"flag": "f"}, at_tolerance={"flag": 1.0}
        )
    with pytest.raises(ValueError, match=r"f is BOOLEAN|f is INT.*Fix:"):
        gbx_zarr_sample(
            spark_delta,
            df.withColumn("f", df.f.cast("int")),
            str(src),
            at_cols={"flag": "f"},
        )


# --- many small units are packed into few tasks -----------------------------------------------------------------------


def _scatter(n, hours, seed=1):
    rng = np.random.default_rng(seed)
    xs, ys = rng.uniform(-99.9, -75.1, n), rng.uniform(15.1, 34.9, n)
    mins = rng.integers(0, 60 * (hours - 1), n)
    return [(i, f"POINT ({float(x)!r} {float(y)!r})", T0 + dt.timedelta(minutes=int(m))) for i, (x, y, m) in enumerate(zip(xs, ys, mins))]  # fmt: skip


def test_hourly_units_are_packed_into_few_tasks_not_one_task_each(
    spark_delta, tmp_path, monkeypatch
):
    """4 spatial chunks x 48 hourly chunks are 192 units of 8 KiB: a task a unit spent its time starting tasks."""
    src = H.era5_box_store(tmp_path / "s48.zarr", hours=48, nan_box=False)
    rows = _scatter(2000, 48)
    want = _by_id(_sample_at(spark_delta, src, rows))  # the driver route
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    seen, real = [], _sample._through_spark

    def tap(df, cfg, units, schema):
        out = real(df, cfg, units, schema)
        seen.append((len(units), out.rdd.getNumPartitions()))
        return out

    monkeypatch.setattr(_sample, "_through_spark", tap)
    got = _by_id(_sample_at(spark_delta, src, rows))
    ((units, parts),) = seen
    assert units == 192 and parts == 1  # 2,000 rows and 1.5 MiB: one task
    assert {k: (r["time"], r[VAR]) for k, r in got.items()} == {
        k: (r["time"], r[VAR]) for k, r in want.items()
    }


def test_the_partitions_follow_the_rows_and_the_bytes_and_never_exceed_the_units():
    import types

    at = types.SimpleNamespace(at=object())
    none = types.SimpleNamespace(at=None)
    units = {i: "" for i in range(192)}
    mib = 1 << 20
    assert _sample._partitions(at, units, 1536 * 1024, 2_000, 4) == 1
    assert (
        _sample._partitions(at, units, 1536 * 1024, 200_000, 4) == 10
    )  # 20,000 rows a task
    assert (
        _sample._partitions(at, units, 400 * mib, 2_000, 4) == 25
    )  # 16 MiB a task: the bytes pack the units
    assert (
        _sample._partitions(at, units, 400 * mib, 40_000_000, 4) == 192
    )  # never more than the units
    assert (
        _sample._partitions(none, units, 1536 * 1024, 2_000, 4) == 192
    )  # without at_cols: a unit a partition


# --- the warehouse story: a vessel-hour exposure table ----------------------------------------------------------------


def test_the_sample_is_the_vessel_hour_exposure_table_a_warehouse_queries(
    spark_delta, drop, box
):
    """Tracks sampled at their own times are a Delta table: one row a fix, the cube version beside it, and plain SQL
    answers "which ships spent the most hours in low pressure" (the shape of "ships in seas over 6 m").
    """
    import uuid

    rows = [
        (m, _wkt(20 + m, 39 + m), _h(h, 15 * m)) for m in range(3) for h in range(5)
    ]  # 3 vessels, 5 fixes each
    rows = [(f"{m:09d}", g, t) for m, g, t in rows]
    df = spark_delta.createDataFrame(
        rows, "mmsi STRING, geom STRING, obs_time TIMESTAMP_NTZ"
    )
    fixes = gbx_zarr_sample(spark_delta, df, str(box), at_cols={"time": "obs_time"}, at_method="linear", at_tolerance={"time": "PT1H"}, version_col="cube_version")  # fmt: skip
    table = f"gbx_zarr_exposure_{uuid.uuid4().hex[:8]}"
    drop(table)
    fixes.write.clusterBy("mmsi", "obs_time").saveAsTable(table)
    assert spark_delta.table(table).columns == [
        "mmsi",
        "geom",
        "obs_time",
        "time",
        VAR,
        "cube_version",
    ]
    low = 100_030.0  # the sample's values run 99,9xx to 100,0xx and 10 more an hour
    exposure = spark_delta.sql(f"""
        SELECT mmsi, date_trunc('HOUR', obs_time) AS hour, avg({VAR}) AS pressure
        FROM {table} WHERE {VAR} < {low} GROUP BY mmsi, date_trunc('HOUR', obs_time) ORDER BY mmsi, hour""").collect()  # fmt: skip
    want = sorted(
        (r["mmsi"], r["obs_time"].replace(minute=0))
        for r in fixes.collect()
        if r[VAR] is not None and r[VAR] < low
    )
    assert exposure and sorted((r["mmsi"], r["hour"]) for r in exposure) == sorted(
        set(want)
    )
    assert {r["cube_version"] for r in spark_delta.table(table).collect()} == {
        None
    }  # a plain store has no version


def test_a_read_across_the_seam_of_a_descending_global_longitude_is_continuous(
    spark_delta, tmp_path
):
    """The two ranges of the slice come out in its own walk, so the longitudes of the rows a read returns run on."""
    import zarr

    from databricks.labs.gbx.zarr import gbx_zarr_read

    g = zarr.open_group(str(tmp_path / "w.zarr"), mode="w", zarr_format=3)
    lon = (0.5 + np.arange(360.0))[::-1]  # 359.5 .. 0.5, stored east to west
    for name, vals, units in (
        ("latitude", [1.0], "degrees_north"),
        ("longitude", lon, "degrees_east"),
    ):
        a = g.create_array(name, shape=(len(vals),), chunks=(len(vals),), dtype="f8", dimension_names=(name,), attributes={"units": units})  # fmt: skip
        a[:] = vals
    v = g.create_array("v", shape=(1, 360), chunks=(1, 360), dtype="f8", fill_value=float("nan"),
                       dimension_names=("latitude", "longitude"))  # fmt: skip
    v[:] = lon[None, :]  # the value is the longitude
    df = gbx_zarr_read(
        spark_delta,
        str(tmp_path / "w.zarr"),
        output="table",
        sel={"longitude": slice(10, -10)},
    )
    walk = [
        r["v"] for r in df.collect()
    ]  # a single chunk: the rows are in the order the ranges give
    assert walk == list(np.arange(9.5, 0, -1)) + list(np.arange(359.5, 350, -1))


@pytest.mark.parametrize("method", ["nearest", "linear"])
def test_a_unit_that_straddles_an_arrow_batch_is_still_opened_once(
    spark_delta, box, monkeypatch, method
):
    """A partition now holds many units; the batches a task is fed (here 100 rows each) must not cut a unit in two."""
    import pyarrow as pa

    from databricks.labs.gbx.zarr import _read

    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    seen = {}
    through = "_through_spark" if method == "nearest" else "_bilinear_through_spark"
    inner = getattr(_sample, through)

    def tap(df, cfg, units, schema, *more):
        seen.update(df=df, cfg=cfg, units=units, schema=schema)
        return inner(df, cfg, units, schema, *more)

    monkeypatch.setattr(_sample, through, tap)
    rows = [
        (i, _wkt(20 + i % 5, 39 + i % 7), _h(i % 5, (7 * i) % 60)) for i in range(600)
    ]  # 5 hours, one chunk each
    want = _by_id(_sample_at(spark_delta, box, rows, at_method=method))
    cfg, units, df = seen["cfg"], seen["units"], seen["df"]
    # what a task is fed: the stage's rows sorted by unit, cut into batches of 100 (a unit holds about 120 rows)
    table = _sample._fan_out(df, cfg.n_slabs).toArrow().sort_by([(_sample._UID, "ascending"), (_sample._KEY, "ascending")] if method == "linear" else [(_sample._UID, "ascending")])  # fmt: skip
    batches = table.to_batches(max_chunksize=100)
    assert len(batches) >= 6

    built, real = [], _read._UnitReader.__init__

    def counting(self, cfg_, unit, *a, **k):
        built.append(unit.to_json())
        return real(self, cfg_, unit, *a, **k)

    monkeypatch.setattr(_read._UnitReader, "__init__", counting)
    task = {"nearest": _sample._sample_task, "linear": _sample._seam_task}[method](
        cfg, units
    )
    out = list(task(iter(batches)))
    made = pa.Table.from_batches(out).num_rows
    sent = table.select(
        [
            c
            for c in (_sample._UID, _sample._KEY, _sample._KEY2)
            if c in table.column_names
        ]
    ).to_pylist()
    if method == "nearest":
        expected = len(want)  # a row each
    else:  # a point has one state row from each unit it touches, for each step
        expected = (
            len({tuple(r.values()) for r in sent if r[_sample._UID] >= 0}) * cfg.n_steps
        )
    assert made == expected
    assert (
        len(built)
        == len(set(built))
        == len(units)
        == len({r[_sample._UID] for r in sent if r[_sample._UID] >= 0})
    )


def test_stitching_keeps_a_unit_whole_and_a_huge_unit_is_cut_at_a_point():
    import pyarrow as pa

    U, K, K2 = _sample._UID, _sample._KEY, _sample._KEY2

    def batch(uid, key):
        return pa.record_batch([pa.array(uid, pa.int64()), pa.array(key, pa.int64()), pa.array([0] * len(uid), pa.int64())], names=[U, K, K2])  # fmt: skip

    # unit 1 straddles the cut at row 4, unit 2 follows: the pieces are cut at unit boundaries
    out = list(
        _sample._stitched(
            [batch([0, 0, 1, 1], [0, 1, 2, 3]), batch([1, 1, 2, 2], [4, 5, 6, 7])], (U,)
        )
    )
    assert [b.column(U).to_pylist() for b in out] == [[0, 0], [1, 1, 1, 1], [2, 2]]
    # a unit as long as the limit is let go at the point boundary (the last point waits), never inside a point
    big = [batch([1, 1, 1, 1], [0, 0, 1, 1]), batch([1, 1, 1, 1], [1, 2, 2, 3])]
    out = list(_sample._stitched(big, (U,), 4, (U, K, K2)))
    assert [b.column(K).to_pylist() for b in out] == [
        [0, 0],
        [1, 1, 1, 2, 2],
        [3],
    ]  # whole points only
    assert [b.column(K).to_pylist() for b in _sample._stitched(big, (U,), 4)] == [
        [0, 0, 1, 1],
        [1, 2, 2, 3],
    ]  # cut anywhere


def test_a_unit_held_for_stitching_respects_the_memory_budget(monkeypatch):
    """The 80,000-row cap is a row count; a wide payload column must not let the held unit outgrow the budget."""
    from types import SimpleNamespace

    import pyarrow as pa

    U = _sample._UID

    def batches(rows_each=100, n=6, width=2_000):
        for b in range(n):  # one unit, 600 rows of about 2 KB: 1.2 MB
            yield pa.record_batch(
                [
                    pa.array([1] * rows_each, pa.int64()),
                    pa.array(["x" * width] * rows_each),
                ],
                names=[U, "payload"],
            )

    cfg = SimpleNamespace(at=object())  # an at_cols sample: units are stitched
    monkeypatch.setattr(_sample, "_budget_bytes", lambda: 8 << 30)
    whole = list(_sample._whole_units(cfg, batches()))
    assert [b.num_rows for b in whole] == [
        600
    ]  # roomy budget: the unit is one piece, as before
    monkeypatch.setattr(
        _sample, "_budget_bytes", lambda: 4 << 20
    )  # a share of 512 KiB: about 250 of these rows
    cut = list(_sample._whole_units(cfg, batches()))
    assert sum(b.num_rows for b in cut) == 600 and len(cut) > 1
    share = (4 << 20) // _sample._HELD_SHARE
    assert all(
        b.nbytes <= share + 100 * 2_100 for b in cut
    )  # never more than the share plus the batch that crossed it


@pytest.mark.parametrize("limit", [None, 10], ids=["tasks", "large"])
def test_a_linear_sample_reads_each_unit_once_with_rows_on_and_between_the_hours(
    spark_delta, box, monkeypatch, tmp_path, limit
):
    """A row exactly on an hour reads one unit, a row between two hours reads two. With both kinds in a unit, the unit
    is still read once when its rows on the hour cost less to merge than its read (``_merge_limit``), as these do:
    the spec's measure is that the chunks read equal the distinct chunks needed.
    """
    want = {}
    rows = [
        (i, _wkt(20 + i % 5, 39 + i % 7), _h(i % 5, 0 if i % 4 == 0 else (7 * i) % 60 or 1))
        for i in range(200)
    ]  # fmt: skip  # a quarter exactly on the hour, the rest between hours 0 and 5
    want = _by_id(
        _sample_at(spark_delta, box, rows, at_method="linear", method="bilinear")
    )
    monkeypatch.setattr(_sample, "_DRIVER_BYTES", -1)
    if limit:
        monkeypatch.setattr(_sample, "_POINT_LIMIT", limit)
    reads = H.log_unit_reads(monkeypatch, _sample, tmp_path / "reads.log")
    got = _by_id(
        _sample_at(spark_delta, box, rows, at_method="linear", method="bilinear")
    )
    assert {k: (r["time"], r[VAR]) for k, r in got.items()} == {
        k: (r["time"], r[VAR]) for k, r in want.items()
    }
    opened = reads()
    assert (
        len(set(opened)) == 6
    )  # hours 0 to 5, one chunk each: the units the rows need
    assert len(opened) == len(set(opened))  # each read once, not once for each branch
