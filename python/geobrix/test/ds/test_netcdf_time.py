"""netcdf_gbx: the time coordinate as a TIMESTAMP column (timeDim) and as ISO text in sliceCoord_time."""

import datetime as dt

import numpy as np
import pandas as pd
import pytest
import xarray as xr

UTC = dt.timezone.utc


def _cube(path, times):
    ds = xr.Dataset(
        {
            "msl": (
                ("time", "lat", "lon"),
                np.arange(3 * 4 * 5, dtype="float32").reshape(3, 4, 5),
            )
        },
        coords={
            "time": times,
            "lat": [40.0, 39.0, 38.0, 37.0],
            "lon": [-75.0, -74.0, -73.0, -72.0, -71.0],
        },
    )
    ds.to_netcdf(path)
    return str(path)


@pytest.fixture
def cube(tmp_path):
    return _cube(
        tmp_path / "cube.nc", pd.date_range("2026-06-01T00:00", periods=3, freq="h")
    )


@pytest.fixture
def numeric_cube(tmp_path):
    """A time coordinate of plain floats: no CF units, so it does not decode to an instant."""
    return _cube(tmp_path / "numeric.nc", np.array([0.0, 1.0, 2.0]))


@pytest.fixture
def day360_cube(tmp_path):
    """A model calendar of 360-day years: cftime dates, no real instant."""
    import cftime

    times = [cftime.Datetime360Day(2000, 1, 1 + i) for i in range(3)]
    return _cube(tmp_path / "day360.nc", times)


def _cube4(path, times):
    """(time, level, lat, lon): the value at (t, l) is t * 10 + l."""
    values = np.zeros((len(times), 2, 4, 5), dtype="float32")
    for t in range(len(times)):
        for lev in range(2):
            values[t, lev] = t * 10 + lev
    ds = xr.Dataset(
        {"temp": (("time", "level", "lat", "lon"), values)},
        coords={
            "time": times,
            "level": [1000.0, 500.0],
            "lat": [40.0, 39.0, 38.0, 37.0],
            "lon": [-75.0, -74.0, -73.0, -72.0, -71.0],
        },
    )
    ds.to_netcdf(path)
    return str(path)


def _calendar_cube(path, calendar, year=1500, month=3):
    """Three daily steps counted in ``calendar``, starting on the given date of that calendar."""
    import cftime

    times = [cftime.datetime(year, month, 1 + i, calendar=calendar) for i in range(3)]
    return _cube(path, times)


@pytest.fixture(autouse=True)
def sources(spark):
    from databricks.labs.gbx import manager

    manager.register_sources(spark, only=["netcdf_gbx"])


def _micros(*hours):
    return [
        int(dt.datetime(2026, 6, 1, h, tzinfo=UTC).timestamp() * 1_000_000)
        for h in hours
    ]


def test_time_dim_adds_a_timestamp_column(spark, cube):
    df = spark.read.format("netcdf_gbx").option("timeDim", "time").load(cube)
    assert df.schema["time"].dataType.simpleString() == "timestamp"
    got = sorted(r["us"] for r in df.selectExpr("unix_micros(time) AS us").collect())
    assert got == _micros(0, 1, 2)


def test_time_matches_the_tile_it_labels(spark, cube):
    rows = (
        spark.read.format("netcdf_gbx")
        .option("timeDim", "time")
        .load(cube)
        .selectExpr(
            "unix_micros(time) AS us",
            "tile.metadata['sliceDims'] AS dims",
            "tile.metadata['sliceCoord_time'] AS iso",
        )
        .collect()
    )
    by_dims = {r["dims"]: (r["us"], r["iso"]) for r in rows}
    assert by_dims == {
        f"time={i}": (us, f"2026-06-01T0{i}:00:00Z")
        for i, us in enumerate(_micros(0, 1, 2))
    }


def test_time_is_the_instant_in_a_non_utc_session(spark, cube):
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        df = spark.read.format("netcdf_gbx").option("timeDim", "time").load(cube)
        got = sorted(
            r["us"] for r in df.selectExpr("unix_micros(time) AS us").collect()
        )
    finally:
        spark.conf.set("spark.sql.session.timeZone", before)
    assert got == _micros(0, 1, 2)


def test_dim_index_pins_one_time(spark, cube):
    df = (
        spark.read.format("netcdf_gbx")
        .option("timeDim", "time")
        .option("dimIndex", "time=1")
        .load(cube)
    )
    assert [
        r["us"] for r in df.selectExpr("unix_micros(time) AS us").collect()
    ] == _micros(1)


def test_slice_coord_time_is_iso(spark, cube):
    metas = [
        r["m"]
        for r in spark.read.format("netcdf_gbx")
        .option("fanout", "time")
        .load(cube)
        .selectExpr("tile.metadata['sliceCoord_time'] AS m")
        .collect()
    ]
    assert sorted(metas) == [
        "2026-06-01T00:00:00Z",
        "2026-06-01T01:00:00Z",
        "2026-06-01T02:00:00Z",
    ]


def test_schema_unchanged_without_time_dim(spark, cube):
    assert spark.read.format("netcdf_gbx").load(cube).columns == ["source", "tile"]


def test_time_dim_equal_to_band_dim_refused(spark, cube):
    with pytest.raises(Exception, match="timeDim.*Fix:"):
        spark.read.format("netcdf_gbx").option("timeDim", "time").option(
            "bandDim", "time"
        ).load(cube).collect()


def test_time_dim_that_is_not_a_dimension_refused(spark, cube):
    with pytest.raises(Exception, match="timeDim 'tyme'.*Fix:"):
        spark.read.format("netcdf_gbx").option("timeDim", "tyme").load(cube).collect()


def test_time_dim_refused_in_vector_mode(spark, cube):
    with pytest.raises(Exception, match="timeDim.*raster mode.*Fix:"):
        spark.read.format("netcdf_gbx").option("mode", "vector").option(
            "timeDim", "time"
        ).load(cube).collect()


def test_time_dim_on_a_360_day_calendar_refused(spark, day360_cube):
    with pytest.raises(
        Exception, match=r"timeDim 'time'.*'360_day'.*no real instant.*Fix:"
    ):
        spark.read.format("netcdf_gbx").option("timeDim", "time").load(
            day360_cube
        ).collect()


def test_360_day_slice_coord_keeps_the_model_date_without_time_dim(spark, day360_cube):
    metas = [
        r["m"]
        for r in spark.read.format("netcdf_gbx")
        .option("fanout", "time")
        .load(day360_cube)
        .selectExpr("tile.metadata['sliceCoord_time'] AS m")
        .collect()
    ]
    # a model date is not an instant: no Z, so a cast to TIMESTAMP does not read it as one
    assert sorted(metas) == [
        "2000-01-01T00:00:00",
        "2000-01-02T00:00:00",
        "2000-01-03T00:00:00",
    ]


def test_time_dim_on_a_numeric_coordinate_refused(spark, numeric_cube):
    with pytest.raises(Exception, match=r"timeDim 'time'.*numeric.*Fix:"):
        spark.read.format("netcdf_gbx").option("timeDim", "time").load(
            numeric_cube
        ).collect()


def test_numeric_slice_coord_stays_a_number_without_time_dim(spark, numeric_cube):
    metas = [
        float(r["m"])
        for r in spark.read.format("netcdf_gbx")
        .option("fanout", "time")
        .load(numeric_cube)
        .selectExpr("tile.metadata['sliceCoord_time'] AS m")
        .collect()
    ]
    assert sorted(metas) == [0.0, 1.0, 2.0]


def test_instant_of_real_calendars_is_the_utc_instant():
    import cftime

    from databricks.labs.gbx.ds.netcdf import _coord_instant

    for cal in ("standard", "gregorian", "proleptic_gregorian"):
        got = _coord_instant(
            cftime.datetime(2000, 1, 1, 12, 30, 15, 250000, calendar=cal), "time"
        )
        assert got == dt.datetime(2000, 1, 1, 12, 30, 15, 250000, tzinfo=UTC), cal
    # before 1582 the standard calendar is Julian: Julian 1500-03-01 is 1500-03-11 in the Gregorian calendar
    assert _coord_instant(
        cftime.datetime(1500, 3, 1, calendar="standard"), "time"
    ) == dt.datetime(1500, 3, 11, tzinfo=UTC)
    julian = _coord_instant(cftime.datetime(2000, 1, 1, calendar="julian"), "time")
    assert julian == dt.datetime(2000, 1, 14, tzinfo=UTC)
    assert _coord_instant(
        cftime.datetime(1500, 3, 1, calendar="julian"), "time"
    ) == dt.datetime(1500, 3, 11, tzinfo=UTC)
    # the microseconds stay exact, in the proleptic and in the Julian calendar
    for cal, day in (("proleptic_gregorian", 1), ("julian", 14)):
        got = _coord_instant(
            cftime.datetime(2000, 1, 1, 12, 30, 15, 250001, calendar=cal), "time"
        )
        assert got == dt.datetime(2000, 1, day, 12, 30, 15, 250001, tzinfo=UTC), cal
    # cftime names the calendar by its canonical alias: noleap = 365_day, all_leap = 366_day
    for cal, name in (
        ("noleap", "noleap"),
        ("365_day", "noleap"),
        ("all_leap", "all_leap"),
        ("366_day", "all_leap"),
        ("360_day", "360_day"),
    ):
        with pytest.raises(
            ValueError, match=rf"'{name}' calendar, which has no real instant.*Fix:"
        ):
            _coord_instant(cftime.datetime(2000, 1, 1, calendar=cal), "time")


def test_coord_text_forms():
    import cftime

    from databricks.labs.gbx.ds.netcdf import _coord_text

    assert (
        _coord_text(np.datetime64("2026-06-01T12:00:00", "ns"))
        == "2026-06-01T12:00:00Z"
    )
    assert (
        _coord_text(np.datetime64("2026-06-01T12:00:00.250", "ns"))
        == "2026-06-01T12:00:00.250000Z"
    )
    # a model date keeps its own fields and takes no Z: it is not an instant
    assert _coord_text(cftime.Datetime360Day(2000, 2, 30)) == "2000-02-30T00:00:00"
    noleap = cftime.datetime(2000, 2, 28, 1, 2, 3, 250000, calendar="noleap")
    assert _coord_text(noleap) == "2000-02-28T01:02:03.250000"
    # a real calendar writes the UTC instant, the one the column holds
    std = cftime.datetime(1500, 3, 1, calendar="standard")
    assert _coord_text(std) == "1500-03-11T00:00:00Z"
    jul = cftime.datetime(2000, 1, 1, calendar="julian")
    assert _coord_text(jul) == "2000-01-14T00:00:00Z"
    micro = cftime.datetime(2000, 1, 1, 0, 0, 0, 5, calendar="proleptic_gregorian")
    assert _coord_text(micro) == "2000-01-01T00:00:00.000005Z"
    old = cftime.datetime(50, 1, 1, calendar="proleptic_gregorian")
    assert _coord_text(old) == "0050-01-01T00:00:00Z"
    assert _coord_text(np.float64(500.0)) == "500.0"
    assert _coord_text("not a number") is None


def test_datetime64_outside_years_1_to_9999_is_refused_with_a_fix():
    from databricks.labs.gbx.ds import _netcdf
    from databricks.labs.gbx.ds.netcdf import _coord_instant

    far = np.datetime64("12345-06-01", "s")
    with pytest.raises(ValueError, match=r"timeDim 'time'.*years 1-9999.*Fix:"):
        _coord_instant(far, "time")
    with pytest.raises(ValueError, match=r"years 1-9999.*Fix:"):
        _netcdf.utc_iso_text(far)


def test_implied_fanout_with_an_explicit_fanout_of_the_same_dim_has_no_duplicates(
    spark, cube
):
    df = (
        spark.read.format("netcdf_gbx")
        .option("timeDim", "time")
        .option("fanout", "time")
        .load(cube)
    )
    got = sorted(r["us"] for r in df.selectExpr("unix_micros(time) AS us").collect())
    assert got == _micros(0, 1, 2)


def test_implied_fanout_with_a_fanout_of_another_dim(spark, tmp_path):
    times = pd.date_range("2026-06-01T00:00", periods=3, freq="h")
    path = _cube4(tmp_path / "c4.nc", times)
    df = (
        spark.read.format("netcdf_gbx")
        .option("timeDim", "time")
        .option("fanout", "level")
        .load(path)
    )
    rows = df.selectExpr(
        "unix_micros(time) AS us", "tile.metadata['sliceDims'] AS dims"
    ).collect()
    assert len(rows) == 6
    assert sorted((r["dims"], r["us"]) for r in rows) == sorted(
        (f"level={lev},time={t}", us)
        for t, us in enumerate(_micros(0, 1, 2))
        for lev in range(2)
    )


def test_time_dim_with_a_band_dim_on_another_dim(spark, tmp_path):
    times = pd.date_range("2026-06-01T00:00", periods=3, freq="h")
    path = _cube4(tmp_path / "c4.nc", times)
    df = (
        spark.read.format("netcdf_gbx")
        .option("timeDim", "time")
        .option("bandDim", "level")
        .load(path)
    )
    rows = df.selectExpr(
        "unix_micros(time) AS us",
        "tile.metadata['bandDim'] AS band",
        "tile.metadata['bandCoords'] AS coords",
    ).collect()
    assert sorted(r["us"] for r in rows) == _micros(0, 1, 2)
    assert {(r["band"], r["coords"]) for r in rows} == {("level", "1000.0,500.0")}


def test_a_sub_second_coordinate_keeps_its_microseconds(spark, tmp_path):
    times = pd.date_range("2026-06-01T00:00:00.250", periods=3, freq="s")
    path = _cube(tmp_path / "sub.nc", times)
    df = spark.read.format("netcdf_gbx").option("timeDim", "time").load(path)
    rows = df.selectExpr(
        "unix_micros(time) AS us", "tile.metadata['sliceCoord_time'] AS iso"
    ).collect()
    base = _micros(0)[0] + 250_000
    assert sorted((r["us"], r["iso"]) for r in rows) == [
        (base + i * 1_000_000, f"2026-06-01T00:00:0{i}.250000Z") for i in range(3)
    ]


@pytest.mark.parametrize(
    "calendar,days",
    [
        ("standard", (11, 12, 13)),
        ("gregorian", (11, 12, 13)),
        ("julian", (11, 12, 13)),
        ("proleptic_gregorian", (1, 2, 3)),
    ],
)
def test_time_column_and_text_agree_for_a_real_calendar_before_1582(
    spark, tmp_path, calendar, days
):
    """Julian 1500-03-01 is 1500-03-11 in the Gregorian calendar; the column and the text both say so."""
    path = _calendar_cube(tmp_path / f"{calendar}.nc", calendar)
    df = spark.read.format("netcdf_gbx").option("timeDim", "time").load(path)
    rows = df.selectExpr(
        "unix_micros(time) AS us", "tile.metadata['sliceCoord_time'] AS iso"
    ).collect()
    epoch = dt.datetime(1970, 1, 1, tzinfo=UTC)
    want = [
        (dt.datetime(1500, 3, d, tzinfo=UTC) - epoch) // dt.timedelta(microseconds=1)
        for d in days
    ]
    assert sorted(r["us"] for r in rows) == want
    assert sorted(r["iso"] for r in rows) == [
        f"1500-03-{d:02d}T00:00:00Z" for d in days
    ]
