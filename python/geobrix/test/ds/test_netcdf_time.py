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
    assert sorted(metas) == [
        "2000-01-01T00:00:00Z",
        "2000-01-02T00:00:00Z",
        "2000-01-03T00:00:00Z",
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
    with pytest.raises(ValueError, match=r"'julian' calendar.*Fix:"):
        _coord_instant(cftime.datetime(2000, 1, 1, calendar="julian"), "time")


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
    assert _coord_text(cftime.Datetime360Day(2000, 2, 30)) == "2000-02-30T00:00:00Z"
    assert _coord_text(np.float64(500.0)) == "500.0"
    assert _coord_text("not a number") is None
