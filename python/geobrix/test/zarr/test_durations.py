"""Forecast lead coordinates: CF durations decode, select by ISO text or timedelta, and read as INTERVAL."""

import datetime as dt

import numpy as np
import pyarrow as pa
import pytest

zarr = pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _meta, _read  # noqa: E402


def lead_store(path, standard_name="forecast_period", units="hours"):
    """t2m over (lead_time, latitude, longitude); lead_time is 0, 6, 12, 24 hours."""
    g = zarr.open_group(str(path), mode="w", zarr_format=3)
    attrs = {
        "units": units,
        **({"standard_name": standard_name} if standard_name else {}),
    }
    lead = g.create_array(
        "lead_time",
        shape=(4,),
        chunks=(4,),
        dtype="i8",
        dimension_names=("lead_time",),
        attributes=attrs,
    )
    lead[:] = np.array([0, 6, 12, 24])
    lat = g.create_array(
        "latitude",
        shape=(3,),
        chunks=(3,),
        dtype="f8",
        dimension_names=("latitude",),
        attributes={"units": "degrees_north"},
    )
    lat[:] = [10.0, 9.0, 8.0]
    lon = g.create_array(
        "longitude",
        shape=(2,),
        chunks=(2,),
        dtype="f8",
        dimension_names=("longitude",),
        attributes={"units": "degrees_east"},
    )
    lon[:] = [0.0, 1.0]
    v = g.create_array(
        "t2m",
        shape=(4, 3, 2),
        chunks=(4, 3, 2),
        dtype="f4",
        dimension_names=("lead_time", "latitude", "longitude"),
    )
    v[:] = np.arange(24, dtype="f4").reshape(4, 3, 2)
    return path


def test_forecast_period_decodes_to_durations(tmp_path):
    src = _read._open_source(
        None, str(lead_store(tmp_path / "s.zarr")), "path", None, None
    )
    meta = src.arrays["lead_time"]
    assert _meta.is_duration_coord(meta)
    got = _meta.decode_coord(np.array([0, 6, 12, 24]), meta)
    assert got.dtype.kind == "m" and got[3] == np.timedelta64(24, "h")


def test_plain_hours_without_either_signal_read_as_numbers(tmp_path):
    _, table = H.read_table(str(lead_store(tmp_path / "s.zarr", standard_name=None)))
    assert table.schema.field("lead_time").type == pa.int64()


@pytest.mark.parametrize(
    "label", ["PT12H", dt.timedelta(hours=12), np.timedelta64(12, "h")]
)
def test_sel_by_iso_text_timedelta_or_numpy(tmp_path, label):
    _, table = H.read_table(
        str(lead_store(tmp_path / "s.zarr")), sel={"lead_time": label}
    )
    assert sorted(table.column("t2m").to_pylist()) == list(range(12, 18))


def test_sel_slice_of_durations(tmp_path):
    _, table = H.read_table(
        str(lead_store(tmp_path / "s.zarr")), sel={"lead_time": slice("PT0S", "PT6H")}
    )
    assert table.num_rows == 12


def test_table_column_is_an_interval(tmp_path):
    cfg, table = H.read_table(str(lead_store(tmp_path / "s.zarr")))
    assert dict(cfg.columns)["lead_time"] == "duration"
    assert table.schema.field("lead_time").type == pa.duration("us")
    assert sorted(set(table.column("lead_time").to_pylist())) == [
        dt.timedelta(hours=h) for h in (0, 6, 12, 24)
    ]


def test_a_bad_duration_label_names_the_fix(tmp_path):
    with pytest.raises(ValueError, match="ISO 8601 duration.*Fix:"):
        H.plan(str(lead_store(tmp_path / "s.zarr")), sel={"lead_time": "6 hours"})


def test_spark_read_gives_interval_day_to_second(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_read

    df = gbx_zarr_read(
        spark_delta, str(lead_store(tmp_path / "s.zarr")), output="table"
    )
    assert df.schema["lead_time"].dataType.simpleString() == "interval day to second"
    assert df.filter("lead_time = INTERVAL '6' HOUR").count() == 6


@pytest.mark.parametrize("units", ["hour", "Hours", " hours "])
def test_unit_spellings(tmp_path, units):
    src = _read._open_source(
        None, str(lead_store(tmp_path / "s.zarr", units=units)), "path", None, None
    )
    assert _meta.is_duration_coord(src.arrays["lead_time"])


def test_an_unknown_unit_is_not_a_duration(tmp_path):
    src = _read._open_source(
        None, str(lead_store(tmp_path / "s.zarr", units="K")), "path", None, None
    )
    assert not _meta.is_duration_coord(src.arrays["lead_time"])


def test_a_missing_lead_is_null_and_a_fraction_of_an_hour_is_exact(tmp_path):
    path = lead_store(tmp_path / "s.zarr")
    g = zarr.open_group(str(path), mode="r+")
    g["lead_time"].attrs["_FillValue"] = -1
    g["lead_time"][:] = np.array([0, -1, 12, 24])
    src = _read._open_source(None, str(path), "path", None, None)
    got = _meta.decode_coord(np.array([0, -1, 12, 24]), src.arrays["lead_time"])
    assert np.isnat(got[1]) and got[2] == np.timedelta64(12, "h")
    meta = src.arrays["lead_time"]
    half = _meta.decode_coord(np.array([0.5, 1.25]), meta)
    assert list(half) == [np.timedelta64(30, "m"), np.timedelta64(75, "m")]
