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


# --- tiles, appends and the writer's number rules ----------------------------------------


def test_tile_labels_of_a_duration_dimension_are_iso_text(tmp_path):
    from test.zarr.test_tiles import one_plan, virtual

    path = str(lead_store(tmp_path / "s.zarr"))
    banded = virtual(one_plan(path, band_dim="lead_time"))
    assert banded[0].metadata["bandCoords"] == "PT0S,PT6H,PT12H,P1D"
    assert banded[0].metadata["bandDescriptions"].startswith("lead_time=PT0S")
    sliced = virtual(one_plan(path, isel={"lead_time": slice(1, 3)}))
    assert {t.metadata["sliceCoord_lead_time"] for t in sliced} == {"PT6H", "PT12H"}


def _lead_ds(hours, decoded=False):
    """t2m over (lead_time, latitude, longitude): the lead as CF-marked hours, or as xarray decodes it (timedelta64)."""
    import xarray as xr

    n = len(hours)
    lead = (
        (
            "lead_time",
            np.asarray(hours, dtype="timedelta64[h]").astype("timedelta64[ns]"),
        )
        if decoded
        else (
            "lead_time",
            np.asarray(hours, dtype="int64"),
            {"units": "hours", "standard_name": "forecast_period"},
        )
    )
    return xr.Dataset(
        {
            "t2m": (
                ("lead_time", "latitude", "longitude"),
                np.full((n, 5, 6), 280, "f4"),
            )
        },
        coords={
            "lead_time": lead,
            "latitude": ("latitude", np.linspace(10, 6, 5), {"units": "degrees_north"}),
            "longitude": ("longitude", np.arange(6) * 1.0, {"units": "degrees_east"}),
        },
    )


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


def _lead_table(spark, drop, tmp_path, ds):
    import uuid

    from databricks.labs.gbx.zarr import gbx_zarr_write

    table = f"gbx_zarr_dur_{uuid.uuid4().hex[:8]}"
    drop(table)
    gbx_zarr_write(
        ds,
        table,
        root=str(tmp_path / "root"),
        chunks={"lead_time": 2, "latitude": 5, "longitude": 6},
        spark=spark,
    )
    return table


def test_append_along_a_duration_dimension(spark_delta, drop, tmp_path):
    from databricks.labs.gbx.zarr import gbx_zarr_write

    table = _lead_table(spark_delta, drop, tmp_path, _lead_ds([0, 6, 12, 18]))
    gbx_zarr_write(
        _lead_ds([24, 30, 36, 42], decoded=True),
        table,
        mode="append",
        append_dim="lead_time",
        spark=spark_delta,
    )
    got = H.read_variable(spark_delta, table, "lead_time")
    assert list(got) == [np.timedelta64(h, "h") for h in range(0, 48, 6)]
    with pytest.raises(ValueError, match="append"):  # not after the store's last lead
        gbx_zarr_write(
            _lead_ds([6, 12], decoded=True),
            table,
            mode="append",
            append_dim="lead_time",
            spark=spark_delta,
        )


def test_a_stored_block_beside_a_duration_is_judged_stored(tmp_path):
    """decode=False keeps ``units`` on the lead's block; decode=True drops it."""
    import json

    from databricks.labs.gbx.zarr import _write_tasks

    src = _read._open_source(
        None, str(lead_store(tmp_path / "s.zarr")), "path", None, None
    )
    meta = src.arrays["lead_time"]
    kept = json.dumps({"units": "hours", "standard_name": "forecast_period"})
    assert _write_tasks.block_is_stored(kept, meta)
    assert not _write_tasks.block_is_stored(
        json.dumps({"standard_name": "forecast_period"}), meta
    )


@pytest.mark.parametrize("stored", [True, False])
def test_same_labels_accepts_a_duration_in_either_decode_mode(tmp_path, stored):
    from databricks.labs.gbx.zarr import _write

    src = _read._open_source(
        None, str(lead_store(tmp_path / "s.zarr")), "path", None, None
    )
    meta = src.arrays["lead_time"]
    labels = np.array([0, 6, 12, 24], dtype="timedelta64[h]").astype("timedelta64[ns]")
    values = np.array([6, 12]) if stored else np.array([6, 12], dtype="timedelta64[h]")
    _write._same_labels("lead_time", values, stored, meta, labels, 1)
    wrong = np.array([6, 13]) if stored else np.array([6, 13], dtype="timedelta64[h]")
    with pytest.raises(Exception, match="labels differ"):
        _write._same_labels("lead_time", wrong, stored, meta, labels, 1)


def test_as_numbers_keeps_a_missing_duration_missing():
    from databricks.labs.gbx.zarr import _write

    d = np.array([6, "NaT", 24], dtype="timedelta64[h]")
    numbers, missing, exact = _write._as_numbers(d)
    assert exact and list(missing) == [False, True, False]
    assert numbers[0] == 6 * 3_600 * 10**9 and numbers.dtype == np.int64


@pytest.mark.parametrize("decode", [True, False])
def test_append_of_blocks_along_a_duration_dimension(
    spark_delta, drop, tmp_path, decode
):
    """The lead's block as ``gbx_zarr_read`` gives it: decoded durations, or with decode=False the hours and their units."""
    import json

    from databricks.labs.gbx.zarr import gbx_zarr_write
    from databricks.labs.gbx.zarr._read import BLOCKS_SCHEMA

    table = _lead_table(spark_delta, drop, tmp_path, _lead_ds([0, 6, 12, 18]))
    cube = np.full((4, 5, 6), 281, "f4")
    lead = (
        np.array([24, 30, 36, 42], dtype="timedelta64[h]").astype("timedelta64[ns]")
        if decode
        else np.array([24, 30, 36, 42], dtype="int64")
    )
    attrs = (
        None
        if decode
        else json.dumps({"units": "hours", "standard_name": "forecast_period"})
    )
    rows = [
        (
            "t2m",
            ["lead_time", "latitude", "longitude"],
            [0, 0, 0],
            [4, 5, 6],
            None,
            None,
            cube.dtype.str,
            [4, 5, 6],
            cube.tobytes(),
            None,
            None,
        ),
        (
            "lead_time",
            ["lead_time"],
            [0],
            [4],
            None,
            None,
            lead.dtype.str,
            [4],
            lead.tobytes(),
            None,
            attrs,
        ),
    ]
    gbx_zarr_write(
        spark_delta.createDataFrame(rows, BLOCKS_SCHEMA),
        table,
        mode="append",
        append_dim="lead_time",
        spark=spark_delta,
    )
    got = H.read_variable(spark_delta, table, "lead_time")
    assert list(got) == [np.timedelta64(h, "h") for h in range(0, 48, 6)]
