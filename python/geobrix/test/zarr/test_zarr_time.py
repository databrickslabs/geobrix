"""Zarr keeps its time: a TIMESTAMP in output='table', ISO text in tile metadata that casts to the same instant."""

import datetime as dt

UTC = dt.timezone.utc


def test_zarr_table_and_tile_time(spark_delta, era5_v2):
    import numpy as np
    import xarray as xr

    from databricks.labs.gbx.zarr._read import gbx_zarr_read

    ds = xr.open_zarr(era5_v2)
    var = sorted(ds.data_vars)[0]
    want = int(np.datetime64(ds.time.values[0], "us").astype("int64"))
    table = gbx_zarr_read(spark_delta, str(era5_v2), variables=[var], output="table")
    assert table.schema["time"].dataType.simpleString() == "timestamp"
    tiles = gbx_zarr_read(spark_delta, str(era5_v2), variables=[var], output="tiles")
    before = spark_delta.conf.get("spark.sql.session.timeZone")
    spark_delta.conf.set(
        "spark.sql.session.timeZone", "America/New_York"
    )  # the ISO text must carry its zone
    try:
        rows = tiles.selectExpr(
            "unix_micros(CAST(tile.metadata['sliceCoord_time'] AS TIMESTAMP)) AS us"
        ).collect()
    finally:
        spark_delta.conf.set("spark.sql.session.timeZone", before)
    assert min(r["us"] for r in rows) == want


def test_label_of_a_time_is_utc_text_and_never_raises_for_a_far_one():
    import numpy as np

    from databricks.labs.gbx.zarr._tiles import _label

    assert (
        _label(np.datetime64("2021-08-29T00:00:00.000000000")) == "2021-08-29T00:00:00Z"
    )
    assert (
        _label(np.datetime64("2021-08-29T01:02:03.250", "ms"))
        == "2021-08-29T01:02:03.250000Z"
    )
    far = np.datetime64(
        "12345-06-01", "s"
    )  # outside the years 1-9999: no TIMESTAMP, so numpy's own text
    assert _label(far) == str(far)
    assert _label(np.datetime64("NaT")) == "NaT"
