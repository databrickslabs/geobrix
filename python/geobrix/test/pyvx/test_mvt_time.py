"""Vector time: DATE and TIMESTAMP properties as epoch-ms numbers in MVT (struct forms)."""

import datetime as dt

import pytest

mapbox_vector_tile = pytest.importorskip(
    "mapbox_vector_tile",
    reason="mapbox-vector-tile not installed (the lightweight tier or [test] required)",
)

from databricks.labs.gbx.pyvx._mvt import encode_layer  # noqa: E402
from databricks.labs.gbx.pyvx._props import to_native_props  # noqa: E402

UTC = dt.timezone.utc
# POINT (0 0) as little-endian WKB.
POINT_HEX = "010100000000000000000000000000000000000000"
STRUCT_T = "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z')"
T_MS = 1772953200000  # 2026-03-08T07:00:00Z


def test_props_convert_dates_and_timestamps():
    out = to_native_props(
        {
            "t": dt.datetime(2026, 3, 8, 7, tzinfo=UTC),
            "n": dt.datetime(2026, 3, 8, 7),
            "d": dt.date(2026, 3, 8),
            "s": "keep",
            "i": 3,
            "f": 1.5,
            "b": True,
        }
    )
    assert out == {
        "t": T_MS,
        "n": T_MS,
        "d": 1772928000000,
        "s": "keep",
        "i": 3,
        "f": 1.5,
        "b": True,
    }


def test_aware_value_in_another_zone_is_the_same_instant():
    ny = dt.timezone(dt.timedelta(hours=-5))
    assert to_native_props({"t": dt.datetime(2026, 3, 8, 2, tzinfo=ny)}) == {"t": T_MS}


def test_interval_properties_round_trip_in_mvt():
    start = dt.datetime(2026, 6, 1, 0, tzinfo=UTC)
    end = dt.datetime(2026, 6, 1, 6, tzinfo=UTC)
    blob = encode_layer(
        [{"geometry": "POINT (10 10)", "properties": {"start": start, "end": end}}],
        "storms",
    )
    props = mapbox_vector_tile.decode(blob)["storms"]["features"][0]["properties"]
    assert props == {"start": 1780272000000, "end": 1780293600000}


def _decoded_t(blob):
    return next(iter(mapbox_vector_tile.decode(bytes(blob)).values()))["features"][0][
        "properties"
    ]["t"]


@pytest.fixture
def session_zone(spark):
    from databricks.labs.gbx import manager

    manager.register(spark)
    before = spark.conf.get("spark.sql.session.timeZone")
    yield lambda tz: spark.conf.set("spark.sql.session.timeZone", tz)
    spark.conf.set("spark.sql.session.timeZone", before)


def test_pyramid_time_zone_does_not_shift(spark, session_zone):
    session_zone("America/New_York")
    rows = spark.sql(
        f"SELECT z, x, y, mvt_bytes FROM gbx_st_asmvt_pyramid(X'{POINT_HEX}', {STRUCT_T}, 0, 0)"
    ).collect()
    assert _decoded_t(rows[0]["mvt_bytes"]) == T_MS


def test_aggregate_epoch_ms_in_utc_session(spark, session_zone):
    session_zone("UTC")
    blob = spark.sql(
        f"SELECT gbx_st_asmvt(X'{POINT_HEX}', {STRUCT_T}, 'layer') AS b"
    ).collect()[0]["b"]
    assert _decoded_t(blob) == T_MS


@pytest.mark.xfail(
    strict=True,
    reason="a TIMESTAMP reaches the aggregate as a naive wall clock in the session zone, "
    "indistinguishable from TIMESTAMP_NTZ, so it cannot be read as UTC",
)
def test_aggregate_epoch_ms_in_non_utc_session(spark, session_zone):
    session_zone("America/New_York")
    blob = spark.sql(
        f"SELECT gbx_st_asmvt(X'{POINT_HEX}', {STRUCT_T}, 'layer') AS b"
    ).collect()[0]["b"]
    assert _decoded_t(blob) == T_MS
