"""Vector time: DATE and TIMESTAMP properties as epoch-ms numbers in MVT (struct forms)."""

import datetime as dt
import os
import subprocess
import sys
import textwrap
import time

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
    reason="OPEN GAP: gbx_st_asmvt (grouped-agg pandas UDF) reads a TIMESTAMP as a naive wall clock in the session "
    "zone; the UDF sees no field types, so TIMESTAMP and TIMESTAMP_NTZ cannot be told apart. See the task 7 report, "
    "Aggregate options.",
)
def test_aggregate_epoch_ms_in_non_utc_session(spark, session_zone):
    session_zone("America/New_York")
    blob = spark.sql(
        f"SELECT gbx_st_asmvt(X'{POINT_HEX}', {STRUCT_T}, 'layer') AS b"
    ).collect()[0]["b"]
    assert _decoded_t(blob) == T_MS


@pytest.fixture
def worker_zone():
    """Set the process zone as a Python worker sees it (``fromtimestamp`` reads it), put back after."""
    before = os.environ.get("TZ")

    def set_zone(tz):
        os.environ["TZ"] = tz
        time.tzset()

    yield set_zone
    if before is None:
        os.environ.pop("TZ", None)
    else:
        os.environ["TZ"] = before
    time.tzset()


def _pyramid_handler(fields):
    """The pyramid UDTF handler as the engine builds it: analyze() over the attrs struct, then __init__(result)."""
    from pyspark.sql.types import BinaryType, StructType
    from pyspark.sql.udtf import AnalyzeArgument

    from databricks.labs.gbx.pyvx.functions import _AsMvtPyramidUDTF

    cls = _AsMvtPyramidUDTF._cls

    def arg(dtype):
        return AnalyzeArgument(dtype, None, False, False)

    from pyspark.sql.types import IntegerType

    result = cls.analyze(
        arg(BinaryType()),
        arg(StructType(fields)),
        arg(IntegerType()),
        arg(IntegerType()),
    )
    return cls(result)


def _tile_property(handler, attrs, name):
    tiles = list(handler.eval(bytes.fromhex(POINT_HEX), attrs, 0, 0))
    layer = next(iter(mapbox_vector_tile.decode(bytes(tiles[0][3])).values()))
    return layer["features"][0]["properties"][name]


def test_pyramid_reads_a_timestamp_in_the_worker_zone(worker_zone):
    """A TIMESTAMP reaches the worker as a naive wall clock in the worker's zone: the instant is what counts."""
    from pyspark.sql.types import StructField, TimestampType

    worker_zone("America/New_York")
    handler = _pyramid_handler([StructField("t", TimestampType())])
    local = dt.datetime.fromtimestamp(T_MS // 1000)  # 03:00 on the New York clock
    assert local.hour == 3
    assert _tile_property(handler, {"t": local}, "t") == T_MS


def test_pyramid_keeps_a_timestamp_ntz_as_a_utc_wall_clock(worker_zone):
    from pyspark.sql.types import StructField, TimestampNTZType

    worker_zone("America/New_York")
    handler = _pyramid_handler([StructField("t", TimestampNTZType())])
    assert _tile_property(handler, {"t": dt.datetime(2026, 3, 8, 7)}, "t") == T_MS


def test_pyramid_time_zones_end_to_end(tmp_path):
    """A fresh session whose worker zone and session zone both differ from UTC (and from each other)."""
    script = tmp_path / "e2e_zone.py"
    script.write_text(textwrap.dedent(f"""
            import mapbox_vector_tile
            from pyspark.sql import SparkSession
            from databricks.labs.gbx import manager

            spark = (
                SparkSession.builder.master("local[1]").appName("zone-e2e")
                .config("spark.sql.session.timeZone", "America/New_York")
                .config("spark.sql.shuffle.partitions", "1").getOrCreate()
            )
            manager.register(spark)
            row = spark.sql(
                "SELECT z, mvt_bytes FROM gbx_st_asmvt_pyramid(X'{POINT_HEX}', "
                "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
                "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00', 'd', DATE'2026-03-08'), 0, 0)"
            ).collect()[0]
            layer = next(iter(mapbox_vector_tile.decode(bytes(row["mvt_bytes"])).values()))
            print("PROPS", layer["features"][0]["properties"])

            from pyspark.sql import functions as F

            from databricks.labs.gbx.pyvx.functions import _AsMvtPyramidUDTF

            for label in ("pickle", "arrow"):
                attrs = F.struct(
                    F.expr("TIMESTAMP'2026-03-08 07:00:00Z'").alias("t"),
                    F.expr("TIMESTAMP_NTZ'2026-03-08 07:00:00'").alias("n"),
                )
                form = _AsMvtPyramidUDTF.form(label)
                got = form(F.expr("X'{POINT_HEX}'"), attrs, F.lit(0), F.lit(0)).collect()[0]
                layer = next(iter(mapbox_vector_tile.decode(bytes(got["mvt_bytes"])).values()))
                print("FORM", label, layer["features"][0]["properties"])
            """))
    env = dict(os.environ, TZ="Asia/Kolkata")
    out = subprocess.run(
        [sys.executable, str(script)],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    line = next(
        (ln for ln in out.stdout.splitlines() if ln.startswith("PROPS")),
        out.stderr[-2000:],
    )
    assert line == f"PROPS {{'t': {T_MS}, 'n': {T_MS}, 'd': 1772928000000}}"
    forms = [ln for ln in out.stdout.splitlines() if ln.startswith("FORM")]
    assert forms == [
        f"FORM {k} {{'t': {T_MS}, 'n': {T_MS}}}" for k in ("pickle", "arrow")
    ], out.stderr[-1500:]
