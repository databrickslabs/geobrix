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


def _agg_props(spark, struct, args=""):
    """The properties of the one feature of ``gbx_st_asmvt(geom, struct, 'layer'<args>)``."""
    row = spark.sql(
        f"SELECT gbx_st_asmvt(geom, attrs, 'layer'{args}) AS b FROM "
        f"(SELECT X'{POINT_HEX}' AS geom, {struct} AS attrs)"
    ).collect()[0]
    layer = mapbox_vector_tile.decode(bytes(row["b"]))["layer"]
    return layer["features"][0]["properties"]


def test_aggregate_with_attrs_json_is_exact_in_a_non_utc_session(spark, session_zone):
    session_zone("America/New_York")
    got = _agg_props(
        spark,
        "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00', 'd', DATE'2026-03-08', 's', 'x')",
        ", to_json(attrs)",
    )
    assert got == {"t": T_MS, "n": T_MS, "d": 1772928000000, "s": "x"}


def test_aggregate_python_api_passes_the_json_itself(spark, session_zone):
    from databricks.labs.gbx.vectorx import functions as vx

    session_zone("America/New_York")
    df = spark.sql(
        f"SELECT X'{POINT_HEX}' AS geom, named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00') AS attrs"
    )
    row = df.agg(vx.st_asmvt("geom", "attrs", "layer").alias("b")).collect()[0]
    props = mapbox_vector_tile.decode(bytes(row["b"]))["layer"]["features"][0]
    assert props["properties"] == {"t": T_MS, "n": T_MS}


# Without ``attrs_json`` a TIMESTAMP and a TIMESTAMP_NTZ both arrive as a local wall clock. They are read in the session
# zone as Spark reads a local time: the earlier offset of a repeated hour, forward over a skipped one; nothing is refused.
NY_NTZ_0307 = 1772967600000  # TIMESTAMP_NTZ 2026-03-08 07:00 read as a New York wall clock: 07:00 EDT = 11:00Z


def test_aggregate_without_attrs_json_reads_a_timestamp_in_the_session_zone(
    spark, session_zone
):
    session_zone("America/New_York")
    assert _agg_props(spark, "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z')") == {
        "t": T_MS
    }


def test_aggregate_without_attrs_json_never_refuses_the_repeated_hour(
    spark, session_zone
):
    """Both 01:30 wall clocks read with the earlier offset, as ``CAST('2026-11-01 01:30:00' AS TIMESTAMP)`` does."""
    session_zone("America/New_York")
    for text in ("2026-11-01 05:30:00Z", "2026-11-01 06:30:00Z"):
        got = _agg_props(spark, f"named_struct('t', TIMESTAMP'{text}')")
        assert got == {"t": FALL_FIRST}, text
    assert _agg_props(spark, "named_struct('t', TIMESTAMP'2026-11-01 07:30:00Z')") == {
        "t": FALL_AFTER
    }


def test_aggregate_without_attrs_json_reads_a_timestamp_ntz_in_the_session_zone(
    spark, session_zone
):
    """As ``CAST(ntz AS TIMESTAMP)`` does: a wall clock of the session zone, not of UTC."""
    session_zone("America/New_York")
    assert _agg_props(
        spark, "named_struct('n', TIMESTAMP_NTZ'2026-03-08 07:00:00')"
    ) == {"n": NY_NTZ_0307}
    assert _agg_props(
        spark, "named_struct('n', TIMESTAMP_NTZ'2026-11-01 01:30:00')"
    ) == {"n": FALL_FIRST}
    # a skipped wall clock moves forward by the gap: 02:30 does not exist on 2026-03-08, it reads as 03:30 EDT
    assert _agg_props(
        spark, "named_struct('n', TIMESTAMP_NTZ'2026-03-08 02:30:00')"
    ) == {"n": 1772955000000}


def test_aggregate_without_attrs_json_is_exact_in_a_utc_session(spark, session_zone):
    session_zone("UTC")
    got = _agg_props(
        spark,
        "named_struct('t', TIMESTAMP'2026-11-01 06:30:00Z', 'n', TIMESTAMP_NTZ'2026-03-08 07:00:00')",
    )
    assert got == {"t": FALL_SECOND, "n": T_MS}


def test_aggregate_with_attrs_json_keeps_what_the_three_argument_call_cannot(
    spark, session_zone
):
    """The same repeated hour with ``to_json(attrs)``: the second pass keeps its own instant, and a TIMESTAMP_NTZ is
    a UTC wall clock."""
    session_zone("America/New_York")
    assert _agg_props(
        spark, "named_struct('t', TIMESTAMP'2026-11-01 06:30:00Z')", ", to_json(attrs)"
    ) == {"t": FALL_SECOND}
    assert _agg_props(
        spark,
        "named_struct('n', TIMESTAMP_NTZ'2026-03-08 07:00:00')",
        ", to_json(attrs)",
    ) == {"n": T_MS}


def test_aggregate_without_attrs_json_is_exact_with_a_date_in_a_non_utc_session(
    spark, session_zone
):
    session_zone("America/New_York")
    assert _agg_props(spark, "named_struct('d', DATE'2026-03-08', 'i', 3)") == {
        "d": 1772928000000,
        "i": 3,
    }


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

    cls = _AsMvtPyramidUDTF.func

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

            attrs = F.struct(
                F.expr("TIMESTAMP'2026-03-08 07:00:00Z'").alias("t"),
                F.expr("TIMESTAMP_NTZ'2026-03-08 07:00:00'").alias("n"),
            )
            got = _AsMvtPyramidUDTF(F.expr("X'{POINT_HEX}'"), attrs, F.lit(0), F.lit(0)).collect()[0]
            layer = next(iter(mapbox_vector_tile.decode(bytes(got["mvt_bytes"])).values()))
            print("FORM", layer["features"][0]["properties"])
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
    assert forms == [f"FORM {{'t': {T_MS}, 'n': {T_MS}}}"], out.stderr[-1500:]


# --- the fall-back hour: a wall clock a zone shows twice -------------------------------------------------------------
# New York goes back on 2026-11-01: 05:30Z is 01:30 EDT, 06:30Z is 01:30 EST (the same wall clock), 07:30Z is 02:30 EST.
FALL_FIRST, FALL_SECOND, FALL_AFTER = 1793511000000, 1793514600000, 1793518200000


def _pickled_value(epoch_ms):
    """A TIMESTAMP as the pickled worker builds it: ``fromInternal`` (``fromtimestamp``) in the worker zone."""
    from pyspark.sql.types import TimestampType

    return TimestampType().fromInternal(epoch_ms * 1000)


def _timestamp_handler():
    from pyspark.sql.types import StructField, TimestampType

    return _pyramid_handler([StructField("t", TimestampType())])


def test_pyramid_keeps_both_passes_of_the_repeated_hour(worker_zone):
    """``fromtimestamp`` sets ``fold`` for the second pass, so the pickled path loses nothing and is read exactly."""
    worker_zone("America/New_York")
    handler = _timestamp_handler()
    first, second = _pickled_value(FALL_FIRST), _pickled_value(FALL_SECOND)
    assert (first.fold, second.fold) == (0, 1)
    assert _tile_property(handler, {"t": first}, "t") == FALL_FIRST
    assert _tile_property(handler, {"t": second}, "t") == FALL_SECOND
    assert _tile_property(handler, {"t": _pickled_value(FALL_AFTER)}, "t") == FALL_AFTER


def test_a_fixed_offset_worker_zone_is_read_exactly(worker_zone):
    worker_zone("Asia/Kolkata")
    assert (
        _tile_property(_timestamp_handler(), {"t": _pickled_value(T_MS)}, "t") == T_MS
    )


def test_the_pyramid_has_no_arrow_form():
    """Spark's Arrow UDTF hands a naive datetime that has lost which pass of a repeated hour it was, so the pyramid
    is the pickled UDTF only (a geometry row, not a tile)."""
    from pyspark.util import PythonEvalType

    from databricks.labs.gbx.pyvx.functions import _AsMvtPyramidUDTF

    assert not hasattr(_AsMvtPyramidUDTF, "form")
    assert _AsMvtPyramidUDTF.evalType == PythonEvalType.SQL_TABLE_UDF


# --- the fall-back hour keeps both occurrences ------------------------------------------------------------------------
# Data in the repeated hour is real: a customer expects both rows (an hour of double data), never a refused tile build.
_FALL_ROWS = (
    "(SELECT X'{hex}' AS geom, named_struct('t', TIMESTAMP'2026-11-01 05:30:00Z', 'i', 1) AS attrs UNION ALL "
    "SELECT X'{hex}', named_struct('t', TIMESTAMP'2026-11-01 06:30:00Z', 'i', 2) UNION ALL "
    "SELECT X'{hex}', named_struct('t', TIMESTAMP'2026-11-01 07:30:00Z', 'i', 3))"
).format(hex=POINT_HEX)


def _times_by_id(blob):
    layer = next(iter(mapbox_vector_tile.decode(bytes(blob)).values()))
    return {f["properties"]["i"]: f["properties"]["t"] for f in layer["features"]}


def test_aggregate_keeps_both_passes_of_the_repeated_hour_in_sql(spark, session_zone):
    """``to_json(attrs)`` as the 4th argument: both 01:30 wall clocks of New York are exact, nothing is refused."""
    session_zone("America/New_York")
    row = spark.sql(
        f"SELECT gbx_st_asmvt(geom, attrs, 'layer', to_json(attrs)) AS b FROM {_FALL_ROWS}"
    ).collect()[0]
    assert _times_by_id(row["b"]) == {1: FALL_FIRST, 2: FALL_SECOND, 3: FALL_AFTER}


def test_aggregate_keeps_both_passes_of_the_repeated_hour_in_python(
    spark, session_zone
):
    from databricks.labs.gbx.vectorx import functions as vx

    session_zone("America/New_York")
    row = (
        spark.sql(f"SELECT * FROM {_FALL_ROWS}")
        .agg(vx.st_asmvt("geom", "attrs", "layer").alias("b"))
        .collect()[0]
    )
    assert _times_by_id(row["b"]) == {1: FALL_FIRST, 2: FALL_SECOND, 3: FALL_AFTER}


def test_pyramid_keeps_both_passes_of_the_repeated_hour_in_sql(spark, session_zone):
    session_zone("America/New_York")
    rows = spark.sql(
        f"SELECT attrs.i AS i, p.mvt_bytes AS b FROM {_FALL_ROWS} AS f, "
        "LATERAL gbx_st_asmvt_pyramid(f.geom, f.attrs, 0, 0) AS p"
    ).collect()
    got = {r["i"]: _decoded_t(r["b"]) for r in rows}
    assert got == {1: FALL_FIRST, 2: FALL_SECOND, 3: FALL_AFTER}


def test_pyramid_keeps_both_passes_where_the_session_would_pick_arrow(tmp_path):
    """A worker whose own zone is New York (a DST zone) and a registry that picks Arrow for tile table functions:
    Spark 4.2's Arrow UDTF hands a naive datetime with ``fold`` 0 there, so the repeated hour could not be read.
    The pyramid takes the pickled transport on every session, so both passes are exact.
    """
    script = tmp_path / "e2e_fall_back_registered.py"
    script.write_text(textwrap.dedent(f"""
            import mapbox_vector_tile
            from pyspark.sql import SparkSession
            from databricks.labs.gbx.manager import capabilities

            _path = capabilities.path
            capabilities.path = lambda sp, op: "tile_udtf:arrow" if op == "tile_udtf" else _path(sp, op)
            from databricks.labs.gbx import manager

            spark = (
                SparkSession.builder.master("local[1]").appName("fall-back-registered")
                .config("spark.sql.session.timeZone", "America/New_York")
                .config("spark.sql.shuffle.partitions", "1").getOrCreate()
            )
            manager.register(spark)
            for text in ("2026-11-01 05:30:00Z", "2026-11-01 06:30:00Z", "2026-11-01 07:30:00Z"):
                try:
                    got = spark.sql(
                        "SELECT mvt_bytes FROM gbx_st_asmvt_pyramid(X'{POINT_HEX}', "
                        "named_struct('t', TIMESTAMP'" + text + "'), 0, 0)"
                    ).collect()[0]
                    layer = next(iter(mapbox_vector_tile.decode(bytes(got["mvt_bytes"])).values()))
                    print("RESULT", text, layer["features"][0]["properties"]["t"])
                except Exception as e:
                    print("RESULT", text, "ERROR", str(e)[-200:].replace(chr(10), " "))
            """))
    out = subprocess.run(
        [sys.executable, str(script)],
        env=dict(os.environ, TZ="America/New_York"),
        capture_output=True,
        text=True,
        timeout=300,
    )
    got = [ln for ln in out.stdout.splitlines() if ln.startswith("RESULT")]
    assert got == [
        f"RESULT 2026-11-01 05:30:00Z {FALL_FIRST}",
        f"RESULT 2026-11-01 06:30:00Z {FALL_SECOND}",
        f"RESULT 2026-11-01 07:30:00Z {FALL_AFTER}",
    ], out.stderr[-1500:]


# --- attrs_json: field names with odd characters, and the JSON time forms ----------------------------------------------
def test_aggregate_reads_odd_field_names_exactly(spark, session_zone):
    session_zone("America/New_York")
    got = _agg_props(
        spark,
        "named_struct('a:b', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'c,d', TIMESTAMP_NTZ'2026-03-08 07:00:00', 'e f', 1, 'g<h>', 'x', "
        "'n', named_struct('x:y', TIMESTAMP'2026-03-08 07:00:00Z', 'z', 2), 'q:ts', 'timestamp,x')",
        ", to_json(attrs)",
    )
    assert got["a:b"] == T_MS
    assert got["c,d"] == T_MS
    assert (got["e f"], got["g<h>"], got["q:ts"]) == (1, "x", "timestamp,x")
    assert "n" in got  # a nested struct is written as text, as before


JSON_TIMES = {
    # Spark's default ``to_json`` formats (milliseconds, ``[XXX]``): a TIMESTAMP ends in its offset, an NTZ has none
    '{"t":"2026-03-08T02:00:00.000-05:00"}': T_MS,
    '{"t":"2026-03-08T07:00:00.000Z"}': T_MS,
    '{"t":"2026-03-08T07:00:00.000"}': T_MS,
    '{"t":"2026-03-08T07:00:00"}': T_MS,
    # the formats the Python API pins: microseconds, the offset with seconds where a zone has them
    '{"t":"2026-03-08T07:00:00.123456Z"}': T_MS + 123,
    '{"t":"2026-11-01T01:30:00.000000-04:00"}': FALL_FIRST,
    '{"t":"2026-11-01T01:30:00.000000-05:00"}': FALL_SECOND,
    '{"t":"1883-11-18T07:00:00.000000-04:56:02"}': -2717669038000,
    # before 1970 the epoch is negative and rounds down, as ``epoch_ms`` does
    '{"t":"1969-12-31T23:59:59.999500Z"}': -1,
    '{"t":"1969-12-31T23:59:59.999Z"}': -1,
}


@pytest.mark.parametrize("doc", sorted(JSON_TIMES))
def test_a_json_time_is_read_as_the_exact_epoch_ms(doc):
    import pandas as pd

    from databricks.labs.gbx.pyvx._props import aggregate_times

    got = aggregate_times({"t": pd.Timestamp("2000-01-01")}, doc)
    assert got == {"t": JSON_TIMES[doc]}


def test_a_json_time_matches_epoch_ms_of_the_same_value():
    from databricks.labs.gbx.pyvx._props import aggregate_times
    from databricks.labs.gbx.tiles._time import epoch_ms

    for text in (
        "2026-03-08T07:00:00.123456Z",
        "1969-12-31T23:59:59.999999Z",
        "1900-01-01T00:00:00.000001Z",
    ):
        value = dt.datetime.fromisoformat(text)
        assert aggregate_times({"t": dt.datetime(2000, 1, 1)}, '{"t":"%s"}' % text) == {
            "t": epoch_ms(value)
        }


def test_a_null_time_has_no_property():
    import pandas as pd

    from databricks.labs.gbx.pyvx._props import aggregate_times

    assert to_native_props(aggregate_times({"t": pd.NaT, "i": 1}, '{"i":1}')) == {
        "i": 1
    }


@pytest.mark.parametrize(
    "doc",
    [
        '{"t":"yesterday"}',
        '{"t":1772953200000}',
        '{"u":"2026-03-08T07:00:00Z"}',
        "[1]",
        "not json",
    ],
)
def test_a_time_json_cannot_read_is_refused(doc):
    import pandas as pd

    from databricks.labs.gbx.pyvx._props import aggregate_times

    with pytest.raises(ValueError) as err:
        aggregate_times({"t": pd.Timestamp("2000-01-01")}, doc)
    assert "gbx_st_asmvt" in str(err.value)
    assert "Fix: pass to_json(attrs) as the 4th argument" in str(err.value)


# --- session time zones given as an offset ------------------------------------------------------------------------
# Every form Spark 4.0 took as `spark.sql.session.timeZone` in a probe, with its offset in seconds.
ZONE_IDS = {
    "Z": 0,
    "UTC": 0,
    "GMT": 0,
    "UT": 0,
    "+01:00": 3600,
    "-08": -28800,
    "+5": 18000,
    "+05:30": 19800,
    "+0530": 19800,
    "+01:00:30": 3630,
    "+010030": 3630,
    "+1:00": 3600,
    "-8:30": -30600,
    "+01:5": 3900,
    "+0": 0,
    "-0": 0,
    "+18:00": 64800,
    "UTC+01:00": 3600,
    "UTC-08:00": -28800,
    "GMT+1": 3600,
    "GMT-0800": -28800,
    "UT+0100": 3600,
    "UTC+1:30": 5400,
    "EST": -18000,
    "Etc/GMT+8": -28800,
    "Asia/Kolkata": 19800,
}


@pytest.mark.parametrize("name", sorted(ZONE_IDS))
def test_every_zone_id_spark_accepts_is_read(name):
    from databricks.labs.gbx.pyvx._props import zone_from_id

    zone = zone_from_id(name)
    when = dt.datetime(2026, 1, 15, 12)  # a winter day: no daylight saving in the way
    assert zone.utcoffset(when).total_seconds() == ZONE_IDS[name]


def test_short_zone_ids_name_the_regions_java_gives_them():
    from databricks.labs.gbx.pyvx._props import zone_from_id

    winter, summer = dt.datetime(2026, 1, 15, 12), dt.datetime(2026, 7, 15, 12)
    assert zone_from_id("PST").utcoffset(winter).total_seconds() == -28800
    assert zone_from_id("PST").utcoffset(summer).total_seconds() == -25200
    assert zone_from_id("IST").utcoffset(summer).total_seconds() == 19800


@pytest.mark.parametrize("name", ["+19:00", "Mars/Base", "+01:00:00:00", "UTC+"])
def test_a_zone_id_that_cannot_be_read_is_refused(name):
    from databricks.labs.gbx.pyvx._props import zone_from_id

    with pytest.raises(ValueError) as err:
        zone_from_id(name)
    assert "Fix: set spark.sql.session.timeZone" in str(err.value)
    assert "unix_millis(t)" in str(err.value)


def test_a_session_zone_that_is_set_but_unreadable_is_never_replaced_by_the_worker_zone(
    monkeypatch,
):
    import pandas as pd
    from pyspark import TaskContext

    from databricks.labs.gbx.pyvx._props import aggregate_times

    class Context:
        def getLocalProperty(self, key):
            return "Mars/Base"

    monkeypatch.setattr(TaskContext, "get", classmethod(lambda cls: Context()))
    # the JSON carries each instant, so only a call without it reads the session zone: an unreadable one is refused,
    # never replaced by the worker zone
    with pytest.raises(ValueError) as err:
        aggregate_times({"t": pd.Timestamp("2026-03-08 07:00:00")})
    assert "Fix: set spark.sql.session.timeZone" in str(err.value)


def _both_functions_in(spark, zone):
    """``(aggregate props with the JSON, aggregate props without it, pyramid props)``."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.pyvx.functions import _AsMvtPyramidUDTF

    spark.conf.set("spark.sql.session.timeZone", zone)
    # the aggregate, with the type
    typed = _agg_props(
        spark,
        "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', 'n', TIMESTAMP_NTZ'2026-03-08 07:00:00')",
        ", to_json(attrs)",
    )
    # the aggregate without the JSON: a TIMESTAMP is read in the session zone, which is its instant
    untyped = _agg_props(spark, "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z')")
    # the pyramid
    attrs = F.struct(
        F.expr("TIMESTAMP'2026-03-08 07:00:00Z'").alias("t"),
        F.expr("TIMESTAMP_NTZ'2026-03-08 07:00:00'").alias("n"),
    )
    row = _AsMvtPyramidUDTF(
        F.expr(f"X'{POINT_HEX}'"), attrs, F.lit(0), F.lit(0)
    ).collect()[0]
    layer = next(iter(mapbox_vector_tile.decode(bytes(row["mvt_bytes"])).values()))
    return typed, untyped, layer["features"][0]["properties"]


@pytest.mark.parametrize("zone", ["+01:00", "-08:00", "+05:30"])
def test_an_offset_session_zone_is_exact_on_both_functions(spark, session_zone, zone):
    session_zone(zone)
    typed, untyped, pyramid = _both_functions_in(spark, zone)
    assert typed == {"t": T_MS, "n": T_MS}
    assert untyped == {"t": T_MS}
    assert pyramid == {"t": T_MS, "n": T_MS}


@pytest.mark.parametrize("zone", ["-08", "GMT-8", "UTC+05:30"])
def test_an_offset_zone_pyspark_cannot_convert_fails_loudly_never_shifted(
    spark, session_zone, zone
):
    """Spark accepts these IDs, but PySpark's own Arrow-to-pandas conversion (pytz) does not know them on 4.0: the
    aggregate fails before this code runs. Where it does not fail, the answer is exact.
    """
    session_zone(zone)
    try:
        typed, _, pyramid = _both_functions_in(spark, zone)
    except Exception as err:  # noqa: BLE001
        assert "UnknownTimeZoneError" in str(err) or "Fix:" in str(err)
    else:
        assert typed == {"t": T_MS, "n": T_MS}
        assert pyramid == {"t": T_MS, "n": T_MS}


def test_light_st_asmvt_passes_the_json_itself(spark, session_zone):
    """The grouped-aggregate form the benches and the registry call sends the same ``attrs_json`` as the Python API."""
    from databricks.labs.gbx.pyvx import functions as pyvx

    session_zone("America/New_York")
    df = spark.sql(
        f"SELECT X'{POINT_HEX}' AS geom, named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00') AS attrs"
    )
    row = df.agg(pyvx._light_st_asmvt("geom", "attrs", "layer").alias("b")).collect()[0]
    props = mapbox_vector_tile.decode(bytes(row["b"]))["layer"]["features"][0]
    assert props["properties"] == {"t": T_MS, "n": T_MS}
