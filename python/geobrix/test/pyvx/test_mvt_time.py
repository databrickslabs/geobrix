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


def test_aggregate_with_attrs_type_is_exact_in_a_non_utc_session(spark, session_zone):
    session_zone("America/New_York")
    got = _agg_props(
        spark,
        "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00', 'd', DATE'2026-03-08', 's', 'x')",
        ", typeof(attrs)",
    )
    assert got == {"t": T_MS, "n": T_MS, "d": 1772928000000, "s": "x"}


def test_aggregate_python_api_passes_the_type_itself(spark, session_zone):
    from databricks.labs.gbx.vectorx import functions as vx

    session_zone("America/New_York")
    df = spark.sql(
        f"SELECT X'{POINT_HEX}' AS geom, named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00') AS attrs"
    )
    row = df.agg(vx.st_asmvt("geom", "attrs", "layer").alias("b")).collect()[0]
    props = mapbox_vector_tile.decode(bytes(row["b"]))["layer"]["features"][0]
    assert props["properties"] == {"t": T_MS, "n": T_MS}


def test_aggregate_without_attrs_type_refuses_a_time_in_a_non_utc_session(
    spark, session_zone
):
    session_zone("America/New_York")
    for value in (
        "TIMESTAMP'2026-03-08 07:00:00Z'",
        "TIMESTAMP_NTZ'2026-03-08 07:00:00'",
    ):
        with pytest.raises(Exception) as err:
            _agg_props(spark, f"named_struct('t', {value})")
        text = str(err.value)
        assert "gbx_st_asmvt" in text
        assert "Fix: pass typeof(attrs) as the 4th argument" in text
        assert "the Python API does it for you" in text
        assert "use a UTC session" in text


def test_aggregate_without_attrs_type_is_exact_with_a_date_in_a_non_utc_session(
    spark, session_zone
):
    session_zone("America/New_York")
    assert _agg_props(spark, "named_struct('d', DATE'2026-03-08', 'i', 3)") == {
        "d": 1772928000000,
        "i": 3,
    }


def test_aggregate_ambiguous_wall_clock_is_refused(spark, session_zone):
    """2026-11-01 05:30Z is 01:30 EDT, a wall clock New York shows twice: the pandas path lost which one."""
    session_zone("America/New_York")
    with pytest.raises(Exception) as err:
        _agg_props(
            spark,
            "named_struct('t', TIMESTAMP'2026-11-01 05:30:00Z')",
            ", typeof(attrs)",
        )
    text = str(err.value)
    assert "gbx_st_asmvt" in text
    assert "Fix: use a UTC session or pass unix_millis(t)" in text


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


def _pyramid_handler(fields, transport="pickle"):
    """The pyramid UDTF handler as the engine builds it: analyze() over the attrs struct, then __init__(result)."""
    from pyspark.sql.types import BinaryType, StructType
    from pyspark.sql.udtf import AnalyzeArgument

    from databricks.labs.gbx.pyvx.functions import _AsMvtPyramidUDTF

    # the Arrow form builds its own handler class (it knows the transport loses ``fold``)
    cls = _AsMvtPyramidUDTF.form(transport).func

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


# --- the fall-back hour: a wall clock a zone shows twice -------------------------------------------------------------
# New York goes back on 2026-11-01: 05:30Z is 01:30 EDT, 06:30Z is 01:30 EST (the same wall clock), 07:30Z is 02:30 EST.
FALL_FIRST, FALL_SECOND, FALL_AFTER = 1793511000000, 1793514600000, 1793518200000


def _pickled_value(epoch_ms):
    """A TIMESTAMP as the pickled worker builds it: ``fromInternal`` (``fromtimestamp``) in the worker zone."""
    from pyspark.sql.types import TimestampType

    return TimestampType().fromInternal(epoch_ms * 1000)


def _timestamp_handler(transport="pickle"):
    from pyspark.sql.types import StructField, TimestampType

    return _pyramid_handler([StructField("t", TimestampType())], transport)


def test_arrow_path_refuses_a_wall_clock_the_zone_shows_twice(worker_zone):
    import pandas as pd

    worker_zone("America/New_York")
    handler = _timestamp_handler()
    with pytest.raises(ValueError) as err:
        _tile_property(handler, {"t": pd.Timestamp("2026-11-01 01:30:00")}, "t")
    assert "gbx_st_asmvt_pyramid" in str(err.value)
    assert "Fix: use a UTC session or pass unix_millis(t)" in str(err.value)


def test_arrow_path_reads_the_hour_after_the_repeat_exactly(worker_zone):
    import pandas as pd

    worker_zone("America/New_York")
    handler = _timestamp_handler()
    got = _tile_property(handler, {"t": pd.Timestamp("2026-11-01 02:30:00")}, "t")
    assert got == FALL_AFTER


def test_pickled_path_keeps_both_passes_of_the_repeated_hour(worker_zone):
    """``fromtimestamp`` sets ``fold`` for the second pass, so the pickled path loses nothing and is read exactly."""
    worker_zone("America/New_York")
    handler = _timestamp_handler()
    first, second = _pickled_value(FALL_FIRST), _pickled_value(FALL_SECOND)
    assert (first.fold, second.fold) == (0, 1)
    assert _tile_property(handler, {"t": first}, "t") == FALL_FIRST
    assert _tile_property(handler, {"t": second}, "t") == FALL_SECOND
    assert _tile_property(handler, {"t": _pickled_value(FALL_AFTER)}, "t") == FALL_AFTER


@pytest.mark.parametrize("path", ["arrow", "pickled"])
def test_a_fixed_offset_zone_is_never_refused(worker_zone, path):
    import pandas as pd

    worker_zone("Asia/Kolkata")
    handler = _timestamp_handler()
    value = (
        pd.Timestamp("2026-03-08 12:30:00") if path == "arrow" else _pickled_value(T_MS)
    )
    assert _tile_property(handler, {"t": value}, "t") == T_MS


def test_fall_back_hour_end_to_end(tmp_path):
    """A real worker (zone New York, session zone New York): the pickled form reads both passes of the repeated
    hour exactly; the Arrow form refuses the repeated wall clock and reads the hour after it exactly.
    """
    script = tmp_path / "e2e_fall_back.py"
    script.write_text(textwrap.dedent(f"""
            import mapbox_vector_tile
            from pyspark.sql import SparkSession, functions as F
            from databricks.labs.gbx import manager
            from databricks.labs.gbx.pyvx.functions import _AsMvtPyramidUDTF

            spark = (
                SparkSession.builder.master("local[1]").appName("fall-back-e2e")
                .config("spark.sql.session.timeZone", "America/New_York")
                .config("spark.sql.shuffle.partitions", "1").getOrCreate()
            )
            manager.register(spark)
            for label in ("pickle", "arrow"):
                for text in ("2026-11-01 05:30:00Z", "2026-11-01 06:30:00Z", "2026-11-01 07:30:00Z"):
                    attrs = F.struct(F.expr("TIMESTAMP'" + text + "'").alias("t"))
                    try:
                        got = _AsMvtPyramidUDTF.form(label)(
                            F.expr("X'{POINT_HEX}'"), attrs, F.lit(0), F.lit(0)
                        ).collect()[0]
                        layer = next(iter(mapbox_vector_tile.decode(bytes(got["mvt_bytes"])).values()))
                        print("RESULT", label, text, layer["features"][0]["properties"]["t"])
                    except Exception as e:
                        print("RESULT", label, text, "REFUSED" if "shows twice" in str(e) and "unix_millis(t)" in str(e) else "ERROR " + str(e)[-300:])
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
        f"RESULT pickle 2026-11-01 05:30:00Z {FALL_FIRST}",
        f"RESULT pickle 2026-11-01 06:30:00Z {FALL_SECOND}",
        f"RESULT pickle 2026-11-01 07:30:00Z {FALL_AFTER}",
        "RESULT arrow 2026-11-01 05:30:00Z REFUSED",
        "RESULT arrow 2026-11-01 06:30:00Z REFUSED",
        f"RESULT arrow 2026-11-01 07:30:00Z {FALL_AFTER}",
    ], out.stderr[-1500:]


# --- typeof(attrs) with names that hold ':' ',' ' ' '<' '>' ----------------------------------------------------------
ODD_TYPE = (
    "struct<a:b:timestamp,c,d:timestamp_ntz,e f:int,g<h>:string,"
    "n:struct<x:y:timestamp,z:int>,q:ts:string>"
)
ODD_KEYS = ("a:b", "c,d", "e f", "g<h>", "n", "q:ts")


def test_type_text_is_read_against_the_field_names():
    from databricks.labs.gbx.pyvx._props import timestamp_field_names

    assert timestamp_field_names(ODD_TYPE, ODD_KEYS) == ("a:b",)
    # a nested struct's own TIMESTAMP is not a top-level field
    assert timestamp_field_names("struct<n:struct<t:timestamp>>", ("n",)) == ()
    assert timestamp_field_names("struct<t:timestamp,u:timestamp_ntz>", ("t", "u")) == (
        "t",
    )
    assert timestamp_field_names("struct<d:decimal(10,2),t:timestamp>", ("d", "t")) == (
        "t",
    )
    assert timestamp_field_names("int", ("t",)) is None
    assert timestamp_field_names(None, ("t",)) is None


def test_type_text_that_fits_two_ways_is_refused():
    """A nested struct that repeats the outer names in order: the text reads as TIMESTAMP ``b`` or as none."""
    from databricks.labs.gbx.pyvx._props import timestamp_field_names

    text = "struct<a:struct<q:int,b:timestamp,c:int>,b:int,c:string>"
    with pytest.raises(ValueError) as err:
        timestamp_field_names(text, ("a", "b", "c"))
    assert "gbx_st_asmvt" in str(err.value)
    assert "Fix: rename the field, or pass unix_millis(t) in the struct" in str(
        err.value
    )


def test_aggregate_reads_odd_field_names_exactly(spark, session_zone):
    session_zone("America/New_York")
    got = _agg_props(
        spark,
        "named_struct('a:b', TIMESTAMP'2026-03-08 07:00:00Z', "
        "'c,d', TIMESTAMP_NTZ'2026-03-08 07:00:00', 'e f', 1, 'g<h>', 'x', "
        "'n', named_struct('x:y', TIMESTAMP'2026-03-08 07:00:00Z', 'z', 2), 'q:ts', 'timestamp,x')",
        ", typeof(attrs)",
    )
    assert got["a:b"] == T_MS
    assert got["c,d"] == T_MS
    assert (got["e f"], got["g<h>"], got["q:ts"]) == (1, "x", "timestamp,x")
    assert "n" in got  # a nested struct is written as text, as before


def test_arrow_transport_refuses_a_naive_datetime_in_the_repeated_hour(worker_zone):
    """Spark 4.2's Arrow UDTF hands a plain naive datetime with ``fold`` always 0, so the second pass is not told
    from the first: refused. The same value on the pickled transport (``fold`` kept) is read as it stands.
    """
    worker_zone("America/New_York")
    wall = dt.datetime(2026, 11, 1, 1, 30)
    with pytest.raises(ValueError) as err:
        _tile_property(_timestamp_handler("arrow"), {"t": wall}, "t")
    # the worker's own zone cannot be set to UTC from a session, so only unix_millis(t) is offered
    assert "Fix: pass unix_millis(t)" in str(err.value)
    assert "UTC session" not in str(err.value)
    assert _tile_property(_timestamp_handler("pickle"), {"t": wall}, "t") == FALL_FIRST
    later = dt.datetime(2026, 11, 1, 2, 30)
    assert _tile_property(_timestamp_handler("arrow"), {"t": later}, "t") == FALL_AFTER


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
    for types in ("struct<t:timestamp>", None):
        with pytest.raises(ValueError) as err:
            aggregate_times({"t": pd.Timestamp("2026-03-08 07:00:00")}, types)
        assert "Fix: set spark.sql.session.timeZone" in str(err.value)


def _both_functions_in(spark, zone):
    """``(aggregate props with the type, the 3-argument error text, pyramid props on the Arrow form)``."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.pyvx.functions import _AsMvtPyramidUDTF

    spark.conf.set("spark.sql.session.timeZone", zone)
    # the aggregate, with the type
    typed = _agg_props(
        spark,
        "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', 'n', TIMESTAMP_NTZ'2026-03-08 07:00:00')",
        ", typeof(attrs)",
    )
    # the aggregate without the type: a non-UTC offset is refused, not shifted
    with pytest.raises(Exception) as err:
        _agg_props(spark, "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z')")
    # the pyramid on the Arrow form, which reads the session zone
    attrs = F.struct(
        F.expr("TIMESTAMP'2026-03-08 07:00:00Z'").alias("t"),
        F.expr("TIMESTAMP_NTZ'2026-03-08 07:00:00'").alias("n"),
    )
    row = _AsMvtPyramidUDTF.form("arrow")(
        F.expr(f"X'{POINT_HEX}'"), attrs, F.lit(0), F.lit(0)
    ).collect()[0]
    layer = next(iter(mapbox_vector_tile.decode(bytes(row["mvt_bytes"])).values()))
    return typed, str(err.value), layer["features"][0]["properties"]


@pytest.mark.parametrize("zone", ["+01:00", "-08:00", "+05:30"])
def test_an_offset_session_zone_is_exact_on_both_functions(spark, session_zone, zone):
    session_zone(zone)
    typed, refusal, pyramid = _both_functions_in(spark, zone)
    assert typed == {"t": T_MS, "n": T_MS}
    assert "Fix: pass typeof(attrs) as the 4th argument" in refusal
    assert pyramid == {"t": T_MS, "n": T_MS}


@pytest.mark.parametrize("zone", ["-08", "GMT-8", "UTC+05:30"])
def test_an_offset_zone_pyspark_cannot_convert_fails_loudly_never_shifted(
    spark, session_zone, zone
):
    """Spark accepts these IDs, but PySpark's own Arrow-to-pandas conversion (pytz) does not know them on 4.0: the
    call fails before this code runs. Where it does not fail, the answer is exact."""
    session_zone(zone)
    try:
        typed, _, pyramid = _both_functions_in(spark, zone)
    except Exception as err:  # noqa: BLE001
        assert "UnknownTimeZoneError" in str(err) or "Fix:" in str(err)
    else:
        assert typed == {"t": T_MS, "n": T_MS}
        assert pyramid == {"t": T_MS, "n": T_MS}
