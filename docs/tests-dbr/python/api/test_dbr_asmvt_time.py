"""Vector tile time properties on Databricks: ``gbx_st_asmvt`` and ``gbx_st_asmvt_pyramid`` write a TIMESTAMP as epoch
milliseconds under any session time zone.

Each test sets the session time zone, runs both functions over one struct (TIMESTAMP, TIMESTAMP_NTZ, DATE) and decodes
the tile. A runtime that cannot give the instant must refuse, so no test accepts a shifted number. Two lines go to the
run output for the record: the runtime, and the ``spark.sql.session.timeZone`` task property a worker sees (the aggregate
reads the session zone from it).
"""

import pytest

pytestmark = [pytest.mark.databricks]

POINT = "X'010100000000000000000000000000000000000000'"  # POINT (0 0) as WKB
T_MS = 1772953200000  # 2026-03-08T07:00:00Z
D_MS = 1772928000000  # 2026-03-08, as a UTC date
STRUCT = (
    "named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z', "
    "'n', TIMESTAMP_NTZ'2026-03-08 07:00:00', 'd', DATE'2026-03-08')"
)
ZONES = ["America/New_York", "+01:00"]


_INSTANTS = [1768435200, 1784073600]  # 2026-01-15 and 2026-07-15, UTC


def _offset_s(zone, ts):
    """The UTC offset of a zone at an instant, in seconds."""
    import datetime

    return int(datetime.datetime.fromtimestamp(ts, zone).utcoffset().total_seconds())


def _default_zone_seen(spark, session_zone):
    """What one worker task sees BEFORE any test sets the conf: the task property, the zone name and the UTC offsets
    of the worker's own clock."""
    import pandas as pd
    from pyspark.sql.functions import pandas_udf

    @pandas_udf("string")
    def seen(x: pd.Series) -> pd.Series:
        import datetime
        import json
        import time

        from pyspark import TaskContext

        tc = TaskContext.get()
        prop = None if tc is None else tc.getLocalProperty("spark.sql.session.timeZone")
        offs = [int(datetime.datetime.fromtimestamp(t).astimezone().utcoffset().total_seconds()) for t in (1768435200, 1784073600)]
        return pd.Series([json.dumps({"property": prop, "tzname": list(time.tzname), "offsets": offs})] * len(x))

    import json

    return json.loads(spark.range(1).select(seen("id").alias("z")).collect()[0]["z"])


def _say(request, line):
    """Write a line to the run's output (pytest hides print on a pass)."""
    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    if reporter is not None:
        reporter.write_line(line)
    else:
        print(line)


@pytest.fixture(scope="module")
def vt(request, spark):
    """The session with every function registered; the time zone is put back after the module."""
    import os

    import mapbox_vector_tile

    from databricks.labs.gbx import register

    register(spark)
    before = spark.conf.get("spark.sql.session.timeZone")
    seen = _default_zone_seen(spark, before)
    _say(
        request,
        "ASMVT-TIME runtime {} spark {} session zone {}".format(
            os.environ.get("DATABRICKS_RUNTIME_VERSION", "serverless/unknown"), spark.version, before
        ),
    )
    _say(
        request,
        "ASMVT-TIME default zone: session {!r}, task property {!r}, worker tzname {!r}, "
        "worker offsets (Jan, Jul) {}".format(before, seen["property"], seen["tzname"], seen["offsets"]),
    )
    # What the code needs. With the property present it is the session zone. With it absent the code falls back to the
    # worker's own zone, which must then be the session's default zone: the same UTC offset at both instants.
    from databricks.labs.gbx.pyvx._props import zone_from_id

    want = [_offset_s(zone_from_id(before), t) for t in _INSTANTS]
    if seen["property"] is None:
        assert seen["offsets"] == want, "no task property and the worker zone is not the session's default: " + repr(seen)
    else:
        assert [_offset_s(zone_from_id(seen["property"]), t) for t in _INSTANTS] == want, repr(seen)

    def props(blob):
        layer = next(iter(mapbox_vector_tile.decode(bytes(blob)).values()))
        return layer["features"][0]["properties"]

    yield type("VT", (), {"spark": spark, "props": staticmethod(props)})
    spark.conf.set("spark.sql.session.timeZone", before)


def _zone(vt, name):
    vt.spark.conf.set("spark.sql.session.timeZone", name)


@pytest.mark.parametrize("zone", ZONES)
def test_the_aggregate_with_the_type_is_exact(vt, zone):
    _zone(vt, zone)
    blob = vt.spark.sql(
        f"SELECT gbx_st_asmvt(geom, attrs, 'layer', typeof(attrs)) AS b "
        f"FROM (SELECT {POINT} AS geom, {STRUCT} AS attrs)"
    ).collect()[0]["b"]
    assert vt.props(blob) == {"t": T_MS, "n": T_MS, "d": D_MS}


@pytest.mark.parametrize("zone", ZONES)
def test_the_pyramid_is_exact(vt, zone):
    _zone(vt, zone)
    row = vt.spark.sql(
        f"SELECT z, mvt_bytes FROM gbx_st_asmvt_pyramid({POINT}, {STRUCT}, 0, 0)"
    ).collect()[0]
    assert vt.props(row["mvt_bytes"]) == {"t": T_MS, "n": T_MS, "d": D_MS}


def test_a_timestamp_ntz_does_not_shift_with_the_session_zone(vt):
    values = set()
    for zone in ["UTC", *ZONES]:
        _zone(vt, zone)
        blob = vt.spark.sql(
            "SELECT gbx_st_asmvt(geom, attrs, 'layer', typeof(attrs)) AS b "
            f"FROM (SELECT {POINT} AS geom, named_struct('n', TIMESTAMP_NTZ'2026-03-08 07:00:00') AS attrs)"
        ).collect()[0]["b"]
        values.add(vt.props(blob)["n"])
    assert values == {T_MS}


def test_three_arguments_in_a_non_utc_zone_are_refused(vt):
    _zone(vt, "America/New_York")
    with pytest.raises(Exception) as err:
        vt.spark.sql(
            f"SELECT gbx_st_asmvt(geom, attrs, 'layer') AS b "
            f"FROM (SELECT {POINT} AS geom, named_struct('t', TIMESTAMP'2026-03-08 07:00:00Z') AS attrs)"
        ).collect()
    assert "Fix: pass typeof(attrs) as the 4th argument" in str(err.value)


def test_three_arguments_in_a_utc_zone_are_exact(vt):
    _zone(vt, "UTC")
    blob = vt.spark.sql(
        f"SELECT gbx_st_asmvt(geom, attrs, 'layer') AS b "
        f"FROM (SELECT {POINT} AS geom, {STRUCT} AS attrs)"
    ).collect()[0]["b"]
    assert vt.props(blob) == {"t": T_MS, "n": T_MS, "d": D_MS}


def test_the_pyramid_table_function_with_analyze_plans(vt):
    """The pyramid reads its attrs field types in ``analyze``: registering it and planning a query must work on this
    runtime (the tile schema comes from ``analyze``, not from a declared return type)."""
    _zone(vt, "UTC")
    df = vt.spark.sql(
        f"SELECT z, x, y, mvt_bytes FROM gbx_st_asmvt_pyramid({POINT}, {STRUCT}, 0, 1)"
    )
    assert [f.name for f in df.schema.fields] == ["z", "x", "y", "mvt_bytes"]
    assert df.count() == 1 + 1  # z0: one tile; z1: the tile holding POINT (0 0)


def test_the_session_zone_task_property_is_what_the_session_set(vt):
    """The aggregate takes the session zone from the task's local properties: a zone the session sets reaches it.
    (What a worker sees before anything is set is checked in the module fixture.)"""
    import pandas as pd
    from pyspark.sql.functions import pandas_udf

    @pandas_udf("string")
    def zone_seen(x: pd.Series) -> pd.Series:
        from pyspark import TaskContext

        tc = TaskContext.get()
        value = None if tc is None else tc.getLocalProperty("spark.sql.session.timeZone")
        return pd.Series([str(value)] * len(x))

    def seen():
        return vt.spark.range(1).select(zone_seen("id").alias("z")).collect()[0]["z"]

    _zone(vt, "America/New_York")
    assert seen() == "America/New_York"
    _zone(vt, "+01:00")
    assert seen() == "+01:00"
