"""Vector tile time properties on Databricks: ``gbx_st_asmvt`` and ``gbx_st_asmvt_pyramid`` write a TIMESTAMP as epoch
milliseconds under any session time zone.

Each test sets the session time zone, runs both functions over one struct (TIMESTAMP, TIMESTAMP_NTZ, DATE) and decodes
the tile. With ``to_json(attrs)`` as the 4th argument the aggregate is exact, including both passes of the hour a clock
goes back; without it the aggregate reads a local time as Spark does. Two lines go to the run output for the record: the
runtime, and the ``spark.sql.session.timeZone`` task property a worker sees (the aggregate reads the session zone from it).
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
    vt_seen = seen

    def props(blob):
        layer = next(iter(mapbox_vector_tile.decode(bytes(blob)).values()))
        return layer["features"][0]["properties"]

    yield type("VT", (), {"spark": spark, "props": staticmethod(props), "seen": vt_seen, "default": before})
    spark.conf.set("spark.sql.session.timeZone", before)


def _zone(vt, name):
    vt.spark.conf.set("spark.sql.session.timeZone", name)


FALL_FIRST, FALL_SECOND, FALL_AFTER = 1793511000000, 1793514600000, 1793518200000  # New York, 2026-11-01
FALL_ROWS = (
    f"(SELECT {POINT} AS geom, named_struct('t', TIMESTAMP'2026-11-01 05:30:00Z', 'i', 1) AS attrs UNION ALL "
    f"SELECT {POINT}, named_struct('t', TIMESTAMP'2026-11-01 06:30:00Z', 'i', 2) UNION ALL "
    f"SELECT {POINT}, named_struct('t', TIMESTAMP'2026-11-01 07:30:00Z', 'i', 3))"
)


def _first_props(blob):
    import mapbox_vector_tile

    layer = next(iter(mapbox_vector_tile.decode(bytes(blob)).values()))
    return layer["features"][0]["properties"]


def _times_by_id(blob):
    import mapbox_vector_tile

    layer = next(iter(mapbox_vector_tile.decode(bytes(blob)).values()))
    return {f["properties"]["i"]: f["properties"]["t"] for f in layer["features"]}


@pytest.mark.parametrize("zone", ZONES)
def test_the_aggregate_with_attrs_json_is_exact(vt, zone):
    _zone(vt, zone)
    blob = vt.spark.sql(
        f"SELECT gbx_st_asmvt(geom, attrs, 'layer', to_json(attrs)) AS b "
        f"FROM (SELECT {POINT} AS geom, {STRUCT} AS attrs)"
    ).collect()[0]["b"]
    assert vt.props(blob) == {"t": T_MS, "n": T_MS, "d": D_MS}


@pytest.mark.parametrize("zone", ZONES)
def test_the_python_api_passes_the_json_and_is_exact(vt, zone):
    from databricks.labs.gbx.vectorx import functions as vx

    _zone(vt, zone)
    df = vt.spark.sql(f"SELECT {POINT} AS geom, {STRUCT} AS attrs")
    blob = df.agg(vx.st_asmvt("geom", "attrs", "layer").alias("b")).collect()[0]["b"]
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
            "SELECT gbx_st_asmvt(geom, attrs, 'layer', to_json(attrs)) AS b "
            f"FROM (SELECT {POINT} AS geom, named_struct('n', TIMESTAMP_NTZ'2026-03-08 07:00:00') AS attrs)"
        ).collect()[0]["b"]
        values.add(vt.props(blob)["n"])
    assert values == {T_MS}


def test_both_passes_of_the_repeated_hour_are_kept_by_the_aggregate(vt):
    """New York goes back on 2026-11-01: 05:30Z and 06:30Z are both 01:30 on the clock. Both keep their own instant."""
    _zone(vt, "America/New_York")
    sql = vt.spark.sql(
        f"SELECT gbx_st_asmvt(geom, attrs, 'layer', to_json(attrs)) AS b FROM {FALL_ROWS}"
    ).collect()[0]["b"]
    assert _times_by_id(sql) == {1: FALL_FIRST, 2: FALL_SECOND, 3: FALL_AFTER}
    from databricks.labs.gbx.vectorx import functions as vx

    api = (
        vt.spark.sql(f"SELECT * FROM {FALL_ROWS}")
        .agg(vx.st_asmvt("geom", "attrs", "layer").alias("b"))
        .collect()[0]["b"]
    )
    assert _times_by_id(api) == {1: FALL_FIRST, 2: FALL_SECOND, 3: FALL_AFTER}


def test_both_passes_of_the_repeated_hour_are_kept_by_the_pyramid(vt):
    _zone(vt, "America/New_York")
    rows = vt.spark.sql(
        f"SELECT attrs.i AS i, p.mvt_bytes AS b FROM {FALL_ROWS} AS f, "
        "LATERAL gbx_st_asmvt_pyramid(f.geom, f.attrs, 0, 0) AS p"
    ).collect()
    got = {r["i"]: _first_props(r["b"])["t"] for r in rows}
    assert got == {1: FALL_FIRST, 2: FALL_SECOND, 3: FALL_AFTER}


def test_three_arguments_read_a_local_time_as_spark_does(vt):
    """Without ``to_json(attrs)`` a time arrives as a local wall clock. It is read in the session zone as Spark reads one:
    the earlier offset of a repeated hour, a TIMESTAMP_NTZ in the session zone. Nothing is refused."""
    _zone(vt, "America/New_York")
    # both passes of the repeated hour read as the earlier one
    for text in ("2026-11-01 05:30:00Z", "2026-11-01 06:30:00Z"):
        blob = vt.spark.sql(
            f"SELECT gbx_st_asmvt(geom, attrs, 'layer') AS b "
            f"FROM (SELECT {POINT} AS geom, named_struct('t', TIMESTAMP'{text}', 'i', 1) AS attrs)"
        ).collect()[0]["b"]
        assert _times_by_id(blob) == {1: FALL_FIRST}, text
    # a TIMESTAMP_NTZ is the session zone's wall clock: what Spark's own CAST gives
    for wall in ("2026-03-08 07:00:00", "2026-11-01 01:30:00", "2026-03-08 02:30:00"):
        want = vt.spark.sql(f"SELECT unix_millis(CAST(TIMESTAMP_NTZ'{wall}' AS TIMESTAMP)) AS ms").collect()[0]["ms"]
        blob = vt.spark.sql(
            f"SELECT gbx_st_asmvt(geom, attrs, 'layer') AS b "
            f"FROM (SELECT {POINT} AS geom, named_struct('n', TIMESTAMP_NTZ'{wall}') AS attrs)"
        ).collect()[0]["b"]
        assert vt.props(blob) == {"n": want}, wall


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


def test_the_default_zone_a_worker_sees_is_the_sessions(vt):
    """Read before any test set the conf (module fixture). With the task property present it is the session zone; with
    it absent a worker reads times in its own zone, which must then be the session's default zone (the same UTC offsets).
    A cluster whose conf sets the zone, or a Serverless session that sets it, carries the property."""
    from databricks.labs.gbx.pyvx._props import zone_from_id

    seen = vt.seen
    zone = zone_from_id(seen["property"] if seen["property"] is not None else vt.default)
    want = [_offset_s(zone, t) for t in _INSTANTS]
    if seen["property"] is None:
        assert seen["offsets"] == want, repr(seen)
    else:
        assert [_offset_s(zone_from_id(vt.default), t) for t in _INSTANTS] == want, repr(seen)


def test_the_session_zone_task_property_is_what_the_session_set(vt):
    """The aggregate takes the session zone from the task's local properties: a zone the session sets reaches it."""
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
