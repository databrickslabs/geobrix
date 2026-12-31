"""gbx_tiles_time_token: the SQL body (L0, and UC through run_sql_kernels) and the Python level agree with
tiles._time.token, and the documented call for a TIMESTAMP column is exact in every session time zone.
"""

import datetime as dt
import random
import re

import pytest

from databricks.labs.gbx import manager
from databricks.labs.gbx.tiles import _time as T

pytestmark = pytest.mark.delta

UTC = dt.timezone.utc
NAME = "gbx_tiles_time_token"
LEVELS = {"L0": ("L0", "-"), "L3": ("L3", "c0")}
PERIODS = ["P1Y", "P1M", "P3M", "P1D", "P7D", "PT1H", "PT6H", "PT15M", "PT1S", "PT0.25S", "PT0.000001S",
           " PT1H ", "P1W", "year", "month", "day", "hour", "minute", "second", "millisecond", "microsecond"]  # fmt: skip
#: The documented call for a TIMESTAMP column named ``t``: the UTC wall clock of the instant, with no session time zone.
UTC_WALL = (
    "timestampadd(MICROSECOND, unix_micros({t}), TIMESTAMP_NTZ'1970-01-01 00:00:00')"
)


def _level(spark, level):
    manager.register(spark, only=[NAME], _levels={NAME: LEVELS[level]})


def _sql(spark, level, value, period, zone=None):
    _level(spark, level)
    lit = f"TIMESTAMP_NTZ'{value.isoformat(sep=' ', timespec='microseconds')}'"
    z = "" if zone is None else f", '{zone}'"
    return spark.sql(f"SELECT {NAME}({lit}, '{period}'{z}) AS t").first()["t"]


def _refusal(spark, level, value, period, zone=None):
    """The text of the refusal a call raises: from `gbx_tiles_time_token:` to the end of its `Fix:` sentence."""
    with pytest.raises(Exception) as err:
        _sql(spark, level, value, period, zone)
    found = re.findall(
        r"gbx_tiles_time_token: [^\n{]*?Fix: [^\n]*?(?= SQLSTATE|\n|$)", str(err.value)
    )
    assert found, str(err.value)[:500]
    return found[0]


@pytest.fixture
def session_zone(spark):
    """``set(zone)`` sets spark.sql.session.timeZone for one test and puts the old one back."""
    key = "spark.sql.session.timeZone"
    before = spark.conf.get(key)
    yield lambda zone: spark.conf.set(key, zone)
    spark.conf.set(key, before)


@pytest.mark.parametrize("level", ["L0", "L3"])
def test_levels_agree_with_python(spark, level):
    rng = random.Random(7)
    for _ in range(60):
        v = dt.datetime(rng.randint(1, 2100), rng.randint(1, 12), rng.randint(1, 28), rng.randint(0, 23),
                        rng.randint(0, 59), rng.randint(0, 59), rng.choice([0, 250000, 123456, 999999, 1000]))  # fmt: skip
        p = rng.choice(PERIODS)
        assert _sql(spark, level, v, p) == T.token(v.replace(tzinfo=UTC), p), (v, p)
        assert _sql(spark, level, v, p, "local") == T.token(v, p), (v, p)


@pytest.mark.parametrize("level", ["L0", "L3"])
def test_refusals_and_nulls(spark, level):
    v = dt.datetime(2026, 6, 1, 12)
    for bad, msg in (
        ("1H", "ISO 8601"),
        ("P1MT1H", "mixes"),
        ("PT0S", "zero"),
        ("PT", "ISO 8601"),
        ("hour ", "ISO 8601"),
    ):
        with pytest.raises(Exception, match=f"{msg}.*Fix:"):
            _sql(spark, level, v, bad)
    with pytest.raises(Exception, match="zone.*Fix:"):
        _sql(spark, level, v, "PT1H", "Europe/Paris")
    _level(spark, level)
    for call in (
        "CAST(NULL AS TIMESTAMP_NTZ), 'PT1H'",
        "TIMESTAMP_NTZ'2026-06-01 12:00:00', CAST(NULL AS STRING)",
    ):
        assert spark.sql(f"SELECT {NAME}({call}) AS t").first()["t"] is None
    # a NULL zone is the default, UTC
    got = spark.sql(
        f"SELECT {NAME}(TIMESTAMP_NTZ'2026-06-01 12:00:00', 'PT1H', CAST(NULL AS STRING)) AS t"
    ).first()["t"]
    assert got == "20260601T12Z"


@pytest.mark.parametrize("level", ["L0", "L3"])
def test_a_date_column_is_a_local_wall_clock(spark, level):
    _level(spark, level)
    got = spark.sql(f"SELECT {NAME}(DATE'2026-06-01', 'P1D', 'local') AS t").first()[
        "t"
    ]
    assert got == "20260601"


@pytest.mark.parametrize("level", ["L0", "L3"])
@pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Kolkata"])
def test_timestamp_column_through_the_documented_call_is_exact(
    spark, session_zone, level, zone
):
    """UTC_WALL(t) is zone-free: every instant, also those of the repeated and skipped hours of a DST zone, keeps its UTC hour."""
    session_zone(zone)
    _level(spark, level)
    base = dt.datetime(
        2026, 11, 1, 4, tzinfo=UTC
    )  # a day of New York's fall-back, in 10-minute steps
    instants = [base + dt.timedelta(minutes=10 * i) for i in range(30)]
    instants += [
        dt.datetime(2026, 3, 8, 6, tzinfo=UTC) + dt.timedelta(minutes=10 * i)
        for i in range(12)
    ]  # spring forward
    rows = ", ".join(f"timestamp_micros({T.micros(i)})" for i in instants)
    wall = UTC_WALL.format(t="t")
    got = [r["tok"] for r in spark.sql(
        f"SELECT {NAME}({wall}, 'PT1H') AS tok FROM (SELECT explode(array({rows})) AS t)"  # noqa: S608
    ).collect()]  # fmt: skip
    assert got == [T.token(i, "PT1H") for i in instants]


@pytest.mark.parametrize("level", ["L0", "L3"])
def test_the_fall_back_hour_and_the_spring_forward_hour_in_a_new_york_session(
    spark, session_zone, level
):
    session_zone("America/New_York")
    _level(spark, level)

    def token(utc_text, period="PT1H"):
        wall = UTC_WALL.format(t=f"TIMESTAMP'{utc_text}'")
        return spark.sql(f"SELECT {NAME}({wall}, '{period}') AS t").first()["t"]

    # 05:30Z and 06:30Z are both 01:30 on the New York wall clock; the call keeps them apart
    assert token("2026-11-01 05:30:00Z") == "20261101T05Z"
    assert token("2026-11-01 06:30:00Z") == "20261101T06Z"
    # 07:00Z is 03:00 EDT, the first instant after the skipped 02:00 hour
    assert token("2026-03-08 07:00:00Z") == "20260308T07Z"
    assert token("2026-03-08 06:59:59Z") == "20260308T06Z"
    assert token("2026-11-01 05:30:00Z", "P1D") == "20261101"


@pytest.mark.parametrize("level", ["L0", "L3"])
@pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Kolkata"])
def test_a_timestamp_passed_directly_is_its_utc_wall_clock(
    spark, session_zone, level, zone
):
    """A bare TIMESTAMP is its UTC wall clock whatever the zone the function was registered in or is called in. The two
    instants of New York's repeated hour stay apart, and registering leaves the session's own zone as it was.
    """
    session_zone(zone)
    _level(spark, level)
    assert (
        spark.conf.get("spark.sql.session.timeZone") == zone
    )  # restored after the CREATE
    ts = "TIMESTAMP'2026-06-01 12:00:00Z'"
    assert spark.sql(f"SELECT {NAME}({ts}, 'PT1H') AS t").first()["t"] == "20260601T12Z"
    pair = "SELECT {n}(t, 'PT1H') AS t FROM VALUES (timestamp_millis(1793511000000)), (timestamp_millis(1793514600000)) AS v(t)"
    assert [r["t"] for r in spark.sql(pair.format(n=NAME)).collect()] == [
        "20261101T05Z",
        "20261101T06Z",
    ]


@pytest.mark.parametrize("level", ["L0", "L3"])
def test_registering_in_new_york_and_calling_in_utc_reads_utc(
    spark, session_zone, level
):
    """Register in New York, call in UTC (and back): the registration zone does not enter. A call-site cast to a
    TIMESTAMP_NTZ is the way to a local wall clock, and it follows the zone of the call.
    """
    session_zone("America/New_York")
    _level(spark, level)
    assert spark.conf.get("spark.sql.session.timeZone") == "America/New_York"
    ts = "TIMESTAMP'2026-06-01 12:00:00Z'"
    session_zone("UTC")
    assert spark.sql(f"SELECT {NAME}({ts}, 'PT1H') AS t").first()["t"] == "20260601T12Z"
    local = f"SELECT {NAME}(CAST({ts} AS TIMESTAMP_NTZ), 'PT1H', 'local') AS t"
    assert spark.sql(local).first()["t"] == "20260601T12"
    session_zone("America/New_York")
    assert spark.sql(f"SELECT {NAME}({ts}, 'PT1H') AS t").first()["t"] == "20260601T12Z"
    assert spark.sql(local).first()["t"] == "20260601T08"


#: (kind, the column's SQL, the period, the zone argument, the tokens): what every level must give for each input type.
PARITY_CASES = [
    ("timestamp", "TIMESTAMP'2026-11-01 05:30:00Z'", "PT1H", "UTC", "20261101T05Z"),
    ("timestamp", "TIMESTAMP'2026-11-01 06:30:00Z'", "PT1H", "UTC", "20261101T06Z"),
    ("timestamp", "TIMESTAMP'2026-03-08 06:59:59Z'", "PT1H", "UTC", "20260308T06Z"),
    ("timestamp_ntz", "TIMESTAMP_NTZ'2026-11-01 01:30:00'", "PT1H", "local", "20261101T01"),
    ("timestamp_ntz", "TIMESTAMP_NTZ'2026-11-01 01:30:00'", "PT1H", "UTC", "20261101T01Z"),
    ("date", "DATE'2026-11-01'", "P1D", "local", "20261101"),
    ("null", "CAST(NULL AS TIMESTAMP)", "PT1H", "UTC", None),
]  # fmt: skip


def _has_arrow_udf():
    import pyspark.sql.functions as F

    return hasattr(F, "arrow_udf")


def _parity_tokens(spark, how, request):
    """The tokens of PARITY_CASES as ``how`` gives them: the SQL name at L0 or at L3 (behind its wrapper), the Python
    API, the Python API with no SQL functions, or the Arrow form registered with none.
    """
    from databricks.labs.gbx.tiles import functions as tx

    got = []
    if how in ("L0", "L3"):
        _level(spark, how)
    elif how == "api":
        manager.register(spark, only=[NAME])
    elif how in ("api-direct", "arrow"):
        request.getfixturevalue("no_sql_functions")
        if how == "arrow":
            from databricks.labs.gbx.tiles import _udfs

            spark.udf.register("gbx_t_parity", _udfs.time_token_udf.for_session(spark))
    for _kind, col, period, zone, _want in PARITY_CASES:
        df = spark.sql(f"SELECT {col} AS c")
        if how in ("L0", "L3"):
            q = f"SELECT {NAME}(c, '{period}', '{zone}') AS tok FROM (SELECT {col} AS c)"  # noqa: S608
            got.append(spark.sql(q).first()["tok"])
        elif how == "arrow":
            q = f"SELECT gbx_t_parity(c, '{period}', '{zone}') AS tok FROM (SELECT {col} AS c)"  # noqa: S608
            got.append(spark.sql(q).first()["tok"])
        else:
            got.append(
                df.select(tx.tiles_time_token("c", period, zone).alias("tok")).first()[
                    "tok"
                ]
            )
    return got


@pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Kolkata"])
@pytest.mark.parametrize("how", ["L0", "L3", "api", "api-direct", "arrow"])
def test_every_level_gives_the_same_tokens_for_each_input_type(
    spark, session_zone, request, how, zone
):
    """The parity table: a TIMESTAMP is its UTC wall clock, a TIMESTAMP_NTZ and a DATE are taken as they stand, a NULL is
    NULL, in every session zone, at every level the Python API and the session name can run.
    """
    if how == "arrow" and not _has_arrow_udf():
        pytest.skip("PySpark 4.0 has no Arrow UDF")
    session_zone(zone)
    assert _parity_tokens(spark, how, request) == [c[4] for c in PARITY_CASES]


def test_the_uc_function_reads_each_argument_once_and_calls_no_sql_function():
    """Two warehouse limits shape the body (probed on a SQL warehouse, DBSQL 2026.49):

    - a SQL function that reads one of its parameters more than once fails inside a top-level
      ``transform(xs, x -> gbx_tiles_time_token(x, 'PT1H'))`` with PHOTON_EXPR_COMPILATION_FAILED, and a helper it calls
      counts too;
    - a persisted SQL function whose body calls a SQL function inside a lambda fails at CREATE
      (MISSING_ATTRIBUTES.RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT), and Spark 4.1 and later refuse such a call
      (UNSUPPORTED_FEATURE.LAMBDA_FUNCTION_WITH_SQL_UDF).

    So the body reads ``value``, ``period`` and ``zone`` once, into an inner ``transform`` over a one-element array (a
    LET), and calls no SQL function at all: it has no helpers.
    """
    from databricks.labs.gbx import manifest
    from databricks.labs.gbx.uc import sqlbody

    body, helpers = sqlbody.l4_source(manifest.load().functions[NAME])
    assert tuple(helpers) == ()
    code = re.sub(
        r"'(?:[^'\\]|\\.)*'", "''", body
    )  # string literals hold the words of the refusals
    assert "gbx_" not in code and "{q}" not in code
    for param in ("value", "period", "zone"):
        reads = re.findall(rf"(?<![\w.]){param}(?!\w)", code)
        assert len(reads) == 1, (param, len(reads))


def test_the_uc_body_gives_the_oracle_rows(spark, tmp_path):
    """The UC leg on the local session: the L4 body as a temporary function with the UC signature (run_sql_kernels)."""
    from databricks.labs.gbx.bench import oracles

    cases = [
        c for c in oracles.TABLES["TILE_SCALAR"] if c.fn == NAME and c.sql is None
    ]  # a recipe needs a warehouse session
    assert len(cases) >= 10
    ran = oracles.run_sql_kernels(spark, cases, tmpdir=str(tmp_path))
    assert len(ran) == len(cases)
    assert [m for _, m in ran if m] == []


BAD_CALLS = [
    ("1H", None),
    ("hour ", None),
    ("PT", None),
    ("P1MT1H", None),
    ("PT0S", None),
    ("PT99999999H", None),  # a number of 8 digits
    ("PT\u0661H", None),  # an Arabic-Indic digit
    ("PT1H", "Europe/Paris"),
]


@pytest.mark.parametrize("period,zone", BAD_CALLS)
def test_both_levels_refuse_with_the_same_words(spark, period, zone):
    """The L0 and L3 refusals are one text, quoting the value the same way, and the writers' own check refuses it too."""
    v = dt.datetime(2026, 6, 1, 12)
    l0, l3 = _refusal(spark, "L0", v, period, zone), _refusal(
        spark, "L3", v, period, zone
    )
    assert l0 == l3 and "Fix: " in l0
    if zone is None:
        with pytest.raises(ValueError, match="Fix:"):
            T.parse_period(period)


@pytest.mark.parametrize("value", ["+10000-01-01 00:00:00", "-0001-06-01 00:00:00"])
def test_a_year_outside_1_to_9999_is_refused_at_both_levels(spark, value):
    """L0 refuses with a Fix. L3 cannot represent the year: Python refuses it before the function runs."""
    _level(spark, "L0")
    with pytest.raises(
        Exception,
        match=r"out of range\. Fix: pass a time from 0001-01-01 to 9999-12-31",
    ):
        spark.sql(f"SELECT {NAME}(TIMESTAMP_NTZ'{value}', 'P1D') AS t").first()
    _level(spark, "L3")
    with pytest.raises(Exception, match="out of range"):
        spark.sql(f"SELECT {NAME}(TIMESTAMP_NTZ'{value}', 'P1D') AS t").first()


@pytest.mark.parametrize("period", ["PT1234567H", "P9999999Y"])
def test_the_largest_numbers_agree(spark, period):
    v = dt.datetime(2026, 6, 1, 12)
    want = T.token(v.replace(tzinfo=UTC), period)
    assert _sql(spark, "L0", v, period) == _sql(spark, "L3", v, period) == want


def test_the_python_api_takes_the_period_and_the_zone_as_plain_strings(spark):
    """`tiles_time_token(col, "PT1H")` reads PT1H as a value, not a column; a Column period still works per row."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.tiles import functions as tx

    manager.register(spark, only=[NAME])
    df = spark.sql(
        "SELECT * FROM VALUES (TIMESTAMP_NTZ'2026-06-01 12:05:00', 'PT1H'), (TIMESTAMP_NTZ'2026-06-01 12:05:00', 'P1D') AS v(t, p)"
    )
    row = (
        df.limit(1)
        .select(
            tx.tiles_time_token("t", "PT1H").alias("utc"),
            tx.tiles_time_token("t", "PT1H", "local").alias("local"),
            tx.tiles_time_token("t", "hour", zone="local").alias("word"),
        )
        .first()
    )
    assert (row["utc"], row["local"], row["word"]) == (
        "20260601T12Z",
        "20260601T12",
        "20260601T12",
    )
    per_row = {
        r["p"]: r["tok"]
        for r in df.select(
            "p", tx.tiles_time_token("t", F.col("p")).alias("tok")
        ).collect()
    }
    assert per_row == {"PT1H": "20260601T12Z", "P1D": "20260601"}


def _caps(sql_functions, arrow=False):
    from databricks.labs.gbx.manager import capabilities as caps_mod

    return caps_mod.Capabilities(
        connect=False,
        serverless=False,
        jar=None,
        jar_reason="no JAR",
        gdal_reason="",
        sql_functions=sql_functions,
        arrow_scalar_udf=arrow,
    )


def _assert_refused_with_the_fix(why):
    assert "SQL functions are unavailable" in why
    for word in ("tiles.functions.tiles_time_token", "gbx.uc.install", "Serverless"):
        assert word in why, why


def test_the_python_level_without_sql_functions_is_the_arrow_form_or_none():
    """Where no SQL function can stand in front, a UDF that cannot see a TIMESTAMP is no level: the client has no Arrow UDF
    (PySpark 4.0), or the server does not run one (before Spark 4.1, or the capability off). The Arrow form is one where
    both have it. The reason names the Python call and the Unity Catalog function.
    """
    from databricks.labs.gbx import manifest
    from databricks.labs.gbx.manager import levels
    from databricks.labs.gbx.tiles import _udfs

    fn = manifest.load().functions[NAME]
    assert levels.select(fn, _caps(True)).level in ("L0", "L3")
    _assert_refused_with_the_fix(levels.available(fn, "L3", _caps(False, arrow=False)))
    with pytest.raises(levels.NoLevelAvailable, match="SQL functions are unavailable"):
        levels.select(fn, _caps(False, arrow=False))
    why = levels.available(fn, "L3", _caps(False, arrow=True))
    if _udfs.NEEDS_SQL_WRAPPER:
        _assert_refused_with_the_fix(why)
    else:
        assert why is None
        assert levels.select(fn, _caps(False, arrow=True)).level == "L3"


@pytest.mark.parametrize(
    "server,switch",
    [("4.0.0", None), ("4.2.0", "0")],
    ids=["older-server", "capability-off"],
)
def test_a_client_with_arrow_udfs_and_a_server_without_them_skips_only_this_name(
    monkeypatch, capsys, server, switch
):
    """Serverless, with a client that has the Arrow UDF (PySpark 4.1+) and a session that does not run it: the name is
    refused before selection, with the manager line naming the Fix, and every other function still registers.
    """
    from databricks.labs.gbx.manager import capabilities
    from databricks.labs.gbx.tiles import _udfs

    from ..manager.connect_stub import ConnectStub

    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.6.0")
    if switch is None:
        monkeypatch.delenv("GBX_CAP_ARROW_SCALAR_UDF", raising=False)
    else:
        monkeypatch.setenv("GBX_CAP_ARROW_SCALAR_UDF", switch)
    monkeypatch.setattr(
        _udfs, "NEEDS_SQL_WRAPPER", False
    )  # the client says it has arrow_udf
    monkeypatch.setattr(capabilities, "_sql_functions", lambda _s: False)
    stub = ConnectStub()
    stub.version = server
    out = manager.register(stub)  # completes: nothing raises at install
    assert capabilities.detect(stub, True).arrow_scalar_udf is False
    assert NAME not in out
    line = next(ln for ln in out.notes if f"{NAME} not registered" in ln)
    for word in ("tiles.functions.tiles_time_token", "gbx.uc.install"):
        assert word in line, line
    assert {"gbx_tile_zxy", "gbx_tile_id", "gbx_pmtiles_agg"} <= set(out)
    assert NAME not in stub.registered


@pytest.fixture
def ansi(spark):
    key = "spark.sql.ansi.enabled"
    before = spark.conf.get(key)
    spark.conf.set(key, "true")
    yield spark
    spark.conf.set(key, before)


@pytest.mark.parametrize("sql_functions", [True, False], ids=["sql-functions", "none"])
def test_a_text_literal_in_an_ansi_session_is_read_as_a_wall_clock(
    request, ansi, sql_functions
):
    """A constant text through the Python API, ANSI on: the TIMESTAMP-only branch is never what refuses it. A good text is
    its wall clock; a bad one gets the TIMESTAMP_NTZ cast's own refusal.
    """
    from pyspark.sql import functions as F

    from databricks.labs.gbx.tiles import functions as tx

    spark = ansi if sql_functions else request.getfixturevalue("no_sql_functions")
    good = spark.range(1).select(
        tx.tiles_time_token(F.lit("2026-11-01 01:30:00"), "PT1H", "local").alias("t")
    )
    assert good.first()["t"] == "20261101T01"
    bad = spark.range(1).select(
        tx.tiles_time_token(F.lit("not a time"), "PT1H", "local").alias("t")
    )
    with pytest.raises(Exception, match="TIMESTAMP_NTZ") as err:
        bad.collect()
    assert '"TIMESTAMP"' not in str(err.value).split("\n")[0]


@pytest.fixture
def no_sql_functions(spark, monkeypatch):
    """The session as Serverless reports it: it cannot create SQL functions. ``ensure`` must never be reached."""
    import dataclasses

    from databricks.labs.gbx import _api
    from databricks.labs.gbx.manager import capabilities

    real = capabilities.detect
    monkeypatch.setattr(capabilities, "_sql_functions", lambda _s: False)
    monkeypatch.setattr(
        capabilities,
        "detect",
        lambda s, need_jvm: dataclasses.replace(real(s, need_jvm), sql_functions=False),
    )

    def refuse(*_a, **_k):
        raise AssertionError(
            "the Python API reached ensure on a session with no SQL functions"
        )

    monkeypatch.setattr(_api, "ensure", refuse)
    yield spark


FALL_BACK_PAIR = ("2026-11-01 05:30:00Z", "2026-11-01 06:30:00Z")


def _python_api_tokens(spark, expr, period="PT1H"):
    from databricks.labs.gbx.tiles import functions as tx

    rows = ", ".join(f"({expr.format(t=repr(x))})" for x in FALL_BACK_PAIR)
    df = spark.sql(f"SELECT * FROM VALUES {rows} AS v(t)")  # noqa: S608
    return [
        r["tok"]
        for r in df.select(tx.tiles_time_token("t", period).alias("tok")).collect()
    ]


@pytest.mark.parametrize("zone", ["UTC", "America/New_York", "Asia/Kolkata"])
def test_python_api_without_sql_functions_keeps_the_fall_back_pair_apart(
    no_sql_functions, session_zone, zone
):
    """A TIMESTAMP column through the Python API on a session with no SQL functions: the UTC wall clock of each instant."""
    session_zone(zone)
    assert _python_api_tokens(no_sql_functions, "TIMESTAMP{t}") == [
        "20261101T05Z",
        "20261101T06Z",
    ]


def test_python_api_without_sql_functions_takes_ntz_date_and_text_as_they_stand(
    no_sql_functions, session_zone
):
    from databricks.labs.gbx.tiles import functions as tx

    session_zone("America/New_York")
    spark = no_sql_functions
    row = (
        spark.sql(
            "SELECT TIMESTAMP_NTZ'2026-11-01 01:30:00' AS ntz, DATE'2026-11-01' AS d, '2026-11-01 01:30:00' AS s, "
            "CAST(NULL AS TIMESTAMP) AS n"
        )
        .select(
            tx.tiles_time_token("ntz", "PT1H", "local").alias("ntz"),
            tx.tiles_time_token("d", "P1D", "local").alias("d"),
            tx.tiles_time_token("s", "PT1H", "local").alias("s"),
            tx.tiles_time_token("n", "PT1H").alias("n"),
        )
        .first()
    )
    assert (row["ntz"], row["d"], row["s"], row["n"]) == (
        "20261101T01",
        "20261101",
        "20261101T01",
        None,
    )


def test_python_api_on_a_session_with_sql_functions_reads_a_timestamp_in_utc(
    spark, session_zone
):
    """The same call on a session that has SQL functions (the L0 name): the same tokens, in a New York session too."""
    session_zone("America/New_York")
    assert _python_api_tokens(spark, "TIMESTAMP{t}") == ["20261101T05Z", "20261101T06Z"]


def test_session_name_without_sql_functions_is_exact_or_says_why(
    no_sql_functions, session_zone
):
    """The session name where no SQL function can be created: on PySpark 4.1+ the Arrow form is registered under the name
    and keeps the pair apart; on 4.0 it is not registered, and the line names the Python call and the UC function.
    """
    from databricks.labs.gbx.tiles import _udfs

    spark = no_sql_functions
    session_zone("America/New_York")
    spark.sql(
        f"DROP TEMPORARY FUNCTION IF EXISTS {NAME}"
    )  # an earlier test's registration is not this session's
    got = manager.register(spark, only=[NAME])
    if _udfs.NEEDS_SQL_WRAPPER:
        assert NAME not in got
        line = next(ln for ln in got.notes if f"{NAME} not registered" in ln)
        for word in (
            "tiles.functions.tiles_time_token",
            "gbx.uc.install",
            "Serverless",
        ):
            assert word in line, line
        with pytest.raises(Exception, match="UNRESOLVED_ROUTINE|cannot be resolved"):
            spark.sql(
                f"SELECT {NAME}(TIMESTAMP_NTZ'2026-06-01 12:00:00', 'PT1H')"
            ).collect()
    else:
        assert NAME in got
        pair = spark.sql(
            f"SELECT {NAME}(t, 'PT1H') AS tok FROM VALUES (TIMESTAMP'{FALL_BACK_PAIR[0]}'), (TIMESTAMP'{FALL_BACK_PAIR[1]}') AS v(t)"  # noqa: S608
        ).collect()
        assert [r["tok"] for r in pair] == ["20261101T05Z", "20261101T06Z"]


def _arrow(values, period="PT1H", zone=None, typ=None):
    import pyarrow as pa

    from databricks.labs.gbx.tiles._udfs import _time_token_arrow

    v = pa.array(values, typ)
    args = [v, pa.array([period] * len(values))]
    if zone is not None:
        args.append(pa.array([zone] * len(values)))
    return _time_token_arrow(*args).to_pylist()


def test_arrow_form_reads_a_timestamp_array_as_its_utc_wall_clock():
    """Arrow stores the instant: a zone-aware array keeps the pair apart, and with no zone argument UTC is the zone."""
    import pyarrow as pa

    pair = [
        dt.datetime(2026, 11, 1, 5, 30, tzinfo=UTC),
        dt.datetime(2026, 11, 1, 6, 30, tzinfo=UTC),
    ]
    typ = pa.timestamp("us", tz="America/New_York")
    assert _arrow(pair, typ=typ) == ["20261101T05Z", "20261101T06Z"]
    assert _arrow(pair, zone="UTC", typ=typ) == ["20261101T05Z", "20261101T06Z"]


def test_arrow_form_takes_ntz_and_date_arrays_and_nulls_as_they_stand():
    import pyarrow as pa

    ntz = [dt.datetime(2026, 11, 1, 1, 30), None]
    assert _arrow(ntz, typ=pa.timestamp("us")) == ["20261101T01Z", None]
    assert _arrow(ntz, zone="local", typ=pa.timestamp("us")) == ["20261101T01", None]
    assert _arrow(
        [dt.date(2026, 11, 1)], period="P1D", zone="local", typ=pa.date32()
    ) == ["20261101"]
    with pytest.raises(ValueError, match="zone must be UTC or local.*Fix:"):
        _arrow(ntz, zone="Europe/Paris", typ=pa.timestamp("us"))


@pytest.mark.skipif(
    not hasattr(__import__("pyspark.sql.functions", fromlist=["x"]), "arrow_udf"),
    reason="PySpark 4.0 has no Arrow UDF; the name is not registered there (see the test above)",
)
def test_arrow_form_end_to_end(no_sql_functions, session_zone):
    """The Arrow UDF run by Spark: a TIMESTAMP, a TIMESTAMP_NTZ and a DATE in a New York session."""
    from databricks.labs.gbx.tiles import _udfs

    spark = no_sql_functions
    session_zone("America/New_York")
    spark.udf.register("gbx_t_arrow", _udfs.time_token_udf.for_session(spark))
    row = spark.sql(
        "SELECT gbx_t_arrow(TIMESTAMP'2026-11-01 05:30:00Z', 'PT1H', 'UTC') AS a, "
        "gbx_t_arrow(TIMESTAMP'2026-11-01 06:30:00Z', 'PT1H', 'UTC') AS b, "
        "gbx_t_arrow(TIMESTAMP_NTZ'2026-11-01 01:30:00', 'PT1H', 'local') AS c, "
        "gbx_t_arrow(DATE'2026-11-01', 'P1D', 'local') AS d"
    ).first()
    assert (row["a"], row["b"], row["c"], row["d"]) == (
        "20261101T05Z",
        "20261101T06Z",
        "20261101T01",
        "20261101",
    )


class _ZoneSpark:
    """A session stand-in that records the statements it is sent and holds a time zone like ``SET TIME ZONE`` does."""

    def __init__(self, zone, fail_on=None):
        self.zone, self.sent, self.fail_on = zone, [], fail_on
        self.conf = self

    def get(self, key, default=None):
        assert key == "spark.sql.session.timeZone"
        return self.zone

    def sql(self, text):
        self.sent.append((text, self.zone))
        if self.fail_on and text.startswith(self.fail_on):
            raise RuntimeError("refused")
        if text.startswith("SET TIME ZONE "):
            self.zone = text.split("'")[1]


def test_the_session_create_sets_utc_and_puts_the_session_zone_back():
    from databricks.labs.gbx import manifest
    from databricks.labs.gbx.manager import zone

    fn = manifest.load().functions[NAME]
    assert zone.zone_of(fn) == "UTC"
    spark = _ZoneSpark("America/New_York")
    with zone.creating(spark, fn):
        spark.sql("CREATE ...")
    assert [t for t, _ in spark.sent] == [
        "SET TIME ZONE 'UTC'", "CREATE ...", "SET TIME ZONE 'America/New_York'",
    ]  # fmt: skip
    assert spark.sent[1][1] == "UTC" and spark.zone == "America/New_York"
    # a failed CREATE still puts the zone back
    spark = _ZoneSpark("Asia/Kolkata", fail_on="CREATE")
    with pytest.raises(RuntimeError):
        with zone.creating(spark, fn):
            spark.sql("CREATE ...")
    assert spark.zone == "Asia/Kolkata"
    # a session already in UTC is not touched, and a row without a zone never is
    spark = _ZoneSpark("UTC")
    with zone.creating(spark, fn):
        pass
    other = manifest.load().functions["gbx_tile_id"]
    assert zone.zone_of(other) is None
    with zone.creating(_ZoneSpark("Asia/Kolkata"), other):
        pass
    assert spark.sent == []


def test_the_uc_function_is_created_between_set_time_zone_and_its_restore():
    """gbx.uc.install emits the pair around this function's CREATE, and `_run` restores the session's own zone. Live
    verification on a warehouse is a Task 14 item."""
    from databricks.labs.gbx import manifest, uc
    from databricks.labs.gbx.uc import ddl

    man = manifest.load()
    stmts = ddl.function_ddl(
        man.functions[NAME],
        "c",
        "s",
        "file:///w.whl",
        man.uc_dependencies,
        "0.6",
        helpers=False,
    )
    assert [stmts[0], stmts[2]] == ["SET TIME ZONE 'UTC'", "SET TIME ZONE LOCAL"], stmts
    assert stmts[1].startswith(
        "CREATE OR REPLACE FUNCTION `c`.`s`.gbx_tiles_time_token("
    )
    # a function with no zone has no pair
    (plain,) = ddl.function_ddl(man.functions["gbx_tile_id"], "c", "s", "file:///w.whl", man.uc_dependencies, "0.6", helpers=False)  # fmt: skip
    assert plain.startswith("CREATE OR REPLACE FUNCTION")
    # the run: the zone is UTC for the CREATE and the session's own zone is back after it, with the owner's statements
    spark = _ZoneSpark("America/New_York")
    uc._run(spark, stmts, "", None, [NAME] * len(stmts))
    assert [t for t, _ in spark.sent] == [
        stmts[0],
        stmts[1],
        "SET TIME ZONE 'America/New_York'",
    ]
    assert spark.sent[1][1] == "UTC" and spark.zone == "America/New_York"
    # a refused CREATE still restores it
    spark = _ZoneSpark("Asia/Kolkata", fail_on="CREATE")
    with pytest.raises(RuntimeError):
        uc._run(spark, stmts, "", None, [NAME] * len(stmts))
    assert spark.zone == "Asia/Kolkata"
