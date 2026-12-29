"""gbx_tiles_time_token: the SQL body (L0, and UC through run_sql_kernels) and the Python level agree with
tiles._time.token, and the documented call for a TIMESTAMP column is exact in every session time zone.
"""

import datetime as dt
import random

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
                        rng.randint(0, 59), rng.randint(0, 59), rng.choice([0, 250000, 123456]))  # fmt: skip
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
def test_a_timestamp_passed_directly_is_the_session_wall_clock(
    spark, session_zone, level
):
    """As Spark casts a TIMESTAMP to TIMESTAMP_NTZ: the session zone's wall clock (UTC in a UTC session). A session
    function takes the zone in force when GeoBrix registered it, so each zone is set before the level is registered.
    """
    ts = "TIMESTAMP'2026-06-01 12:00:00Z'"
    session_zone("UTC")
    _level(spark, level)
    assert spark.sql(f"SELECT {NAME}({ts}, 'PT1H') AS t").first()["t"] == "20260601T12Z"
    session_zone("America/New_York")
    _level(spark, level)
    assert spark.sql(f"SELECT {NAME}({ts}, 'PT1H') AS t").first()["t"] == "20260601T08Z"
    # and the two instants of the repeated hour then collapse, which is why the documented call is not this one
    pair = "SELECT {n}(t, 'PT1H') AS t FROM VALUES (timestamp_millis(1793511000000)), (timestamp_millis(1793514600000)) AS v(t)"
    assert [r["t"] for r in spark.sql(pair.format(n=NAME)).collect()] == [
        "20261101T01Z",
        "20261101T01Z",
    ]


def test_the_uc_body_gives_the_oracle_rows(spark, tmp_path):
    """The UC leg on the local session: the L4 body as a temporary function with the UC signature (run_sql_kernels)."""
    from databricks.labs.gbx.bench import oracles

    cases = [c for c in oracles.TABLES["TILE_SCALAR"] if c.fn == NAME]
    assert len(cases) >= 10
    ran = oracles.run_sql_kernels(spark, cases, tmpdir=str(tmp_path))
    assert len(ran) == len(cases)
    assert [m for _, m in ran if m] == []
