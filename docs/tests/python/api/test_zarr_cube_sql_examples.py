"""Executes the SQL recipes for Zarr data-cube tables on the sample cube (Docker only).

Each test builds the small table a recipe reads with the real sampling function.
It runs the recipe's SQL on a local Delta session.
It checks the shape and one value that numpy computes from the collected rows.
The sample cube never drops below 263.15 K or passes 308.15 K.
So the freezing and heat recipes also run on a copy of their table with the temperature moved.
The SQL text stays as the page shows it.
"""

import datetime as dt
import re
import sys
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent))

import zarr_cube_sql_examples as ex  # noqa: E402
from zarr_delta import copy_of_cube, cube, new_table, spark  # noqa: E402,F401

pytest.importorskip("zarr")
pytestmark = pytest.mark.delta_session  # runs after the tests that use the shared session

UTC = dt.timezone.utc
FREEZE, HOT = 263.15, 308.15


@pytest.fixture(autouse=True)
def utc_session(spark):
    """Times are read and cast in UTC, as on a SQL warehouse."""
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    yield
    spark.conf.set("spark.sql.session.timeZone", before)


@pytest.fixture(scope="module")
def registered(spark):
    """gbx_tiles_time_token is a Python-level function: register it, no JAR needed."""
    from databricks.labs.gbx import register

    return register(spark)


def moved(spark, source, target, column, by):
    """A copy of ``source`` with ``column`` moved by ``by`` (the recipe's own text is not changed)."""
    spark.sql(f"CREATE TABLE {target} USING DELTA AS SELECT * EXCEPT ({column}), {column} + ({by}) AS {column} FROM {source}")
    return target


def sql_of(spark, recipe, **kw):
    """Run a recipe. Spark 4.0 has no ``QUALIFY``, so a recipe that uses it runs here as its mechanical rewrite:
    the window moves into a subquery and the filter after it. Databricks runs the text itself (the e2e does)."""
    text = recipe.format(**kw)
    try:
        return spark.sql(text)
    except Exception as exc:  # noqa: BLE001
        if "QUALIFY" not in text or type(exc).__name__ != "ParseException":
            raise
    head, window = re.fullmatch(r"\s*SELECT \* FROM (.+?)\s+QUALIFY (.+?) = 1\s*", text, re.S).groups()
    return spark.sql(f"SELECT * EXCEPT (gbx_rn) FROM (SELECT *, {window} AS gbx_rn FROM {head}) WHERE gbx_rn = 1")


# --- the recipes' own text ---------------------------------------------------------------


@pytest.mark.parametrize(
    "recipe",
    [
        ex.WELLS_BELOW_FREEZING_SQL,
        ex.PIPELINE_EXPOSURE_SQL,
        ex.FIELD_HEAT_STRESS_SQL,
        ex.LATEST_RUN_PER_VALID_HOUR_SQL,
        ex.STEPS_TO_TOKENS_SQL,
    ],
)
def test_a_recipe_reads_one_table(recipe):
    assert recipe.count("{table}") == 1
    assert "{table}" not in recipe.format(table="main.assets.t")


def test_the_current_build_query_is_the_catalogs_own():
    from databricks.labs.gbx.zarr import _catalog

    assert ex.CURRENT_BUILD_SQL is _catalog.CURRENT_BUILD_SQL
    assert "QUALIFY row_number() OVER (PARTITION BY name ORDER BY" in ex.CURRENT_BUILD_SQL
    assert "{table}" in ex.CURRENT_BUILD_SQL


def test_the_current_build_query_picks_one_row_for_each_name(spark, new_table):
    """The portable form runs here and the QUALIFY text through its rewrite; the e2e runs the text on Databricks."""
    from databricks.labs.gbx.zarr import _catalog

    table = new_table("catalog")
    _catalog.ensure_table(spark, table)
    rows = [("ida", "/v/a", "b1", "create", dt.datetime(2026, 1, 1), 2), ("ida", "/v/b", "b2", "create", dt.datetime(2026, 1, 2), 3), ("ike", "/v/c", "b3", "create", dt.datetime(2026, 1, 3), 1)]
    for name, path, build, mode, built, steps in rows:
        spark.sql(
            f"INSERT INTO {table} (name, path, build_id, mode, built_at, source, source_kind, tms, crs, time_steps) "
            f"VALUES ('{name}', '{path}', '{build}', '{mode}', TIMESTAMP '{built:%Y-%m-%d %H:%M:%S}', 's', 'plain', 'native', 'EPSG:4326', {steps})"
        )
    current = spark.sql(_catalog.CURRENT_BUILD_PORTABLE_SQL.format(table=table)).collect()
    assert sorted((r["name"], r["path"]) for r in current) == [("ida", "/v/b"), ("ike", "/v/c")]
    qualified = sql_of(spark, ex.CURRENT_BUILD_SQL, table=table).collect()
    assert sorted((r["name"], r["path"]) for r in qualified) == [("ida", "/v/b"), ("ike", "/v/c")]


# --- recipe 1: wells below freezing ------------------------------------------------------


def runs_of_cold(rows, hours=6):
    """The runs of ``t2m < 263.15`` of at least ``hours`` consecutive hours per well, from the collected rows."""
    out = []
    for well in sorted({r["well_id"] for r in rows}):
        mine = sorted((r for r in rows if r["well_id"] == well), key=lambda r: r["time"])
        below = np.array([float(r["t2m"]) < FREEZE for r in mine])
        i = 0
        while i < len(mine):
            if not below[i]:
                i += 1
                continue
            j = i
            while j + 1 < len(mine) and below[j + 1]:
                j += 1
            if j - i + 1 >= hours:
                out.append((well, mine[i]["time"], mine[j]["time"], j - i + 1))
            i = j + 1
    return out


def test_wells_below_freezing(spark, cube, new_table):
    name = new_table("wells")
    wells = ex.build_well_table(spark, cube, name)
    assert wells.count() == len(ex.WELLS) * 48
    assert wells.select("well_id").distinct().count() == 8
    rows = wells.collect()

    # the sample cube is warm: no well is below freezing, and the recipe says so
    got = spark.sql(ex.WELLS_BELOW_FREEZING_SQL.format(table=name)).collect()
    assert [tuple(r) for r in got] == runs_of_cold(rows) == []

    # a copy 40 K colder holds runs: the recipe finds the ones numpy finds
    cold = moved(spark, name, new_table("cold"), "t2m", -40.0)
    cold_rows = spark.table(cold).collect()
    expected = runs_of_cold(cold_rows)
    got = spark.sql(ex.WELLS_BELOW_FREEZING_SQL.format(table=cold)).collect()
    assert expected and [tuple(r) for r in got] == expected
    assert all(r["hours"] >= 6 for r in got)
    assert list(got[0].asDict()) == ["well_id", "start_time", "end_time", "hours"]


# --- recipe 2: pipeline exposure -----------------------------------------------------------


def test_pipeline_exposure(spark, cube, new_table):
    name = new_table("lines")
    lines = ex.build_line_table(spark, cube, name)
    assert {"line_id", "time", "length_m", "t2m"} <= set(lines.columns)
    got = spark.sql(ex.PIPELINE_EXPOSURE_SQL.format(table=name)).collect()
    assert len(got) == len(ex.PIPELINES) * 48
    assert [r["line_id"] for r in got] == sorted(r["line_id"] for r in got)

    rows = lines.collect()
    line, hour = 2, sorted({r["time"] for r in rows})[10]
    mine = [r for r in rows if r["line_id"] == line and r["time"] == hour]
    assert len(mine) > 1  # the line crosses several cells
    v = np.array([float(r["t2m"]) for r in mine], dtype="float64")
    w = np.array([float(r["length_m"]) for r in mine], dtype="float64")
    want = float((v * w).sum() / w.sum())
    (row,) = [r for r in got if r["line_id"] == line and r["time"] == hour]
    assert row["t2m_mean_along_line"] == pytest.approx(want, rel=1e-9)
    assert 290.0 < want < 310.0


# --- recipe 3: field heat stress -------------------------------------------------------------


def hot_days(rows, limit=HOT, covered=0.8):
    out = {}
    for r in rows:
        if r["tmmx_coverage"] is not None and r["tmmx_coverage"] > covered:
            key = (r["field_id"], r["day"].year)
            out[key] = out.get(key, 0) + int(r["tmmx_mean"] is not None and r["tmmx_mean"] > limit)
    return sorted((f, y, n) for (f, y), n in out.items())


def test_field_heat_stress(spark, cube, new_table):
    from databricks.labs.gbx.zarr import gbx_zarr_zonal_stats

    name = new_table("fields")
    fields = ex.build_field_table(spark, cube, name)
    assert fields.count() == len(ex.FIELDS) * 2  # one row for each field and day: 2023-01-01 and 2023-01-02
    rows = fields.collect()

    # the daily value is the highest hourly mean, and the daily coverage the lowest, from the hourly zonal stats
    hourly = gbx_zarr_zonal_stats(spark, spark.createDataFrame(ex.FIELDS, "field_id INT, geom STRING"), cube, variables=["t2m"]).collect()  # fmt: skip
    for r in rows:
        mine = [h for h in hourly if h["field_id"] == r["field_id"] and h["time"].date() == r["day"]]
        assert len(mine) == 24
        assert r["tmmx_mean"] == pytest.approx(max(h["t2m_mean"] for h in mine), rel=1e-12)
        assert r["tmmx_coverage"] == pytest.approx(min(h["t2m_coverage"] for h in mine), rel=1e-12)

    got = spark.sql(ex.FIELD_HEAT_STRESS_SQL.format(table=name)).collect()
    assert [tuple(r) for r in got] == hot_days(rows)
    assert [(r["field_id"], r["season"]) for r in got] == [(1, 2023), (2, 2023), (3, 2023)]
    assert all(r["hot_days"] == 0 for r in got)  # the cube tops out at 307 K

    # a copy 10 K hotter: the days above 308.15 K are the ones numpy counts
    hotter = moved(spark, name, new_table("hot"), "tmmx_mean", 10.0)
    want = hot_days(spark.table(hotter).collect())
    got = spark.sql(ex.FIELD_HEAT_STRESS_SQL.format(table=hotter)).collect()
    assert [tuple(r) for r in got] == want
    assert 0 < sum(n for _, _, n in want) <= len(ex.FIELDS) * 2  # days, never hours

    # a field that the cube covers less than 80 % is left out
    spark.sql(f"UPDATE {hotter} SET tmmx_coverage = 0.5 WHERE field_id = 2")
    assert [r["field_id"] for r in spark.sql(ex.FIELD_HEAT_STRESS_SQL.format(table=hotter)).collect()] == [1, 3]


# --- recipe 4: the latest run for each valid hour ------------------------------------------------


def test_latest_run_per_valid_hour(spark, new_table, tmp_path):
    store = ex.write_forecast_store(tmp_path / "forecast.zarr", runs=4, leads=5)
    name = new_table("forecast")
    runs = ex.build_forecast_table(spark, store, name)
    assert {"asset_id", "init_time", "lead_time", "valid_time", "t2m"} <= set(runs.columns)
    rows = runs.collect()
    assert len(rows) == 8 * 4 * 5  # eight wells, four runs, five lead times

    got = sql_of(spark, ex.LATEST_RUN_PER_VALID_HOUR_SQL, table=name).collect()
    assert len(got) == 8 * 8  # eight valid hours, 0 to 42 h in sixes
    assert len({(r["asset_id"], r["valid_time"]) for r in got}) == len(got)

    mine = [r for r in rows if r["asset_id"] == 3]
    want = {}
    for r in mine:
        if r["valid_time"] not in want or r["init_time"] > want[r["valid_time"]]["init_time"]:
            want[r["valid_time"]] = r
    kept = {r["valid_time"]: r for r in got if r["asset_id"] == 3}
    assert sorted(kept) == sorted(want)
    for valid, r in kept.items():
        assert r["init_time"] == want[valid]["init_time"]
        assert float(r["t2m"]) == float(want[valid]["t2m"])
    # the last valid hour is only in the last run, the first only in the first
    assert kept[min(kept)]["init_time"] == min(r["init_time"] for r in mine)
    assert kept[max(kept)]["init_time"] == max(r["init_time"] for r in mine)


# --- recipe 5: steps to tokens ------------------------------------------------------------------


def test_steps_to_tokens(spark, cube, new_table, registered):
    from databricks.labs.gbx.tiles import _time

    wells = new_table("tok_wells")
    ex.build_well_table(spark, cube, wells)
    name = new_table("tokens")
    ex.build_token_table(spark, wells, name)
    got = spark.sql(ex.STEPS_TO_TOKENS_SQL.format(table=name)).collect()
    assert len(got) == len(ex.WELLS) * 48
    assert list(got[0].asDict()) == ["asset_id", "time", "step_token", "t2m"]
    for r in got:
        t = r["time"].replace(tzinfo=UTC) if r["time"].tzinfo is None else r["time"].astimezone(UTC)
        assert r["step_token"] == _time.token(t, "PT1H")
    tokens = sorted({r["step_token"] for r in got})
    assert tokens[0] == "20230101T00Z" and tokens[-1] == "20230102T23Z" and len(tokens) == 48
