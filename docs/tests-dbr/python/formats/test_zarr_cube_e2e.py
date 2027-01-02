"""Zarr data cubes on Databricks: a managed store, its pyramid, an append, the catalog, and the five SQL recipes.

One story, in order: each test starts from what the one before it left in the suite's schema.
Run the whole file. A test run alone fails at once, naming the steps it needs (``need``). The pyramid catalog
and the recipe tables are what a SQL warehouse reads, so ``GBX_ZARR_E2E_KEEP=<schema>`` keeps the schema for that read
(``gbx:test:python-dbr --env GBX_ZARR_E2E_KEEP=<schema>``); without it the schema, its tables and its Volume are dropped.
``GBX_ZARR_E2E_WHEEL_DIR=<Volume folder of the env 6 wheel>`` also installs ``gbx_tiles_time_token`` as a Unity Catalog
function in that schema, so a warehouse can run the token recipe.

The tests print one line, ``ZARR-E2E-COUNTS {...}``, with the row count of the catalog query and of each recipe.
"""

import functools
import json
import os
import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).parent))
import zarr_cube_e2e_examples as cube  # noqa: E402

ex = cube.recipes
FREEZE = 263.15
COUNTS: dict = {}


@pytest.fixture(scope="module")
def env(request, gpq):
    """A schema with a Volume of its own (kept when ``GBX_ZARR_E2E_KEEP`` names it), and the session in UTC."""
    from databricks.labs.gbx import register

    spark = gpq.spark
    keep = cube.keep_schema(os.environ.get("GBX_ZARR_E2E_KEEP"))  # refused before any SQL runs
    schema = keep or "gbx_zarr_e2e_" + uuid.uuid4().hex[:8]
    spark.sql(f"DROP SCHEMA IF EXISTS {gpq.catalog}.{schema} CASCADE")  # a kept schema of an earlier run is replaced
    spark.sql(f"CREATE SCHEMA {gpq.catalog}.{schema}")
    spark.sql(f"CREATE VOLUME {gpq.catalog}.{schema}.v")
    zone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    register(spark)  # gbx_tiles_time_token, at the Python level
    where = f"{gpq.catalog}.{schema}"
    state = SimpleNamespace(
        spark=spark, catalog=gpq.catalog, schema=schema, where=where, volume=f"/Volumes/{gpq.catalog}/{schema}/v",
        store=f"{where}.ida_t2m", pyramids=f"{where}.zarr_pyramids", done=set(),
    )  # fmt: skip
    try:
        yield state
    finally:
        spark.conf.set("spark.sql.session.timeZone", zone)
        if keep:
            print(f"ZARR-E2E-KEPT schema={where} volume={state.volume}")
        else:
            spark.sql(f"DROP SCHEMA IF EXISTS {where} CASCADE")  # the tables, and the Volume with its folders
        reporter = request.config.pluginmanager.get_plugin("terminalreporter")
        emit = reporter.write_line if reporter is not None else print
        emit("ZARR-E2E-COUNTS " + json.dumps(COUNTS, sort_keys=True))  # pytest hides a passing fixture's print


def step(n, *needs):
    """Mark a test as step ``n`` of the story. It fails at once, with a Fix, when a step it builds on has not passed."""

    def wrap(fn):
        @functools.wraps(fn)
        def run(env):
            missing = [m for m in needs if m not in env.done]
            if missing:
                pytest.fail(f"step {n} builds on steps {missing}, which have not passed. Fix: run the whole file, in order, not one test.", pytrace=False)  # fmt: skip
            out = fn(env)
            env.done.add(n)
            return out

        return run

    return wrap


def pyramid_path(env, name):
    return f"{env.volume}/pyramids/{name}.zarr"


# --- (a) to (d): the store, its pyramid, an append, and the catalog -------------------------


@step(1)
def test_1_a_pyramid_of_a_managed_store_is_listed_in_the_catalog(env):
    from databricks.labs.gbx.zarr import gbx_zarr_pyramid

    cube.write_store(env.spark, env.store, env.volume + "/stores/ida", hours=8)
    got = gbx_zarr_pyramid(env.spark, env.store, pyramid_path(env, "ida"), catalog_table=env.pyramids, name="ida", labels={"tier": "public"})  # fmt: skip
    rows = env.spark.table(env.pyramids).collect()
    assert len(rows) == 1 and rows[0]["mode"] == "create" and rows[0]["name"] == "ida"
    assert rows[0]["time_steps"] == 8 and rows[0]["source_kind"] == "managed" and rows[0]["source_version"] is not None
    assert dict(rows[0]["labels"]) == {"tier": "public"} and got["catalog_row"]["build_id"] == rows[0]["build_id"]
    assert rows[0]["objects"] > 0 and rows[0]["bytes"] > 0


@step(2, 1)
def test_2_an_append_adds_a_row_and_the_current_build_is_one_row(env):
    from databricks.labs.gbx.zarr import CURRENT_BUILD_PORTABLE_SQL, gbx_zarr_pyramid

    cube.append_hours(env.spark, env.store, start=8, hours=1)
    gbx_zarr_pyramid(env.spark, env.store, pyramid_path(env, "ida"), mode="append", catalog_table=env.pyramids)
    assert env.spark.table(env.pyramids).count() == 2

    # a second pyramid under another name, so "one current row for each name" is a real grouping
    gbx_zarr_pyramid(env.spark, env.store, pyramid_path(env, "ida_native"), catalog_table=env.pyramids, name="ida_native", tms="native", labels={"tier": "public"})  # fmt: skip

    current = env.spark.sql(ex.CURRENT_BUILD_SQL.format(table=env.pyramids)).collect()  # the QUALIFY text itself
    assert sorted(r["name"] for r in current) == ["ida", "ida_native"]
    ida = [r for r in current if r["name"] == "ida"]
    assert len(ida) == 1 and ida[0]["mode"] == "append" and ida[0]["time_steps"] == 9
    assert ida[0]["path"] == pyramid_path(env, "ida")
    portable = env.spark.sql(CURRENT_BUILD_PORTABLE_SQL.format(table=env.pyramids)).collect()
    assert sorted((r["name"], r["path"], r["mode"]) for r in portable) == sorted((r["name"], r["path"], r["mode"]) for r in current)  # fmt: skip
    names = [r["name"] for r in env.spark.table(env.pyramids).collect()]
    assert sorted(names) == ["ida", "ida", "ida_native"]
    COUNTS["catalog_rows"] = len(names)
    COUNTS["catalog_current"] = len(current)


# --- the label row filter: a row the builder cannot see -----------------------------------------


@step(3, 2)
def test_3_a_row_filter_that_hides_a_row_refuses_an_append_without_labels(env):
    from databricks.labs.gbx.zarr import gbx_zarr_pyramid

    spark = env.spark
    abac = f"{env.where}.zarr_pyramids_abac"
    fn = f"{env.where}.gbx_tier_filter"
    path = pyramid_path(env, "gold")
    gbx_zarr_pyramid(spark, env.store, path, catalog_table=abac, name="gold", labels={"tier": "gold"}, tms="native")
    assert spark.table(abac).count() == 1
    try:
        spark.sql(f"CREATE OR REPLACE FUNCTION {fn}(labels MAP<STRING, STRING>) RETURNS BOOLEAN RETURN labels['tier'] IS NULL OR labels['tier'] <> 'gold'")  # fmt: skip
        spark.sql(f"ALTER TABLE {abac} SET ROW FILTER {fn} ON (labels)")
        hidden = spark.table(abac).count()
    except Exception as exc:  # noqa: BLE001
        COUNTS["abac"] = f"not run: {type(exc).__name__}"
        pytest.skip(f"PRECONDITION MISSING: a row filter on a scratch table ({type(exc).__name__}: {str(exc)[:200]}); ABAC check not run")  # fmt: skip
    assert hidden == 0, "the row filter did not hide the gold row"
    with pytest.raises(ValueError, match=r"(?s)shows no row.*row filter.*Fix:.*name=.*labels="):
        gbx_zarr_pyramid(spark, env.store, path, mode="append", catalog_table=abac)
    # the caller who says what the pyramid is can still append: the row is theirs to name
    gbx_zarr_pyramid(spark, env.store, path, mode="append", catalog_table=abac, name="gold", labels={"tier": "gold"})
    assert spark.table(abac).count() == 0  # and the filter hides what it wrote
    COUNTS["abac"] = "hidden row refused"


# --- (e): the five recipes, on this compute --------------------------------------------------


def collected(spark, table):
    return spark.table(table).collect()


def cold_runs(rows, hours=6):
    out = []
    for well in sorted({r["well_id"] for r in rows}):
        mine = sorted((r for r in rows if r["well_id"] == well), key=lambda r: r["time"])
        i = 0
        while i < len(mine):
            if not float(mine[i]["t2m"]) < FREEZE:
                i += 1
                continue
            j = i
            while j + 1 < len(mine) and float(mine[j + 1]["t2m"]) < FREEZE:
                j += 1
            if j - i + 1 >= hours:
                out.append((well, mine[i]["time"], mine[j]["time"], j - i + 1))
            i = j + 1
    return out


@step(4, 2)
def test_4_wells_below_freezing(env):
    spark = env.spark
    wells = f"{env.where}.wells"
    df = ex.build_well_table(spark, env.store, wells)
    assert df.count() == len(ex.WELLS) * 9
    assert spark.sql(ex.WELLS_BELOW_FREEZING_SQL.format(table=wells)).count() == 0  # a warm cube: none
    cold = f"{env.where}.wells_cold"
    spark.sql(f"CREATE TABLE {cold} AS SELECT * EXCEPT (t2m), t2m - 40.0 AS t2m FROM {wells}")
    got = spark.sql(ex.WELLS_BELOW_FREEZING_SQL.format(table=cold)).collect()
    want = cold_runs(collected(spark, cold))
    assert want and [tuple(r) for r in got] == want
    assert {r["hours"] for r in got} == {9} and len(got) == len(ex.WELLS)
    COUNTS["wells_below_freezing"] = len(got)


@step(5, 2)
def test_5_pipeline_exposure(env):
    spark = env.spark
    lines = f"{env.where}.lines"
    ex.build_line_table(spark, env.store, lines)
    got = spark.sql(ex.PIPELINE_EXPOSURE_SQL.format(table=lines)).collect()
    assert len(got) == len(ex.PIPELINES) * 9
    rows = collected(spark, lines)
    hour = sorted({r["time"] for r in rows})[4]
    mine = [r for r in rows if r["line_id"] == 1 and r["time"] == hour]
    v = np.array([float(r["t2m"]) for r in mine], dtype="float64")
    w = np.array([float(r["length_m"]) for r in mine], dtype="float64")
    (row,) = [r for r in got if r["line_id"] == 1 and r["time"] == hour]
    assert len(mine) > 1 and row["t2m_mean_along_line"] == pytest.approx(float((v * w).sum() / w.sum()), rel=1e-9)
    COUNTS["pipeline_exposure"] = len(got)


@step(6, 2)
def test_6_field_heat_stress(env):
    spark = env.spark
    fields = f"{env.where}.fields"
    ex.build_field_table(spark, env.store, fields)
    assert spark.table(fields).count() == len(ex.FIELDS)  # one row for each field and day, and the 9 hours are one day
    got = spark.sql(ex.FIELD_HEAT_STRESS_SQL.format(table=fields)).collect()
    assert [(r["field_id"], r["season"], r["hot_days"]) for r in got] == [(1, 2021, 0), (2, 2021, 0), (3, 2021, 0)]
    hot = f"{env.where}.fields_hot"
    spark.sql(f"CREATE TABLE {hot} AS SELECT * EXCEPT (tmmx_mean), tmmx_mean + 30.0 AS tmmx_mean FROM {fields}")
    rows = collected(spark, hot)
    want = sorted((f, 2021, sum(1 for r in rows if r["field_id"] == f and r["tmmx_coverage"] > 0.8 and r["tmmx_mean"] > 308.15)) for f in (1, 2, 3))  # fmt: skip
    assert want == [(1, 2021, 1), (2, 2021, 1), (3, 2021, 1)]  # a day, not nine hours
    got = spark.sql(ex.FIELD_HEAT_STRESS_SQL.format(table=hot)).collect()
    assert [(r["field_id"], r["season"], r["hot_days"]) for r in got] == want and sum(n for *_, n in want) > 0
    COUNTS["field_heat_stress"] = len(got)


@step(7, 2)
def test_7_latest_run_per_valid_hour(env):
    spark = env.spark
    store = ex.write_forecast_store(Path(env.volume) / "forecast.zarr", runs=4, leads=5)
    runs = f"{env.where}.forecast"
    ex.build_forecast_table(spark, store, runs)
    rows = collected(spark, runs)
    assert len(rows) == 8 * 4 * 5
    got = spark.sql(ex.LATEST_RUN_PER_VALID_HOUR_SQL.format(table=runs)).collect()  # the QUALIFY text itself
    assert len(got) == 8 * 8 and len({(r["asset_id"], r["valid_time"]) for r in got}) == len(got)
    want = {}
    for r in (r for r in rows if r["asset_id"] == 5):
        if r["valid_time"] not in want or r["init_time"] > want[r["valid_time"]]["init_time"]:
            want[r["valid_time"]] = r
    kept = {r["valid_time"]: r for r in got if r["asset_id"] == 5}
    assert sorted(kept) == sorted(want)
    assert all(kept[t]["init_time"] == want[t]["init_time"] and float(kept[t]["t2m"]) == float(want[t]["t2m"]) for t in kept)  # fmt: skip
    COUNTS["latest_run_per_valid_hour"] = len(got)


@step(8, 4)
def test_8_steps_to_tokens(env):
    from databricks.labs.gbx.tiles import _time

    spark = env.spark
    tokens = f"{env.where}.well_tokens"
    ex.build_token_table(spark, f"{env.where}.wells", tokens)
    got = spark.sql(ex.STEPS_TO_TOKENS_SQL.format(table=tokens)).collect()
    assert len(got) == len(ex.WELLS) * 9
    import datetime as dt

    for r in got:
        t = r["time"].replace(tzinfo=dt.timezone.utc) if r["time"].tzinfo is None else r["time"].astimezone(dt.timezone.utc)
        assert r["step_token"] == _time.token(t, "PT1H")
    assert sorted({r["step_token"] for r in got}) == [f"20210826T{h:02d}Z" for h in range(9)]
    COUNTS["steps_to_tokens"] = len(got)


@step(9, 2)
def test_9_the_token_function_is_installed_for_a_warehouse(env):
    """Only for a kept schema: a warehouse calls the Unity Catalog function, not the session one."""
    wheel_dir = os.environ.get("GBX_ZARR_E2E_WHEEL_DIR")
    if not (os.environ.get("GBX_ZARR_E2E_KEEP") and wheel_dir):
        pytest.skip("not a kept run: no warehouse reads this schema")
    from databricks.labs.gbx import uc

    uc.install(env.catalog, env.schema, wheel_dir, spark=env.spark, only=["gbx_tiles_time_token"])
    q = f"SELECT {env.where}.gbx_tiles_time_token(TIMESTAMP_NTZ'2021-08-26 05:30:00', 'PT1H') AS k"
    assert env.spark.sql(q).first()["k"] == "20210826T05Z"


# --- the guard on a kept schema runs without Databricks ---------------------------------------


def test_a_kept_schema_that_is_not_the_suites_own_is_refused_before_any_sql():
    assert cube.keep_schema(None) is None
    assert cube.keep_schema("gbx_zarr_e2e_keep20") == "gbx_zarr_e2e_keep20"
    for bad in ("main", "gbx_zarr_e2e", "gbx_zarr_e2e_", "Gbx_zarr_e2e_x", "gbx_zarr_e2e_a.b", "gbx_zarr_e2e_x; DROP", "geospatial_docs.gbx_zarr_e2e_x", ""):
        with pytest.raises(ValueError, match=r"(?s)not a schema this suite may drop.*Fix:"):
            cube.keep_schema(bad)
