"""Executes the Zarr data-cube examples on the sample cube (Docker only).

Every code block on ``docs/docs/api/zarr-pyramids.mdx`` and ``docs/docs/api/zarr-sampling.mdx``, and the new
sections of ``docs/docs/api/zarr-functions.mdx``, is a function of ``zarr_cubes_examples.py``. These tests run
each one against the real sample cube on a local Delta session and check what the page says it does, against
numpy where there is a number to check.

Run the whole file: the pyramid tests tell one story. A plain store is written, a pyramid is built from it
and listed in a catalog, the store and the pyramid are appended to, and the pyramid is drawn and zipped.
"""

import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent))

import zarr_cube_sql_examples as sql_ex  # noqa: E402
import zarr_cubes_examples as ex  # noqa: E402
from zarr_delta import cube, new_table, spark  # noqa: E402,F401

xr = pytest.importorskip("xarray")
zarr = pytest.importorskip("zarr")

pytestmark = pytest.mark.delta_session  # runs after the tests that use the shared session

DOCS = Path(__file__).resolve().parents[3] / "docs"


def shown(capsys):
    return capsys.readouterr().out.strip()


@pytest.fixture(autouse=True)
def utc_session(spark):
    """Times are read and shown in UTC, as the pages show them."""
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    yield
    spark.conf.set("spark.sql.session.timeZone", before)


@pytest.fixture(scope="module")
def truth(cube):
    return xr.open_zarr(cube, consolidated=False)[["t2m"]].load()


@pytest.fixture(scope="module")
def story(spark, tmp_path_factory):
    """The plain store, the pyramid, the catalog and the snapshot the tests below build in order."""
    tmp = tmp_path_factory.mktemp("cubes")
    s = SimpleNamespace(
        store=str(tmp / "era5_t2m.zarr"),
        web=str(tmp / "era5_t2m_web.zarr"),
        pyramid=str(tmp / "era5_t2m"),
        catalog="cubes_catalog_" + tmp.name.replace("-", "_")[-8:],
        snapshot=str(tmp / "era5_t2m.zip"),
        tmp=tmp,
    )
    yield s
    spark.sql(f"DROP TABLE IF EXISTS {s.catalog}")


def test_setup_names_every_place_the_examples_write():
    for name in ("cube", "store", "pyramid", "catalog", "forecast", "snapshot"):
        assert ex.SETUP.count(f"{name} = ") == 1


# --- GeoZarr metadata and the web layout -------------------------------------------------


def test_a_plain_write_carries_geozarr(spark, cube, story, truth, capsys):
    ex.write_a_geozarr_store(spark, cube, story.store)
    assert shown(capsys) == ex.WRITE_A_GEOZARR_STORE_output.strip()
    doc = json.loads((Path(story.store) / "t2m" / "zarr.json").read_text())["attributes"]
    assert {c["name"] for c in doc["zarr_conventions"]} >= {"proj", "spatial"}
    assert doc["proj:wkt2"].startswith("GEOGCRS")
    got = xr.open_zarr(story.store)["t2m"].values
    np.testing.assert_array_equal(got, truth["t2m"].values[:6])


def test_a_web_write_has_one_tile_per_chunk(spark, cube, story, capsys):
    ex.write_for_web_maps(spark, cube, story.web)
    assert shown(capsys) == ex.WRITE_FOR_WEB_MAPS_output.strip()


# --- pyramids ----------------------------------------------------------------------------


def test_build_a_pyramid(spark, story, capsys):
    built = ex.build_a_pyramid(spark, story.store, story.pyramid, story.catalog)
    assert shown(capsys) == ex.BUILD_A_PYRAMID_output.strip()
    root = zarr.open_group(story.pyramid, mode="r")
    assert "multiscales" in root.attrs and "gbx:tms" in root.attrs
    assert built["catalog_row"]["name"] == "era5-t2m"
    assert spark.table(story.catalog).count() == 1


def test_read_a_level(spark, story, capsys):
    ex.read_a_level(spark, story.pyramid)
    assert shown(capsys) == ex.READ_A_LEVEL_output.strip()


def test_read_a_box_across_the_meridian(spark, cube, capsys):
    cells = ex.read_a_box(spark, cube)
    assert shown(capsys) == ex.READ_A_BOX_output.strip()
    assert cells.count() == 16 * 11  # 16 longitudes by the 11 latitudes 45 to 55


def test_the_datasource_reads_the_same_box(spark, cube, capsys):
    cells = ex.read_a_box_with_the_datasource(spark, cube)
    printed = [ln for ln in shown(capsys).splitlines() if not ln.startswith("geobrix")]  # register's notices
    assert "\n".join(printed) == ex.READ_A_BOX_WITH_THE_DATASOURCE_output.strip()
    assert sorted(r["longitude"] for r in cells.select("longitude").distinct().collect())[:2] == [0.0, 1.0]


def test_read_by_valid_time(spark, tmp_path, capsys):
    forecast = sql_ex.write_forecast_store(tmp_path / "forecast.zarr")
    hour = ex.read_by_valid_time(spark, forecast)
    assert shown(capsys) == ex.READ_BY_VALID_TIME_output.strip()
    # each run's value is 280 + 0.5 * run + 0.1 * lead step
    want = {0: 280.4, 1: 280.8, 2: 281.2, 3: 281.6}
    for r in hour.select("init_time", "t2m").distinct().collect():
        k = (r["init_time"].hour // 6)
        assert r["t2m"] == pytest.approx(want[k], abs=1e-4)


def test_append_to_the_pyramid(spark, cube, story, truth, capsys):
    ex.append_to_the_pyramid(spark, cube, story.store, story.pyramid, story.catalog)
    assert shown(capsys) == ex.APPEND_TO_THE_PYRAMID_output.strip()
    np.testing.assert_array_equal(
        xr.open_zarr(story.store)["t2m"].values, truth["t2m"].values[:12]
    )
    assert zarr.open_group(story.pyramid, mode="r")["0/t2m"].shape[0] == 12
    assert spark.table(story.catalog).count() == 2


def test_the_current_build_is_the_newest_row(spark, story, capsys):
    current = ex.current_build(spark, story.catalog).collect()
    capsys.readouterr()
    assert [(r["name"], r["mode"], r["time_steps"]) for r in current] == [("era5-t2m", "append", 12)]


def test_the_current_build_query_is_the_catalogs_own():
    from databricks.labs.gbx.zarr import CURRENT_BUILD_SQL

    want = CURRENT_BUILD_SQL.format(table="main.cubes.zarr_pyramids")
    assert ex.CURRENT_BUILD_QUERY.split() == want.split()


def test_the_governance_row_filter_shows_a_row_to_its_tier(spark, new_table):
    """The row filter's predicate, run on Spark with a stand-in for is_account_group_member."""
    catalog, access = new_table("gov_catalog"), new_table("gov_access")
    spark.sql(f"CREATE TABLE {catalog} (name STRING, labels MAP<STRING, STRING>) USING DELTA")
    spark.sql(f"INSERT INTO {catalog} VALUES ('a', map('tier', 'public')), ('b', map('tier', 'gold'))")
    sql = ex.CATALOG_GOVERNANCE_SQL
    create = re.search(r"CREATE TABLE main\.cubes\.tier_access (\(.*?\));", sql).group(1)
    spark.sql(f"CREATE TABLE {access} {create} USING DELTA")
    insert = re.search(r"INSERT INTO main\.cubes\.tier_access (VALUES .*?);", sql).group(1)
    spark.sql(f"INSERT INTO {access} {insert}")
    body = re.search(r"RETURN (EXISTS \(.*?\n\));", sql, re.S).group(1).replace("main.cubes.tier_access", access)
    for member, want in (("weather-readers", ["a"]), ("weather-gold", ["b"]), ("nobody", [])):
        spark.udf.register("is_account_group_member", lambda g, m=member: g == m, "boolean")
        rows = spark.sql(f"SELECT name FROM {catalog} WHERE {body}").collect()
        assert sorted(r["name"] for r in rows) == want
    assert "SET ROW FILTER main.cubes.tier_filter ON (labels)" in sql
    for grant in ("GRANT USE CATALOG ON CATALOG main", "GRANT USE SCHEMA ON SCHEMA main.cubes", "GRANT SELECT ON TABLE"):
        assert grant in sql


def test_draw_the_cube(spark, story, capsys):
    """Outside a notebook plot_interactive returns the page; in one (IPython here) it displays it."""
    page = ex.draw_the_cube(spark, story.pyramid)
    audit = [ln for ln in capsys.readouterr().out.splitlines() if ln.startswith("[vizx]")]
    assert "\n".join(audit) == ex.DRAW_THE_CUBE_output.strip()
    assert page is None or "maplibre" in page.lower()


def test_export_a_snapshot(spark, story, capsys):
    made = ex.export_a_snapshot(spark, story.pyramid, story.snapshot)
    assert shown(capsys) == ex.EXPORT_A_SNAPSHOT_output.strip()
    assert made["path"] == story.snapshot and Path(story.snapshot).stat().st_size > made["bytes"]


# --- sampling at assets -----------------------------------------------------------------


def test_sample_bilinear(spark, cube, truth, capsys):
    row = ex.sample_bilinear(spark, cube).first()
    assert shown(capsys) == ex.SAMPLE_BILINEAR_output.strip()
    hour = truth["t2m"].sel(time="2023-01-01T06:00")
    four = hour.sel(latitude=[49.0, 48.0], longitude=[2.0, 3.0]).values.astype("f8")
    assert row["t2m"] == pytest.approx(four.mean(), rel=1e-6)


def test_sample_at_own_time(spark, cube, truth, capsys):
    rows = ex.sample_at_own_time(spark, cube).orderBy("obs_time").collect()
    assert shown(capsys) == ex.SAMPLE_AT_OWN_TIME_output.strip()
    t = truth["t2m"]
    at = lambda hh, lon, lat: float(t.sel(time=f"2023-01-01T{hh:02d}:00", latitude=lat, longitude=lon % 360))  # noqa: E731
    assert rows[0]["t2m"] == pytest.approx(at(6, -30, 40), rel=1e-6)
    assert rows[1]["t2m"] == pytest.approx(0.5 * at(6, -29, 40) + 0.5 * at(7, -29, 40), rel=1e-6)
    assert rows[2]["t2m"] == pytest.approx(0.75 * at(7, -28, 41) + 0.25 * at(8, -28, 41), rel=1e-6)


def test_sample_along_a_line(spark, cube, truth, capsys):
    samples = ex.sample_along_a_line(spark, cube)
    assert shown(capsys) == ex.SAMPLE_ALONG_A_LINE_output.strip()
    rows = samples.orderBy("sample").collect()
    hour = truth["t2m"].sel(time="2023-01-01T06:00", latitude=48.0)
    # the line crosses the cells centred on 0, 1, 2, 3 and 4 east, in the row of 48 north
    cells = [float(hour.sel(longitude=x)) for x in (0.0, 1.0, 2.0, 3.0, 4.0)]
    assert [r["t2m"] for r in rows] == pytest.approx(cells, rel=1e-6)
    lengths = [r["length_m"] for r in rows]
    assert lengths[1] == pytest.approx(lengths[2], rel=1e-9) and lengths[0] < lengths[1]


def test_zonal_stats(spark, cube, truth, capsys):
    row = ex.zonal_stats(spark, cube).first()
    assert shown(capsys) == ex.ZONAL_STATS_output.strip()
    box = truth["t2m"].sel(time="2023-01-01T06:00", latitude=slice(50, 47), longitude=slice(1, 5)).values
    assert row["t2m_min"] == pytest.approx(float(box.min()), rel=1e-6)
    assert row["t2m_max"] == pytest.approx(float(box.max()), rel=1e-6)
    assert row["t2m_coverage"] == pytest.approx(1.0)


# --- attrs: a forecast cube from a table of cells ---------------------------------------


def test_write_a_forecast_from_cells(spark, tmp_path, capsys):
    hour = ex.write_a_forecast_from_cells(spark, str(tmp_path / "forecast.zarr"))
    capsys.readouterr()
    got = sorted((r["init_time"].hour, r["t2m"]) for r in hour.select("init_time", "t2m").distinct().collect())
    assert got == pytest.approx([(0, 280.0 + 12 / 60), (6, 280.5 + 6 / 60)])
