"""Executes the Data Cubes landing page examples on the sample cube (Docker only).

Every code block on ``docs/docs/data-cubes.mdx`` is a function or a constant of ``data_cubes_examples.py``. These
tests run each one for real on a local Delta session and check what the page says it does against numpy or xarray.

Run the whole file: the tests tell one story. A store is registered and tagged, sampled, built into a pyramid, and
the pyramid is read.
"""

import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent))

import data_cubes_examples as ex  # noqa: E402
import zarr_cube_sql_examples as sql_ex  # noqa: E402
import zarr_cubes_examples as cubes_ex  # noqa: E402
from forecast_data import forecast_path  # noqa: E402
from zarr_delta import cube, new_table, spark  # noqa: E402,F401

xr = pytest.importorskip("xarray")
zarr = pytest.importorskip("zarr")

pytestmark = (
    pytest.mark.delta_session
)  # runs after the tests that use the shared session

UTC = timezone.utc


def shown(capsys):
    """What an example printed, without the notices that ``register`` prints."""
    lines = capsys.readouterr().out.strip().splitlines()
    return "\n".join(ln for ln in lines if not ln.startswith(("geobrix", "[register]")))


@pytest.fixture(autouse=True)
def utc_session(spark):
    """Times are read and shown in UTC, as the page shows them."""
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    yield
    spark.conf.set("spark.sql.session.timeZone", before)


@pytest.fixture(scope="module")
def truth(cube):
    return xr.open_zarr(cube, consolidated=False)[["t2m"]].load()


@pytest.fixture(scope="module")
def story(cube, spark, tmp_path_factory):
    """A store another tool wrote (a copy of the cube), its table, the pyramid and the catalog."""
    tmp = tmp_path_factory.mktemp("data_cubes")
    existing = tmp / "era5_like.zarr"
    shutil.copytree(cube, existing)
    suffix = tmp.name.replace("-", "_")[-8:]
    names = dict(
        existing=str(existing),
        table=f"data_cubes_table_{suffix}",
        catalog=f"data_cubes_catalog_{suffix}",
        pyramid=str(tmp / "era5_t2m"),
        tmp=tmp,
    )
    yield type("Story", (), names)
    for name in (names["table"], names["catalog"]):
        spark.sql(f"DROP TABLE IF EXISTS {name}")


def test_setup_names_every_place_the_examples_use():
    for name in (
        "cube",
        "netcdf_file",
        "grib_dir",
        "store",
        "existing",
        "table",
        "pyramid",
        "catalog",
    ):
        assert ex.SETUP.count(f"{name} = ") == 1


# --- 2. ingest ---------------------------------------------------------------------------


def test_ingest_netcdf(spark, tmp_path, capsys):
    store = str(tmp_path / "forecast.zarr")
    nc = forecast_path()
    ex.ingest_netcdf(spark, nc, store)
    assert shown(capsys) == ex.INGEST_NETCDF_output.strip()
    with xr.open_dataset(nc) as src:
        want = src["t2m"].values
        times = src["time"].values
    got = xr.open_zarr(store, consolidated=False)
    assert got["t2m"].dims[0] == "time"
    np.testing.assert_array_equal(got["time"].values, times)
    np.testing.assert_allclose(got["t2m"].values, want, rtol=1e-6)


def _write_grib(path, ref_time, value):
    """A real GRIB2 file written by GDAL: one 2 m temperature message on a 12 x 6 grid, valid at its reference time."""
    from osgeo import gdal, osr

    gdal.UseExceptions()
    ds = gdal.GetDriverByName("MEM").Create("", 12, 6, 1, gdal.GDT_Float32)
    ds.SetGeoTransform((-180, 30, 0, 90, 0, -30))
    srs = osr.SpatialReference()
    srs.ImportFromEPSG(4326)
    ds.SetProjection(srs.ExportToWkt())
    band = ds.GetRasterBand(1)
    band.WriteArray(np.arange(72, dtype="f4").reshape(6, 12) + value)
    # product template 0: temperature (category 0, number 0), hours, forecast time 0, level type 103 (above ground), 2 m
    template = [
        0,
        0,
        2,
        0,
        0,
        0,
        255,
        0,
        1,
        0,
        0,
        0,
        0,
        103,
        0,
        0,
        0,
        0,
        2,
        255,
        0,
        0,
        0,
        0,
        0,
    ]
    band.SetMetadata({"GRIB_PDS_PDTN": "0", "GRIB_PDS_TEMPLATE_NUMBERS": " ".join(map(str, template)),
                      "GRIB_DISCIPLINE": "0(Meteorological)"})  # fmt: skip
    options = ["DISCIPLINE=0", "IDS_CENTER=7", "IDS_SIGNF_REF_TIME=1", f"IDS_REF_TIME={ref_time:%Y-%m-%dT%H:%M:%SZ}",
               "IDS_PROD_STATUS=0", "IDS_TYPE=1"]  # fmt: skip
    gdal.GetDriverByName("GRIB").CreateCopy(str(path), ds, options=options)


def test_ingest_grib(spark, tmp_path, capsys):
    grib_dir = tmp_path / "grib"
    grib_dir.mkdir()
    runs = [datetime(2024, 9, 24, h, tzinfo=UTC) for h in (0, 6, 12)]
    for i, run in enumerate(runs):
        _write_grib(grib_dir / f"t2m_{run:%Y%m%d%H}.grib2", run, 270.0 + 10 * i)
    store = str(tmp_path / "from_grib.zarr")
    ex.ingest_grib(spark, str(grib_dir), store)
    assert shown(capsys) == ex.INGEST_GRIB_output.strip()
    got = xr.open_zarr(store, consolidated=False)
    assert [int(t) for t in got["time"].values.astype("datetime64[h]").astype(int)] == [
        int(np.datetime64(run.replace(tzinfo=None), "h").astype(int)) for run in runs
    ]
    # one file for each step: the three steps hold their own values, in time order
    steps = got["t2m"].values
    assert [round(float(np.nanmean(s))) for s in steps] == pytest.approx(
        [270 + 35.5, 280 + 35.5, 290 + 35.5], abs=1.0
    )


def test_register_an_existing_store(spark, story, capsys):
    ex.register_an_existing_store(spark, story.existing, story.table)
    assert shown(capsys) == ex.REGISTER_AN_EXISTING_STORE_output.strip()
    tags = spark.sql(
        f"SELECT DISTINCT tag FROM {story.table} WHERE tag IS NOT NULL"
    ).collect()
    assert [r["tag"] for r in tags] == ["reviewed"]


# --- 3. analyze, 6. publish ---------------------------------------------------------------


def test_sample_a_point(spark, story, truth, capsys):
    ex.sample_a_point(spark, story.table)
    assert shown(capsys) == ex.SAMPLE_A_POINT_output.strip()
    hour = truth["t2m"].sel(time="2023-01-01T06:00")
    four = hour.sel(latitude=[49.0, 48.0], longitude=[2.0, 3.0]).values.astype("f8")
    assert float(four.mean()) == pytest.approx(301.875)


def test_build_a_pyramid(spark, story, capsys):
    ex.build_a_pyramid(spark, story.table, story.pyramid, story.catalog)
    assert shown(capsys) == ex.BUILD_A_PYRAMID_output.strip()
    root = zarr.open_group(story.pyramid, mode="r")
    assert "multiscales" in root.attrs
    row = spark.table(story.catalog).collect()[0]
    assert row["name"] == "era5-t2m" and row["source_tag"] == "reviewed"


def test_read_a_level_and_an_area(spark, story, capsys):
    ex.read_a_level_and_an_area(spark, story.table, story.pyramid)
    assert shown(capsys) == ex.READ_A_LEVEL_AND_AN_AREA_output.strip()


# --- 5. SQL -------------------------------------------------------------------------------


def test_the_catalog_query_is_the_pyramids_page_query():
    assert (
        ex.CATALOG_QUERY.split()
        == _with_columns(
            cubes_ex.CURRENT_BUILD_QUERY, "name, time_steps, labels, path"
        ).split()
    )


def _with_columns(query, columns):
    return query.replace("SELECT *", f"SELECT {columns}", 1)


def test_the_catalog_query_runs_as_the_catalog_reads_it(spark, story):
    """Spark 4.0 has no QUALIFY: the catalog's portable form gives the same rows."""
    from databricks.labs.gbx.zarr import CURRENT_BUILD_PORTABLE_SQL

    rows = spark.sql(CURRENT_BUILD_PORTABLE_SQL.format(table=story.catalog)).collect()
    assert [(r["name"], r["time_steps"]) for r in rows] == [("era5-t2m", 6)]
    assert ex.CATALOG_QUERY.count("main.cubes.zarr_pyramids") == 1


def test_the_time_token_query_is_the_sampling_page_recipe():
    recipe = sql_ex.STEPS_TO_TOKENS_SQL.format(table="main.cubes.well_hours")
    assert ex.TIME_TOKEN_QUERY.split() == recipe.split()


def test_the_time_token_query_runs(spark, cube, new_table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles import _time

    register(spark)
    wells = new_table("dc_wells")
    sql_ex.build_well_table(
        spark, cube, wells, sel={"time": slice("2023-01-01T00:00", "2023-01-01T02:00")}
    )
    tokens = new_table("dc_tokens")
    sql_ex.build_token_table(spark, wells, tokens)
    got = spark.sql(
        ex.TIME_TOKEN_QUERY.replace("main.cubes.well_hours", tokens)
    ).collect()
    assert list(got[0].asDict()) == ["asset_id", "time", "step_token", "t2m"]
    assert sorted({r["step_token"] for r in got}) == [
        "20230101T00Z",
        "20230101T01Z",
        "20230101T02Z",
    ]
    for r in got:
        t = (
            r["time"].replace(tzinfo=UTC)
            if r["time"].tzinfo is None
            else r["time"].astimezone(UTC)
        )
        assert r["step_token"] == _time.token(t, "PT1H")
