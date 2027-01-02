"""Executes the Data Cubes landing page examples on the sample cube (Docker only).

Every code block on ``docs/docs/data-cubes.mdx`` is a function or a constant of ``data_cubes_examples.py``. These
tests run each one for real on a local Delta session and check what the page says it does against numpy or xarray.

The registered table and the pyramid are module fixtures, built by the page's own examples. So each test runs alone
(``pytest -k test_read_a_level``) as well as in a whole run.
"""

import contextlib
import io
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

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
NOTICES = (
    "geobrix",
    "[register]",
)  # what `register` and `gbx_zarr_register` print besides the example's own lines


def printed(text):
    return "\n".join(
        ln for ln in text.strip().splitlines() if not ln.startswith(NOTICES)
    )


def shown(capsys):
    """What an example printed, without the notices."""
    return printed(capsys.readouterr().out)


def run(example, *args):
    """Run an example outside a test's own capture: its result and what it printed."""
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        result = example(*args)
    return result, printed(out.getvalue())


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
    """Where the page's examples write: a copy of the cube as the store another tool wrote, a table, a catalog."""
    tmp = tmp_path_factory.mktemp("data_cubes")
    existing = tmp / "era5_like.zarr"
    shutil.copytree(cube, existing)
    suffix = tmp.name.replace("-", "_")[-8:]
    names = SimpleNamespace(
        existing=str(existing),
        table=f"data_cubes_table_{suffix}",
        catalog=f"data_cubes_catalog_{suffix}",
        pyramid=str(tmp / "era5_t2m"),
        tmp=tmp,
    )
    yield names
    for name in (names.table, names.catalog):
        spark.sql(f"DROP TABLE IF EXISTS {name}")


@pytest.fixture(scope="module")
def registered(spark, story):
    """The page's register-and-tag example, run once: its output is kept for the test that checks it."""
    _, story.registered_output = run(
        ex.register_an_existing_store, spark, story.existing, story.table
    )
    return story


@pytest.fixture(scope="module")
def built(spark, registered):
    """The page's pyramid example, run once, from the tag the registered fixture made."""
    _, registered.built_output = run(
        ex.build_a_pyramid,
        spark,
        registered.table,
        registered.pyramid,
        registered.catalog,
    )
    return registered


def test_setup_names_every_place_the_examples_use():
    names = (
        "cube",
        "netcdf_file",
        "grib_dir",
        "grib_messages_dir",
        "netcdf_store",
        "grib_store",
        "messages_store",
        "existing",
        "table",
        "pyramid",
        "catalog",
    )
    for name in names:
        assert ex.SETUP.count(f"\n{name} = ") == 1
    stores = [
        ln.split('"')[1]
        for ln in ex.SETUP.splitlines()
        if ln.startswith(("netcdf_store", "grib_store", "messages_store"))
    ]
    assert len(set(stores)) == 3  # no two ingests write to one path


# --- 2. ingest ---------------------------------------------------------------------------


def test_ingest_netcdf(spark, tmp_path, capsys):
    store = str(tmp_path / "forecast_nc.zarr")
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


def _write_grib(path, ref_time, messages):
    """A real GRIB2 file written by GDAL, valid at its reference time, on a 12 x 6 grid.

    ``messages`` is a list of (product template numbers, base value): one band for each message.
    """
    from osgeo import gdal, osr

    gdal.UseExceptions()
    ds = gdal.GetDriverByName("MEM").Create("", 12, 6, len(messages), gdal.GDT_Float32)
    ds.SetGeoTransform((-180, 30, 0, 90, 0, -30))
    srs = osr.SpatialReference()
    srs.ImportFromEPSG(4326)
    ds.SetProjection(srs.ExportToWkt())
    for i, (template, value) in enumerate(messages, 1):
        band = ds.GetRasterBand(i)
        band.WriteArray(np.arange(72, dtype="f4").reshape(6, 12) + value)
        band.SetMetadata({"GRIB_PDS_PDTN": "0", "GRIB_PDS_TEMPLATE_NUMBERS": " ".join(map(str, template)),
                          "GRIB_DISCIPLINE": "0(Meteorological)"})  # fmt: skip
    options = ["DISCIPLINE=0", "IDS_CENTER=7", "IDS_SIGNF_REF_TIME=1", f"IDS_REF_TIME={ref_time:%Y-%m-%dT%H:%M:%SZ}",
               "IDS_PROD_STATUS=0", "IDS_TYPE=1"]  # fmt: skip
    gdal.GetDriverByName("GRIB").CreateCopy(str(path), ds, options=options)


# product template 0: category, number, ..., hours, forecast time 0, level type 103 (above ground), level value
TEMPERATURE_2M = [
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
WIND_10M = [
    2,
    2,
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
    10,
    255,
    0,
    0,
    0,
    0,
    0,
]
RUNS = [datetime(2024, 9, 24, h, tzinfo=UTC) for h in (0, 6, 12)]


def _hours(store):
    got = xr.open_zarr(store, consolidated=False)
    return got, [int(t) for t in got["time"].values.astype("datetime64[h]").astype(int)]


def _want_hours():
    return [
        int(np.datetime64(run.replace(tzinfo=None), "h").astype(int)) for run in RUNS
    ]


def test_ingest_grib(spark, tmp_path, capsys):
    grib_dir = tmp_path / "grib"
    grib_dir.mkdir()
    for i, run_time in enumerate(RUNS):
        _write_grib(
            grib_dir / f"t2m_{run_time:%Y%m%d%H}.grib2",
            run_time,
            [(TEMPERATURE_2M, 270.0 + 10 * i)],
        )
    store = str(tmp_path / "forecast_grib.zarr")
    ex.ingest_grib(spark, str(grib_dir), store)
    assert shown(capsys) == ex.INGEST_GRIB_output.strip()
    got, hours = _hours(store)
    assert hours == _want_hours()
    # one file for each step: each step holds its own values, in time order
    base = np.arange(72, dtype="f4").reshape(6, 12)
    for i, step in enumerate(got["t2m"].values):
        np.testing.assert_allclose(
            step, base + 270.0 + 10 * i, atol=0.01
        )  # GRIB packs to a few digits


def test_ingest_grib_messages_keeps_each_message_in_its_own_array(
    spark, tmp_path, capsys
):
    grib_dir = tmp_path / "grib_messages"
    grib_dir.mkdir()
    for i, run_time in enumerate(RUNS):
        messages = [(TEMPERATURE_2M, 270.0 + 10 * i), (WIND_10M, 5.0 + i)]
        _write_grib(grib_dir / f"fc_{run_time:%Y%m%d%H}.grib2", run_time, messages)
    store = str(tmp_path / "forecast_messages.zarr")
    ex.ingest_grib_messages(spark, str(grib_dir), store)
    assert shown(capsys) == ex.INGEST_GRIB_MESSAGES_output.strip()
    got, hours = _hours(store)
    assert hours == _want_hours()
    base = np.arange(72, dtype="f4").reshape(6, 12)
    for i in range(
        3
    ):  # the keys of each file's own time, and each message's own values
        np.testing.assert_allclose(
            got["t2m"].values[i], base + 270.0 + 10 * i, atol=0.01
        )
        np.testing.assert_allclose(got["u10"].values[i], base + 5.0 + i, atol=0.01)


def test_the_keys_must_be_read_before_the_split(spark, tmp_path):
    """Why the page reads each band's keys first: a key read from a split tile is not that tile's own."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    gbx.register(spark)
    path = tmp_path / "one"
    path.mkdir()
    _write_grib(path / "fc.grib2", RUNS[0], [(TEMPERATURE_2M, 270.0), (WIND_10M, 5.0)])
    files = spark.read.format("raster_gbx").load(str(path))
    keys = F.array(*[rx.rst_bandmetadata("tile", F.lit(b)) for b in (1, 2)])
    split = rx.rst_separatebands(files.select("tile", keys.alias("keys")), "tile")
    band = F.col("metadata")["band"].cast("int")
    before = split.select(
        band.alias("band"), F.element_at("keys", band)["GRIB_ELEMENT"].alias("element")
    )
    assert {(r["band"], r["element"]) for r in before.collect()} == {
        (1, "TMP"),
        (2, "UGRD"),
    }
    fields = [
        "cellid",
        "raster",
        "path",
        "path_mode",
        "window",
        "clip_polygon",
        "clip_crs",
        "crs",
        "metadata",
    ]
    after = split.select(
        band.alias("band"),
        rx.rst_bandmetadata(F.struct(*fields), F.lit(1))["GRIB_ELEMENT"].alias(
            "element"
        ),
    )
    assert {(r["band"], r["element"]) for r in after.collect()} != {
        (1, "TMP"),
        (2, "UGRD"),
    }


def test_register_an_existing_store(spark, registered, truth):
    from databricks.labs.gbx.zarr import gbx_zarr_read

    assert registered.registered_output == ex.REGISTER_AN_EXISTING_STORE_output.strip()
    tags = spark.sql(
        f"SELECT DISTINCT tag FROM {registered.table} WHERE tag IS NOT NULL"
    ).collect()
    assert [r["tag"] for r in tags] == ["reviewed"]
    # the table holds the store's values: one hour, every cell, against the store read with xarray
    hour = "2023-01-01T09:00"
    cells = gbx_zarr_read(
        spark, registered.table, variables=["t2m"], sel={"time": hour}, output="table"
    ).collect()
    want = truth["t2m"].sel(time=hour)
    assert len(cells) == want.size
    for r in cells[:: len(cells) // 200]:  # every 200th cell, spread over the grid
        assert r["t2m"] == pytest.approx(
            float(want.sel(latitude=r["latitude"], longitude=r["longitude"] % 360)),
            rel=1e-6,
        )


# --- 3. analyze ---------------------------------------------------------------------------


def test_read_an_area(spark, registered, truth, capsys):
    cells = ex.read_an_area(spark, registered.table)
    assert shown(capsys) == ex.READ_AN_AREA_output.strip()
    rows = cells.collect()
    hour = truth["t2m"].sel(time="2023-01-01T06:00")
    assert sorted({r["latitude"] for r in rows}) == list(
        np.arange(45.0, 56.0)
    )  # the 11 latitudes 45 to 55
    assert sorted({r["longitude"] % 360 for r in rows}) == sorted(
        [*range(355, 360), *range(0, 11)]
    )  # across the meridian
    for r in rows:
        assert r["t2m"] == pytest.approx(
            float(hour.sel(latitude=r["latitude"], longitude=r["longitude"] % 360)),
            rel=1e-6,
        )


def test_sample_a_point(spark, registered, truth, capsys):
    ex.sample_a_point(spark, registered.table)
    assert shown(capsys) == ex.SAMPLE_A_POINT_output.strip()
    hour = truth["t2m"].sel(time="2023-01-01T06:00")
    four = hour.sel(latitude=[49.0, 48.0], longitude=[2.0, 3.0]).values.astype("f8")
    assert float(four.mean()) == pytest.approx(301.875)


# --- 6. publish ---------------------------------------------------------------------------


def test_build_a_pyramid(spark, built):
    assert built.built_output == ex.BUILD_A_PYRAMID_output.strip()
    root = zarr.open_group(built.pyramid, mode="r")
    assert "multiscales" in root.attrs
    row = spark.table(built.catalog).collect()[0]
    assert row["name"] == "era5-t2m" and row["source_tag"] == "reviewed"


def test_read_a_level(spark, built, capsys):
    tiles = ex.read_a_level(spark, built.pyramid)
    assert shown(capsys) == ex.READ_A_LEVEL_output.strip()
    rows = tiles.select("z", "x", "y").collect()
    chunks = zarr.open_array(
        f"{built.pyramid}/1/t2m", mode="r"
    ).chunks  # one tile for each chunk of the level
    shape = zarr.open_array(f"{built.pyramid}/1/t2m", mode="r").shape
    grid = (shape[-2] // chunks[-2], shape[-1] // chunks[-1])
    assert len(rows) == grid[0] * grid[1]
    assert {r["z"] for r in rows} == {1}
    assert len({(r["x"], r["y"]) for r in rows}) == len(rows)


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
