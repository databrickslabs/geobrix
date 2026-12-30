"""Executes the tile series examples and checks the pages that describe them (Docker only).

``docs/docs/writers/tile-series.mdx`` quotes each function of ``tile_series_examples.py``; the tests run them on a local
Delta session with small synthetic tiles and assert the files, tokens and documents the page names. The NetCDF test
reads a real ECMWF forecast file; the Zarr test reads the sample cube.
"""

import datetime as dt
import io
import json
import os
import re
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).parent.parent / "writers"))

import tile_pyramid_fixtures as fx  # noqa: E402
import tile_series_examples as ex  # noqa: E402

# runs after the tests that use the shared session
pytestmark = pytest.mark.delta_session

UTC = dt.timezone.utc
H0 = dt.datetime(2026, 6, 1, tzinfo=UTC)
REPO = Path(__file__).resolve().parents[4]
DOCS = REPO / "docs" / "docs"
TOKENS = [f"20260601T0{h}Z" for h in range(6)]


def png(v):
    import numpy as np
    from PIL import Image

    buf = io.BytesIO()
    Image.fromarray(np.full((4, 4, 4), (v * 9) % 255, dtype=np.uint8), "RGBA").save(
        buf, "PNG"
    )
    return buf.getvalue()


def make_frames(spark, hours=range(6), z=2):
    """Four tiles of zoom 2 for each hour."""
    rows = [
        (H0 + dt.timedelta(hours=h), z, x, y, png(h * 4 + x * 2 + y))
        for h in hours
        for x in (0, 1)
        for y in (0, 1)
    ]
    return spark.createDataFrame(rows, "t TIMESTAMP, z INT, x INT, y INT, tile BINARY")


@pytest.fixture
def frames(spark):
    return make_frames(spark)


@pytest.fixture
def names(spark):
    made = []

    def new(prefix="series"):
        name = f"{prefix}_{uuid.uuid4().hex[:8]}"
        made.append(name)
        return name

    yield new
    for n in made:
        spark.sql(f"DROP TABLE IF EXISTS {n}")
        spark.sql(f"DROP TABLE IF EXISTS {n}__gbx_state")


def props(rows):
    return {r["key"]: r["value"] for r in rows}


def series_doc(root, name="series.json"):
    with open(os.path.join(root, name)) as fh:
        return json.load(fh)


def files(folder):
    return sorted(
        os.path.relpath(os.path.join(d, f), folder)
        for d, _, names in os.walk(folder)
        for f in names
    )


def shown(capsys):
    """What an example printed, without the progress lines register prints."""
    lines = capsys.readouterr().out.splitlines()
    skip = ("[register] ", "geobrix 0.6: ", "geobrix: ")
    return "\n".join(ln for ln in lines if not ln.startswith(skip)).strip()


# --- the series ---------------------------------------------------------------------------------------------------


def test_write_hourly_table(spark, frames, names, capsys):
    table = names()
    got = props(ex.write_hourly_table(spark, frames, table))
    assert shown(capsys) == ex.write_hourly_table_output.strip()
    assert got["gbx.tiles.time_steps"] == "6" and got["gbx.tiles.time_unit"] == "hour"
    assert got["gbx.tiles.time_period_source"] == "inferred"


def test_export_series_pmtiles_then_append_and_retain(
    spark, frames, names, tmp_path, capsys
):
    table, root = names(), str(tmp_path / "msl_hourly")
    ex.write_hourly_table(spark, frames, table)
    capsys.readouterr()
    series = ex.export_series_pmtiles(spark, table, root)
    assert shown(capsys) == ex.export_series_pmtiles_output.strip()
    assert series["pmtiles"] == "{time}.pmtiles"
    assert sorted(f for f in files(root) if f.endswith(".pmtiles")) == [
        f"{t}.pmtiles" for t in TOKENS
    ]
    # each step opens as its own archive and holds its own time
    from pmtiles.reader import MmapSource, Reader

    with open(os.path.join(root, "20260601T03Z.pmtiles"), "rb") as fh:
        meta = Reader(MmapSource(fh)).metadata()
    assert meta["gbx:time"]["token"] == "20260601T03Z"

    next_hour = make_frames(spark, hours=[6])
    ex.append_latest_with_retain(spark, table, root, next_hour)
    assert series_doc(root)["time"]["tokens"] == TOKENS + ["20260601T06Z"]
    # a window of three hours keeps the steps strictly within it of the latest, and deletes the files of the others
    ex.retain_a_short_window(spark, table, root)
    assert series_doc(root)["time"]["tokens"] == [f"20260601T0{h}Z" for h in (4, 5, 6)]
    assert sorted(f for f in files(root) if f.endswith(".pmtiles")) == [
        f"20260601T0{h}Z.pmtiles" for h in (4, 5, 6)
    ]


def test_a_scheduled_job_declares_its_period(spark, names, tmp_path):
    """The page: one midnight value in the first export can fix the unit; declare the period on the table."""
    from databricks.labs.gbx.tiles.functions import (
        gbx_tiles_to_pmtiles,
        gbx_tiles_write,
    )

    # without a declared period the first export infers its unit from the one value it holds (a month: the value is the first of June at midnight)
    plain, root = names(), str(tmp_path / "plain")
    gbx_tiles_write(make_frames(spark, hours=[0]), plain, time_col="t")
    gbx_tiles_to_pmtiles(spark, plain, root, time="all")
    assert series_doc(root)["time"]["tokens"] == ["202606"]
    gbx_tiles_write(make_frames(spark, hours=[1, 2]), plain, mode="append", time_col="t")
    with pytest.raises(Exception, match=r"month steps and this write has hour.*Fix:.*period='PT1H' on gbx_tiles_write"):
        gbx_tiles_to_pmtiles(spark, plain, root, time="all", mode="append")

    # with the period declared the same hours export one after the other
    table, root = names(), str(tmp_path / "declared")
    ex.declare_the_period(spark, make_frames(spark, hours=[0]), table)
    gbx_tiles_to_pmtiles(spark, table, root, time="all")
    assert series_doc(root)["time"]["tokens"] == ["20260601T00Z"]
    gbx_tiles_write(make_frames(spark, hours=[1]), table, mode="append", time_col="t")
    gbx_tiles_to_pmtiles(spark, table, root, time="latest", mode="append")
    assert series_doc(root)["time"]["tokens"] == ["20260601T00Z", "20260601T01Z"]
    assert series_doc(root)["time"]["period"] == "PT1H"


def test_export_series_folder_with_stac(spark, frames, names, tmp_path):
    table, folder = names(), str(tmp_path / "msl_hourly_xyz")
    ex.write_hourly_table(spark, frames, table)
    ex.export_series_folder_stac(spark, table, folder)
    got = files(folder)
    for t in ("20260601T01Z", "20260601T02Z", "20260601T03Z"):
        assert f"{t}/2/0/0.png" in got and f"{t}/tilejson.json" in got
    assert not any(f.startswith("20260601T00Z") for f in got)
    root = series_doc(folder, "tilejson.json")
    assert root["tiles"] == ["{time}/{z}/{x}/{y}.png"]
    assert root["time"]["tokens"] == TOKENS[1:4]
    assert "collection.json" in got and "items.json" in got
    items = series_doc(folder, "items.json")
    assert len(items["features"]) == 3


def test_writer_series_direct(spark, frames, tmp_path):
    root = str(tmp_path / "direct")
    ex.writer_series_direct(frames, root)
    doc = series_doc(root)
    assert doc["time"]["tokens"] == TOKENS and doc["time"]["period"] == "PT1H"
    assert sorted(f for f in files(root) if f.endswith(".pmtiles")) == [
        f"{t}.pmtiles" for t in TOKENS
    ]


def test_the_sql_token_equals_the_writers(spark, frames, names, tmp_path, capsys):
    from databricks.labs.gbx import manager

    # the session SQL name needs Spark 4.1 or later; this run (Spark 4.0) registers the Python level, as the API examples do
    manager.register_family(spark, ("gbx_tiles_time_token",), level="L3")
    table, root = names(), str(tmp_path / "r")
    ex.write_hourly_table(spark, frames, table)
    ex.export_series_pmtiles(spark, table, root)
    capsys.readouterr()
    tokens = ex.time_token_sql(spark, table)
    assert [r["token"] for r in tokens.collect()] == series_doc(root)["time"]["tokens"]
    assert shown(capsys) == ex.time_token_sql_output.strip()
    steps = ex.list_steps_sql(spark, table)
    assert [r["token"] for r in steps.collect()] == TOKENS


def test_pyramid_per_step_with_a_where(spark, names, tmp_path):
    fx.imagery_tif(tmp_path / "imagery")
    fx.view_of(spark, tmp_path / "imagery", "rasters")
    spark.sql(
        "SELECT explode(sequence(DATE'2026-06-01', DATE'2026-06-04', INTERVAL 1 DAY)) AS day, tile FROM rasters"
    ).createOrReplaceTempView("scenes")
    table = names()
    ex.pyramid_per_step(spark, table)
    days = sorted(str(r["day"]) for r in spark.table(table).select("day").distinct().collect())
    assert days == ["2026-06-01", "2026-06-02", "2026-06-03"]  # the WHERE left the fourth day out
    p = props(spark.sql(f"SHOW TBLPROPERTIES {table}").collect())
    assert p["gbx.tiles.time_period"] == "P1D" and p["gbx.tiles.time_period_source"] == "declared"


def test_overviews_per_step_and_a_rebuild(spark, frames, names, capsys):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    table = names()
    gbx_tiles_write(frames, table, time_col="t")
    ex.overviews_per_step(spark, table)
    capsys.readouterr()
    state = spark.table(f"{table}__gbx_state")
    assert state.count() == 6  # one record for each step
    t = spark.table(table)
    assert sorted(r["z"] for r in t.select("z").distinct().collect()) == [0, 1, 2]
    assert t.where("z = 0").count() == 6 and t.where("z = 1").count() == 6
    # a hand DELETE of the levels leaves the state table saying "built": a call with the same settings skips them
    spark.sql(f"DELETE FROM {table} WHERE z < 2")
    ex.overviews_per_step(spark, table)
    assert spark.table(table).where("z < 2").count() == 0
    # replace=True builds the selected steps again
    ex.rebuild_after_a_restore(spark, table)
    t = spark.table(table)
    assert t.where("z = 0").count() == 6 and t.where("z = 1").count() == 6


# --- vector tiles -------------------------------------------------------------------------------------------------


def test_geojson_tiles_folder(spark, names, tmp_path):
    import gzip

    import shapely

    rows = [
        (
            shapely.Point(lon, lat).wkb,
            (f"p{i}", dt.datetime(2026, 6, 1, 6 + i, tzinfo=UTC)),
        )
        for i, (lon, lat) in enumerate([(10.0, 50.0), (10.5, 50.2), (-70.0, 40.0)])
    ]
    spark.createDataFrame(
        rows, "geom BINARY, attrs struct<name:string,observed:timestamp>"
    ).createOrReplaceTempView("features")
    table, folder = names("gj"), str(tmp_path / "pings")
    ex.geojson_tiles_folder(spark, table, folder)
    got = files(folder)
    assert "0/0/0.geojson" in got and "tilejson.json" in got
    fc = json.loads(gzip.decompress(Path(folder, "0", "0", "0.geojson").read_bytes()))
    assert len(fc["features"]) == 3
    times = sorted(f["properties"]["observed"] for f in fc["features"])
    assert times == [1780293600000 + h * 3600000 for h in range(3)]  # epoch ms numbers
    assert series_doc(folder, "tilejson.json")["tiles"] == ["{z}/{x}/{y}.geojson"]
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    with pytest.raises(Exception, match="GeoJSON.*Fix:"):
        gbx_tiles_to_pmtiles(spark, table, str(tmp_path / "a.pmtiles"))


def test_mvt_time_attributes_are_epoch_milliseconds(spark):
    mapbox_vector_tile = pytest.importorskip("mapbox_vector_tile")
    import shapely

    wkb = shapely.Point(100, 200).wkb
    t = dt.datetime(2026, 6, 1, 6, tzinfo=UTC)
    spark.createDataFrame(
        [(wkb, 3, 4, 2, 7, t)], "geom BINARY, z INT, x INT, y INT, id INT, t TIMESTAMP"
    ).createOrReplaceTempView("features")
    row = ex.mvt_time_attributes(spark).first()
    layer = mapbox_vector_tile.decode(bytes(row["bytes"]))["pings"]
    props_ = layer["features"][0]["properties"]
    assert props_ == {"id": 7, "time": 1780293600000}
    assert json.loads(ex.VECTOR_LAYERS)["vector_layers"][0]["fields"]["time"] == "Number"


# --- readers ------------------------------------------------------------------------------------------------------

FORECAST = REPO / "src/test/resources/binary/netcdf-ECMWF/forecast.nc"


@pytest.mark.skipif(not FORECAST.exists(), reason="the ECMWF forecast file is not in the checkout")
def test_netcdf_time_dim_on_a_real_forecast(spark, capsys):
    import netCDF4

    assert spark.conf.get("spark.sql.session.timeZone") in ("UTC", "Etc/UTC")
    df = ex.netcdf_time_dim(spark, str(FORECAST))
    got = [r["time"] for r in df.select("time").orderBy("time").collect()]
    with netCDF4.Dataset(str(FORECAST)) as ds:
        v = ds.variables["time"]
        want = [
            dt.datetime(*w.timetuple()[:6])
            for w in netCDF4.num2date(v[:], v.units, v.calendar)
        ]
    assert len(got) == 9 and got == want  # one tile per step, each with its own UTC instant
    assert shown(capsys) == ex.netcdf_time_dim_output.strip()


def test_zarr_tile_time_is_a_timestamp(spark, cube):
    df = ex.zarr_tile_time(spark, cube)
    got = [r["time"] for r in df.select("time").distinct().orderBy("time").collect()]
    assert dict(df.dtypes)["time"] == "timestamp"
    assert got == [dt.datetime(2023, 1, 1, h) for h in (0, 2)]


def test_the_arco_era5_block_names_real_options():
    import inspect

    from databricks.labs.gbx.sample import ArcoEra5Downloader

    params = set(inspect.signature(ArcoEra5Downloader.download).parameters)
    for opt in ("variables", "start", "end", "bbox", "name"):
        assert opt in params and f"{opt}=" in ex.ARCO_ERA5_CUT
    compile(ex.ARCO_ERA5_CUT, "arco", "exec")


# --- the notebook slider ------------------------------------------------------------------------------------------


def test_series_slider_returns_a_page_with_a_slider(spark, frames, names, tmp_path, monkeypatch):
    import builtins

    import databricks.labs.gbx.vizx._interactive as itx

    table, root = names(), str(tmp_path / "s")
    ex.write_hourly_table(spark, frames, table)
    ex.export_series_pmtiles(spark, table, root)
    monkeypatch.setattr(itx, "_notebook_display_html", lambda: None)
    real_import = builtins.__import__

    def no_ipython(name, *a, **k):
        if name == "IPython.display":
            raise ImportError("off for the test")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", no_ipython)
    html = ex.series_slider(root)
    assert isinstance(html, str) and 'type="range"' in html
    for h in range(6):
        assert f"2026-06-01T0{h}:00:00Z" in html


# --- the client snippets ------------------------------------------------------------------------------------------


def test_client_snippets_use_the_files_the_writers_make(spark, frames, names, tmp_path):
    table = names()
    ex.write_hourly_table(spark, frames, table)
    pm = str(tmp_path / "pm")
    ex.export_series_pmtiles(spark, table, pm)
    fo = str(tmp_path / "fo")
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_folder

    gbx_tiles_to_folder(spark, table, fo, time="all")
    # the PMTiles snippet reads series.pmtiles and series.time.default; the folder snippet tilejson.tiles[0]
    assert "{time}" in series_doc(pm)["pmtiles"] and series_doc(pm)["time"]["default"]
    assert 'series.pmtiles.replace("{time}", token)' in ex.MAPLIBRE_PMTILES_SERIES
    tj = series_doc(fo, "tilejson.json")
    assert tj["tiles"][0].startswith("{time}/") and "tilejson.tiles[0].replace" in ex.OPENLAYERS_FOLDER_SERIES
    assert tj["time"]["tokens"] and "tilejson.time.tokens" in ex.OPENLAYERS_FOLDER_SERIES
    for js in (ex.OPENLAYERS_GEOJSON, ex.LEAFLET_GEOJSON, ex.MAPLIBRE_GEOJSON):
        assert "{z}/{x}/{y}.geojson" in js


@pytest.mark.skipif(shutil.which("node") is None, reason="node is not installed")
@pytest.mark.parametrize(
    "name",
    [
        "MAPLIBRE_PMTILES_SERIES",
        "OPENLAYERS_FOLDER_SERIES",
        "OPENLAYERS_GEOJSON",
        "LEAFLET_GEOJSON",
        "MAPLIBRE_GEOJSON",
        "MAPLIBRE_TIME_FILTER",
    ],
)
def test_the_client_snippets_parse(name, tmp_path):
    src = getattr(ex, name)
    path = tmp_path / f"{name}.mjs"
    path.write_text(src)
    done = subprocess.run(["node", "--check", str(path)], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


def test_the_page_follows_the_house_rules():
    page = DOCS / "writers" / "tile-series.mdx"
    if not page.exists():
        pytest.skip("the page is not written yet")
    text = page.read_text()
    assert not re.findall(r"\bwave[ -]?\d+|\btask \d+|\bruling", text, re.I)
    sidebar = (REPO / "docs" / "sidebars.js").read_text()
    assert "'writers/tile-series'" in sidebar
