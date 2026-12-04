"""`_layer` pinned to the notebooks: each builder runs next to the notebook's own cell (03_datasets_to_h3, config_nb), on the
same inputs, and the outputs are compared. A local Spark session stands in for the workspace; a call that needs a gbx_* SQL
function is compared by the SQL it sends."""
import datetime as dt
import functools
import math
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from tests._nb import cell_namespace, functions_namespace

pyspark = pytest.importorskip("pyspark")

TRANSFORMATIONS = Path(__file__).resolve().parents[1] / "transformations"
if str(TRANSFORMATIONS) not in sys.path:
    sys.path.insert(0, str(TRANSFORMATIONS))

import _fit as FIT  # noqa: E402
import _layer as L  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

NB03, CFG = "03_datasets_to_h3.ipynb", "config_nb.ipynb"
CONSTANTS = ("MONTHS", "RETILE_PX", "FANOUT", "CALL_ROWS", "HLS_SCENE_PX", "GRID_COVERAGE", "WIND_SCALE", "NORMALS_TO_MM",
             "GRIDMET_HEAT_VARS")


@pytest.fixture(scope="module")
def spark():
    import os

    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()
    yield s


@pytest.fixture(scope="module")
def settings():
    return functions_namespace(CFG, 3, CONSTANTS)


def stage4_to_mm():
    from databricks.labs.gbx.sample import stage4 as stage4_source

    return functions_namespace(CFG, 9, ("STAGE4_TO_MM",), {"stage4_source": stage4_source})["STAGE4_TO_MM"]


def nb_config(spark, settings, **over):
    """config_nb cell 10 (the tile helpers, ATTRIBUTES) as a namespace over the notebook's own settings."""
    pre = dict(settings, F=F, DataFrame=DataFrame, functools=functools, math=math, spark=spark, SEASONS=[2023],
               STAGE4_TO_MM=stage4_to_mm(), USE_NCLIMGRID=False, EARTHDATA_READY=True, NDVI_ENGINE="mapalgebra",
               HLS_MASK_BITS=(1,), aoi_wkt=lambda: "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))", get_aoi_bbox=lambda: (0, 0, 1, 1))
    pre.update(over)
    pre.update(functions_namespace(CFG, 9, ("NDVI_EXPR", "NDVI_PYFUNC", "ndvi_sql"),
                                   {"NDVI_ENGINE": pre["NDVI_ENGINE"], "HLS_MASK_BITS": pre["HLS_MASK_BITS"]}))
    return cell_namespace(CFG, 10, pre)


# ---- constants and the attribute table -----------------------------------------------------------------------------------

def test_the_settings_are_the_notebooks(settings):
    for name, mine in (("MONTHS", L.MONTHS), ("RETILE_PX", L.RETILE_PX), ("FANOUT", L.FANOUT), ("CALL_ROWS", L.CALL_ROWS),
                       ("HLS_SCENE_PX", L.HLS_SCENE_PX), ("GRID_COVERAGE", L.GRID_COVERAGE), ("WIND_SCALE", L.WIND_SCALE),
                       ("NORMALS_TO_MM", L.NORMALS_TO_MM), ("GRIDMET_HEAT_VARS", L.GRIDMET_HEAT_VARS)):
        assert settings[name] == mine, name
    assert stage4_to_mm() == L.STAGE4_TO_MM


def test_the_attribute_table_and_the_parts_are_the_notebooks(spark, settings):
    ns = nb_config(spark, settings)
    assert ns["ATTRIBUTES"] == L.ATTRIBUTES
    nb3 = functions_namespace(NB03, 5, ("DATASETS", "part_names"), {"ATTRIBUTES": ns["ATTRIBUTES"], "EARTHDATA_READY": True})
    assert nb3["DATASETS"] == L.DATASETS
    assert nb3["part_names"]() == L.part_names()
    assert L.part_names()[-3:] == ["precip_anomaly", "hls_l30", "hls_s30"]


def test_the_aoi_polygon_is_the_notebooks_for_both_areas(settings):
    from _config import DEFAULTS, _build

    nb = functions_namespace(CFG, 3, ("FULL_AOI", "DEMO_BBOX", "IOWA_BBOX", "get_aoi_bbox", "aoi_wkt"))
    for full in (False, True):
        nb["FULL_AOI"] = full
        c = _build(lambda k: str(full).lower() if k == "full_aoi" else DEFAULTS[k])
        assert c["aoi_wkt"] == nb["aoi_wkt"]()


# ---- SQL text -------------------------------------------------------------------------------------------------------------

def test_band_to_date_sql_for_every_rule(spark, settings):
    nb = nb_config(spark, settings)
    for rule in ("tile_date", "day_of_year", "month_offset"):
        assert L.band_to_date_sql(rule) == nb["band_to_date_sql"](rule)
        assert L.band_to_date_sql(rule, "c.band") == nb["band_to_date_sql"](rule, "c.band")


@pytest.mark.parametrize("bits,engine", [((1,), "mapalgebra"), ((1, 3), "derivedband")])
def test_ndvi_sql_is_the_notebooks(bits, engine):
    cell9 = functions_namespace(CFG, 9, ("NDVI_EXPR", "NDVI_PYFUNC", "ndvi_sql"), {"NDVI_ENGINE": engine, "HLS_MASK_BITS": bits})
    assert L.NDVI_EXPR == cell9["NDVI_EXPR"]
    assert L.ndvi_engine(bits) == engine
    args = ("gbx_rst_fromfile(r)", "gbx_rst_fromfile(n)", "gbx_rst_fromfile(f)")
    assert L.ndvi_sql(*args, mask_bits=bits) == cell9["ndvi_sql"](*args)


@pytest.mark.parametrize("n,px", [(0, 256), (7, 256), (500, 256), (500, 512), (3, 3660)])
def test_call_partitions_is_the_notebooks(spark, settings, n, px):
    assert L.call_partitions(n, px) == nb_config(spark, settings)["call_partitions"](n, px)


# ---- Spark builders ---------------------------------------------------------------------------------------------------------

def rows_of(df):
    return sorted(tuple(r) for r in df.collect())


def test_spread_key_is_the_notebooks(spark, settings):
    nb = nb_config(spark, settings)
    df = spark.createDataFrame([(f"scene{i:02d}",) for i in range(20)], "scene_id string")
    assert rows_of(L.spread_key(spark, df, "scene_id", 8)) == rows_of(nb["spread_key"](df, "scene_id", 8))
    assert len({r[1] for r in rows_of(L.spread_key(spark, df, "scene_id", 8))}) == 8  # one key a partition


STATES = [(dt.date(2023, 5, d), c, 2.0 + d + c, 1.0 + c / 10) for d in (1, 2, 3) for c in (10, 11)] + \
         [(dt.date(2023, 6, 1), 10, 7.0, 0.5), (dt.date(2022, 5, 1), 10, 99.0, 1.0), (dt.date(2023, 12, 1), 10, 99.0, 1.0)]


def states(spark):
    return spark.createDataFrame([(d, c, m, w, 7) for d, c, m, w in STATES],
                                 "day date, attr_h3_cellid long, attr_measure double, pixel_weight double, attr_h3_res int")


@pytest.mark.parametrize("how", ["sum", "avg"])
def test_monthly_reduce_is_the_notebooks(spark, settings, how):
    nb = nb_config(spark, settings)
    keys, months, extra = ["attr_h3_cellid"], (5, 6, 7), [F.avg("pixel_weight").alias("w")]
    mine = L.monthly_reduce(states(spark), "attr_measure", how, months, 2.0, keys, extra=extra, seasons=[2023])
    theirs = nb["monthly_reduce"](states(spark), "attr_measure", how, months, 2.0, keys, extra=extra, seasons=[2023])
    assert mine.columns == theirs.columns and rows_of(mine) == rows_of(theirs) and rows_of(mine)


def test_monthly_reduce_needs_its_seasons(spark):
    with pytest.raises(ValueError, match="seasons is required"):
        L.monthly_reduce(states(spark), "attr_measure", "sum", (5,), 1.0, ["attr_h3_cellid"])


def test_monthly_is_the_notebooks(spark, settings):
    nb3 = functions_namespace(NB03, 3, ("monthly",), {"F": F, "monthly_reduce": nb_config(spark, settings)["monthly_reduce"]})
    mine = L.monthly(states(spark), "stage4", "precip_mm", "sum", (5, 6), 25.4, [2023])
    theirs = nb3["monthly"](states(spark), "stage4", "precip_mm", "sum", (5, 6), 25.4, [2023])
    assert mine.columns == theirs.columns == ["dataset", "collect_date", "attr_name", "attr_h3_res", "attr_h3_cellid",
                                             "attr_measure", "pixel_weight"]
    assert rows_of(mine) == rows_of(theirs) and rows_of(mine)


def test_precip_anomaly_is_the_notebooks(spark):
    def row(ds, attr, d, cell, m, w):
        return (ds, d, attr, 7, cell, m, w)

    data = [row("stage4", "precip_mm", dt.date(2023, 7, 1), 1, 100.0, 1.0), row("normals", "precip_normal_mm", dt.date(2023, 7, 1), 1, 80.0, 2.0),
            row("stage4", "precip_mm", dt.date(2023, 7, 1), 2, 50.0, 1.0),  # no normal: not joined
            row("stage4", "precip_mm", dt.date(2024, 7, 1), 1, 5.0, 1.0), row("normals", "precip_normal_mm", dt.date(2024, 7, 1), 1, 4.0, 1.0),
            row("gridmet", "wind_speed_ms", dt.date(2023, 7, 1), 1, 3.0, 1.0)]
    ddl = "dataset string, collect_date date, attr_name string, attr_h3_res int, attr_h3_cellid long, attr_measure double, pixel_weight double"
    table = spark.createDataFrame(data, ddl)
    stub = types.SimpleNamespace(table=lambda name: table)
    nb = functions_namespace(NB03, 9, ("precip_anomaly",), {"spark": stub, "F": F})
    season = table.where("collect_date >= DATE'2023-01-01' AND collect_date < DATE'2024-01-01'")
    mine, theirs = L.precip_anomaly(season), nb["precip_anomaly"](2023)
    assert mine.columns == theirs.columns and rows_of(mine) == rows_of(theirs)
    assert rows_of(mine) == [("precip_anomaly", dt.date(2023, 7, 1), "precip_anom_mm", 7, 1, 20.0, 1.0)]


def test_hls_measures_is_the_notebooks(spark):
    st = states(spark)
    nb = functions_namespace(NB03, 11, ("hls_measures",), {"F": F, "daily_states": lambda name, seasons: st})
    mine, theirs = L.hls_measures(st, "hls_l30"), nb["hls_measures"]("hls_l30", 2023)
    assert mine.columns == theirs.columns and rows_of(mine) == rows_of(theirs)


def failed_tiles(spark):
    ddl = "collect_date date, tile struct<raster:binary,metadata:map<string,string>>"
    ok = (dt.date(2023, 8, 1), (b"x", {}))
    bad = (dt.date(2023, 8, 2), (None, {"last_error": "over the memory cap"}))
    empty = (dt.date(2023, 8, 3), (None, {}))  # no raster and no error: an empty tile, not a failed call
    return spark.createDataFrame([ok, bad, empty], ddl), spark.createDataFrame([ok, empty], ddl)


def test_a_failed_tile_stops_the_write_with_the_notebooks_message(spark, settings):
    nb = nb_config(spark, settings)
    bad, good = failed_tiles(spark)
    with pytest.raises(Exception) as mine:
        L.stop_on_failed_tiles(bad, "hls_l30").collect()
    with pytest.raises(Exception) as theirs:
        nb["stop_on_failed_tiles"](bad, "hls_l30").collect()
    for err in (mine, theirs):
        assert "over the memory cap" in str(err.value) and "hls_l30: a tile has no raster (tile date 2023-08-02)" in str(err.value)
    assert rows_of(L.stop_on_failed_tiles(good, "hls_l30")) == rows_of(nb["stop_on_failed_tiles"](good, "hls_l30"))


def test_check_tiles_is_the_notebooks(spark, settings):
    nb = nb_config(spark, settings)
    bad, good = failed_tiles(spark)
    with pytest.raises(L.FailedTilesError, match="1 of 3 tiles have no raster. An error: over the memory cap"):
        FIT.check_tiles(bad, "hls_l30")
    with pytest.raises(nb["FailedTilesError"], match="1 of 3 tiles have no raster. An error: over the memory cap"):
        nb["check_tiles"](bad, "hls_l30")
    assert FIT.check_tiles(good, "hls_l30") is good and nb["check_tiles"](good, "hls_l30") is good


@pytest.mark.parametrize("bands", [None, 1, 365, 4096])
def test_retile_px_is_the_notebooks(settings, bands):
    nb = functions_namespace(NB03, 3, ("retile_px",), {"F": F, "RETILE_PX": settings["RETILE_PX"]})
    tiles = MagicMock()
    tiles.where.return_value.select.return_value.limit.return_value.first.return_value = None if bands is None else (bands,)
    assert FIT.retile_px(tiles) == nb["retile_px"](tiles)
    assert FIT.retile_px(tiles, 128) <= 128


# ---- the gridding calls, by the SQL they send ---------------------------------------------------------------------------------

def recording(tiles_rule):
    """A Spark stand-in that records every spark.sql call, and the tiles frame that reports its date rule."""
    spark = MagicMock(name="spark")
    sql_result = MagicMock(name="sql_result")
    spark.sql.return_value = sql_result
    tiles = MagicMock(name="tiles")
    tiles.withColumn.return_value = tiles  # stop_on_failed_tiles on a stand-in
    tiles.where.return_value.select.return_value.limit.return_value.first.return_value = (3,)
    tiles.select.return_value.first.return_value = {"band_date_rule": tiles_rule}
    return spark, tiles, sql_result


def recorded(spark, tiles, sql_result):
    return {"sql": [c.args[0] for c in spark.sql.call_args_list],
            "views": [c.args[0] for c in tiles.createOrReplaceTempView.call_args_list]
            + [c.args[0] for c in sql_result.repartition.return_value.selectExpr.return_value.createOrReplaceTempView.call_args_list],
            "repartition": sql_result.repartition.call_args, "select": sql_result.repartition.return_value.selectExpr.call_args}


@pytest.mark.parametrize("dataset,rule", [("stage4", "tile_date"), ("gridmet", "day_of_year"), ("normals", "month_offset"),
                                          ("gridmet_tmmx", "day_of_year")])
def test_daily_states_sends_the_notebooks_sql(spark, settings, dataset, rule):
    nb = functions_namespace(NB03, 3, ("retile_px", "daily_states"), {"F": F})
    nbc = nb_config(spark, settings)
    s1, t1, r1 = recording(rule)
    nb.update(spark=s1, RES={dataset: 7}, GRID_COVERAGE=L.GRID_COVERAGE, SEASONS=[2023], RETILE_PX=256, FANOUT=512,
              dataset_tiles=lambda *a, **k: t1, stop_on_failed_tiles=nbc["stop_on_failed_tiles"], band_to_date_sql=nbc["band_to_date_sql"],
              hls=MagicMock(), HLS_DIR="/x", CALL_ROWS=4, call_partitions=nbc["call_partitions"])
    nb["daily_states"](dataset, [2023])
    s2, t2, r2 = recording(rule)
    px = FIT.retile_px(t2)  # land measures these two once; the notebook reads them from the first tile on every call
    L.daily_states(s2, t2, dataset, 7, "complete", rule=rule, px=px)
    assert recorded(s2, t2, r2) == recorded(s1, t1, r1)
    assert len(recorded(s2, t2, r2)["sql"]) == 2 and "gbx_rst_h3_rastertogrid_partial" in str(recorded(s2, t2, r2)["select"])


@pytest.mark.parametrize("dataset", ["hls_l30", "hls_s30"])
def test_hls_daily_states_sends_the_notebooks_sql(spark, settings, dataset):
    nb = functions_namespace(NB03, 3, ("retile_px", "daily_states"), {"F": F})
    nbc = nb_config(spark, settings)
    s1, t1, r1 = recording("tile_date")
    hls = MagicMock()
    hls.read_scenes.return_value.where.return_value.count.return_value = 40
    nb.update(spark=s1, RES={dataset: 12}, GRID_COVERAGE=L.GRID_COVERAGE, SEASONS=[2023], RETILE_PX=256, FANOUT=512,
              dataset_tiles=lambda *a, **k: t1, stop_on_failed_tiles=nbc["stop_on_failed_tiles"], band_to_date_sql=nbc["band_to_date_sql"],
              hls=hls, HLS_DIR="/x", CALL_ROWS=4, call_partitions=nbc["call_partitions"])
    nb["daily_states"](dataset, [2023])
    s2, t2, r2 = recording("tile_date")
    L.daily_states(s2, t2, dataset, 12, L.GRID_COVERAGE[dataset], rule="tile_date", px=256, is_hls=True, n_part=L.call_partitions(40, 256))
    got, want = recorded(s2, t2, r2), recorded(s1, t1, r1)
    assert got == want
    assert "'sparse'" in str(got["select"]) and "s.scene_id AS part_id" in got["sql"][0] and got["repartition"].args[0] == 40 * 225 // 4


def test_a_dataset_view_name_keeps_flows_apart():
    s, t, r = recording("tile_date")
    L.daily_states(s, t, "stage4", 7, rule="tile_date", px=256, view="stage4_2023")
    assert "_tiles_stage4_2023" in s.sql.call_args_list[0].args[0] and "_parts_stage4_2023" in s.sql.call_args_list[1].args[0]


@pytest.mark.parametrize("dataset,bits,engine", [("hls_l30", (1,), "mapalgebra"), ("hls_s30", (1, 3), "derivedband")])
def test_hls_tiles_send_the_notebooks_ndvi_expression(spark, settings, monkeypatch, dataset, bits, engine):
    wkt = "POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))"
    fanned = MagicMock(name="fanned")
    spread_calls = []

    def fake_spread(*a):
        spread_calls.append(a[-2:])
        out = MagicMock()
        out.repartition.return_value = fanned
        return out

    sc1 = MagicMock()
    nb = nb_config(spark, settings, NDVI_ENGINE=engine, HLS_MASK_BITS=bits, aoi_wkt=lambda: wkt)
    nb.update(hls=MagicMock(), spread_key=lambda df, col, n=None: fake_spread(df, col, n), spark=spark, HLS_DIR="/x")
    nb["hls"].read_scenes.return_value.where.return_value = sc1
    nb["dataset_tiles"](dataset, with_scene=True, seasons=[2023])
    theirs = fanned.selectExpr.call_args
    fanned.reset_mock()
    monkeypatch.setattr(L, "spread_key", lambda spark_, df, col, n: fake_spread(df, col, n))
    L.hls_tiles(spark, sc1, dataset, wkt, bits, 512)
    assert fanned.selectExpr.call_args == theirs and engine in ("mapalgebra", "derivedband")
    assert spread_calls[0] == ("scene_id", None)  # the notebook leaves n to spread_key, whose default is FANOUT
    assert spread_calls[1] == ("scene_id", settings["FANOUT"])


# ---- scenes from the inventory --------------------------------------------------------------------------------------------

SCENE_FILES = [f"HLS.L30.T15TVG.2023216T165851.v2.0.{b}.tif" for b in ("B04", "B05", "Fmask", "B03")] + \
              [f"HLS.S30.T15TVG.2023217T170000.v2.0.{b}.tif" for b in ("B04", "B05", "B8A", "Fmask")] + \
              [f"HLS.S30.T15TVH.2023218T170000.v2.0.{b}.tif" for b in ("B04", "B8A")] + ["notes.tif"]  # the last scene has no Fmask


def test_scenes_of_the_inventory_are_the_librarys_scenes(spark, tmp_path):
    from databricks.labs.gbx.sample.hls import HlsDownloader

    for name in SCENE_FILES:
        (tmp_path / name).write_bytes(b"")
    inv = spark.createDataFrame([(f"dbfs:{tmp_path}/{n}", dt.date(2023, 8, 4)) for n in SCENE_FILES], "path string, collect_date date")
    want = HlsDownloader().read_scenes(spark, str(tmp_path))
    got = L.hls_scenes(inv)
    cols = ["scene_id", "sensor", "mgrs_tile", "red_path", "nir_path", "fmask_path"]
    assert rows_of(got.select(*cols)) == rows_of(want.select(*cols)) and got.count() == 2
    assert {r[0] for r in got.select("sensor").collect()} == {"L30", "S30"}


# ---- the fix round: file reads, the Stage IV date, temp views, and the parts ---------------------------------------------------

def test_file_tiles_fail_on_a_bad_file_like_the_notebooks_batch_read(spark, monkeypatch):
    import databricks.labs.gbx.ds.paths as paths

    seen = {}

    def fake_read_paths(df, fmt, options=None, **kw):
        seen.update(kw, fmt=fmt)
        return MagicMock()

    monkeypatch.setattr(paths, "read_paths", fake_read_paths)
    inv = spark.createDataFrame([("dbfs:/Volumes/c/s/v/grace/a.nc4", dt.date(2023, 5, 1))], "path string, collect_date date")
    L.file_tiles(inv, {"variable": "gws_inst"}, "/x/a.nc4", "gws_inst", "tile_date", F.col("inv_date"))
    assert seen["on_error"] == "fail" and seen["fmt"] == "netcdf_gbx"


def test_the_inventorys_stage4_date_is_the_notebooks_date_shift(spark):
    import _downloads as D

    nb = functions_namespace(CFG, 9, ("STAGE4_DATE_SQL",))
    paths = [f"dbfs:/Volumes/c/s/v/stage4/nws_precip_1day_{d}_conus.nc" for d in ("20230502", "20230101", "20231231", "20240301")]
    df = spark.createDataFrame([(p,) for p in paths], "path string")
    mine = df.select("path", D.collect_date_column("stage4").alias("d"))
    theirs = df.select("path", F.expr(nb["STAGE4_DATE_SQL"].replace("source", "path")).alias("d"))
    assert rows_of(mine) == rows_of(theirs)
    assert dict(rows_of(mine))[paths[1]] == dt.date(2022, 12, 31)  # the 12Z total of Jan 1 counts for the day before


def test_no_two_parts_name_the_same_temp_view():
    seasons = (2022, 2023, 2025)
    names = [L.view_name(part, key, s) for part in L.part_names() for key in L.part_keys(part) for s in seasons]
    assert len(names) == len(set(names))
    # the anomaly grids Stage IV and the normals again, under its own names, not the stage4 and normals flows' views
    assert L.view_name("precip_anomaly", "stage4", 2023) != L.view_name("stage4", "stage4", 2023)
    assert L.part_keys("gridmet_heat") == ["gridmet_tmmx", "gridmet_vpd"] and L.part_keys("hls_s30") == ["hls_s30"]


def test_the_anomaly_guard_names_both_resolutions():
    L.require_same_resolution(7, 7)
    with pytest.raises(ValueError, match="res 7 and the normals at res 8"):
        L.require_same_resolution(7, 8)


def silver_module(monkeypatch, tmp_path):
    from tests.test_layer_flows import load

    return load(monkeypatch, tmp_path)[1]


def all_markers(res=7, season=2023):
    """The markers of every part, with the values land measured (fixed here)."""
    out = {}
    for part in L.part_names():
        out[f"{part}@{season}"] = {"h3_res": res, "keys": {k: {"h3_res": res, "retile_px": 256, "band_date_rule": "tile_date",
                                                              "schema_file": "/raw/f.nc" if k in L.FILE_READ_KEYS else None,
                                                              "n_scenes": 4, "n_partitions": 512}
                                                          for k in L.part_keys(part)}}
    return out


@pytest.mark.parametrize("dataset", ["stage4", "normals", "gridmet", "gridmet_heat", "grace"])
def test_season_rows_grids_each_attribute_as_the_notebooks_season_rows(spark, settings, monkeypatch, tmp_path, dataset):
    """NB03 `season_rows`: for each ATTRIBUTES row of the dataset, `monthly(daily_states(key, [season]), ...)`, unioned."""
    calls = {"nb": [], "mine": []}
    nbc = nb_config(spark, settings)
    nb = functions_namespace(NB03, 5, ("season_rows",), {
        "ATTRIBUTES": nbc["ATTRIBUTES"], "functools": functools, "DataFrame": types.SimpleNamespace(unionByName=lambda a, b: a),
        "daily_states": lambda key, seasons: calls["nb"].append(("daily", key, seasons)) or key,
        "monthly": lambda states, ds, attr, how, months, scale, seasons: calls["nb"].append(
            ("monthly", states, ds, attr, how, months, scale, seasons)) or states})
    nb["season_rows"](dataset, 2023)
    mod = silver_module(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "_season_states", lambda spark_, c, key, season, view, params: calls["mine"].append(
        ("daily", key, [season])) or key)
    monkeypatch.setattr(mod, "monthly", lambda states, ds, attr, how, months, scale, seasons: calls["mine"].append(
        ("monthly", states, ds, attr, how, months, scale, seasons)) or states)
    monkeypatch.setattr(mod, "season_frames", lambda parts: parts[0])
    mod.season_rows(MagicMock(), {}, dataset, 2023, all_markers())
    assert calls["mine"] == calls["nb"] and len(calls["nb"]) >= 2


@pytest.mark.parametrize("name", ["stage4", "normals", "gridmet", "gridmet_heat", "grace", "precip_anomaly", "hls_l30", "hls_s30"])
def test_build_part_dispatches_as_the_notebooks_build_part(spark, settings, monkeypatch, tmp_path, name):
    """NB03 `build_part`: the anomaly, an HLS dataset, or `season_rows`. The bundle grids the anomaly's two inputs itself, where the
    notebook reads the rows the table holds."""
    got = {"nb": [], "mine": []}
    nb = functions_namespace(NB03, 11, ("build_part", "hls_measures"), {
        "F": F, "precip_anomaly": lambda season: got["nb"].append(("anomaly", season)),
        "daily_states": lambda ds, seasons: got["nb"].append(("hls_states", ds, seasons)),
        "season_rows": lambda ds, season: got["nb"].append(("rows", ds, season))})
    nb["hls_measures"] = lambda ds, season: got["nb"].append(("hls", ds, season))
    nb["build_part"].__globals__["hls_measures"] = nb["hls_measures"]
    nb["build_part"](name, 2023)
    mod = silver_module(monkeypatch, tmp_path)
    monkeypatch.setattr(mod, "register_gbx", lambda spark_: None)
    monkeypatch.setattr(mod, "with_h3_string", lambda df: df)
    monkeypatch.setattr(mod, "season_rows", lambda spark_, c, ds, season, info, part=None: (
        got["mine"].append(("rows", ds, season)), MagicMock())[-1])
    monkeypatch.setattr(mod, "_season_states", lambda spark_, c, key, season, view, params: got["mine"].append(
        ("hls_states", key, season)))
    monkeypatch.setattr(mod, "hls_measures", lambda states, ds: got["mine"].append(("hls", ds, 2023)))
    monkeypatch.setattr(mod, "precip_anomaly", lambda rows: got["mine"].append(("anomaly", 2023)))
    mod.build_part(MagicMock(), {}, name, 2023, all_markers())
    if name == "precip_anomaly":  # the notebook reads Stage IV and normals rows; the bundle grids those two datasets
        assert got["nb"] == [("anomaly", 2023)]
        assert got["mine"] == [("rows", "stage4", 2023), ("rows", "normals", 2023), ("anomaly", 2023)]
    elif name.startswith("hls_"):
        assert got["nb"] == [("hls", name, 2023)] and got["mine"] == [("hls_states", name, 2023), ("hls", name, 2023)]
    else:
        assert got["mine"] == got["nb"] == [("rows", name, 2023)]


def test_the_gridding_of_a_key_uses_the_markers_values_and_no_action(spark, monkeypatch, tmp_path):
    """`_season_states` hands `daily_states` exactly what land measured: no tile is read to find them."""
    mod = silver_module(monkeypatch, tmp_path)
    seen = {}
    monkeypatch.setattr(mod, "part_tiles", lambda *a, **k: "TILES")
    monkeypatch.setattr(mod, "daily_states", lambda spark_, tiles, key, res, cov, **kw: seen.update(res=res, cov=cov, **kw) or "STATES")
    c = {"bbox": (0, 0, 1, 1), "aoi_wkt": "W", "hls_mask_bits": [1], "raw_dir": "/raw"}
    p = all_markers(res=12)["hls_s30@2023"]["keys"]["hls_s30"]
    p = {**p, "n_partitions": 9001, "retile_px": 256}
    assert mod._season_states(MagicMock(), c, "hls_s30", 2023, "v", p) == "STATES"
    assert seen == {"res": 12, "cov": "sparse", "rule": "tile_date", "px": 256, "is_hls": True, "n_part": 9001, "view": "v"}
    mod._season_states(MagicMock(), c, "stage4", 2023, "v", {**p, "retile_px": 147, "band_date_rule": "tile_date"})
    assert seen["n_part"] == L.FANOUT and seen["px"] == 147 and seen["cov"] == "complete" and seen["is_hls"] is False


def test_the_stage4_read_is_the_notebooks(spark, settings, monkeypatch):
    """The notebook's `dataset_tiles("stage4")`: `StageIvDownloader.read(spark, STAGE4_DIR)` (source, tile), dated by STAGE4_DATE_SQL,
    this season's days, `band_date_rule` tile_date, clipped. The bundle's read is the same call, the same date, the same filter."""
    import databricks.labs.gbx.sample.stage4 as lib

    names = [f"nws_precip_1day_{d}_conus.nc" for d in ("20230101", "20230502", "20230503", "20240101", "20240502")]
    files = spark.createDataFrame([(f"file:/Volumes/c/s/v/stage4/{n}", f"tile:{n}") for n in names], "source string, tile string")
    reads = []

    class FakeDownloader:
        def __init__(self, *a, **k):
            pass

        def read(self, spark_, out_dir):
            reads.append(out_dir)
            return files

    nbc = nb_config(spark, settings)
    cell9 = functions_namespace(CFG, 9, ("STAGE4_DATE_SQL",))
    nb = dict(nbc, stage4=FakeDownloader(), STAGE4_DIR="/Volumes/c/s/v/stage4", STAGE4_DATE_SQL=cell9["STAGE4_DATE_SQL"],
              _clip=lambda df: df, SEASONS=[2023], get_aoi_bbox=lambda: (0, 0, 1, 1))
    theirs = nbc["dataset_tiles"].__globals__  # the notebook function reads these globals
    theirs.update({k: nb[k] for k in ("stage4", "STAGE4_DIR", "STAGE4_DATE_SQL", "_clip")})
    want = nbc["dataset_tiles"]("stage4", seasons=[2023])
    assert L.STAGE4_DATE_SQL == cell9["STAGE4_DATE_SQL"]
    monkeypatch.setattr(lib, "StageIvDownloader", FakeDownloader)
    monkeypatch.setattr(L, "clip_tiles", lambda df, wkt: df)
    inv = spark.createDataFrame([(f"dbfs:/Volumes/c/s/v/stage4/{n}", dt.date(2023, 5, 1)) for n in names[1:3]],
                                "path string, collect_date date")
    got = L.stage4_tiles(spark, inv, "W", "/Volumes/c/s/v/stage4", 2023, n=4)
    assert reads == ["/Volumes/c/s/v/stage4"] * 2 and got.columns == want.columns
    assert rows_of(got) == rows_of(want.where("collect_date BETWEEN '2023-05-01' AND '2023-05-31'"))  # the notebook also reads Dec 31 (a month no score takes) and no inventory
    assert {r[1] for r in rows_of(got)} == {dt.date(2023, 5, 1), dt.date(2023, 5, 2)}


def test_netcdf_read_options_are_the_library_readers():
    """The normals and gridMET reads pass each library reader's own band dimension (normals: the month; gridMET: the day)."""
    import _layer as LY
    from databricks.labs.gbx.sample import gridmet, nclimgrid

    seen = {}

    def inv(name):
        return name

    def fake_file_tiles(rows, opts, schema_file, dataset, rule, date_col):
        seen[dataset] = opts
        return None

    real = LY.file_tiles
    LY.file_tiles = fake_file_tiles
    try:
        F = LY.F
        orig_make_date, orig_lit, orig_col = F.make_date, F.lit, F.col
        F.make_date = lambda *a: None
        F.lit = lambda x: x
        try:
            LY.part_tiles(None, "normals", 2023, inv, (0, 0, 1, 1), "POLYGON EMPTY", (1,), "s.nc")
        finally:
            F.make_date, F.lit, F.col = orig_make_date, orig_lit, orig_col
    finally:
        LY.file_tiles = real
    assert seen["normals"]["bandDim"] == nclimgrid.TIME_DIM
    assert seen["normals"]["bandDim"] != gridmet.TIME_DIM
