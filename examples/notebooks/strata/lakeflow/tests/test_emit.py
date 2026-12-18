"""The EMIT methane layer: the secret and the skip, the land source, the bronze and silver rows, the tiles' pure parts and the bundle wiring."""

import json
import os
import types
from pathlib import Path

import pytest
import yaml

from land import emit_secret, land_task, sources
from shapely_geo import SHAPELY
from tiles import _emit as E
from verify import probes

LAKEFLOW = Path(__file__).resolve().parent.parent
BUNDLE = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
TOKEN = "eyJ-not-a-real-token-value"


class FakeDbutils:
    """`dbutils.secrets.get` with the 2 and 3 argument forms; `calls` records how it was called."""

    def __init__(self, value=TOKEN, exc=None):
        self.value, self.exc, self.calls = value, exc, []
        self.secrets = types.SimpleNamespace(get=self._get)

    def _get(self, *args):
        self.calls.append(args)
        if self.exc:
            raise self.exc
        return self.value


# --- the secret and the skip -----------------------------------------------------------------------------------------------


def test_a_secret_that_is_not_named_gives_a_reason_with_a_fix_and_no_token():
    for scope, key in (("", ""), ("c.s", ""), ("", "k")):
        token, reason = emit_secret.read_token(None, scope, key, dbutils=FakeDbutils())
        assert token is None and "Fix:" in reason and "emit_secret_scope" in reason


def test_a_unity_catalog_secret_is_read_by_catalog_schema_and_key_and_a_classic_one_by_scope_and_key():
    du = FakeDbutils()
    assert emit_secret.read_token(None, "cat.sch", "k", dbutils=du) == (TOKEN, None)
    assert emit_secret.read_token(None, "scope", "k", dbutils=du) == (TOKEN, None)
    assert du.calls == [("cat", "sch", "k"), ("scope", "k")]


def test_an_unreadable_or_empty_secret_is_a_reason_that_never_holds_the_value():
    token, reason = emit_secret.read_token(None, "c.s", "k", dbutils=FakeDbutils(exc=PermissionError(f"denied {TOKEN}")))
    assert token is None and "Fix:" in reason and "PermissionError" in reason and TOKEN not in reason
    token, reason = emit_secret.read_token(None, "c.s", "k", dbutils=FakeDbutils(value="  "))
    assert token is None and "empty" in reason and "Fix:" in reason


def test_the_default_sources_leave_emit_to_its_own_task_and_a_subset_run_names_it():
    assert "emit" in sources.SOURCES and sources.SEPARATE == ("emit",)
    assert land_task.parse_args([]).emit_secret_scope == "" and land_task.parse_args([]).emit_secret_key == ""
    assert land_task._with_emit_token(None, ["dem"], "", "") == ["dem"]


def test_with_no_secret_the_task_skips_emit_says_why_and_goes_on(capsys):
    assert land_task._with_emit_token(None, ["emit"], "", "") == []
    out = capsys.readouterr().out
    assert "emit SKIPPED" in out and "Fix:" in out and "emit_secret_key" in out


def test_with_a_secret_the_token_is_exported_and_never_printed(monkeypatch, capsys):
    monkeypatch.delenv(emit_secret.TOKEN_ENV, raising=False)
    monkeypatch.setattr(emit_secret, "_dbutils", lambda spark: FakeDbutils())
    assert land_task._with_emit_token(None, ["dem", "emit"], "c.s", "k") == ["dem", "emit"]
    assert os.environ[emit_secret.TOKEN_ENV] == TOKEN
    monkeypatch.delenv(emit_secret.TOKEN_ENV)
    assert TOKEN not in capsys.readouterr().out


def test_a_missing_emit_row_does_not_fail_the_run_but_a_missing_wells_row_does():
    rows = {"emit": {"source": "emit", "status": "missing"}}
    out, rc = land_task.finalize({}, {"emit": OSError("down")}, {"emit": "COG"}, ["emit"])
    assert rc == 0 and out[0]["status"] == "missing"
    out, rc = land_task.finalize({}, {"wells_tx": OSError("down")}, {"wells_tx": "GeoJSON"}, ["wells_tx"])
    assert rc == 1


# --- the land source ---------------------------------------------------------------------------------------------------------


def _meta(path, features=1):
    path.write_text(json.dumps({"type": "FeatureCollection", "features": [{"type": "Feature", "properties": {}, "geometry": None}] * features}))
    return str(path)


def test_the_plume_validator_wants_a_json_with_a_feature_and_a_raster_that_opens(tmp_path):
    assert sources.validator_for(sources.SOURCES["emit"]) is sources.emit_valid
    assert sources.emit_valid(_meta(tmp_path / "EMIT_L2B_CH4PLMMETA_002_x.json"))
    assert not sources.emit_valid(_meta(tmp_path / "EMIT_L2B_CH4PLMMETA_002_y.json", features=0))
    assert not sources.emit_valid(str(tmp_path / "EMIT_L2B_CH4PLM_002_x.tif"))


class FakeEmit:
    def __init__(self, rows):
        self.rows, self.short_names, self.bbox = rows, None, None

    def download(self, bbox, out_dir, spark=None):
        self.bbox = bbox
        return types.SimpleNamespace(collect=lambda: self.rows)


def _row(asset, path, ok=True):
    return types.SimpleNamespace(asset_name=asset, out_file_path=path, is_out_file_valid=ok)


def test_the_fetch_searches_the_plume_product_over_the_basin_and_fails_on_a_bad_file(monkeypatch):
    monkeypatch.setattr(sources, "_spark", lambda: None)
    dl = FakeEmit([_row("plm_cog", "/v/a.tif"), _row("plm_geojson", "/v/a.json")])
    assert sources.fetch_emit("/v", downloader=dl) == ["/v/a.tif", "/v/a.json"]
    assert dl.short_names == ["EMITL2BCH4PLM"] and dl.bbox == sources.BASIN_BBOX
    assert sources.NOTES["emit"] == "1 plume complexes over the basin"
    with pytest.raises(OSError, match="1 of 2"):
        sources.fetch_emit("/v", downloader=FakeEmit([_row("plm_cog", None, False), _row("plm_geojson", "/v/a.json")]))
    with pytest.raises(OSError):
        sources.fetch_emit("/v", downloader=FakeEmit([]))


# --- bronze and silver --------------------------------------------------------------------------------------------------------


def _write_plume(folder, name, poly, **over):
    props = {
        "Plume ID": "CH4_PlumeComplex-1", "UTC Time Observed": "2024-08-23T17:34:10Z", "Orbit": "2423611", "DCID": "1408315670",
        "Max Plume Concentration (ppm m)": 2715.0, "Latitude of max concentration": 31.9, "Longitude of max concentration": -103.65,
        "Wind Speed (m/s)": 4.4, "Wind Speed Std (m/s)": 0.2, "Wind Speed Source": "HRRR",
        "Emissions Rate Estimate (kg/hr)": 1622.3, "Emissions Rate Estimate Uncertainty (kg/hr)": 115.4, "Fetch Length (m)": 906.1,
    }
    props.update(over)
    fc = {"type": "FeatureCollection", "features": [{"type": "Feature", "properties": props, "geometry": {"type": "Polygon", "coordinates": [poly]}}]}
    (folder / f"EMIT_L2B_CH4PLMMETA_002_{name}.json").write_text(json.dumps(fc))


SQ = [[-103.66, 31.89], [-103.64, 31.89], [-103.64, 31.91], [-103.66, 31.91], [-103.66, 31.89]]


@pytest.mark.spatial_types
@pytest.mark.parametrize("make", ["missing", "empty", "other_files"])
def test_a_missing_or_empty_folder_gives_an_empty_table_and_lists_nothing_through_geobrix(spark, tmp_path, monkeypatch, make):
    """Building the pipeline graph with no EMIT: no GeoBrix listing and no Spark read of the Volume, only one directory scan."""
    import _emit
    from databricks.labs.gbx.ds import _listing
    from databricks.labs.gbx.sample import EmitDownloader

    def boom(*a, **k):
        raise AssertionError("the folder was listed or read")

    monkeypatch.setattr(_listing, "list_files", boom)
    monkeypatch.setattr(EmitDownloader, "read_plumes", boom)
    folder = tmp_path / "emit"
    if make != "missing":
        folder.mkdir()
    if make == "other_files":
        (folder / "EMIT_L2B_CH4PLM_002_x.tif").write_text("x")  # a COG with no outline file is not a plume row
    out = _emit.bronze_plumes(spark, str(folder), None)
    assert out.count() == 0 and "plume_geom" in out.columns


@pytest.mark.spatial_types
def test_the_registry_has_a_row_for_the_plumes_and_none_when_nothing_landed(spark, tmp_path):
    from _emit import bronze_plumes
    from _prep import prep_emit_plumes
    from _stats import registry_rows
    from pyspark.sql import functions as F

    empty = registry_rows(prep_emit_plumes(bronze_plumes(spark, str(tmp_path / "none"), None), geo=SHAPELY), "strata.emit_plumes", "GeoJSON", geo=SHAPELY, source_crs="EPSG:4326")
    assert empty.where(F.col("rows") > 0).count() == 0
    _write_plume(tmp_path, "a", SQ)
    _write_plume(tmp_path, "b", SQ, **{"DCID": "77"})
    inv = spark.createDataFrame([("emit", "abc", 99)], "source string, sha256 string, bytes long").selectExpr("source", "cast('2026-12-13 00:00:00' as timestamp) fetched_at", "sha256", "bytes")
    row = registry_rows(prep_emit_plumes(bronze_plumes(spark, str(tmp_path), inv), geo=SHAPELY), "strata.emit_plumes", "GeoJSON", geo=SHAPELY, source_crs="EPSG:4326").where(F.col("rows") > 0).collect()
    assert len(row) == 1
    r = row[0]
    assert (r.asset_id, r.layer, r.format, r.source_crs, r.source_srid, r.rows, r.invalid_rows) == ("strata.emit_plumes", "emit_plumes", "GeoJSON", "EPSG:4326", 4326, 2, 0)
    assert r.vertices_max == 5 and r.source_path == str(tmp_path)


@pytest.mark.spatial_types
def test_no_plume_file_gives_empty_tables_with_the_same_columns(spark, tmp_path):
    from _emit import bronze_plumes, silver_plumes

    b = bronze_plumes(spark, str(tmp_path / "nothing"), None)
    assert b.count() == 0 and {"plume_id", "plume_geom", "_source_hash"} <= set(b.columns)
    s = silver_plumes(b, geo=SHAPELY)
    assert s.count() == 0 and "geom" in s.columns


@pytest.mark.spatial_types
def test_the_plume_read_registers_the_geojson_reader_itself(spark, tmp_path, monkeypatch):
    """A pipeline session knows only the readers `declare_ingest` registered: the first fevm refresh failed on `geojson_gbx.DefaultSource`."""
    from databricks.labs.gbx import manager
    from _emit import bronze_plumes

    seen = []
    monkeypatch.setattr(manager, "register_sources", lambda sp, only=None: seen.append(only))
    _write_plume(tmp_path, "a", SQ)
    inv = spark.createDataFrame([("emit", "abc", 9)], "source string, sha256 string, bytes long").selectExpr("source", "current_timestamp() fetched_at", "sha256", "bytes")
    assert bronze_plumes(spark, str(tmp_path), inv).count() == 1
    assert seen == [["geojson_gbx"]]


@pytest.mark.spatial_types
def test_plume_files_become_typed_rows_where_na_is_null_and_the_key_is_scene_and_plume(spark, tmp_path):
    from _emit import bronze_plumes, silver_plumes

    _write_plume(tmp_path, "a", SQ)
    _write_plume(tmp_path, "b", SQ, **{"DCID": "77", "Wind Speed (m/s)": "NA", "Emissions Rate Estimate (kg/hr)": "NA"})
    inv = spark.createDataFrame([("emit", "2026-12-13 00:00:00", "abc", 99)], "source string, fetched_at string, sha256 string, bytes long").selectExpr(
        "source", "cast(fetched_at as timestamp) fetched_at", "sha256", "bytes"
    )
    b = bronze_plumes(spark, str(tmp_path), inv)
    rows = {r.dcid: r for r in b.collect()}
    assert set(rows) == {"1408315670", "77"}
    assert rows["1408315670"].max_conc_ppmm == 2715.0 and rows["1408315670"].emission_rate_kg_hr == 1622.3
    assert rows["77"].wind_speed_ms is None and rows["77"].emission_rate_kg_hr is None and rows["77"].max_conc_ppmm == 2715.0
    assert rows["77"]._source_hash == "abc" and rows["77"]._source_path == str(tmp_path)
    s = {r.emit_id: r for r in silver_plumes(b, geo=SHAPELY).collect()}
    assert set(s) == {"1408315670_CH4_PlumeComplex-1", "77_CH4_PlumeComplex-1"}
    from datetime import datetime, timezone

    assert s["77_CH4_PlumeComplex-1"].observed_at.timestamp() == datetime(2024, 8, 23, 17, 34, 10, tzinfo=timezone.utc).timestamp()


# --- the tiles' pure parts -----------------------------------------------------------------------------------------------------


def test_the_colour_table_is_clear_to_zero_and_darker_and_more_opaque_with_the_enhancement():
    lines = E.color_table().splitlines()
    assert lines[0].startswith("nv ") and lines[0].endswith(" 0") and lines[1].split()[0] == "0" and lines[1].endswith(" 0")
    ramp = [tuple(map(int, ln.split())) for ln in lines[1:]]
    assert [r[0] for r in ramp] == sorted(r[0] for r in ramp) and [r[4] for r in ramp] == sorted(r[4] for r in ramp)
    assert ramp[-1][4] == 255 and E.legend()[0][1] == "#fee08b" and E.UNIT == "ppm m"


def test_only_the_parent_tiles_that_meet_a_plume_are_rendered():
    from tiles import _raster as T

    plume = "POLYGON((-103.66 31.89, -103.64 31.89, -103.64 31.91, -103.66 31.91, -103.66 31.89))"
    ts = E.raster_tileset()
    jobs = T.shard_jobs("/v/o.cog", (-104.9, 30.6, -102.8, 32.9), ts.zmin, 11, ts.parent, ts.low_res)
    kept = E.keep_jobs(jobs, [plume])
    owned = [j for j in jobs if j.owner]
    assert 0 < len([j for j in kept if j.owner]) < len(owned) / 10
    assert all(j in kept for j in jobs if j.owner is None)


def test_the_near_sql_joins_by_distance_in_utm_metres_and_the_summary_keeps_the_tile_attributes():
    pairs_sql, summary_sql = E.near_sql("p", "w", "chg", "pairs", "sum", near_km=3)
    assert "st_dwithin(p.g, st_transform(w.geom, 26913), 3000)" in pairs_sql and "st_distance" in pairs_sql
    assert "JOIN chg c ON c.is_pad" in pairs_sql and "'pad'" in pairs_sql
    assert "chg" not in E.near_sql("p", "w", None, "pairs", "sum")[0]
    assert "4500" in E.near_sql("p", "w", None, "pairs", "sum", near_km=4.5)[0]
    for _, col, _ in E.ATTRS:
        assert col in summary_sql, col
    assert "GROUP BY emit_id" in summary_sql and "LEFT JOIN a" in summary_sql


# --- the pre-show row and the bundle ------------------------------------------------------------------------------------------


def test_the_preshow_row_is_info_without_a_secret_and_red_when_a_named_one_is_missing_or_unused():
    cfg = {"catalog": "c", "schema": "s", "volume": "v", "warehouse_id": ""}
    assert probes.check_emit(None, None, cfg).status == "info"

    class W:
        api_client = types.SimpleNamespace(do=lambda m, p, query=None: {"secrets": [{"name": "other"}]})

    c = probes.check_emit(W(), None, {**cfg, "emit_secret_scope": "a.b", "emit_secret_key": "k"})
    assert c.status == "missing" and "k is not in a.b" in c.detail


def test_the_preshow_row_is_green_with_the_secret_the_plumes_and_both_archives(tmp_path, monkeypatch):
    monkeypatch.setattr(probes, "secret_names", lambda w, scope: ["k"])
    monkeypatch.setattr(probes, "run_sql", lambda *a, **k: [[155, 40]])
    monkeypatch.setattr(probes, "_volume", lambda cfg, *parts: str(tmp_path))
    cfg = {"catalog": "c", "schema": "s", "emit_secret_scope": "a.b", "emit_secret_key": "k"}
    assert probes.check_emit(None, None, cfg).status == "missing"
    for t in probes.EMIT_TILESETS:
        (tmp_path / f"{t}.pmtiles").write_text("x")
    c = probes.check_emit(None, None, cfg)
    assert c.status == "ok" and "155 plumes" in c.detail and "40 with a well" in c.detail


def _job_tasks():
    return {t["task_key"]: t for t in BUNDLE["resources"]["jobs"]["strata_lf_job"]["tasks"]}


def _param(task, flag):
    params = task["spark_python_task"]["parameters"]
    return params[params.index(flag) + 1]


def test_the_bundle_has_the_secret_variables_empty_and_passes_them_to_the_land_emit_and_preshow_tasks():
    v = BUNDLE["variables"]
    assert v["emit_secret_scope"]["default"] == "" and v["emit_secret_key"]["default"] == ""
    tasks = _job_tasks()
    t = tasks["land_emit"]
    assert _param(t, "--sources") == "emit" and _param(t, "--emit-secret-scope") == "${var.emit_secret_scope}"
    assert _param(t, "--emit-secret-key") == "${var.emit_secret_key}" and [d["task_key"] for d in t["depends_on"]] == ["land"]
    assert t["max_retries"] == 0 and t["disable_auto_optimization"] is True
    env = {e["environment_key"]: e["spec"]["dependencies"] for e in BUNDLE["resources"]["jobs"]["strata_lf_job"]["environments"]}
    assert any(d.startswith("earthaccess") for d in env[t["environment_key"]]) and "${var.gbx_wheel}[databricks,stac]" in env[t["environment_key"]]
    assert "--sources" in tasks["land"]["spark_python_task"]["parameters"] and "emit" not in str(tasks["land"]["spark_python_task"]["parameters"])
    pre = BUNDLE["resources"]["jobs"]["strata_lf_preshow"]["tasks"][0]
    assert _param(pre, "--emit-secret-scope") == "${var.emit_secret_scope}" and _param(pre, "--emit-secret-key") == "${var.emit_secret_key}"
    # no secret name, workspace or catalog of a run is in the files: the bundle variables carry them
    for f in ("land/emit_secret.py", "tiles/emit_task.py", "tiles/_emit.py", "transformations/_emit.py", "transformations/bronze_emit.py"):
        text = (LAKEFLOW / f).read_text().lower()
        assert "vapor_eyes" not in text and "geospatial_catalog" not in text, f


def test_the_emit_tiles_task_waits_for_every_task_that_writes_a_tile_table_it_writes_to():
    t = _job_tasks()["emit_tiles"]
    assert {d["task_key"] for d in t["depends_on"]} >= {"land_emit", "pipeline", "change", "tiles", "raster_tiles", "relief_tiles", "lrm_tiles", "terrain_tiles", "rs_tiles"}
    assert _param(t, "--near-km") == "${var.emit_near_km}" and _param(t, "--steps") == "${var.emit_steps}"
    assert _param(t, "--force") == "${var.emit_force}" and BUNDLE["variables"]["emit_force"]["default"] == "false"
    assert "transformations/bronze_emit.py" in [g["glob"]["include"] for g in BUNDLE["resources"]["pipelines"]["strata_lf_pipeline"]["libraries"]]
    assert (LAKEFLOW / "tiles" / "emit_task.py").is_file() and (LAKEFLOW / "transformations" / "bronze_emit.py").is_file()


def test_plume_cogs_are_ordered_by_their_peak_so_the_strongest_is_on_top(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin
    from tiles import emit_task

    paths = []
    for name, peak in (("EMIT_L2B_CH4PLM_002_a.tif", 900.0), ("EMIT_L2B_CH4PLM_002_b.tif", 150.0), ("EMIT_L2B_CH4PLM_002_c.tif", 2700.0)):
        p = tmp_path / name
        a = np.full((8, 8), -9999.0, dtype="float32")
        a[3:5, 3:5] = peak
        with rasterio.open(p, "w", driver="GTiff", width=8, height=8, count=1, dtype="float32", crs="EPSG:4326", nodata=-9999.0, transform=from_origin(-103.7, 31.9, 0.0005, 0.0005)) as d:
            d.write(a, 1)
        paths.append(str(p))
    assert [os.path.basename(p)[-5] for p in emit_task.strongest_last(paths)] == ["b", "a", "c"]
    assert emit_task.peak_of(paths[2]) == 2700.0 and "EPSG:4326" in emit_task.profile(paths[0]) and "nodata=-9999.0" in emit_task.profile(paths[0])


from test_raster import needs_osgeo  # noqa: E402


@needs_osgeo
def test_the_enhancement_is_coloured_by_geobrix_with_the_stronger_plume_on_top_where_two_overlap(spark, tmp_path):
    """The derive step on two overlapping plume COGs: the mosaic keeps the stronger plume's pixels, the ramp is clear at NoData and opaque at the peak."""
    import numpy as np
    import rasterio
    from databricks.labs.gbx.rasterx import functions as rx
    from rasterio.transform import from_origin

    import raster as R
    from tiles import emit_task

    def plume(name, peak, x0):
        a = np.full((40, 40), -9999.0, dtype="float32")
        a[10:30, 10:30] = peak
        p = tmp_path / name
        with rasterio.open(p, "w", driver="GTiff", width=40, height=40, count=1, dtype="float32", crs="EPSG:4326", nodata=-9999.0, transform=from_origin(x0, 31.95, 0.0005, 0.0005)) as d:
            d.write(a, 1)
        return str(p)

    weak, strong = plume("EMIT_L2B_CH4PLM_002_weak.tif", 200.0, -103.700), plume("EMIT_L2B_CH4PLM_002_strong.tif", 2500.0, -103.695)
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    enh = R.mosaic_to_cog(emit_task.strongest_last([strong, weak]), str(tmp_path / "cogs"), "enh", str(scratch))
    table = E.color_table()
    paths = R.terrain_tiles(spark, enh, str(tmp_path / "tiles"), "ov", lambda c: rx.rst_color_relief(c, table), overlap=0, partitions=2)
    overlay = R.mosaic_to_cog(paths, str(tmp_path / "cogs"), "ov", str(scratch))
    with rasterio.open(enh) as d:
        z = d.read(1, masked=True)
    assert float(z.max()) == 2500.0 and float(z[z.mask == False].min()) == 200.0  # noqa: E712
    with rasterio.open(overlay) as d:
        rgba = d.read()
    peak = np.unravel_index(np.argmax(z.filled(-9999)), z.shape)
    assert rgba[3][peak] > 230 and rgba[0][peak] < 215  # 2500 ppm m is past the crimson stop (2400): opaque and dark red
    assert (rgba[3][z.mask] == 0).all()  # NoData is clear
    weak_only = np.argwhere((z.filled(-9999) == 200.0))[0]
    assert 150 < rgba[3][tuple(weak_only)] < 200  # 200 ppm m: between the pale stop (100, alpha 150) and the orange one (300, alpha 200)


def test_no_operator_name_is_in_the_tile_properties_or_the_call_that_makes_them_and_the_default_reach_is_one_km():
    assert "nearest_operator" not in [p for p, _, _ in E.ATTRS] and "operator" not in E.VECTOR_CALL
    assert E.NEAR_KM_DEFAULT == 1.0 and BUNDLE["variables"]["emit_near_km"]["default"] == "1"
    # nor is one in either gold table: the wells are matched by distance and status
    for sql in E.near_sql("p", "w", "chg", "a", "b"):
        assert "operator" not in sql and "asset_name" not in sql and "window_name" not in sql
