"""The scale tier in the pipeline (`_scale.py`, `silver_scale.py`, `bronze_scale.py`): the families bronze reads and how silver types them.

The files are tiny GeoJSON files with the field names and types of the landed ones (checked on the dev Volume, 2026-12-13), read with
`geojson_gbx` as `declare_ingest` reads them, with the lineage column `_source_path` the bronze rows carry.
"""

import fnmatch
import json

import geopandas as gpd
import shapely
from _scale import (
    FAMILIES,
    OVERTURE,
    RASTERS,
    harmonise_scale_wells,
    local_path,
    prep_leases_blm,
    prep_leases_glo,
    prep_pipelines_eia,
    prep_pipelines_rrc,
    prep_surveys,
    raster_header,
    silver_lines,
    silver_overture,
    with_bounds,
)
from pyspark.sql import functions as F
from shapely.geometry import LineString, Point, box
from shapely_geo import SHAPELY

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")


def _geojson(spark, tmp_path, name, cols, rows, geoms, crs="EPSG:4326"):
    path = tmp_path / f"{name}.geojson"
    gpd.GeoDataFrame([dict(zip(cols, r)) for r in rows], geometry=geoms, crs=crs).to_file(path, driver="GeoJSON")
    return spark.read.format("geojson_gbx").load(str(path)).withColumn("_source_path", F.lit(f"/Volumes/c/s/v/raw/scale/vectors/{name}.geojson"))


# --- the families ---------------------------------------------------------------------------------------------------------


def test_every_landed_vector_file_is_in_one_family():
    """Each GeoJSON file the vector parts land (`land/scale_task.ARCGIS_PARTS`) matches exactly one bronze family's glob."""
    from land import scale_task

    names = [f"{spec[0]}.geojson" for specs in scale_task.ARCGIS_PARTS.values() for spec in specs]
    assert len(names) == 17
    for name in names:
        hits = [f.table for f in FAMILIES if fnmatch.fnmatch(name, f.glob)]
        assert len(hits) == 1, (name, hits)
    assert len({f.table for f in FAMILIES}) == len(FAMILIES)


def test_every_landed_overture_type_is_in_the_pipeline():
    from land import scale_task

    landed = {t for _, t in scale_task.OVERTURE_TYPES}
    assert set(OVERTURE) == landed  # every landed type is in the pipeline
    assert {"silver_scale_buildings", "silver_scale_roads", "silver_scale_places", "silver_scale_infrastructure"} <= {t for t, _ in OVERTURE.values()}
    assert [r[1] for r in RASTERS] == ["scale/naip", "scale/dem1m"]


def test_scale_of_reads_the_tier_and_refuses_a_typo(spark):
    from _config import scale_of

    try:
        spark.conf.unset("strata.scale")
        assert scale_of(spark) == "hero"
        spark.conf.set("strata.scale", "core")
        assert scale_of(spark) == "core"
        spark.conf.set("strata.scale", "cor")
        with pytest.raises(ValueError, match="Fix"):
            scale_of(spark)
    finally:
        spark.conf.unset("strata.scale")


# --- wells -----------------------------------------------------------------------------------------------------------------

TX_COLS = ["UNIQID", "API", "GIS_SYMBOL_DESCRIPTION"]


def test_wells_bands_keep_a_well_once_and_bin_by_position(spark, tmp_path):
    b1 = _geojson(spark, tmp_path, "wells_tx_b1", TX_COLS, [(1, "38934010", "Oil Well"), (2, "475", "Permitted Location")], [Point(-103.5, 31.3), Point(-102.0, 31.5)])
    b2 = _geojson(spark, tmp_path, "wells_tx_b2", TX_COLS, [(2, "475", "Permitted Location"), (3, "49532924", "Plugged Oil Well")], [Point(-102.0, 31.5), Point(-101.0, 32.0)])
    nm_cols = ["GlobalID", "id", "ogrid_name", "status", "type", "spud_date"]
    nm = _geojson(spark, tmp_path, "wells_nm_ocd", nm_cols, [("{AAAA-1}", "30-025-00001", "ACME OIL", "Active", "O", -275011200000)], [Point(-103.2, 32.5)], crs="EPSG:4269")
    w = harmonise_scale_wells(b1.unionByName(b2), nm, geo=SHAPELY)
    rows = {r.well_id: r for r in w.collect()}
    assert sorted(rows) == ["NM-AAAA-1", "TX-1", "TX-2", "TX-3"]  # TX-2 is on the band edge, in both files
    assert rows["TX-1"].status == "Active" and rows["TX-3"].status == "Plugged" and rows["TX-2"].status == "Permitted"
    assert rows["TX-1"].api == "42-389-34010" and rows["TX-2"].api is None
    assert (round(rows["TX-1"].x, 6), round(rows["TX-1"].y, 6)) == (-103.5, 31.3)
    assert str(rows["NM-AAAA-1"].spud_date) == "1961-04-15"  # epoch milliseconds from the feature service, as its UTC day
    assert "asset_id" not in w.columns and {"x", "y", "geom", "status_raw", "source"} <= set(w.columns)


# --- pipelines, leases, surveys --------------------------------------------------------------------------------------------


def _rrc(spark, tmp_path, name, lines):
    rows = [("OXY", "Natural Gas", "NG", "Gathering", "In Service", "Y", 12.0, "LOVING")] * len(lines)
    cols = ["OPERATOR", "COMMODITY_DESCRIPTION", "COMMODITY", "SYSTEM_TYPE", "STATUS", "INTERSTATE", "DIAMETER", "COUNTY_NAME"]
    df = gpd.GeoDataFrame(rows, columns=cols, geometry=lines, crs="EPSG:4326")
    df["SYSTEM_NAME"] = "SYS"
    path = tmp_path / f"{name}.geojson"
    df.to_file(path, driver="GeoJSON")
    return spark.read.format("geojson_gbx").load(str(path)).withColumn("_source_path", F.lit(f"/x/{name}.geojson"))


def test_pipelines_keep_a_line_across_a_band_edge_once(spark, tmp_path):
    edge = LineString([(-102.1, 31.0), (-101.9, 31.1)])
    b1 = _rrc(spark, tmp_path, "rrc_pipelines_b1", [edge, LineString([(-103.0, 31.0), (-102.5, 31.2)])])
    b2 = _rrc(spark, tmp_path, "rrc_pipelines_b2", [edge])
    l14 = _rrc(spark, tmp_path, "rrc_pipelines_14", [edge])  # the same line in layer 14 is a feature of that layer
    eia = _geojson(spark, tmp_path, "eia_pipelines", ["FID", "TYPEPIPE", "Operator", "Status"], [(3, "Interstate", "El Paso", "Operating")], [LineString([(-104.0, 32.0), (-103.0, 32.5)])])
    rrc = prep_pipelines_rrc(b1.unionByName(b2).unionByName(l14), SHAPELY)
    out = silver_lines(rrc.unionByName(prep_pipelines_eia(eia, SHAPELY)), geo=SHAPELY)
    rows = out.collect()
    assert len(rows) == 4  # edge once in layer 13, once in layer 14, the other RRC line, the EIA line
    assert {r.layer for r in rows} >= {"rrc_pipelines_14", "eia_pipelines"}
    assert sum(r.feature_id.startswith("rrc_pipelines-") for r in rows) == 2
    r = next(r for r in rows if r.source == "EIA")
    assert (r.operator, r.pipeline_type, r.interstate) == ("El Paso", "Interstate", True)
    assert (r.xmin, r.ymin, r.xmax, r.ymax) == (-104.0, 32.0, -103.0, 32.5)
    oxy = next(r for r in rows if r.source == "RRC")
    assert (oxy.commodity, oxy.pipeline_type, oxy.diameter_in, oxy.interstate, oxy.county) == ("Natural Gas", "NG", 12.0, True, "LOVING")


def test_leases_are_typed_and_a_lease_in_both_boxes_is_one_row(spark, tmp_path):
    lease = box(-103.6, 31.9, -103.55, 31.95)
    cols = ["CSE_NR", "CSE_NAME", "CSE_DISP", "RCRD_ACRS", "PRDCNG", "CMMDTY", "EFF_DT", "GEO_STATE"]
    row = ("NMNM 1", "A LEASE", "Authorized", 640.0, "Y", "Oil & Gas", 946684800000, "NM")
    tx = _geojson(spark, tmp_path, "blm_leases_tx", cols, [row], [lease])
    nm = _geojson(spark, tmp_path, "blm_leases_nm", cols, [row], [lease])
    blm = prep_leases_blm(tx.unionByName(nm), SHAPELY)
    glo_cols = ["LEASE_NUMBER", "LEASE_STATUS", "CURRENT_GROSS_ACRES", "ORIGINAL_GROSS_ACRES", "ORIGINAL_LESSEE", "EFFECTIVE_DATE", "COUNTY"]
    g = _geojson(spark, tmp_path, "glo_leases", glo_cols, [("MF006814", "Producing", float("nan"), 494.0, "Parker, J N", "03/05/1920", "LOVING")], [box(-103.5, 31.8, -103.4, 31.9)])
    glo = prep_leases_glo(g, SHAPELY)
    rows = {r.source: r for r in silver_lines(blm.unionByName(glo), geo=SHAPELY).collect()}
    assert len(rows) == 2
    b, s = rows["BLM"], rows["GLO"]
    assert (b.lease_no, b.disposition, b.lease_acres, b.producing, str(b.effective_date), b.state) == ("NMNM 1", "Authorized", 640.0, "Y", "2000-01-01", "NM")
    assert (s.lease_no, s.lease_acres, s.original_acres, s.producing, str(s.effective_date), s.county) == ("MF006814", None, 494.0, "Y", "1920-03-05", "LOVING")
    assert b.feature_id.startswith("BLM-") and s.feature_id.startswith("GLO-")


def test_surveys_blank_fields_are_null(spark, tmp_path):
    cols = ["ABSTRACT_NUMBER", "ABSTRACT_LABEL", "LEVEL1_SURVEY_NAME", "LEVEL2_BLOCK_NUMBER", "LEVEL3_SURVEY_NUMBER"]
    d = _geojson(spark, tmp_path, "rrc_surveys", cols, [("0011", "A-11", "PRUITT", " ", " ")], [box(-103.7, 31.7, -103.6, 31.8)])
    r = silver_lines(prep_surveys(d, SHAPELY), geo=SHAPELY).collect()[0]
    assert (r.survey, r.abstract_number, r.survey_name, r.block, r.section) == ("A-11", "0011", "PRUITT", None, None)
    assert r.layer == "rrc_surveys" and (r.xmin, r.ymax) == (-103.7, 31.8)


# --- Overture --------------------------------------------------------------------------------------------------------------


def test_overture_buildings_bin_by_centre_and_infrastructure_by_both(spark, tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    geoms = [box(-103.6, 31.6, -103.5, 31.7), Point(-103.0, 32.0)]
    table = pa.table(
        {"id": ["b1", "t1"], "names": [{"primary": "Barn"}, {"primary": None}], "subtype": ["agricultural", "storage"], "class": ["barn", "storage_tank"],
         "height": [5.0, None], "geometry": [shapely.to_wkb(g) for g in geoms]}  # fmt: skip
    )
    meta = {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": {"encoding": "WKB", "geometry_types": []}}}
    pq.write_table(table.replace_schema_metadata({"geo": json.dumps(meta)}), tmp_path / "o.parquet")
    pytest.importorskip("pyspark.sql.types", reason="GEOMETRY needs PySpark 4.2")
    try:
        bronze = gbx_geoparquet_read(spark, str(tmp_path / "o.parquet"))
    except Exception as exc:  # noqa: BLE001 - a PySpark without GEOMETRY: the native read is checked on Databricks
        pytest.skip(f"gbx_geoparquet_read needs the GEOMETRY type: {type(exc).__name__}")
    b = silver_overture(bronze, "building", geo=SHAPELY).collect()
    assert {r.id for r in b} == {"b1", "t1"}
    r = next(r for r in b if r.id == "b1")
    assert (round(r.x, 6), round(r.y, 6), r.name, r.height) == (-103.55, 31.65, "Barn", 5.0)
    i = silver_overture(bronze, "infrastructure", geo=SHAPELY)
    assert {"x", "y", "xmin", "ymin", "xmax", "ymax", "class"} <= set(i.columns)


def test_with_bounds_refuses_a_kind(spark):
    with pytest.raises(ValueError, match="Fix"):
        with_bounds(spark.range(1), "area", SHAPELY)


# --- rasters ----------------------------------------------------------------------------------------------------------------


def test_raster_header_reads_footprint_and_size_and_names_a_bad_file(tmp_path):
    rasterio = pytest.importorskip("rasterio")
    import numpy as np
    from rasterio.transform import from_origin

    d = tmp_path / "naip" / "2024"
    d.mkdir(parents=True)
    path = d / "m_3110301_ne_13_060_20240901.tif"
    with rasterio.open(path, "w", driver="GTiff", width=20, height=10, count=4, dtype="uint8", crs="EPSG:26913",
                       transform=from_origin(600000, 3500000, 0.6, 0.6)) as dst:  # fmt: skip
        dst.write(np.zeros((4, 10, 20), dtype="uint8"))
    row = raster_header(f"dbfs:{path}", "naip")
    path_, name, kind, vintage, wkb, crs, res, w, h, bands, err = row
    assert (name, kind, vintage, crs, round(res, 3), w, h, bands, err) == (path.stem, "naip", "2024", "EPSG:26913", 0.6, 20, 10, 4, None)
    x0, y0, x1, y1 = shapely.from_wkb(wkb).bounds
    assert -105 < x0 < x1 < -103 and 31 < y0 < y1 < 32
    bad = tmp_path / "dem1m" / "cut.tif"
    bad.parent.mkdir()
    bad.write_bytes(b"II*\x00 not a tiff")
    row = raster_header(str(bad), "dem1m")
    assert row[2:4] == ("dem1m", None) and row[4] is None and row[-1]
    assert local_path("dbfs:/Volumes/a/b") == "/Volumes/a/b" and local_path("/Volumes/a/b") == "/Volumes/a/b"


# --- what the modules declare ----------------------------------------------------------------------------------------------


def test_silver_declares_every_scale_table_with_expectations(monkeypatch):
    import silver_scale
    from pyspark import pipelines as dp

    names, rules = [], []

    def mv(name=None, **kw):
        names.append(name)
        return lambda f: f

    def expect_all(r):
        rules.append(r)
        return lambda f: f

    monkeypatch.setattr(dp, "materialized_view", mv)
    monkeypatch.setattr(dp, "expect_all", expect_all, raising=False)
    silver_scale.declare()
    assert sorted(names) == sorted(
        ["silver_scale_wells", "silver_scale_pipelines", "silver_scale_leases", "silver_scale_surveys", "silver_scale_buildings", "silver_scale_roads",
         "silver_scale_places", "silver_scale_infrastructure", "silver_scale_connectors", "silver_scale_water", "silver_scale_rasters", "assets_scale"]  # fmt: skip
    )
    assert len(rules) == 11 and all(rules)  # every silver table but the registry has expectations


def test_hero_declares_nothing_of_the_scale_tier(spark, monkeypatch):
    """At the default tier the modules import and declare no dataset (a fresh workspace runs the hero pipeline alone)."""
    import importlib

    from pyspark import pipelines as dp

    called = []
    monkeypatch.setattr(dp, "materialized_view", lambda *a, **k: called.append(k.get("name")) or (lambda f: f))
    spark.conf.unset("strata.scale")
    import bronze_scale
    import silver_scale

    importlib.reload(silver_scale)
    importlib.reload(bronze_scale)
    assert called == []


def test_the_raster_silver_writes_no_file_column():
    """A pipeline refuses a FILE column (FILE_TYPE_MISSING_QUALIFIER on dev, 2026-12-14): the FILE references stay in scale_rasters."""
    from pathlib import Path

    text = (Path(__file__).resolve().parent.parent / "transformations" / "silver_scale.py").read_text()
    assert "try_to_file" not in text and "create_file" not in text
