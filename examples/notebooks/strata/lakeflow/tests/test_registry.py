"""The asset registry on fixtures in each real format and CRS (host Spark; the geometry functions are the stand-ins of
shapely_geo.py, so these tests check the logic of the transforms; the dev run checks the product functions)."""

import shapely
from _geo import GEOM
from _prep import HERO_FEATURE_ID, prep_federal_land, prep_pipelines, prep_roads, prep_watersheds, prep_wells_nm, prep_wells_tx
from _stats import COLUMNS, registry_rows
from fixtures.make_fixtures import read_fixture
from pyspark.sql import functions as F
from shapely_geo import SHAPELY

import pytest

pytestmark = pytest.mark.filterwarnings("ignore")


def one(df):
    rows = df.collect()
    assert len(rows) == 1
    return rows[0]


def test_registry_counts_vertices_and_invalids(spark, fixtures):
    """The FileGDB in USA Contiguous Albers: four features, the bowtie is invalid, a ring with extra nodes has more than 10
    vertices. GDAL names the fixture's CRS EPSG:5070; the downloaded PAD-US file carries the ESRI name, 102039 (dev run)."""
    df = read_fixture(spark, fixtures["padus_nm"])
    row = one(registry_rows(df, "strata.padus_nm", "FileGDB", geo=SHAPELY))
    assert row.rows == 4
    assert row.invalid_rows == 1
    assert row.vertices_max >= 10
    assert row.source_srid == 5070
    assert row.source_crs == "EPSG:5070"
    assert row.parts_max == 1
    assert "st_makevalid (1 rows)" in row.fixes and "st_transform 5070 to 4326" in row.fixes


def test_registry_columns_follow_the_declared_schema(spark, fixtures):
    out = registry_rows(read_fixture(spark, fixtures["wells_nm"]), "strata.wells_nm", "Shapefile", geo=SHAPELY)
    assert out.columns == [name for name, _, _ in COLUMNS]
    types = {f.name: f.dataType.simpleString() for f in out.schema.fields}
    assert types["rows"] == "bigint" and types["parts_max"] == "int" and types["source_srid"] == "int"
    assert types["refreshed_at"] == "timestamp" and types["version"] == "bigint"


def test_registry_bbox_is_lon_lat_whatever_the_source_crs(spark, fixtures):
    row = one(registry_rows(read_fixture(spark, fixtures["padus_nm"]), "strata.padus_nm", "FileGDB", geo=SHAPELY))
    xmin, ymin, xmax, ymax = shapely.from_wkt(row.bbox_wkt).bounds
    assert -110 < xmin < xmax < -100 and 30 < ymin < ymax < 40  # New Mexico, not Albers metres


def test_registry_a_4326_source_is_not_transformed(spark, fixtures):
    row = one(registry_rows(read_fixture(spark, fixtures["wells_tx"]), "strata.wells_tx", "GeoJSON", geo=SHAPELY))
    assert row.source_srid == 4326 and row.source_crs == "EPSG:4326" and row.invalid_rows == 0
    assert row.fixes == ""


def test_registry_nad83_and_web_mercator_sources(spark, fixtures):
    nm = one(registry_rows(read_fixture(spark, fixtures["wells_nm"]), "strata.wells_nm", "Shapefile", geo=SHAPELY))
    pl = one(registry_rows(read_fixture(spark, fixtures["pipelines"]), "strata.pipelines", "GeoJSON", geo=SHAPELY))
    assert (nm.source_crs, pl.source_crs) == ("EPSG:4269", "EPSG:3857")
    assert pl.vertices_max == 3 and pl.vertices_p50 in (2, 3)


def test_registry_names_the_transform_that_ran_and_the_fixes_given(spark, fixtures):
    out = registry_rows(
        read_fixture(spark, fixtures["padus_nm"]), "strata.padus_nm", "FileGDB", geo=SHAPELY,
        fixes=["BLM dissolved"], transform="gbx_st_transformcrs",
    )  # fmt: skip
    row = one(out)
    assert row.fixes.startswith("BLM dissolved; ") and "gbx_st_transformcrs 5070 to 4326" in row.fixes


def test_registry_version_counts_the_content_versions_of_the_file(spark, fixtures):
    versions = spark.range(3)
    row = one(registry_rows(read_fixture(spark, fixtures["wells_tx"]), "strata.wells_tx", "GeoJSON", geo=SHAPELY, versions=versions))
    assert row.version == 3
    assert one(registry_rows(read_fixture(spark, fixtures["wells_tx"]), "strata.wells_tx", "GeoJSON", geo=SHAPELY)).version == 1


def test_registry_source_path_comes_from_the_lineage_column_or_the_argument(spark, fixtures):
    df = read_fixture(spark, fixtures["wells_tx"]).withColumn("_source_path", F.lit("/Volumes/c/s/data/raw/wells_tx/wells_tx.geojson"))
    assert one(registry_rows(df, "strata.wells_tx", "GeoJSON", geo=SHAPELY)).source_path.endswith("wells_tx.geojson")
    assert one(registry_rows(df, "strata.wells_tx", "GeoJSON", geo=SHAPELY, source_path="x")).source_path == "x"


def test_the_blm_surface_is_dissolved_into_one_monster_feature(spark, fixtures):
    """Two BLM features that share an edge become one multipolygon, `blm_surface_nm`; the other federal land stays."""
    prepared = prep_federal_land(read_fixture(spark, fixtures["padus_nm"]), SHAPELY)
    rows = {r.feature_id: r for r in prepared.collect()}
    assert len(rows) == 2  # the dissolved BLM surface and the bowtie; the local park is not federal
    hero = rows[HERO_FEATURE_ID]
    assert (hero.mang_name, hero.state, hero.gis_acres) == ("BLM", "NM", 220.0)
    g = shapely.from_wkb(hero.geom_src)
    assert g.geom_type in ("Polygon", "MultiPolygon") and g.is_valid
    assert shapely.get_num_geometries(g) == 1  # the touching squares merged
    registry = one(registry_rows(prepared, "strata.federal_land", "FileGDB", geo=SHAPELY))
    assert registry.rows == 2 and registry.invalid_rows == 1


def test_registry_reads_the_prepared_frames_of_every_source(spark, fixtures):
    wbd = [read_fixture(spark, fixtures["wbd_pecos"], layer=name) for name in ("WBDHU4", "WBDHU8", "WBDHU12")]
    frames = {
        "watersheds": prep_watersheds(*wbd, geo=SHAPELY),
        "wells_tx": prep_wells_tx(read_fixture(spark, fixtures["wells_tx"]), SHAPELY),
        "wells_nm": prep_wells_nm(read_fixture(spark, fixtures["wells_nm"]), SHAPELY),
        "pipelines": prep_pipelines(read_fixture(spark, fixtures["pipelines"]), SHAPELY),
    }
    counts = {k: one(registry_rows(v, f"strata.{k}", "x", geo=SHAPELY)).rows for k, v in frames.items()}
    # HU4: 1306, 1307 (1310 is outside the basin); HU8: two; HU12: three
    assert counts == {"watersheds": 7, "wells_tx": 4, "wells_nm": 4, "pipelines": 2}


@pytest.mark.spatial_types
def test_roads_come_from_the_geoparquet_read_as_native_geometry(spark, fixtures):
    types = pytest.importorskip("pyspark.sql.types")
    if not hasattr(types, "GeometryType"):
        pytest.skip("PySpark has no GEOMETRY type (needs 4.2 or later)")
    df = read_fixture(spark, fixtures["overture_roads"])
    assert df.schema["geometry"].dataType.simpleString().startswith("geometry")
    prepared = prep_roads(df, SHAPELY)
    row = one(registry_rows(prepared, "strata.roads", "GeoParquet", geo=SHAPELY, source_crs="OGC:CRS84"))
    assert row.rows == 2 and row.source_srid == 4326 and row.source_crs == "OGC:CRS84"
    assert row.vertices_max == 3


def test_the_schema_ddl_parses_with_its_comments(spark):
    """The `assets` declaration passes this text to the pipeline: a quote in a comment broke it on the first dev run."""
    from _stats import schema_ddl

    df = spark.createDataFrame([], schema_ddl())
    assert df.columns == [name for name, _, _ in COLUMNS]
    assert df.schema["asset_id"].metadata.get("comment", "").startswith("The asset")


def test_an_invalid_blm_input_is_repaired_before_the_union_and_counted_in_the_registry(spark, fixtures):
    """A third BLM feature is a bowtie: it is repaired (two triangles), unioned with the rest, and counted as invalid."""
    prepared = prep_federal_land(read_fixture(spark, fixtures["padus_nm_invalid_blm"]), SHAPELY)
    hero = {r.feature_id: r for r in prepared.collect()}[HERO_FEATURE_ID]
    g = shapely.from_wkb(hero.geom_src)
    assert g.is_valid and shapely.get_num_geometries(g) == 3  # the merged squares and the two triangles of the bowtie
    assert hero._source_invalid == 1
    row = one(registry_rows(prepared, "strata.federal_land", "FileGDB", geo=SHAPELY))
    assert row.rows == 2 and row.invalid_rows == 2  # the BLM bowtie the dissolve repaired, and the NPS bowtie
    assert "st_makevalid (2 rows)" in row.fixes


def test_features_without_a_geometry_are_left_out_and_counted_in_fixes(spark, fixtures):
    prepared = prep_wells_tx(read_fixture(spark, fixtures["wells_tx"]), SHAPELY)
    empty = bytearray(shapely.to_wkb(shapely.Polygon()))
    broken = prepared.withColumn(
        GEOM,
        F.when(F.col("well_id") == "TX-849731", F.lit(None).cast("binary"))
        .when(F.col("well_id") == "TX-699787", F.lit(empty))
        .otherwise(F.col(GEOM)),
    )
    row = one(registry_rows(broken, "strata.wells_tx", "GeoJSON", geo=SHAPELY))
    assert row.rows == 2 and row.invalid_rows == 0 and row.vertices_max == 1
    assert row.fixes == "2 rows without a geometry left out"
    assert one(registry_rows(prepared, "strata.wells_tx", "GeoJSON", geo=SHAPELY)).fixes == ""
