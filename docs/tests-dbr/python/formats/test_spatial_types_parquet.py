"""One test per fact on docs/docs/formats/spatial-types-and-parquet.mdx, on the runtime it runs on.

A fact that differs by runtime asserts the documented answer for this runtime: DBR 19 and Serverless environment 6
run Spark 4.2; DBR 18 runs Spark 4.1. Every refusal asserts the error condition the page names.
"""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import spatial_types_examples as ex  # noqa: E402
from _helpers import footer_facts, geography_srid_accepted, logical_types, runtime_limit, spark_42  # noqa: E402

EXPECTED = json.loads((Path(__file__).parent / "fixtures" / "expected.json").read_text())


def fx(gpq, name):
    return f"{gpq.fixtures}/{name}.parquet"


def refused(spark, statement, condition):
    """Run ``statement`` and assert it fails with ``condition`` in the error."""
    with pytest.raises(Exception) as caught:
        spark.sql(statement).collect()
    assert condition in str(caught.value), str(caught.value)[:400]


# ---- reading a GEOMETRY column ---------------------------------------------------------------------------------------
@pytest.mark.parametrize(
    "name, simple",
    [("b_geom_crs_absent", "geometry(4326)"), ("b_geom_epsg_27700", "geometry(27700)"),
     ("b_geom_esri_102100", "geometry(102100)"), ("b_geom_ogc_crs84", "geometry(4326)"),
     ("a_geom_ogc_crs83", "geometry(4269)"), ("a_geom_ogc_crs27", "geometry(4267)"),
     ("b_geom_srid_0", "geometry(0)"), ("b_geom_SRID_0_upper", "geometry(0)")],
)  # fmt: skip
def test_authority_codes_read_natively(gpq, name, simple):
    # a runtime that cannot read a GEOMETRY column with no crs, or the srid:<n> form, says so in its refusal: skip, name the limit
    with runtime_limit(
        Could__not__read__or__convert__schema="cannot read a GEOMETRY column that has no crs",
        value__srid="does not read the srid:<n> form",
    ):
        got = ex.read_authority_code(gpq.spark, fx(gpq, name))
    assert got.schema["g"].dataType.simpleString() == simple


@pytest.mark.parametrize("name", ["b_geom_srid_27700", "b_geom_SRID_27700_upper"])
def test_srid_form_reads_on_spark_4_2_only(gpq, name):
    got = ex.read_full_text(gpq.spark, fx(gpq, name))
    assert (got is None) == spark_42(gpq.spark)
    if got is not None:
        assert "INVALID_CRS_VALUE" in str(got)


@pytest.mark.parametrize(
    "name",
    ["b_geom_projjson_27700_id", "b_geom_wkt2_27700", "b_geom_projjson_key_27700", "b_geom_crs_empty",
     "a_geom_ignf_lamb93"],
)  # fmt: skip
def test_full_text_forms_fail_natively(gpq, name):
    err = ex.read_full_text(gpq.spark, fx(gpq, name))
    # the page: ST_INVALID_CRS_VALUE, and INVALID_CRS_VALUE on DBR 17.3 (the first holds the second as text)
    assert err is not None and "INVALID_CRS_VALUE" in str(err)


@pytest.mark.parametrize(
    "name",
    ["b_geom_projjson_27700_id", "b_geom_projjson_27700_noid", "b_geom_wkt2_27700", "b_geom_projjson_key_27700",
     "b_geom_crs_empty", "a_geom_ignf_lamb93", "b_geom_srid_27700", "b_geom_SRID_27700_upper", "b_geom_epsg_27700"],
)  # fmt: skip
def test_user_schema_opens_every_form_byte_equal(gpq, name):
    df = ex.read_with_user_schema(gpq.spark, fx(gpq, name))
    assert df.schema["g"].dataType.simpleString() == "geometry(27700)"
    rows = df.selectExpr("id", "hex(st_asbinary(g)) AS h").orderBy("id").collect()
    want = EXPECTED[name]["expected"]
    # the srid:<n> fixtures keep no hex of their own: they hold the rows of the 27700 family, byte for byte
    wkb_hex = want.get("wkb_hex") or EXPECTED["b_geom_epsg_27700"]["expected"]["wkb_hex"]
    assert [r["id"] for r in rows] == want["ids"]
    assert [r["h"] for r in rows] == wkb_hex


# ---- GEOGRAPHY columns -----------------------------------------------------------------------------------------------
def test_geography_srids(gpq, capsys):
    ex.geography_srids(gpq.spark)
    lines = capsys.readouterr().out.splitlines()
    assert "4326 accepted" in lines and "27700 refused" in lines
    # 4269 and 4267 go together: a runtime takes both or neither (the page's runtime table says which)
    assert ("4269 accepted" in lines) == ("4267 accepted" in lines)
    assert ("4269 accepted" in lines) == geography_srid_accepted(gpq.spark, 4269)


@pytest.mark.parametrize("name, simple", [("a_geog_ogc_crs83", "geography(4269)"), ("a_geog_ogc_crs27", "geography(4267)")])
def test_geography_ogc_codes_read_on_a_runtime_that_takes_the_type(gpq, name, simple):
    takes_type = geography_srid_accepted(gpq.spark, int(simple[10:14]))
    got = ex.read_full_text(gpq.spark, fx(gpq, name))
    if got is None:
        assert takes_type, "a runtime reads a GEOGRAPHY(n) file only when it takes the type"
        assert gpq.spark.read.parquet(fx(gpq, name)).schema["g"].dataType.simpleString() == simple
    elif takes_type:
        pytest.skip(f"this runtime takes {simple} as a type, but spark.read.parquet rejects the file (the page's runtime table)")


def test_vincenty_becomes_spherical_on_write(gpq):
    out = f"{gpq.volume}/w/vincenty"
    assert logical_types(fx(gpq, "b_geog_vincenty"))["g"][2] == 1  # the fixture says VINCENTY
    with runtime_limit(Could__not__read__or__convert__schema="cannot read a GEOGRAPHY Parquet file"):
        gpq.spark.read.parquet(fx(gpq, "b_geog_vincenty")).write.mode("overwrite").parquet(out)
    kind, _, alg = logical_types(out)["g"]
    assert kind == "GEOGRAPHY" and alg in (None, 0)


# ---- writing Parquet -------------------------------------------------------------------------------------------------
def test_write_side(gpq, rec):
    out = f"{gpq.volume}/w/side"
    ex.write_side(gpq.spark, out)
    lt = logical_types(out)
    assert lt["g4326"][:2] == ("GEOMETRY", "OGC:CRS84") and lt["g27700"][:2] == ("GEOMETRY", "EPSG:27700")
    assert lt["g0"][:2] == ("GEOMETRY", "SRID:0")
    assert lt["geog"][:2] == ("GEOGRAPHY", "OGC:CRS84") and lt["geog"][2] in (None, 0)  # spherical
    facts = footer_facts(out)
    # Spark writes the bbox on every runtime; the geometry types only on DBR 18 and DBR 19 (Serverless environment 6
    # writes an empty list), so the types are recorded and only held to the one type the column has (a point)
    g4326 = facts.chunks_of("g4326")[0]
    rec("write_side_geo_types", list(g4326.geo_types))
    if g4326.geo_bbox is None:  # the capability: a runtime that writes no geospatial statistics (the logical types above held)
        pytest.skip("this runtime writes no geospatial bbox statistics for a GEOMETRY column")
    assert set(g4326.geo_types) <= {1}
    assert facts.chunks_of("geog")[0].geo_bbox is None and not facts.chunks_of("geog")[0].geo_types
    # The plain min/max column statistics of a geometry column: written on DBR 18 and DBR 19, absent on Serverless
    # environment 6 (measured). GeoBrix reads only the geospatial statistics, so this is recorded, not required.
    rec("write_side_geometry_min_max", facts.chunks_of("g4326")[0].stats_min is not None)
    assert "geo" not in facts.kv


def test_write_side_crs_per_srid_and_iso_wkb(gpq):
    out = f"{gpq.volume}/w/crs"
    gpq.spark.sql(
        "SELECT st_geomfromwkt('POINT (1 2)', 4269) AS g4269, st_geomfromwkt('POINT (1 2)', 4267) AS g4267, "
        "st_geomfromwkt('POINT (1 2)', 102100) AS g102100, st_geomfromwkt('POINT Z (1 2 3)', 4326) AS gz"
    ).coalesce(1).write.mode("overwrite").parquet(out)
    lt = logical_types(out)
    assert lt["g4269"][:2] == ("GEOMETRY", "OGC:CRS83") and lt["g4267"][:2] == ("GEOMETRY", "OGC:CRS27")
    assert lt["g102100"][:2] == ("GEOMETRY", "ESRI:102100")
    raw = gpq.spark.read.schema("g4269 BINARY, gz BINARY").parquet(out).selectExpr("hex(g4269) AS a", "hex(gz) AS z").first()
    assert raw["a"] == "0101000000" + "000000000000F03F" + "0000000000000040"  # ISO WKB, little endian, POINT (1 2)
    assert raw["z"].startswith("01E9030000")  # ISO type code 1001: POINT Z


def test_geometry_any_is_refused_by_parquet_delta_and_iceberg(gpq):
    err = ex.geometry_any_refused(gpq.spark, f"{gpq.volume}/w/any")
    assert err is not None and "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE" in str(err)
    delta, iceberg = f"{gpq.catalog}.{gpq.schema}.any_delta", f"{gpq.catalog}.{gpq.schema}.any_ice"
    errors = ex.geometry_any_refused_in_tables(gpq.spark, delta, iceberg)
    assert len(errors) == 2
    assert all("DELTA_GEOSPATIAL_SRID_NOT_SUPPORTED" in str(e) for e in errors)


# ---- Delta and Iceberg tables ----------------------------------------------------------------------------------------
def test_delta_geospatial_feature_and_no_geometry_keys(gpq):
    t = f"{gpq.catalog}.{gpq.schema}.delta_feature"
    d = ex.delta_feature(gpq.spark, t)
    assert (d.minReaderVersion, d.minWriterVersion) == (3, 7)
    gpq.spark.sql(f"INSERT INTO {t} VALUES (1, st_geomfromwkt('POINT (1 2)', 4326))")
    refused(gpq.spark, f"CREATE TABLE {t}_cl (id INT, g GEOMETRY(4326)) CLUSTER BY (g)",
            "DELTA_CLUSTERING_COLUMNS_DATATYPE_NOT_SUPPORTED")  # fmt: skip
    refused(gpq.spark, f"OPTIMIZE {t} ZORDER BY (g)", "DELTA_OPERATION_NOT_SUPPORTED_FOR_DATATYPES")
    refused(gpq.spark, f"CREATE TABLE {t}_pt (id INT, g GEOMETRY(4326)) PARTITIONED BY (g)",
            "INVALID_PARTITION_COLUMN_DATA_TYPE")  # fmt: skip


def test_iceberg_is_format_version_3(gpq):
    t = f"{gpq.catalog}.{gpq.schema}.ice"
    with runtime_limit(IcebergWriterCompatV3__does__not__support__the__data__type__geometry="has no Iceberg v3 support for GEOMETRY"):
        ex.iceberg_v3(gpq.spark, t)
    assert gpq.spark.table(t).schema["g"].dataType.simpleString() == "geometry(4326)"
    detail = gpq.spark.sql(f"DESCRIBE DETAIL {t}").first()
    assert detail["format"] == "iceberg" and "icebergCompatV3" in detail["tableFeatures"]
    # no property: a table with a geometry column is version 3 too
    gpq.spark.sql(f"CREATE TABLE {t}_default (id INT, g GEOMETRY(4326)) USING ICEBERG")
    props = {r["key"]: r["value"] for r in gpq.spark.sql(f"SHOW TBLPROPERTIES {t}_default").collect()}
    assert props.get("format-version") == "3"
    # version 2 is refused: DBR 19 and Serverless environment 6 name a condition, DBR 18 a Java error
    want = "MANAGED_ICEBERG_OPERATION_NOT_SUPPORTED" if spark_42(gpq.spark) else "geometry is not supported until v3"
    refused(gpq.spark, f"CREATE TABLE {t}_v2 (id INT, g GEOMETRY(4326)) USING ICEBERG "
                       "TBLPROPERTIES ('format-version' = '2')", want)  # fmt: skip


# ---- field metadata --------------------------------------------------------------------------------------------------
def test_field_metadata_is_kept_by_tables_and_dropped_by_functions(gpq):
    t = f"{gpq.catalog}.{gpq.schema}.meta"
    with runtime_limit(IcebergWriterCompatV3__does__not__support__the__data__type__geometry="has no Iceberg v3 support for GEOMETRY"):
        kept, dropped = ex.field_metadata(gpq.spark, t)
    meta = {"edges": "planar"}
    assert kept.get("geoparquet") == meta and "geoparquet" not in dropped

    def of(df):
        return df.schema["g"].metadata.get("geoparquet")

    gpq.spark.sql(f"INSERT INTO {t} SELECT 2, st_geomfromwkt('POINT (3 4)', 4326)")
    assert of(gpq.spark.table(t)) == meta  # INSERT INTO
    assert of(gpq.spark.table(t).select("g")) == meta  # a plain select
    gpq.spark.sql(f"CREATE TABLE {t}_ctas AS SELECT * FROM {t}")
    assert of(gpq.spark.table(f"{t}_ctas")) == meta  # CTAS, Delta
    with runtime_limit(IcebergWriterCompatV3__does__not__support__the__data__type__geometry="has no Iceberg v3 support for GEOMETRY"):
        gpq.spark.sql(f"CREATE TABLE {t}_ice USING ICEBERG TBLPROPERTIES ('format-version' = '3') AS SELECT * FROM {t}")
    assert of(gpq.spark.table(f"{t}_ice")) == meta  # CTAS, managed Iceberg version 3
    out = f"{gpq.volume}/w/meta"
    gpq.spark.table(t).write.mode("overwrite").parquet(out)
    assert of(gpq.spark.read.parquet(out)) == meta  # Parquet
    assert of(gpq.spark.table(t).selectExpr("CAST(g AS GEOMETRY(4326)) AS g")) is None  # a CAST drops it
