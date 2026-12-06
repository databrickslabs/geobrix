"""One test per fact on docs/docs/formats/spatial-types-and-parquet.mdx, on the runtime it runs on.

A fact that differs by runtime asserts the documented answer for this runtime: DBR 19 and Serverless environment 6
run Spark 4.2; DBR 18 runs Spark 4.1.
"""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import spatial_types_examples as ex  # noqa: E402
from _helpers import footer_facts, logical_types, spark_42  # noqa: E402

EXPECTED = json.loads((Path(__file__).parent / "fixtures" / "expected.json").read_text())


def fx(gpq, name):
    return f"{gpq.fixtures}/{name}.parquet"


@pytest.mark.parametrize(
    "name, simple",
    [("b_geom_epsg_27700", "geometry(27700)"), ("b_geom_esri_102100", "geometry(102100)"),
     ("b_geom_ogc_crs84", "geometry(4326)"), ("a_geom_ogc_crs83", "geometry(4269)"),
     ("b_geom_SRID_0_upper", "geometry(0)")],
)  # fmt: skip
def test_authority_codes_read_natively(gpq, name, simple):
    assert ex.read_authority_code(gpq.spark, fx(gpq, name)).schema["g"].dataType.simpleString() == simple


def test_srid_form_reads_on_spark_4_2_only(gpq):
    got = ex.read_full_text(gpq.spark, fx(gpq, "b_geom_srid_27700"))
    assert (got is None) == spark_42(gpq.spark)


@pytest.mark.parametrize(
    "name",
    ["b_geom_projjson_27700_id", "b_geom_wkt2_27700", "b_geom_projjson_key_27700", "b_geom_crs_empty",
     "a_geom_ignf_lamb93"],
)  # fmt: skip
def test_full_text_forms_fail_natively(gpq, name):
    err = ex.read_full_text(gpq.spark, fx(gpq, name))
    assert err is not None and "ST_INVALID_CRS_VALUE" in str(err)


def test_user_schema_opens_projjson_byte_equal(gpq):
    df = ex.read_with_user_schema(gpq.spark, fx(gpq, "b_geom_projjson_27700_id"))
    assert df.schema["g"].dataType.simpleString() == "geometry(27700)"
    rows = df.selectExpr("id", "hex(st_asbinary(g)) AS h").orderBy("id").collect()
    want = EXPECTED["b_geom_projjson_27700_id"]["expected"]
    assert [r["id"] for r in rows] == want["ids"]
    assert [r["h"] for r in rows] == want["wkb_hex"]


def test_geography_srids(gpq, capsys):
    ex.geography_srids(gpq.spark)
    lines = capsys.readouterr().out.splitlines()
    assert "4326 accepted" in lines
    want = "accepted" if spark_42(gpq.spark) else "refused"
    assert f"4269 {want}" in lines and f"4267 {want}" in lines


def test_vincenty_becomes_spherical_on_write(gpq):
    out = f"{gpq.volume}/w/vincenty"
    assert logical_types(fx(gpq, "b_geog_vincenty"))["g"][2] == 1  # the fixture says VINCENTY
    gpq.spark.read.parquet(fx(gpq, "b_geog_vincenty")).write.mode("overwrite").parquet(out)
    kind, _, alg = logical_types(out)["g"]
    assert kind == "GEOGRAPHY" and alg in (None, 0)


def test_write_side(gpq):
    out = f"{gpq.volume}/w/side"
    ex.write_side(gpq.spark, out)
    lt = logical_types(out)
    assert lt["g4326"][:2] == ("GEOMETRY", "OGC:CRS84") and lt["g27700"][:2] == ("GEOMETRY", "EPSG:27700")
    assert lt["g0"][:2] == ("GEOMETRY", "SRID:0") and lt["geog"][0] == "GEOGRAPHY"
    facts = footer_facts(out)
    assert facts.chunks_of("g4326")[0].geo_bbox is not None and facts.chunks_of("geog")[0].geo_bbox is None
    assert facts.chunks_of("g4326")[0].stats_min is not None and "geo" not in facts.kv
    wkb = gpq.spark.sql("SELECT hex(st_asbinary(st_geomfromwkt('POINT (1 2)')))").first()[0]
    assert wkb.startswith("0101000000")


def test_geometry_any_cannot_be_written(gpq):
    err = ex.geometry_any_refused(gpq.spark, f"{gpq.volume}/w/any")
    assert err is not None and "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE" in str(err)


def test_delta_geospatial_feature(gpq):
    t = f"{gpq.catalog}.{gpq.schema}.delta_feature"
    d = ex.delta_feature(gpq.spark, t)
    assert (d.minReaderVersion, d.minWriterVersion) == (3, 7)
    with pytest.raises(Exception):  # a geometry column is no clustering key
        gpq.spark.sql(f"CREATE TABLE {t}_cl (id INT, g GEOMETRY(4326)) CLUSTER BY (g)")


def test_iceberg_needs_format_v3(gpq):
    t = f"{gpq.catalog}.{gpq.schema}.ice"
    ex.iceberg_v3(gpq.spark, t)
    assert gpq.spark.table(t).schema["g"].dataType.simpleString() == "geometry(4326)"
    with pytest.raises(Exception):
        gpq.spark.sql(f"CREATE TABLE {t}_v2 (id INT, g GEOMETRY(4326)) USING ICEBERG "
                      "TBLPROPERTIES ('format-version' = '2')")  # fmt: skip


def test_field_metadata_kept_by_tables_dropped_by_functions(gpq):
    kept, dropped = ex.field_metadata(gpq.spark, f"{gpq.catalog}.{gpq.schema}.meta")
    assert kept.get("geoparquet") == {"edges": "planar"}
    assert "geoparquet" not in dropped
