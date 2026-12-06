"""The schema builder: Spark row metadata, Spark's inference and the footer map, all as DDL text."""

import dataclasses

import pytest

from databricks.labs.gbx.geoparquet import _schema
from databricks.labs.gbx.geoparquet._model import SchemaNode, read_facts

CAP = 64 * 1024 * 1024
ZOO = (
    "zoo_types",
    "zoo_int96",
    "zoo_nested",
    "zoo_noncompliant",
    "zoo_null",
    "zoo_decimal_int",
    "zoo_converted_types",
    "zoo_converted_nested",
)


@pytest.mark.parametrize("name", ZOO)
def test_schema_mapping_matches_spark_inference(spark, fixtures_dir, name):
    path = str(fixtures_dir / "zoo" / (name + ".parquet"))
    fields = _schema.fields_from_footer(read_facts(path, cap_bytes=CAP).root)
    mapped = spark.read.schema(_schema.ddl_of(fields)).parquet(path)
    inferred = spark.read.parquet(path)
    assert mapped.schema.simpleString() == inferred.schema.simpleString()
    assert mapped.collect() == inferred.collect()


def test_footer_map_puts_binary_for_top_level_geometry(fixtures_dir):
    facts = read_facts(str(fixtures_dir / "b_geom_epsg_27700.parquet"), cap_bytes=CAP)
    assert _schema.fields_from_footer(facts.root) == [
        ("id", "INT"),
        ("kind", "STRING"),
        ("g", "BINARY"),
    ]


def test_footer_map_keeps_the_covering_struct(fixtures_dir):
    facts = read_facts(
        str(fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet"), cap_bytes=CAP
    )
    fields = dict(_schema.fields_from_footer(facts.root))
    assert fields["bbox"] == (
        "STRUCT<`xmin`: DOUBLE, `ymin`: DOUBLE, `xmax`: DOUBLE, `ymax`: DOUBLE>"
    )


def test_footer_map_refuses_what_spark_refuses():
    from databricks.labs.gbx.geoparquet._footer import TStruct

    nanos = TStruct([[1, 1, True], [2, 12, TStruct([[3, 12, TStruct([])]])]])
    node = SchemaNode("t", 2, 1, None, (8, nanos), None, None, None, ())
    root = SchemaNode("schema", None, 0, None, None, None, None, None, (node,))
    with pytest.raises(
        _schema.SchemaMapError, match="column t: Parquet INT64 TIMESTAMP"
    ):
        _schema.fields_from_footer(root)


def test_fields_from_row_metadata():
    rm = {
        "type": "struct",
        "fields": [
            {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
            {"name": "d", "type": "decimal(10,2)", "nullable": True, "metadata": {}},
            {
                "name": "s",
                "type": "string collate UTF8_LCASE",
                "nullable": True,
                "metadata": {},
            },
            {
                "name": "g",
                "type": "geometry(EPSG:27700)",
                "nullable": True,
                "metadata": {},
            },
            {
                "name": "a b",
                "type": {
                    "type": "array",
                    "elementType": {
                        "type": "map",
                        "keyType": "string",
                        "valueType": "timestamp_ntz",
                        "valueContainsNull": True,
                    },
                    "containsNull": True,
                },
                "nullable": True,
                "metadata": {},
            },
        ],
    }
    assert _schema.fields_from_json(rm) == [
        ("id", "INT"),
        ("d", "DECIMAL(10,2)"),
        ("s", "STRING COLLATE UTF8_LCASE"),
        ("g", "geometry(EPSG:27700)"),
        ("a b", "ARRAY<MAP<STRING, TIMESTAMP_NTZ>>"),
    ]
    nested = {"type": "struct", "fields": [{"name": "s", "type": {"type": "struct", "fields": [
        {"name": "g", "type": "geometry(4326)", "nullable": True, "metadata": {}}]}, "nullable": True,
        "metadata": {}}]}  # fmt: skip
    with pytest.raises(_schema.SchemaMapError, match="nested"):
        _schema.fields_from_json(nested)


@pytest.mark.parametrize("fields", ["g", ["g"], [{"type": "integer"}], [{"name": "g"}]])
def test_row_metadata_fields_of_a_wrong_shape_are_a_schema_map_error(fields):
    with pytest.raises(_schema.SchemaMapError, match="not Spark fields"):
        _schema.fields_from_json({"type": "struct", "fields": fields})


def test_row_metadata_field_name_must_be_text():
    with pytest.raises(_schema.SchemaMapError, match="not Spark fields"):
        _schema.fields_from_json(
            {"type": "struct", "fields": [{"name": 1, "type": "integer"}]}
        )


def test_quote_and_ddl():
    assert _schema.quote("geo m`x") == "`geo m``x`"
    assert _schema.ddl_of([("a.b", "INT"), ("g", "GEOMETRY(4326)")]) == (
        "`a.b` INT, `g` GEOMETRY(4326)"
    )


@pytest.mark.parametrize(
    "text, kind, srid",
    [
        ("geometry(4326)", "GEOMETRY", 4326),
        ("geometry(27700)", "GEOMETRY", 27700),
        ("geometry(0)", "GEOMETRY", 0),
        ("geometry(any)", "GEOMETRY", None),
        ("geometry(SRID:ANY)", "GEOMETRY", None),
        ("geometry(OGC:CRS84)", "GEOMETRY", 4326),
        ("geometry(EPSG:27700)", "GEOMETRY", 27700),
        ("geometry(ESRI:102100)", "GEOMETRY", 102100),
        ("geometry(SRID:0)", "GEOMETRY", 0),
        ("geography(4326)", "GEOGRAPHY", 4326),
        ("geography(OGC:CRS84, SPHERICAL)", "GEOGRAPHY", 4326),
        ("geography(OGC:CRS83, SPHERICAL)", "GEOGRAPHY", 4269),
    ],
)
def test_parse_spark_geo_type(text, kind, srid):
    assert _schema.parse_spark_geo_type(text) == _schema.SparkGeoType(kind, srid)


def test_parse_spark_geo_type_other_types():
    assert _schema.parse_spark_geo_type("binary") is None
    with pytest.raises(_schema.SchemaMapError):
        _schema.parse_spark_geo_type("geometry(IGNF:LAMB93)")


def test_base_fields_prefers_row_metadata(fixtures_dir):
    facts = read_facts(
        str(fixtures_dir / "extra" / "gpq11_srid0_rowmeta.parquet"), cap_bytes=CAP
    )
    assert _schema.base_fields(facts) == (
        [("id", "INT"), ("g", "BINARY")],
        "row_metadata",
    )
    facts = read_facts(str(fixtures_dir / "b_geom_epsg_27700.parquet"), cap_bytes=CAP)
    assert _schema.base_fields(facts)[1] == "footer"


def test_facts_of_a_fixture(fixtures_dir):
    facts = read_facts(
        str(fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet"), cap_bytes=CAP
    )
    assert facts.num_rows == 4
    assert facts.geo["version"] == "1.1.0"
    assert [c.name for c in facts.top_level] == ["id", "kind", "g", "bbox"]
    xmin = facts.chunks_of("bbox", "xmin")
    assert (
        len(xmin) == 1 and xmin[0].codec == "SNAPPY" and xmin[0].stats_min is not None
    )
    stats = read_facts(
        str(fixtures_dir / "b_geom_epsg_27700.parquet"), cap_bytes=CAP
    ).chunks_of("g")
    assert stats[0].geo_bbox is not None and stats[0].geo_types


def test_footer_map_quotes_odd_names(spark, fixtures_dir):
    path = str(fixtures_dir / "extra" / "odd_names.parquet")
    fields = _schema.fields_from_footer(read_facts(path, cap_bytes=CAP).root)
    assert [n for n, _ in fields] == ["id", "a.b", "geo m`x", "b box"]
    mapped = spark.read.schema(_schema.ddl_of(fields)).parquet(path)
    assert (
        mapped.schema.simpleString() == spark.read.parquet(path).schema.simpleString()
    )
    assert mapped.collect() == spark.read.parquet(path).collect()


def _leaf(name, rep=1, physical=1):
    return SchemaNode(name, physical, rep, None, None, None, None, None, ())


def _group(name, children, rep=1, converted=None):
    return SchemaNode(
        name, None, rep, converted, None, None, None, None, tuple(children)
    )


@pytest.mark.parametrize(
    "rep_name, rep_children, expected",
    [
        ("array", [_leaf("a"), _leaf("b")], "ARRAY<STRUCT<`a`: INT, `b`: INT>>"),
        ("array", [_leaf("a")], "ARRAY<STRUCT<`a`: INT>>"),
        ("l_tuple", [_leaf("a")], "ARRAY<STRUCT<`a`: INT>>"),
        ("list", [_leaf("element")], "ARRAY<INT>"),
    ],
)
def test_footer_map_reads_legacy_two_level_lists(rep_name, rep_children, expected):
    rep = _group(rep_name, rep_children, rep=2)
    lst = _group("l", [rep], converted=3)
    root = _group("schema", [lst], rep=0)
    assert _schema.fields_from_footer(root) == [("l", expected)]


def test_footer_map_repeated_primitive_is_the_element():
    lst = _group("l", [_leaf("array", rep=2)], converted=3)
    assert _schema.fields_from_footer(_group("schema", [lst], rep=0)) == [
        ("l", "ARRAY<INT>")
    ]


def test_footer_map_refuses_nesting_past_the_recursion_limit():
    node = _leaf("x")
    for i in range(1500):
        node = _group("g%d" % i, [node])
    with pytest.raises(_schema.SchemaMapError, match="nested too deeply"):
        _schema.fields_from_footer(_group("schema", [node], rep=0))


@pytest.mark.parametrize(
    "text",
    [
        "geography(4326, KARNEY)",
        "geography(4326, planar)",
        "geometry(4326, SPHERICAL)",
        "geometry(\u00b2)",
        "geometry(IGNF:LAMB93)",
    ],
)
def test_parse_spark_geo_type_refuses_what_it_cannot_carry(text):
    with pytest.raises(_schema.SchemaMapError, match="Fix:"):
        _schema.parse_spark_geo_type(text)


def test_parse_spark_geo_type_spherical_is_case_insensitive():
    got = _schema.parse_spark_geo_type("geography(OGC:CRS84, spherical)")
    assert got == _schema.SparkGeoType("GEOGRAPHY", 4326)


def test_base_fields_takes_spark_inference_when_it_opens_the_file(spark, fixtures_dir):
    facts = read_facts(str(fixtures_dir / "zoo" / "zoo_types.parquet"), cap_bytes=CAP)
    fields, source = _schema.base_fields(facts, spark)
    assert source == "spark" and fields[0] == ("i8", "TINYINT")


def test_base_fields_falls_to_the_footer_when_spark_cannot_open_the_file(
    spark, fixtures_dir, tmp_path
):
    facts = read_facts(str(fixtures_dir / "zoo" / "zoo_types.parquet"), cap_bytes=CAP)
    gone = dataclasses.replace(facts, path=str(tmp_path / "gone.parquet"))
    fields, source = _schema.base_fields(gone, spark)
    assert source == "footer" and fields[0] == ("i8", "TINYINT")
