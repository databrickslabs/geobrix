"""The footer model: what a footer with missing or malformed parts gives, and the error a corrupt one raises."""

import pytest

from databricks.labs.gbx.geoparquet import _footer as F
from databricks.labs.gbx.geoparquet._model import (
    SPARK_ROW_METADATA,
    facts_from_fmd,
    read_facts,
)

CAP = 64 * 1024 * 1024
FILE = "b_gpq11_projjson_27700_bbox.parquet"
PATH = "/data/part-0.parquet"


def _fmd(fixtures_dir, rel=FILE):
    return F.split_file((fixtures_dir / rel).read_bytes())[1]


def _chunk_metas(fmd):
    return [cc.get(3) for rg in fmd.get(4).items for cc in rg.get(1).items]


def _deep_schema(depth):
    elements = [F.TStruct([[4, 8, b"schema"], [5, 5, 1]])]
    for i in range(depth):
        elements.append(F.TStruct([[3, 5, 1], [4, 8, b"g%d" % i], [5, 5, 1]]))
    elements.append(F.TStruct([[1, 5, 1], [3, 5, 1], [4, 8, b"leaf"]]))
    return elements


def _drop_chunk_parts(fmd, fid):
    for md in _chunk_metas(fmd):
        md.drop(fid)


def _set_children(fmd, n):
    fmd.get(2).items[0].set(5, 5, n)


def _append_element(fmd):
    fmd.get(2).items.append(F.TStruct([[1, 5, 1], [4, 8, b"extra"]]))


def _chunks_without_columns(fmd):
    for rg in fmd.get(4).items:
        rg.drop(1)


def _chunks_without_path(fmd):
    _drop_chunk_parts(fmd, 3)


def _deep(fmd):
    fmd.get(2).items = _deep_schema(3000)


@pytest.mark.parametrize(
    "mutate, why",
    [
        (lambda fmd: _set_children(fmd, 99), "more children than elements"),
        (_append_element, "more elements than its tree uses"),
        (lambda fmd: fmd.drop(2), "schema or row groups"),
        (_deep, "nested too deeply"),
    ],
)
def test_corrupt_schema_raises_a_footer_error_naming_the_file(
    fixtures_dir, mutate, why
):
    fmd = _fmd(fixtures_dir)
    mutate(fmd)
    with pytest.raises(F.FooterError) as e:
        facts_from_fmd(PATH, fmd)
    assert str(e.value).startswith(PATH + ": not a Parquet footer")
    assert why in str(e.value)


def _int_key_values(fmd):
    fmd.set(5, 9, F.TList(5, [1, 2]))


def _geo_logical_not_a_struct(fmd):
    g = [s for s in fmd.get(2).items if s.get(4) == b"g"][0]
    g.set(10, 12, F.TStruct([[F.LOGICAL_GEOMETRY, 1, True]]))


def _logical_field_not_a_struct(fmd):
    [s for s in fmd.get(2).items if s.get(4) == b"g"][0].set(10, 5, 7)


@pytest.mark.parametrize(
    "mutate",
    [_int_key_values, _geo_logical_not_a_struct, _logical_field_not_a_struct],
)
def test_corrupt_footer_shapes_raise_a_footer_error_not_an_attribute_error(
    fixtures_dir, mutate
):
    fmd = _fmd(fixtures_dir, "b_geom_epsg_27700.parquet")
    mutate(fmd)
    with pytest.raises(F.FooterError) as e:
        facts_from_fmd(PATH, fmd)
    assert str(e.value).startswith(PATH + ": not a Parquet footer")


@pytest.mark.parametrize("mutate", [_chunks_without_columns, _chunks_without_path])
def test_chunks_missing_required_parts_are_skipped(fixtures_dir, mutate):
    fmd = _fmd(fixtures_dir)
    mutate(fmd)
    facts = facts_from_fmd(PATH, fmd)
    assert facts.chunks == ()
    assert facts.geo["version"] == "1.1.0"


@pytest.mark.parametrize(
    "geo, error",
    [
        ("{not json", "is not valid JSON"),
        ("", "is not valid JSON"),
        ("[1, 2]", "is not a JSON object"),
        ("null", "is not a JSON object"),
        ("7", "is not a JSON object"),
    ],
)
def test_bad_geo_key_sets_geo_error_with_the_path(fixtures_dir, geo, error):
    fmd = _fmd(fixtures_dir)
    F.set_key_value(fmd, "geo", geo)
    facts = facts_from_fmd(PATH, fmd)
    assert facts.geo is None
    assert facts.geo_error.startswith(PATH + ": the geo key ")
    assert error in facts.geo_error


def test_valid_and_absent_geo_key_have_no_error(fixtures_dir):
    fmd = _fmd(fixtures_dir)
    good = facts_from_fmd(PATH, fmd)
    assert good.geo["version"] == "1.1.0" and good.geo_error is None
    fmd.drop(5)
    bare = facts_from_fmd(PATH, fmd)
    assert bare.kv == {} and bare.geo is None and bare.geo_error is None
    assert bare.row_metadata is None


@pytest.mark.parametrize("text", ["{oops", "[1]", "null", "7", ""])
def test_malformed_row_metadata_is_none(fixtures_dir, text):
    fmd = _fmd(fixtures_dir)
    F.set_key_value(fmd, SPARK_ROW_METADATA, text)
    facts = facts_from_fmd(PATH, fmd)
    assert facts.row_metadata is None


def test_row_metadata_is_read_when_it_is_an_object(fixtures_dir):
    facts = read_facts(
        str(fixtures_dir / "extra" / "gpq11_srid0_rowmeta.parquet"), cap_bytes=CAP
    )
    assert [f["name"] for f in facts.row_metadata["fields"]] == ["id", "g"]


@pytest.mark.parametrize("fid", [12, 17])
def test_chunks_without_statistics_keep_the_rest(fixtures_dir, fid):
    fmd = _fmd(fixtures_dir)
    before = facts_from_fmd(PATH, fmd).chunks
    _drop_chunk_parts(fmd, fid)
    facts = facts_from_fmd(PATH, fmd)
    assert len(facts.chunks) == len(before) > 0
    assert all(c.codec == "SNAPPY" for c in facts.chunks)
    if fid == 12:
        assert all(c.stats_min is None and c.stats_max is None for c in facts.chunks)
    else:
        assert all(c.geo_bbox is None and c.geo_types == () for c in facts.chunks)


def test_footer_without_row_groups_or_row_count(fixtures_dir):
    fmd = _fmd(fixtures_dir)
    fmd.drop(4)
    fmd.drop(3)
    facts = facts_from_fmd(PATH, fmd)
    assert facts.chunks == () and facts.num_rows == 0


def test_zero_row_file(fixtures_dir):
    facts = read_facts(
        str(fixtures_dir / "extra" / "zero_rows_11.parquet"), cap_bytes=CAP
    )
    assert facts.num_rows == 0
    assert facts.geo["primary_column"] == "g" and facts.geo_error is None
    assert [c.name for c in facts.top_level] == ["id", "g", "bbox"]


def test_deeply_nested_geo_json_is_a_geo_error_naming_the_file():
    from databricks.labs.gbx.geoparquet._model import _json

    value, err = _json("/x/a.parquet", "geo", "[" * 200000 + "]" * 200000)
    assert value is None and "/x/a.parquet" in err and "geo" in err
