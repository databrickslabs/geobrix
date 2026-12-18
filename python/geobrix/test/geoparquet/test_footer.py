"""The Thrift compact codec of the Parquet footer: byte-exact round trip and the edits the writer makes."""

import struct
import time

import pytest

from databricks.labs.gbx.geoparquet import _footer as F


def _all_fixture_files(fixtures_dir):
    # folders/with_bad holds broken files on purpose (fixtures/make_extra.py)
    return sorted(
        p for p in fixtures_dir.rglob("*.parquet") if "with_bad" not in p.parts
    )


def test_footer_codec_roundtrip_byte_exact(fixtures_dir):
    files = _all_fixture_files(fixtures_dir)
    assert len(files) >= 49
    for p in files:
        data = p.read_bytes()
        n = F.footer_length(data[-8:], str(p))
        footer = data[-8 - n : -8]
        assert F.encode_footer(F.decode_footer(footer, str(p))) == footer, p.name
        body, fmd = F.split_file(data)
        assert F.join_file(body, fmd) == data, p.name


def test_key_values_and_set_key_value(fixtures_dir):
    data = (fixtures_dir / "b_gpq11_projjson_27700_bbox.parquet").read_bytes()
    body, fmd = F.split_file(data)
    kv = F.key_values(fmd)
    assert '"version":"1.1.0"' in kv["geo"]
    F.set_key_value(fmd, "geo", '{"version":"2.0.0"}')
    F.set_key_value(fmd, "extra", "x")
    kv2 = F.key_values(F.split_file(F.join_file(body, fmd))[1])
    assert kv2["geo"] == '{"version":"2.0.0"}' and kv2["extra"] == "x"
    assert list(kv2).count("geo") == 1


def test_set_geography_algorithm(fixtures_dir):
    data = (fixtures_dir / "b_geog_spherical.parquet").read_bytes()
    body, fmd = F.split_file(data)
    F.set_geography_algorithm(fmd, "g", 1)
    fmd2 = F.split_file(F.join_file(body, fmd))[1]
    se = [s for s in fmd2.get(2).items if s.get(4) == b"g"][0]
    fid, _, val = se.get(10).fields[0]
    assert fid == F.LOGICAL_GEOGRAPHY and val.get(2) == 1


def test_set_geography_algorithm_refuses_geometry(fixtures_dir):
    _, fmd = F.split_file((fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes())
    with pytest.raises(F.FooterError, match="not a GEOGRAPHY column"):
        F.set_geography_algorithm(fmd, "g", 1)


@pytest.mark.parametrize(
    "tail, match",
    [
        (struct.pack("<I", 10) + b"PARE", "encrypted"),
        (struct.pack("<I", 10) + b"XXXX", "magic"),
    ],
)
def test_footer_length_refuses(tail, match):
    with pytest.raises(F.FooterError, match=match):
        F.footer_length(tail, "x.parquet")


def test_decode_footer_refuses_garbage():
    with pytest.raises(F.FooterError, match="not a Parquet footer"):
        F.decode_footer(b"\x19\xff\xff", "x.parquet")


def test_varint_longer_than_ten_bytes_refuses_fast():
    # a 64-bit varint has at most 10 bytes; an endless run of continuation bytes must not grow a big int
    start = time.perf_counter()
    with pytest.raises(F.FooterError, match=r"x\.parquet.*not a Parquet footer"):
        F.decode_footer(b"\x15" + b"\xff" * 200_000, "x.parquet")
    assert time.perf_counter() - start < 0.5


def test_decode_footer_refuses_every_truncation(fixtures_dir):
    data = (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    n = F.footer_length(data[-8:])
    footer = data[-8 - n : -8]
    for cut in range(len(footer)):
        with pytest.raises(F.FooterError, match="x.parquet"):
            F.decode_footer(footer[:cut], "x.parquet")


@pytest.mark.parametrize(
    "data",
    [
        pytest.param(b"\x1c" * 100_000, id="deep-nesting"),
        pytest.param(b"\x19\xf9\xff\xff\xff\x0f", id="huge-list-count"),
        pytest.param(b"\x18\xff\xff\xff\xff\x0f", id="huge-binary-length"),
        pytest.param(b"\x1b\xff\xff\xff\xff\x0f\x88", id="huge-map-count"),
    ],
)
def test_decode_footer_refuses_hostile_counts(data):
    with pytest.raises(F.FooterError, match="x.parquet"):
        F.decode_footer(data, "x.parquet")


def test_decode_footer_refuses_trailing_bytes(fixtures_dir):
    data = (fixtures_dir / "b_geom_epsg_27700.parquet").read_bytes()
    n = F.footer_length(data[-8:])
    with pytest.raises(F.FooterError, match="no FileMetaData"):
        F.decode_footer(data[-8 - n : -8] + b"\x00", "x.parquet")


def _nested_same_name_footer():
    """A pyarrow-written file whose struct column ``props`` holds a child ``g`` ahead of the top-level ``g``."""
    import io

    import pyarrow as pa
    import pyarrow.parquet as pq

    t = pa.table(
        {
            "props": pa.array([{"g": "x"}], pa.struct([("g", pa.string())])),
            "g": pa.array([b"\x01"], pa.binary()),
        }
    )
    buf = io.BytesIO()
    pq.write_table(t, buf)
    return F.split_file(buf.getvalue())[1]


def _logicals(fmd):
    # (nesting-blind) every element named g, in file order: (depth-first position, its LogicalType)
    return [
        (se.get(10).fields[0][0] if se.get(10) and se.get(10).fields else None)
        for se in fmd.get(2).items
        if se.get(4) == b"g"
    ]


def test_set_geo_logical_resolves_the_top_level_column_not_a_nested_one():
    fmd = _nested_same_name_footer()
    F.set_geo_logical(fmd, "g", "geometry", "OGC:CRS84")
    nested, top = _logicals(fmd)
    assert nested != F.LOGICAL_GEOMETRY
    assert top == F.LOGICAL_GEOMETRY


def test_set_geography_algorithm_resolves_the_top_level_column_not_a_nested_one():
    fmd = _nested_same_name_footer()
    F.set_geo_logical(fmd, "g", "geography", "OGC:CRS84", 0)
    F.set_geography_algorithm(fmd, "g", 1)
    nested, top = _logicals(fmd)
    assert nested != F.LOGICAL_GEOGRAPHY
    assert top == F.LOGICAL_GEOGRAPHY
    top_se = [s for s in fmd.get(2).items if s.get(4) == b"g"][-1]
    assert top_se.get(10).fields[0][2].get(2) == 1


def test_schema_element_skips_the_subtree_of_a_nested_group():
    fmd = _nested_same_name_footer()
    se = F._schema_element(fmd, "g")
    assert se is [s for s in fmd.get(2).items if s.get(4) == b"g"][-1]
    with pytest.raises(F.FooterError, match="no column"):
        F._schema_element(fmd, "props.g")
