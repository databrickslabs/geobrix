"""The Thrift compact codec of the Parquet footer: byte-exact round trip and the edits the writer makes."""

import struct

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
