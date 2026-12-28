"""gbx_rst_tileparent_agg and its array twin gbx_rst_tileparent: the same bytes over the same children."""

import io
import struct
import zlib

import numpy as np
import pytest
from PIL import Image
from pyspark.sql import functions as F

from databricks.labs.gbx.uc import forms


def png(rgba, s=4):
    buf = io.BytesIO()
    Image.fromarray(np.tile(np.asarray(rgba, dtype=np.uint8), (s, s, 1)), "RGBA").save(
        buf, "PNG"
    )
    return buf.getvalue()


def header_png(width, height):
    """A PNG whose header claims width x height pixels but whose bytes hold one row: a decompression bomb in miniature."""

    def chunk(kind, data):
        body = kind + data
        return struct.pack(">I", len(data)) + body + struct.pack(">I", zlib.crc32(body))

    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 6, 0, 0, 0))
        + chunk(b"IDAT", zlib.compress(b"\x00" + b"\x00" * 4 * width))
        + chunk(b"IEND", b"")
    )


KIDS = [
    (5, 2, 4, png((255, 0, 0, 255))),
    (5, 3, 4, png((0, 255, 0, 255))),
    (5, 3, 5, png((0, 0, 255, 255))),
]


@pytest.fixture(scope="module")
def registered(spark):
    import databricks.labs.gbx as gbx

    gbx.register(spark)
    return spark


def frame(spark, rows=KIDS):
    return spark.createDataFrame(rows, "z INT, x INT, y INT, bytes BINARY")


def test_agg_groups_by_parent_key(registered):
    df = (
        frame(registered)
        .groupBy(F.expr("z - 1 AS z"), F.expr("x >> 1 AS x"), F.expr("y >> 1 AS y"))
        .agg(F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)").alias("bytes"))
    )
    rows = df.collect()
    assert [(r.z, r.x, r.y) for r in rows] == [(4, 1, 2)]
    assert rows[0].bytes[:8] == b"\x89PNG\r\n\x1a\n"


def test_agg_equals_array_twin_session_and_uc(registered):
    agg = (
        frame(registered)
        .groupBy()
        .agg(F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)").alias("b"))
        .first()
        .b
    )
    twin = (
        frame(registered)
        .groupBy()
        .agg(F.expr("gbx_rst_tileparent(collect_list(struct(x, y, bytes)))").alias("b"))
        .first()
        .b
    )
    uc = forms.rst_tileparent(
        [{"x": x, "y": y, "bytes": b} for _, x, y, b in KIDS], None, None, None, None
    )
    assert bytes(agg) == bytes(twin) == bytes(uc)


def test_agg_passes_the_optional_arguments(registered):
    out = (
        frame(registered)
        .groupBy()
        .agg(
            F.expr(
                "gbx_rst_tileparent_agg(z, x, y, bytes, 'nearest', NULL, 0.0, '#ff00ff')"
            ).alias("b")
        )
        .first()
        .b
    )
    default = (
        frame(registered)
        .groupBy()
        .agg(F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)").alias("b"))
        .first()
        .b
    )
    assert bytes(out) != bytes(
        default
    )  # the background colour fills the missing quadrant


def test_agg_skips_null_payloads(registered):
    rows = KIDS + [(5, 2, 5, None)]
    out = (
        frame(registered, rows)
        .groupBy()
        .agg(F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)").alias("b"))
        .first()
        .b
    )
    assert out is not None


def test_agg_of_no_payload_is_null(registered):
    out = (
        frame(registered, [(5, 2, 4, None)])
        .groupBy()
        .agg(F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)").alias("b"))
        .first()
        .b
    )
    assert out is None


def test_agg_refuses_mixed_zooms(registered):
    rows = KIDS[:1] + [(6, 4, 8, png((1, 1, 1, 255)))]
    with pytest.raises(Exception, match="Fix:"):
        frame(registered, rows).groupBy().agg(
            F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)")
        ).collect()


def test_uc_form_refuses_over_the_cap(monkeypatch):
    monkeypatch.setattr(forms, "DECODED_CAP", 10)
    with pytest.raises(Exception, match="gbx_rst_tileparent_agg"):
        forms.rst_tileparent(
            [{"x": 0, "y": 0, "bytes": png((1, 1, 1, 255))}], None, None, None, None
        )


def test_uc_form_of_null_and_empty_is_null():
    assert forms.rst_tileparent(None, None, None, None, None) is None
    assert (
        forms.rst_tileparent(
            [None, {"x": 0, "y": 0, "bytes": None}], None, None, None, None
        )
        is None
    )


def test_a_header_over_the_tile_maximum_is_refused_before_a_decode(monkeypatch):
    from databricks.labs.gbx.pyrx.core import tileparent

    def no_decode(*a, **k):  # the pixels are never read
        raise AssertionError("decoded a tile the header already refused")

    monkeypatch.setattr(tileparent, "_decode", no_decode)
    bomb = header_png(8192, 8192)
    assert len(bomb) < 200
    with pytest.raises(ValueError, match="4096 pixels or fewer") as err:
        tileparent.build_parent([(0, 0, bomb)])
    assert "Fix:" in str(err.value) and "8192" in str(err.value)


def test_a_header_that_is_not_square_is_refused():
    from databricks.labs.gbx.pyrx.core import tileparent

    with pytest.raises(ValueError, match="not square"):
        tileparent.build_parent([(0, 0, header_png(8, 4))])


def test_uc_form_refuses_a_header_over_the_maximum_not_by_byte_length():
    bomb = header_png(8192, 8192)
    with pytest.raises(ValueError, match="4096 pixels or fewer"):
        forms.rst_tileparent([{"x": 0, "y": 0, "bytes": bomb}], None, None, None, None)


def test_uc_form_refuses_from_the_decoded_size_not_the_byte_length(monkeypatch):
    big = png((9, 9, 9, 255), s=256)  # a few hundred bytes, 256 x 256 pixels
    assert len(big) * 32 < 1 << 20  # the old encoded-length estimate would pass
    monkeypatch.setattr(forms, "DECODED_CAP", 1 << 20)
    with pytest.raises(Exception, match="gbx_rst_tileparent_agg"):
        forms.rst_tileparent([{"x": 0, "y": 0, "bytes": big}], None, None, None, None)


def test_agg_refuses_a_header_over_the_maximum(registered):
    rows = [(5, 2, 4, header_png(8192, 8192))]
    with pytest.raises(Exception, match="4096 pixels or fewer"):
        frame(registered, rows).groupBy().agg(
            F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)")
        ).collect()


def test_agg_refuses_a_tile_with_no_position(registered):
    for rows in ([(5, None, 4, KIDS[0][3])], [(5, 2, None, KIDS[0][3])]):
        with pytest.raises(Exception, match="give every tile its x and y"):
            frame(registered, rows).groupBy().agg(
                F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)")
            ).collect()


def test_array_twin_refuses_a_tile_with_no_position(registered):
    kid = KIDS[0][3]
    for child in ({"x": None, "y": 4, "bytes": kid}, {"x": 2, "y": None, "bytes": kid}):
        with pytest.raises(ValueError, match="give every tile its x and y"):
            forms.rst_tileparent([child], None, None, None, None)
    df = registered.createDataFrame([(None, 4, kid)], "x INT, y INT, bytes BINARY")
    with pytest.raises(Exception, match="give every tile its x and y"):
        df.groupBy().agg(
            F.expr("gbx_rst_tileparent(collect_list(struct(x, y, bytes)))")
        ).collect()
