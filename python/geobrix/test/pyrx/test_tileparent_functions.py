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
    monkeypatch.setattr(forms, "WINDOWED_DECODED_CAP", 10)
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
    monkeypatch.setattr(forms, "WINDOWED_DECODED_CAP", 1 << 20)
    with pytest.raises(Exception, match="gbx_rst_tileparent_agg"):
        forms.rst_tileparent([{"x": 0, "y": 0, "bytes": big}], None, None, None, None)


def children_of(size, n=4):
    return [
        {"x": i & 1, "y": i >> 1, "bytes": header_png(size, size)} for i in range(n)
    ]


def test_uc_form_admits_four_children_of_1024_and_refuses_2048():
    """Measured on a SQL warehouse: four 1024 px children build (peak 442 MB) and four 2048 px ones too (670 MB), while
    4096 px runs out of memory. The bound holds 1024 and refuses 2048 before any pixel is read.
    """
    try:  # past the bound the one-row image may decode or not: only the bound's own refusal would fail the test
        forms.rst_tileparent(children_of(1024), None, None, None, None)
    except Exception as e:  # noqa: BLE001
        assert "Unity Catalog function holds" not in str(e)
    with pytest.raises(
        Exception, match="over the 256 MiB a Unity Catalog function holds"
    ) as no:
        forms.rst_tileparent(children_of(2048), None, None, None, None)
    assert "gbx_rst_tileparent_agg" in str(no.value) and "Fix:" in str(no.value)


def test_agg_refuses_a_header_over_the_maximum(registered):
    rows = [(5, 2, 4, header_png(8192, 8192))]
    with pytest.raises(Exception, match="4096 pixels or fewer"):
        frame(registered, rows).groupBy().agg(
            F.expr("gbx_rst_tileparent_agg(z, x, y, bytes)")
        ).collect()


def test_agg_refuses_a_tile_with_no_position(registered):
    for rows in ([(5, None, 4, KIDS[0][3])], [(5, 2, None, KIDS[0][3])]):
        with pytest.raises(Exception, match="give every tile its z, x and y"):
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


def riff(chunk_kind, body):
    return (
        b"RIFF"
        + struct.pack("<I", 4 + 8 + len(body))
        + b"WEBP"
        + chunk_kind
        + struct.pack("<I", len(body))
        + body
    )


def forged_webp(kind, width, height):
    """A WebP whose container claims width x height pixels and holds no image data."""
    if kind == "VP8L":
        bits = (width - 1) | ((height - 1) << 14)
        return riff(b"VP8L", b"\x2f" + struct.pack("<I", bits) + b"\x00" * 8)
    if kind == "VP8X":
        dims = (width - 1).to_bytes(3, "little") + (height - 1).to_bytes(3, "little")
        return riff(b"VP8X", b"\x00\x00\x00\x00" + dims)
    return riff(
        b"VP8 ",
        b"\x00\x00\x00\x9d\x01\x2a" + struct.pack("<HH", width, height) + b"\x00" * 8,
    )


@pytest.mark.parametrize("kind", ["VP8 ", "VP8L", "VP8X"])
def test_a_forged_webp_header_is_refused_without_a_pillow_call(kind, monkeypatch):
    import PIL.Image

    from databricks.labs.gbx.pyrx.core import tileparent

    def no_open(
        *a, **k
    ):  # Pillow allocates a WebP canvas on open: it must not be reached
        raise AssertionError("PIL opened a WebP whose header is over the maximum")

    monkeypatch.setattr(PIL.Image, "open", no_open)
    forged = forged_webp(kind, 13000, 13000)
    assert forged[8:12] == b"WEBP" and len(forged) < 64
    with pytest.raises(ValueError, match="4096 pixels or fewer") as err:
        tileparent.build_parent([(0, 0, forged)])
    assert "13000" in str(err.value) and "Fix:" in str(err.value)
    with pytest.raises(ValueError, match="4096 pixels or fewer"):
        forms.rst_tileparent(
            [{"x": 0, "y": 0, "bytes": forged}], None, None, None, None
        )


@pytest.mark.parametrize("kind", ["VP8 ", "VP8L", "VP8X"])
def test_a_forged_webp_that_is_not_square_is_refused(kind):
    from databricks.labs.gbx.pyrx.core import tileparent

    with pytest.raises(ValueError, match="not square"):
        tileparent.build_parent([(0, 0, forged_webp(kind, 64, 32))])


@pytest.mark.parametrize("lossless", [False, True])
def test_a_real_webp_reads_the_right_side(lossless):
    from databricks.labs.gbx.pyrx.core import tileparent

    buf = io.BytesIO()
    Image.fromarray(np.full((8, 8, 4), 200, dtype=np.uint8), "RGBA").save(
        buf, "WEBP", lossless=lossless
    )
    data = buf.getvalue()
    assert data[12:16] == (
        b"VP8L" if lossless else b"VP8X"
    )  # RGBA: lossless is VP8L, lossy with alpha is VP8X
    assert tileparent._side("t", data, "WEBP") == 8
    assert tileparent._webp_size(data) == (8, 8)


def test_a_real_lossy_webp_without_alpha_is_a_vp8_chunk():
    from databricks.labs.gbx.pyrx.core import tileparent

    buf = io.BytesIO()
    Image.fromarray(np.full((16, 16, 3), 90, dtype=np.uint8), "RGB").save(
        buf, "WEBP", lossless=False
    )
    data = buf.getvalue()
    assert data[12:16] == b"VP8 "
    assert tileparent._webp_size(data) == (16, 16)
    assert tileparent._side("t", data, "WEBP") == 16


def test_a_webp_chunk_that_is_no_image_or_truncated_cannot_be_decoded():
    from databricks.labs.gbx.pyrx.core import tileparent

    for bad in (riff(b"EXIF", b"\x00" * 16), forged_webp("VP8L", 4, 4)[:20]):
        with pytest.raises(ValueError, match="cannot be decoded"):
            tileparent.build_parent([(0, 0, bad)])
