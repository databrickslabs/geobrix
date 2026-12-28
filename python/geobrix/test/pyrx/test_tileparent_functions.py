"""gbx_rst_tileparent_agg and its array twin gbx_rst_tileparent: the same bytes over the same children."""

import io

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
