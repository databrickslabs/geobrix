"""The Arrow forms of gbx_tile_id / gbx_tile_zxy, called directly (PySpark 4.0 has no ``arrow_udf``, so Spark runs the
row form there; PySpark 4.1+ runs these). No Spark session: int64 stays exact, NULLs come from the Arrow null bitmap.
"""

import pyarrow as pa
import pytest
from pmtiles.tile import tileid_to_zxy, zxy_to_tileid

from databricks.labs.gbx.tiles import _udfs

BIG = [(28, 123456789, 98765432), (31, (1 << 31) - 1, 5), (27, 0, (1 << 27) - 1)]


def test_tile_id_arrow_exact_with_nulls_and_out_of_range_rows():
    rows = BIG + [(None, 1, 1), (3, 9, 0), (2, None, 0), (0, 0, 0)]
    z, x, y = (pa.array([r[i] for r in rows], pa.int32()) for i in range(3))
    got = _udfs._tile_id_arrow(z, x, y)
    assert got.type == pa.int64()
    assert got.to_pylist() == [zxy_to_tileid(*t) for t in BIG] + [None, None, None, 0]


def test_tile_id_arrow_takes_chunked_and_all_null_columns():
    z = pa.chunked_array([pa.array([3], pa.int32()), pa.array([4], pa.int32())])
    x = pa.chunked_array([pa.array([1], pa.int64()), pa.array([2], pa.int64())])
    y = pa.nulls(2)
    assert _udfs._tile_id_arrow(z, x, y).to_pylist() == [None, None]
    y = pa.array([2, 3], pa.int8())
    assert _udfs._tile_id_arrow(z, x, y).to_pylist() == [
        zxy_to_tileid(3, 1, 2),
        zxy_to_tileid(4, 2, 3),
    ]


def test_tile_id_arrow_float_columns_take_whole_numbers_only():
    z = pa.array([3.0, 3.5, float("nan"), float("inf"), 3.0], pa.float64())
    x = pa.array([1.0, 1.0, 1.0, 1.0, 1e30], pa.float64())
    y = pa.array([2.0, 2.0, 2.0, 2.0, 2.0], pa.float64())
    assert _udfs._tile_id_arrow(z, x, y).to_pylist() == [
        zxy_to_tileid(3, 1, 2),
        None,
        None,
        None,
        None,
    ]


def test_tile_zxy_arrow_exact_with_nulls_and_invalid_ids():
    top = int(_udfs.H.LEVEL_START[32]) - 1
    ids = [zxy_to_tileid(*t) for t in BIG] + [
        None,
        -1,
        top,
        int(_udfs.H.LEVEL_START[32]),
    ]
    got = _udfs._tile_zxy_arrow(pa.array(ids, pa.int64()))
    assert got.type == pa.struct(
        [("z", pa.int32()), ("x", pa.int32()), ("y", pa.int32())]
    )
    want = BIG + [None, None, tileid_to_zxy(top), None]
    assert [
        None if v is None else (v["z"], v["x"], v["y"]) for v in got.to_pylist()
    ] == want


@pytest.mark.parametrize("empty", [pa.array([], pa.int64()), pa.nulls(0)])
def test_arrow_forms_take_an_empty_batch(empty):
    assert len(_udfs._tile_zxy_arrow(empty)) == 0
    assert len(_udfs._tile_id_arrow(empty, empty, empty)) == 0


def _odd_columns():
    from decimal import Decimal

    return {
        "string": pa.array(["3", "14", "abc", None], pa.string()),
        "decimal": pa.array(
            [Decimal("3"), Decimal("14"), Decimal("1.5"), None], pa.decimal128(10, 1)
        ),
        "bool": pa.array([True, False, True, None], pa.bool_()),
    }


@pytest.mark.parametrize("kind", ["string", "decimal", "bool"])
def test_arrow_and_row_forms_agree_on_non_numeric_argument_types(kind):
    """A string, a decimal or a bool is no tile coordinate: NULL in the Arrow form, as in the row form (no parse, no raise)."""
    col = _odd_columns()[kind]
    ok = pa.array([1, 1, 1, 1], pa.int32())
    arrow = _udfs._tile_id_arrow(ok, col, ok).to_pylist()
    row = [_udfs.H.tile_id(1, v, 1) for v in col.to_pylist()]
    assert arrow == row == [None] * 4
    arrow_zxy = _udfs._tile_zxy_arrow(col).to_pylist()
    assert arrow_zxy == [None] * 4
    assert [_udfs.H.tile_zxy(v) for v in col.to_pylist()] == [None] * 4
