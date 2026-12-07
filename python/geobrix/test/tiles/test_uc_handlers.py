"""The Unity Catalog handlers of gbx_tile_id and gbx_tile_zxy (import only, no Spark)."""

from databricks.labs.gbx.uc import handlers


def test_tile_id_handler():
    assert handlers.tile_id(14, 8185, 5449) == 129743575
    assert handlers.tile_id(None, 0, 0) is None
    assert handlers.tile_id(3, 8, 0) is None


def test_tile_zxy_handler():
    assert handlers.tile_zxy(129743575) == {"z": 14, "x": 8185, "y": 5449}
    assert handlers.tile_zxy(-1) is None
    assert handlers.tile_zxy(None) is None
