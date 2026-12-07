"""Tile table <-> PMTiles archive conversions on a local Delta session."""

import json
import os

import pytest
from pmtiles.reader import MmapSource, Reader

from databricks.labs.gbx.tiles._write import table_properties
from databricks.labs.gbx.tiles.errors import TileTableError
from databricks.labs.gbx.tiles.functions import (
    gbx_tiles_from_pmtiles,
    gbx_tiles_to_pmtiles,
    gbx_tiles_write,
)

pytestmark = pytest.mark.delta
PNG = b"\x89PNG\r\n\x1a\n" + bytes(16)
PNG2 = b"\x89PNG\r\n\x1a\n" + bytes(range(16))
SCHEMA = "z INT, x INT, y INT, bytes BINARY"
DAY = "day STRING, z INT, x INT, y INT, bytes BINARY"


def _mvt(name, k, xy=10):
    from databricks.labs.gbx.pyvx._mvt import encode_layer

    return encode_layer(
        [{"geometry": f"POINT ({xy} {xy})", "properties": {"k": k}}], name
    )


def _pairs(spark, table):
    return [
        (r.tile_id, bytes(r.tile))
        for r in spark.table(table).orderBy("tile_id").collect()
    ]


def _archive_tiles(path):
    with open(path, "rb") as f:
        r = Reader(MmapSource(f))
        from pmtiles.tile import zxy_to_tileid

        return {
            zxy_to_tileid(z, x, y): r.get(z, x, y)
            for z, x, y in [(0, 0, 0), (1, 0, 0), (1, 1, 0), (2, 1, 1)]
            if r.get(z, x, y) is not None
        }


def test_png_round_trip(spark, tmp_path):
    a, b = "default.tt_rt_png_a", "default.tt_rt_png_b"
    rows = [(0, 0, 0, PNG), (1, 1, 0, PNG2), (2, 1, 1, PNG)]
    gbx_tiles_write(spark.createDataFrame(rows, SCHEMA), a)
    path = gbx_tiles_to_pmtiles(
        spark, a, str(tmp_path / "out" / "a.pmtiles"), shardZoom="0", catalog="none"
    )
    assert path == str(tmp_path / "out" / "a.pmtiles") and os.path.isfile(path)
    assert gbx_tiles_from_pmtiles(spark, path, b) == b
    assert _pairs(spark, a) == _pairs(spark, b)
    pa, pb = table_properties(spark, a), table_properties(spark, b)
    assert pb["gbx.tiles.tile_type"] == "png" == pa["gbx.tiles.tile_type"]
    assert pb["gbx.tiles.maxzoom"] == pa["gbx.tiles.maxzoom"] == "2"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def test_mvt_round_trip_keeps_vector_layers(spark, tmp_path):
    a, b = "default.tt_rt_mvt_a", "default.tt_rt_mvt_b"
    layers = [{"id": "pts", "fields": {"k": "Number"}}]
    rows = [(0, 0, 0, _mvt("pts", 1)), (1, 0, 0, _mvt("pts", 2, 20))]
    gbx_tiles_write(
        spark.createDataFrame(rows, SCHEMA),
        a,
        metadata={"name": "points", "vector_layers": layers},
    )
    path = gbx_tiles_to_pmtiles(
        spark, a, str(tmp_path / "m.pmtiles"), shardZoom="0", catalog="none"
    )
    with open(path, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
    assert meta["vector_layers"] == layers and meta["name"] == "points"
    gbx_tiles_from_pmtiles(spark, path, b)
    assert _pairs(spark, a) == _pairs(spark, b)
    props = table_properties(spark, b)
    assert props["gbx.tiles.tile_type"] == "mvt"
    assert json.loads(props["gbx.tiles.vector_layers"]) == layers
    assert props["gbx.tiles.name"] == "points"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def test_time_keyed_table_needs_time_and_exports_one_slice(spark, tmp_path):
    t = "default.tt_rt_time"
    rows = [("d1", 1, 0, 0, PNG), ("d1", 1, 1, 0, PNG2), ("d2", 1, 0, 0, PNG2)]
    gbx_tiles_write(spark.createDataFrame(rows, DAY), t, time_col="day")
    with pytest.raises(TileTableError, match=r"time=") as err:
        gbx_tiles_to_pmtiles(
            spark, t, str(tmp_path / "x.pmtiles"), shardZoom="0", catalog="none"
        )
    assert "Fix:" in str(err.value) and "one slice" in str(err.value)
    with pytest.raises(TileTableError, match="tileset="):
        gbx_tiles_to_pmtiles(
            spark, t, str(tmp_path / "x.pmtiles"), time="d1", tileset="k"
        )
    path = gbx_tiles_to_pmtiles(
        spark, t, str(tmp_path / "d1.pmtiles"), time="d1", shardZoom="0", catalog="none"
    )
    from pmtiles.tile import zxy_to_tileid

    got = _archive_tiles(path)
    assert got == {zxy_to_tileid(1, 0, 0): PNG, zxy_to_tileid(1, 1, 0): PNG2}
    with pytest.raises(TileTableError, match="no tiles"):
        gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "d9.pmtiles"), time="d9")
    spark.sql(f"DROP TABLE {t}")


def test_tileset_table_needs_tileset_and_refuses_time(spark, tmp_path):
    t, u = "default.tt_rt_set", "default.tt_rt_plain"
    rows = [("a", 0, 0, 0, PNG), ("b", 0, 0, 0, PNG2)]
    gbx_tiles_write(
        spark.createDataFrame(rows, "ts STRING, z INT, x INT, y INT, bytes BINARY"),
        t,
        tileset_col="ts",
    )
    with pytest.raises(TileTableError, match="tileset=") as err:
        gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "s.pmtiles"))
    assert "Fix:" in str(err.value)
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "s.pmtiles"), tileset="b")
    assert _archive_tiles(path) == {0: PNG2}
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), u)
    with pytest.raises(TileTableError, match="no time column"):
        gbx_tiles_to_pmtiles(spark, u, str(tmp_path / "p.pmtiles"), time="d1")
    with pytest.raises(TileTableError, match="no tileset column"):
        gbx_tiles_to_pmtiles(spark, u, str(tmp_path / "p.pmtiles"), tileset="k")
    spark.sql(f"DROP TABLE {t}")
    spark.sql(f"DROP TABLE {u}")


def test_default_file_name_and_caller_options_win(spark, tmp_path):
    t = "default.tt_rt_names"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), t)
    d = tmp_path / "dir"
    d.mkdir()
    assert gbx_tiles_to_pmtiles(spark, t, str(d)) == str(d / "dir.pmtiles")
    assert gbx_tiles_to_pmtiles(spark, t, str(d), fileName="tiles") == str(
        d / "tiles.pmtiles"
    )
    assert gbx_tiles_to_pmtiles(spark, t, f"dbfs:{tmp_path}/stem") == str(
        tmp_path / "stem.pmtiles"
    )
    with pytest.raises(TileTableError, match="one archive"):
        gbx_tiles_to_pmtiles(spark, t, str(d), shardZoom="6")
    spark.sql(f"DROP TABLE {t}")


def test_from_pmtiles_refuses_a_folder_and_passes_write_options(spark, tmp_path):
    with pytest.raises(TileTableError, match="one archive") as err:
        gbx_tiles_from_pmtiles(spark, str(tmp_path), "default.tt_rt_never")
    assert "overview.pmtiles" in str(err.value) and "Fix:" in str(err.value)
    with pytest.raises(TileTableError, match="not found"):
        gbx_tiles_from_pmtiles(
            spark, str(tmp_path / "missing.pmtiles"), "default.tt_rt_never"
        )
    a, b = "default.tt_rt_opt_a", "default.tt_rt_opt_b"
    gbx_tiles_write(
        spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), a, metadata={"name": "n1"}
    )
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "o.pmtiles"))
    gbx_tiles_from_pmtiles(spark, path, b, metadata={"name": "n2", "extra": "e"})
    props = table_properties(spark, b)
    assert props["gbx.tiles.name"] == "n2" and props["gbx.tiles.extra"] == "e"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")
