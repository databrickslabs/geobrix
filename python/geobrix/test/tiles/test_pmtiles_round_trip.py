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


def _header(path):
    with open(path, "rb") as f:
        return Reader(MmapSource(f)).header()


def test_archive_header_has_the_tables_type_and_compression(spark, tmp_path):
    from pmtiles.tile import Compression, TileType

    t = "default.tt_rt_hdr"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), t)
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "h.pmtiles"))
    props = table_properties(spark, t)
    h = _header(path)
    assert h["tile_type"] is TileType.PNG and props["gbx.tiles.tile_type"] == "png"
    assert h["tile_compression"] is Compression.NONE
    assert props["gbx.tiles.tile_compression"] == "none"
    spark.sql(f"DROP TABLE {t}")


def test_archive_tiles_are_stored_in_tile_id_order(spark, tmp_path):
    from databricks.labs.gbx.pmtiles._directory import _iter_entries, _read_header

    t = "default.tt_rt_order"
    z = 3
    rows = [(z, x, y, PNG + bytes([x, y])) for x in (7, 0, 5, 2) for y in (6, 1)]
    gbx_tiles_write(spark.createDataFrame(rows, SCHEMA), t)
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "o.pmtiles"))
    with open(path, "rb") as f:
        raw = f.read()

    def get(offset, length):
        return raw[offset : offset + length]

    h = _read_header(get)
    entries = [e for _, e in _iter_entries(get, h, h["root_offset"], h["root_length"])]
    assert len(entries) == len(rows)
    ids = [e.tile_id for e in entries]
    offsets = [e.offset for e in entries]
    assert ids == sorted(ids) and offsets == sorted(offsets)
    spark.sql(f"DROP TABLE {t}")


def test_gzip_mvt_round_trip(spark, tmp_path):
    import gzip

    from pmtiles.tile import Compression

    a, b = "default.tt_rt_gz_a", "default.tt_rt_gz_b"
    rows = [
        (0, 0, 0, gzip.compress(_mvt("pts", 1))),
        (1, 1, 0, gzip.compress(_mvt("pts", 2, 20))),
    ]
    gbx_tiles_write(spark.createDataFrame(rows, SCHEMA), a)
    assert table_properties(spark, a)["gbx.tiles.tile_compression"] == "gzip"
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "gz.pmtiles"))
    assert _header(path)["tile_compression"] is Compression.GZIP
    gbx_tiles_from_pmtiles(spark, path, b)
    assert _pairs(spark, a) == _pairs(spark, b)
    props = table_properties(spark, b)
    assert props["gbx.tiles.tile_compression"] == "gzip"
    assert props["gbx.tiles.tile_type"] == "mvt"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def test_non_string_archive_metadata_is_stored_as_text(spark, tmp_path):
    a, b = "default.tt_rt_meta_a", "default.tt_rt_meta_b"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), a)
    meta = {"name": "n", "scale": 3, "tags": ["a", "b"], "version": 7}
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "m.pmtiles"), metadata=meta)
    with open(path, "rb") as f:
        assert Reader(MmapSource(f)).metadata()["scale"] == 3
    gbx_tiles_from_pmtiles(spark, path, b)
    props = table_properties(spark, b)
    assert props["gbx.tiles.name"] == "n"
    assert props["gbx.tiles.scale"] == "3"  # a number comes back as its JSON text
    assert json.loads(props["gbx.tiles.tags"]) == ["a", "b"]  # a list as JSON text
    # 'version' is the contract's own property, so the archive's value is not carried over
    assert props["gbx.tiles.version"] == "1"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


@pytest.mark.parametrize("content", [b"not an archive at all", b"PMTiles\x03", b""])
def test_from_pmtiles_refuses_a_non_archive_file(spark, tmp_path, content):
    f = tmp_path / "bad.pmtiles"
    f.write_bytes(content)
    with pytest.raises(TileTableError, match="is not a PMTiles archive") as err:
        gbx_tiles_from_pmtiles(spark, str(f), "default.tt_rt_never")
    assert "Fix: pass one .pmtiles file written by a PMTiles writer" in str(err.value)
    assert not spark.catalog.tableExists("default.tt_rt_never")


def test_from_pmtiles_loads_a_time_keyed_table_slice_by_slice(spark, tmp_path):
    a, b = "default.tt_rt_tk_a", "default.tt_rt_tk_b"
    rows = [("d1", 1, 0, 0, PNG), ("d1", 1, 1, 0, PNG2), ("d2", 1, 0, 0, PNG2)]
    gbx_tiles_write(spark.createDataFrame(rows, DAY), a, time_col="day")
    for day in ("d1", "d2"):
        path = gbx_tiles_to_pmtiles(
            spark, a, str(tmp_path / f"{day}.pmtiles"), time=day
        )
        gbx_tiles_from_pmtiles(spark, path, b, time=day, time_col="day", mode="merge")
    got = [
        (r.day, r.tile_id, bytes(r.tile))
        for r in spark.table(b).orderBy("day", "tile_id").collect()
    ]
    want = [
        (r.day, r.tile_id, bytes(r.tile))
        for r in spark.table(a).orderBy("day", "tile_id").collect()
    ]
    assert got == want and len(got) == 3
    assert table_properties(spark, b)["gbx.tiles.time_col"] == "day"
    assert spark.table(b).columns[:2] == ["day", "tile_id"]
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def test_from_pmtiles_loads_a_tileset_table(spark, tmp_path):
    a, b = "default.tt_rt_ts_a", "default.tt_rt_ts_b"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), a)
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "s.pmtiles"))
    gbx_tiles_from_pmtiles(spark, path, b, tileset="roads", tileset_col="layer")
    rows = spark.table(b).collect()
    assert [(r.layer, r.tile_id, bytes(r.tile)) for r in rows] == [("roads", 0, PNG)]
    assert table_properties(spark, b)["gbx.tiles.tileset_col"] == "layer"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


@pytest.mark.parametrize(
    "kwargs,needle",
    [
        ({"time_col": "day"}, "time="),
        ({"time": "d1"}, "time_col="),
        ({"tileset_col": "ts"}, "tileset="),
        ({"tileset": "a"}, "tileset_col="),
    ],
)
def test_from_pmtiles_refuses_a_key_name_without_its_value_and_back(
    spark, tmp_path, kwargs, needle
):
    t = "default.tt_rt_kv"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), t)
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "k.pmtiles"))
    with pytest.raises(TileTableError, match=needle) as err:
        gbx_tiles_from_pmtiles(spark, path, "default.tt_rt_kv_never", **kwargs)
    assert "Fix:" in str(err.value)
    assert not spark.catalog.tableExists("default.tt_rt_kv_never")
    spark.sql(f"DROP TABLE {t}")


def test_slice_archive_metadata_describes_the_slice_not_the_table(spark, tmp_path):
    t = "default.tt_rt_slicemeta"
    rows = [
        ("d1", 1, 0, 0, PNG),
        ("d2", 1, 0, 0, PNG),
        ("d2", 3, 7, 7, PNG2),
    ]
    gbx_tiles_write(spark.createDataFrame(rows, DAY), t, time_col="day")
    assert table_properties(spark, t)["gbx.tiles.maxzoom"] == "3"
    path = gbx_tiles_to_pmtiles(spark, t, str(tmp_path / "d1.pmtiles"), time="d1")
    with open(path, "rb") as f:
        r = Reader(MmapSource(f))
        meta, header = r.metadata(), r.header()
    assert header["max_zoom"] == header["min_zoom"] == 1
    assert meta.get("maxzoom", 1) == 1 and meta.get("minzoom", 1) == 1
    assert meta["bounds"][2] <= 180.0 and meta["bounds"][3] > 80.0
    # the d1 slice is the one z1 tile (0, 0): the north-west quadrant
    assert meta["bounds"][0] == pytest.approx(-180.0)
    assert meta["bounds"][2] == pytest.approx(0.0)
    spark.sql(f"DROP TABLE {t}")


def _archive_metadata(path):
    with open(path, "rb") as f:
        return Reader(MmapSource(f)).metadata()


@pytest.mark.parametrize("encoding", ["terrain-rgb", "terrarium"])
@pytest.mark.parametrize("fmt", ["PNG", "WEBP"])
def test_terrain_encoding_survives_table_pmtiles_table(
    spark, tmp_path, terrain_tile, encoding, fmt
):
    tag = f"{encoding.replace('-', '')}_{fmt.lower()}"
    a, b = f"default.tt_rt_enc_a_{tag}", f"default.tt_rt_enc_b_{tag}"
    rows = [
        (0, 0, 0, terrain_tile(encoding, fmt, 10.0)),
        (1, 1, 0, terrain_tile(encoding, fmt, 250.0)),
    ]
    gbx_tiles_write(spark.createDataFrame(rows, SCHEMA), a, encoding=encoding)
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "t.pmtiles"))
    # the archive says what the TileJSON says; the table property stays the GeoBrix value
    client = {"terrain-rgb": "mapbox", "terrarium": "terrarium"}[encoding]
    assert _archive_metadata(path)["encoding"] == client
    gbx_tiles_from_pmtiles(spark, path, b)
    assert _pairs(spark, a) == _pairs(spark, b)
    assert table_properties(spark, b)["gbx.tiles.encoding"] == encoding
    assert table_properties(spark, b)["gbx.tiles.tile_type"] == fmt.lower()
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def test_imagery_archive_has_no_encoding_key(spark, tmp_path):
    a = "default.tt_rt_enc_img"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), a)
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "i.pmtiles"))
    assert "encoding" not in _archive_metadata(path)
    spark.sql(f"DROP TABLE {a}")


def test_from_pmtiles_encoding_disagreeing_with_the_archive_is_refused(
    spark, tmp_path, terrain_tile
):
    a, b = "default.tt_rt_enc_dis_a", "default.tt_rt_enc_dis_b"
    gbx_tiles_write(
        spark.createDataFrame([(0, 0, 0, terrain_tile("terrarium"))], SCHEMA),
        a,
        encoding="terrarium",
    )
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "d.pmtiles"))
    with pytest.raises(TileTableError, match="terrain-rgb") as err:
        gbx_tiles_from_pmtiles(spark, path, b, encoding="terrain-rgb")
    assert "Fix:" in str(err.value) and "terrarium" in str(err.value)
    assert not spark.catalog.tableExists(b)
    # the same value on both sides is fine
    gbx_tiles_from_pmtiles(spark, path, b, encoding="terrarium")
    assert table_properties(spark, b)["gbx.tiles.encoding"] == "terrarium"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def test_from_pmtiles_takes_an_encoding_from_the_caller_when_the_archive_has_none(
    spark, tmp_path, terrain_tile
):
    a, b = "default.tt_rt_enc_one_a", "default.tt_rt_enc_one_b"
    gbx_tiles_write(
        spark.createDataFrame([(0, 0, 0, terrain_tile("terrain-rgb"))], SCHEMA), a
    )
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "o.pmtiles"))
    assert "encoding" not in _archive_metadata(path)
    gbx_tiles_from_pmtiles(spark, path, b, encoding="terrain-rgb")
    assert table_properties(spark, b)["gbx.tiles.encoding"] == "terrain-rgb"
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def _imagery_archive(spark, tmp_path, name, metadata):
    """An archive of a plain PNG table whose metadata is ``metadata`` (as another tool might have written it)."""
    a = f"default.tt_rt_enc_{name}_src"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), a)
    path = gbx_tiles_to_pmtiles(
        spark, a, str(tmp_path / f"{name}.pmtiles"), metadata=metadata
    )
    spark.sql(f"DROP TABLE {a}")
    return path


@pytest.mark.parametrize(
    "value,expected",
    [
        ("mapbox", "terrain-rgb"),
        ("terrain-rgb", "terrain-rgb"),
        ("terrarium", "terrarium"),
    ],
)
def test_from_pmtiles_reads_either_vocabulary(spark, tmp_path, value, expected):
    b = f"default.tt_rt_enc_vocab_{value.replace('-', '')}"
    path = _imagery_archive(
        spark, tmp_path, f"v_{value.replace('-', '')}", {"encoding": value, "name": "x"}
    )
    gbx_tiles_from_pmtiles(spark, path, b)
    assert table_properties(spark, b)["gbx.tiles.encoding"] == expected
    # agreeing explicit values (either vocabulary's GeoBrix form) are accepted; a different one is refused
    other = "terrarium" if expected == "terrain-rgb" else "terrain-rgb"
    with pytest.raises(TileTableError, match="contradicts") as err:
        gbx_tiles_from_pmtiles(spark, path, b, encoding=other)
    assert "Fix:" in str(err.value)
    gbx_tiles_from_pmtiles(spark, path, b, encoding=expected)
    spark.sql(f"DROP TABLE {b}")


def test_from_pmtiles_refuses_an_encoding_it_does_not_know_unless_the_caller_gives_one(
    spark, tmp_path
):
    b = "default.tt_rt_enc_unk_b"
    path = _imagery_archive(spark, tmp_path, "unk", {"encoding": "dem", "name": "x"})
    with pytest.raises(TileTableError, match="'dem'") as err:
        gbx_tiles_from_pmtiles(spark, path, b)
    assert "Fix:" in str(err.value) and not spark.catalog.tableExists(b)
    gbx_tiles_from_pmtiles(spark, path, b, encoding="terrarium")
    assert table_properties(spark, b)["gbx.tiles.encoding"] == "terrarium"
    spark.sql(f"DROP TABLE {b}")


def test_to_pmtiles_metadata_option_keeps_the_tables_encoding(
    spark, tmp_path, terrain_tile
):
    a, b = "default.tt_rt_enc_keep_a", "default.tt_rt_enc_keep_b"
    gbx_tiles_write(
        spark.createDataFrame([(0, 0, 0, terrain_tile("terrain-rgb"))], SCHEMA),
        a,
        encoding="terrain-rgb",
    )
    # a dict and a JSON string both replace the default metadata and keep the encoding
    # the option's case does not matter: Metadata= is read as metadata= and reaches the writer as JSON text
    cases = (
        ("metadata", {"name": "mine"}),
        ("metadata", json.dumps({"name": "mine"})),
        ("Metadata", {"name": "mine"}),
        ("Metadata", json.dumps({"name": "mine"})),
    )
    for i, (option, meta) in enumerate(cases):
        path = gbx_tiles_to_pmtiles(
            spark, a, str(tmp_path / f"k{i}.pmtiles"), **{option: meta}
        )
        got = _archive_metadata(path)
        assert got["name"] == "mine" and got["encoding"] == "mapbox"
        assert "minzoom" not in got  # the other keys still follow the caller
    gbx_tiles_from_pmtiles(spark, path, b)
    assert table_properties(spark, b)["gbx.tiles.encoding"] == "terrain-rgb"
    # the caller's own value is kept when it agrees (either vocabulary), refused when it does not
    for ok in ("mapbox", "terrain-rgb"):
        path = gbx_tiles_to_pmtiles(
            spark, a, str(tmp_path / f"ok_{ok}.pmtiles"), metadata={"encoding": ok}
        )
        assert _archive_metadata(path)["encoding"] == "mapbox"
    with pytest.raises(TileTableError, match="contradicts") as err:
        gbx_tiles_to_pmtiles(
            spark,
            a,
            str(tmp_path / "bad.pmtiles"),
            metadata={"encoding": "terrarium"},
        )
    assert "Fix:" in str(err.value) and not (tmp_path / "bad.pmtiles").exists()
    spark.sql(f"DROP TABLE {a}")
    spark.sql(f"DROP TABLE {b}")


def test_from_pmtiles_refuses_encoding_in_metadata(spark, tmp_path):
    a = "default.tt_rt_enc_meta"
    gbx_tiles_write(spark.createDataFrame([(0, 0, 0, PNG)], SCHEMA), a)
    path = gbx_tiles_to_pmtiles(spark, a, str(tmp_path / "m.pmtiles"))
    with pytest.raises(TileTableError, match="Fix: pass encoding="):
        gbx_tiles_from_pmtiles(
            spark, path, "default.tt_rt_enc_meta_b", metadata={"encoding": "terrarium"}
        )
    spark.sql(f"DROP TABLE {a}")


def _header_bounds(path):
    with open(path, "rb") as f:
        h = Reader(MmapSource(f)).header()
    return [
        h["min_lon_e7"] / 1e7,
        h["min_lat_e7"] / 1e7,
        h["max_lon_e7"] / 1e7,
        h["max_lat_e7"] / 1e7,
    ]


def test_the_archive_header_frames_the_coarse_tiles_no_finer_tile_covers(
    spark, tmp_path
):
    t = "default.tt_rt_wide"
    rows = [(1, x, y, PNG) for x in (0, 1) for y in (0, 1)] + [(3, 7, 7, PNG)]
    gbx_tiles_write(spark.createDataFrame(rows, SCHEMA), t)
    path = gbx_tiles_to_pmtiles(
        spark, t, str(tmp_path / "w.pmtiles"), shardZoom="0", catalog="none"
    )
    west, south, east, north = _header_bounds(path)
    assert (
        west == pytest.approx(-180.0)
        and east == pytest.approx(180.0)
        and north > 80
        and south < -80
    )
    spark.sql(f"DROP TABLE {t}")


def test_the_archive_header_of_a_nested_pyramid_is_the_top_zoom_box(spark, tmp_path):
    t = "default.tt_rt_nested"
    rows = [(0, 0, 0, PNG), (1, 1, 0, PNG), (2, 2, 1, PNG)]
    gbx_tiles_write(spark.createDataFrame(rows, SCHEMA), t)
    path = gbx_tiles_to_pmtiles(
        spark, t, str(tmp_path / "n.pmtiles"), shardZoom="0", catalog="none"
    )
    west, south, east, north = _header_bounds(path)
    assert (
        west == pytest.approx(0.0)
        and east == pytest.approx(90.0)
        and south == pytest.approx(0.0)
        and 60 < north < 70
    )
    spark.sql(f"DROP TABLE {t}")


def test_bounds_override_sets_the_header_and_the_metadata(spark, tmp_path):
    t = "default.tt_rt_bounds"
    gbx_tiles_write(spark.createDataFrame([(2, 3, 3, PNG)], SCHEMA), t)
    path = gbx_tiles_to_pmtiles(
        spark,
        t,
        str(tmp_path / "b.pmtiles"),
        bounds=(-105.0, 31.0, -103.0, 33.0),
        shardZoom="0",
        catalog="none",
    )
    assert _header_bounds(path) == pytest.approx([-105.0, 31.0, -103.0, 33.0])
    with open(path, "rb") as f:
        meta = Reader(MmapSource(f)).metadata()
    assert meta["bounds"] == [-105.0, 31.0, -103.0, 33.0]
    with pytest.raises(TileTableError, match="bounds"):
        gbx_tiles_to_pmtiles(
            spark,
            t,
            str(tmp_path / "c.pmtiles"),
            bounds=(5, 5, 1, 1),
            shardZoom="0",
            catalog="none",
        )
    spark.sql(f"DROP TABLE {t}")


def test_the_table_and_the_archive_header_have_one_box_for_a_tile_without_children(
    spark, tmp_path
):
    t = "default.tt_rt_edge"
    rows = [(2, 2, 1, PNG), (2, 3, 1, PNG)] + [
        (3, x, y, PNG) for x in (4, 5) for y in (2, 3)
    ]  # z2 (3, 1) has no z3 child
    gbx_tiles_write(spark.createDataFrame(rows, SCHEMA), t)
    path = gbx_tiles_to_pmtiles(
        spark, t, str(tmp_path / "e.pmtiles"), shardZoom="0", catalog="none"
    )
    table_box = json.loads(table_properties(spark, t)["gbx.tiles.bounds"])
    assert _header_bounds(path) == pytest.approx(table_box, abs=1e-6)
    spark.sql(f"DROP TABLE {t}")


def test_an_archive_of_a_table_with_a_bounds_override_carries_it(spark, tmp_path):
    t = "default.tt_rt_kept"
    box = (-105.0, 31.0, -103.0, 33.0)
    gbx_tiles_write(spark.createDataFrame([(2, 3, 3, PNG)], SCHEMA), t, bounds=box)
    gbx_tiles_write(
        spark.createDataFrame([(2, 0, 0, PNG)], SCHEMA), t, mode="append"
    )  # keeps the box
    path = gbx_tiles_to_pmtiles(
        spark, t, str(tmp_path / "k.pmtiles"), shardZoom="0", catalog="none"
    )
    assert _header_bounds(path) == pytest.approx(list(box), abs=1e-6)
    spark.sql(f"DROP TABLE {t}")
