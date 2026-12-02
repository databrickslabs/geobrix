"""pmtiles_gbx writer: rows sharing a (z, x, y) tile id.

``gbx_st_asmvt_pyramid`` emits one row per feature and tile, so a vector pyramid
carries many rows per tile id. The writer must merge their MVT layers into one tile
(it used to keep one row per tile id and drop the rest without a word).
"""

import gzip
import os

import mapbox_vector_tile as mvt
import pytest
from pmtiles.reader import MmapSource, Reader
from shapely.geometry import Polygon

from databricks.labs.gbx.ds.tiles import shard as _shard

_PNG = b"\x89PNG\r\n\x1a\n"


def _mvt_tile(ids, layer="bldg", x0=100):
    feats = [
        {
            "geometry": Polygon(
                [(x0 + 10 * i, 100), (x0 + 10 * i + 5, 100), (x0 + 10 * i + 5, 105)]
            ),
            "properties": {"id": i},
        }
        for i in ids
    ]
    return mvt.encode(
        {"name": layer, "features": feats},
        default_options={"extents": 4096, "y_coord_down": True},
    )


def _decode(blob):
    return mvt.decode(blob, default_options={"y_coord_down": True})


def _ids(decoded, layer="bldg"):
    return sorted(f["properties"]["id"] for f in decoded[layer]["features"])


def _read_tile(path, z, x, y):
    with open(path, "rb") as f:
        return Reader(MmapSource(f)).get(z, x, y)


def _scratch_entries(tmp_path, rows):
    """Write (z, x, y, bytes) rows into one scratch partition; return its entries."""
    from pmtiles.tile import zxy_to_tileid

    scratch = str(tmp_path / "scratch")
    w = _shard.ScratchWriter(scratch)
    for z, x, y, data in rows:
        w.add(z, x, y, zxy_to_tileid(z, x, y), data)
    _bin, idx = w.close()
    return _shard.read_entries(idx, scratch)


def test_stream_sorted_merges_mvt_rows_of_one_tile(tmp_path):
    entries = _scratch_entries(
        tmp_path,
        [
            (3, 2, 4, _mvt_tile([1])),
            (3, 2, 4, _mvt_tile([2], x0=300)),
            (3, 2, 4, _mvt_tile([3], layer="roads", x0=500)),
        ],
    )
    out = list(_shard.stream_sorted(entries))
    assert len(out) == 1
    decoded = _decode(out[0][1])
    assert _ids(decoded) == [1, 2]
    assert _ids(decoded, "roads") == [3]


def test_stream_sorted_merges_gzipped_mvt_and_keeps_gzip(tmp_path):
    entries = _scratch_entries(
        tmp_path,
        [
            (3, 2, 4, gzip.compress(_mvt_tile([1]))),
            (3, 2, 4, gzip.compress(_mvt_tile([2], x0=300))),
        ],
    )
    ((_tid, blob),) = list(_shard.stream_sorted(entries))
    assert blob[:2] == b"\x1f\x8b"
    assert _ids(_decode(gzip.decompress(blob))) == [1, 2]


def test_stream_sorted_raster_duplicates_keep_one_tile(tmp_path):
    entries = _scratch_entries(
        tmp_path,
        [(3, 2, 4, _PNG + b"a"), (3, 2, 4, _PNG + b"b"), (3, 2, 5, _PNG + b"c")],
    )
    out = list(_shard.stream_sorted(entries))
    assert len(out) == 2  # one per tile id; rasters cannot be combined


def test_stream_sorted_unmergeable_mvt_refuses_with_fix(tmp_path):
    entries = _scratch_entries(
        tmp_path,
        [(3, 2, 4, b"\x00not-a-tile\xff"), (3, 2, 4, _mvt_tile([1]))],
    )
    with pytest.raises(ValueError, match=r"Fix:"):
        list(_shard.stream_sorted(entries))


@pytest.mark.parametrize("shard_zoom", ["0", "6"])
def test_writer_merges_duplicate_mvt_tiles(spark, tmp_path, shard_zoom):
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_sources(spark)
    rows = [
        (6, 32, 21, bytearray(_mvt_tile([i], x0=100 + 20 * i))) for i in range(5)
    ] + [(6, 33, 21, bytearray(_mvt_tile([9])))]
    df = spark.createDataFrame(
        rows, schema="z int, x int, y int, bytes binary"
    ).repartition(3)
    out = str(tmp_path / "out")
    df.write.format("pmtiles_gbx").mode("overwrite").option(
        "shardZoom", shard_zoom
    ).save(out)

    def shard(x):
        if shard_zoom == "0":
            return out if os.path.isfile(out) else out + ".pmtiles"
        return os.path.join(out, "tileset", "6", str(x), "21.pmtiles")

    merged = _decode(_read_tile(shard(32), 6, 32, 21))
    assert _ids(merged) == [0, 1, 2, 3, 4]
    assert _ids(_decode(_read_tile(shard(33), 6, 33, 21))) == [9]


def test_merge_keeps_each_layers_extent():
    from databricks.labs.gbx.ds.tiles.merge import merge_mvt_blobs

    def small(i):
        return mvt.encode(
            {
                "name": "bldg",
                "features": [
                    {
                        "geometry": Polygon([(10, 10), (60, 10), (60, 60)]),
                        "properties": {"id": i},
                    }
                ],
            },
            default_options={"extents": 512, "y_coord_down": True},
        )

    merged = _decode(merge_mvt_blobs([small(1), small(2)]))
    assert merged["bldg"]["extent"] == 512
    assert _ids(merged) == [1, 2]
    xs = [
        c[0]
        for f in merged["bldg"]["features"]
        for c in f["geometry"]["coordinates"][0]
    ]
    assert max(xs) == 60  # not rescaled to the 4096 default
