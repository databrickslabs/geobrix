from pmtiles.tile import Compression, TileType

from databricks.labs.gbx.ds.tiles._header import build_header_info, sniff_tile_type
from databricks.labs.gbx.ds.tiles.grid import SlippyGrid

PNG = b"\x89PNG\r\n\x1a\n" + b"\x00" * 8
JPEG = b"\xff\xd8\xff\xe0" + b"\x00" * 8
WEBP = b"RIFF\x00\x00\x00\x00WEBP" + b"\x00" * 4
GZIP_MVT = b"\x1f\x8b\x08\x00" + b"\x00" * 8


def test_sniff_known_types():
    assert sniff_tile_type(PNG) == TileType.PNG
    assert sniff_tile_type(JPEG) == TileType.JPEG
    assert sniff_tile_type(WEBP) == TileType.WEBP
    assert sniff_tile_type(GZIP_MVT) == TileType.MVT


def test_build_header_info_zoom_and_bbox():
    g = SlippyGrid()
    tiles = [(6, 32, 21), (6, 33, 21), (7, 64, 42)]
    info = build_header_info(tiles, g, TileType.PNG, Compression.NONE, {"name": "demo"})
    assert info.min_zoom == 6
    assert info.max_zoom == 7
    minlon, minlat, maxlon, maxlat = info.bbox
    assert minlon < maxlon and minlat < maxlat
    hd = info.header_dict()
    assert hd["min_zoom"] == 6 and hd["max_zoom"] == 7
    assert hd["tile_type"] == TileType.PNG
    assert hd["center_zoom"] == 6
    assert isinstance(hd["min_lon_e7"], int)
    # directories must be declared gzipped (version-independent reader compat)
    assert hd["internal_compression"] == Compression.GZIP


def test_build_header_info_bbox_frames_finest_zoom():
    # A coarse z6 tile plus one of its z7 children (same data area, finer grid).
    # The header bbox must be framed by the FINEST-zoom tiles (tight envelope),
    # not the union across all zooms -- a z6 tile spans ~5.6 deg, so unioning it
    # balloons the extent and an interactive viewer's fitBounds opens far off the
    # data (the "data appears to the north / disappears on zoom" bug).
    g = SlippyGrid()
    coarse = (6, 32, 21)
    fine = (7, 64, 42)  # top-left child of the z6 tile
    info = build_header_info([coarse, fine], g, TileType.MVT, Compression.GZIP, {})
    assert info.bbox == g.tile_bbox(*fine)
    c = g.tile_bbox(*coarse)
    assert (info.bbox[2] - info.bbox[0]) < (c[2] - c[0])  # strictly tighter


def test_build_header_info_frames_a_coarse_zoom_that_reaches_ground_the_finer_ones_do_not():
    g = SlippyGrid()
    basin = [(6, x, y) for x in (32, 33) for y in (20, 21)]  # four z6 tiles
    lease = [
        (8, 130, 82),
        (8, 131, 82),
    ]  # two z8 tiles inside the first z6 tile's children
    info = build_header_info(basin + lease, g, TileType.PNG, Compression.NONE, {})
    boxes = [g.tile_bbox(*t) for t in basin]
    assert info.bbox == (
        min(b[0] for b in boxes),
        min(b[1] for b in boxes),
        max(b[2] for b in boxes),
        max(b[3] for b in boxes),
    )


def test_build_header_info_of_a_nested_pyramid_is_the_top_zoom_box_whatever_the_gap_between_zooms():
    g = SlippyGrid()
    tiles = [
        (4, 8, 5),
        (8, 130, 82),
    ]  # z4 and z8 only (no z5-7 between): the z4 tile holds the z8 one
    assert build_header_info(
        tiles, g, TileType.PNG, Compression.NONE, {}
    ).bbox == g.tile_bbox(8, 130, 82)


def test_the_header_and_the_table_use_one_rule_for_the_box():
    """An edge tile with no children in an otherwise nested pyramid: the header and the table's per-zoom form agree."""
    from databricks.labs.gbx.tiles import _contract as C

    g = SlippyGrid()
    tiles = [
        (2, 2, 1),
        (2, 3, 1),
        (3, 4, 2),
        (3, 4, 3),
        (3, 5, 2),
        (3, 5, 3),
    ]  # z2 (3, 1) has no z3 child
    rows = [
        {"z": 2, "xmin": 2, "xmax": 3, "ymin": 1, "ymax": 1},
        {"z": 3, "xmin": 4, "xmax": 5, "ymin": 2, "ymax": 3},
    ]
    assert build_header_info(
        tiles, g, TileType.PNG, Compression.NONE, {}
    ).bbox == C.leaf_bounds(rows)
    # and it holds the tile that has no child
    assert (
        build_header_info(tiles, g, TileType.PNG, Compression.NONE, {}).bbox[2]
        >= g.tile_bbox(2, 3, 1)[2]
    )


def test_build_header_info_takes_a_bounds_override():
    g = SlippyGrid()
    info = build_header_info(
        [(6, 32, 21)],
        g,
        TileType.PNG,
        Compression.NONE,
        {},
        bounds=(-105.0, 31.0, -103.0, 33.0),
    )
    assert info.bbox == (-105.0, 31.0, -103.0, 33.0)
    assert info.header_dict()["min_lon_e7"] == -1050000000
