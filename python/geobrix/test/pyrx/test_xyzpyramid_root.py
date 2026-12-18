"""``root`` of ``rst_xyzpyramid``: a pyramid under one tile renders only the tiles at or below it.

Core tests run on the Spark-free kernel (``pyrx/core/xyz.py``); one test goes through the SQL surface.
"""

import numpy as np
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.core import xyz

pytest.importorskip(
    "rasterio",
    reason="rasterio not installed (the lightweight tier or [test] required)",
)


def _rgb(width=64, height=64, ulx=10.0, uly=50.0, res=0.03125):
    """A small RGB GTiff over lon 10..12, lat 48..50: it meets several tiles of z4 to z6."""
    profile = dict(
        driver="GTiff",
        width=width,
        height=height,
        count=3,
        dtype="uint8",
        crs="EPSG:4326",
        transform=from_origin(ulx, uly, res, res),
    )
    data = (np.arange(width * height) % 256).astype("uint8").reshape(height, width)
    with MemoryFile() as mf:
        with mf.open(**profile) as ds:
            for b in range(1, 4):
                ds.write(data, b)
        return mf.read()


def _keys(rows):
    return [(z, x, y) for z, x, y, _ in rows]


def _under(keys, root):
    rz, rx, ry = root
    return [
        (z, x, y)
        for z, x, y in keys
        if z >= rz and x >> (z - rz) == rx and y >> (z - rz) == ry
    ]


@pytest.fixture(scope="module")
def raster():
    return _rgb()


def _run(raster, lo, hi, root=None, fmt="PNG", size=32):
    with MemoryFile(raster) as mf, mf.open() as ds:
        return list(xyz.iter_pyramid(ds, lo, hi, fmt, size, "bilinear", "auto", root))


def test_a_root_keeps_exactly_the_tiles_at_or_below_it(raster):
    full = _keys(_run(raster, 3, 7))
    for z in (3, 4, 5, 6):
        for key in [k for k in full if k[0] == z][:3]:
            got = _keys(_run(raster, 3, 7, f"{key[0]}/{key[1]}/{key[2]}"))
            assert got == _under(full, key), key
            assert got and got[0] == key


def test_a_root_gives_the_same_bytes_as_the_whole_pyramid(raster):
    whole = {(z, x, y): b for z, x, y, b in _run(raster, 4, 6)}
    root = sorted(k for k in whole if k[0] == 4)[0]
    for z, x, y, b in _run(raster, 4, 6, root):
        assert b == whole[(z, x, y)]


def test_a_call_without_a_root_gives_every_tile_of_every_zoom_as_a_single_tile_render(
    raster,
):
    got = _run(raster, 3, 7)
    assert {z for z, _, _, _ in got} == {3, 4, 5, 6, 7}
    with MemoryFile(raster) as mf, mf.open() as ds:
        want = {t[:3] for t in map(tuple, xyz.intersecting_tiles(ds, 3, 7))}
        assert {k for k in _keys(got)} == want and len(got) == len(want)
        for z, x, y, b in got:
            assert b == xyz.render_tile(ds, z, x, y, "PNG", 32, "bilinear", "auto")


def test_a_root_may_be_a_triple_and_none_means_no_root(raster):
    assert _keys(_run(raster, 4, 6, (4, 8, 5))) == _keys(_run(raster, 4, 6, "4/8/5"))
    assert _keys(_run(raster, 4, 6, None)) == _keys(_run(raster, 4, 6))


def test_a_root_above_the_zoom_range_renders_nothing_and_one_below_the_range_renders_its_own_zooms(
    raster,
):
    assert _run(raster, 4, 5, "6/0/0") == []
    got = _keys(_run(raster, 3, 6, "5/17/11"))
    assert got and all(z >= 5 for z, _, _ in got)


def test_a_root_beside_the_raster_renders_nothing(raster):
    assert _run(raster, 3, 6, "4/0/0") == []


def test_a_root_that_only_shares_an_edge_with_the_raster_renders_nothing():
    """The raster ends exactly on the root's edge (lon 0): the old pyramid has no tile of that root, so nor does the rooted one."""
    with MemoryFile() as mf:
        profile = dict(
            driver="GTiff",
            width=100,
            height=100,
            count=3,
            dtype="uint8",
            crs="EPSG:4326",
            transform=from_origin(0.0, 41.0, 0.01, 0.01),
        )
        with mf.open(**profile) as ds:
            for b in range(1, 4):
                ds.write(np.full((100, 100), 9, "uint8"), b)
        raster = mf.read()
    full = _keys(_run(raster, 2, 3))
    assert full and all(x >= 2 for _, x, _ in full)  # east of lon 0
    assert (
        _run(raster, 2, 3, "2/1/1") == []
    )  # z2 x=1 is lon -90..0: the raster's west edge is its east edge
    assert _run(raster, 2, 3, "2/2/1") != []  # the tile that holds it still renders
    for z, x, y in full:
        assert _keys(_run(raster, 2, 3, f"{z}/{x}/{y}")) == _under(full, (z, x, y))
    # a root beside it on the north, sharing lat 41
    north = [k for k in _keys(_run(raster, 6, 6))]
    assert north
    from databricks.labs.gbx.pyrx.core import terrain as T

    with MemoryFile(raster) as mf, mf.open() as ds:
        assert (
            list(
                T.iter_terrain_pyramid(
                    ds,
                    2,
                    3,
                    "terrain-rgb",
                    "PNG",
                    32,
                    "bilinear",
                    0.0,
                    1.0,
                    root="2/1/1",
                )
            )
            == []
        )


def test_a_root_that_is_not_a_tile_raises_with_a_fix():
    for bad in (
        "4/16/0",
        "4/0/16",
        "21/0/0",
        "4/1",
        "a/b/c",
        "4/-1/0",
        (1, 2),
        [1, 2, 3, 4],
    ):
        with pytest.raises(
            ValueError, match=r"root.*Fix: pass root_z, root_x and root_y"
        ):
            xyz.parse_root(bad)
    assert xyz.parse_root(None) is None
    assert xyz.parse_root(" 15/6932/13306 ") == (15, 6932, 13306)


def test_the_three_root_arguments_go_together():
    assert xyz.root_of(None, None, None) is None
    assert xyz.root_of(15, 6932, 13306) == (15, 6932, 13306)
    for parts in ((15, None, None), (15, 6932, None), (None, 1, 1)):
        with pytest.raises(
            ValueError,
            match="root_z, root_x and root_y go together.*Fix: pass all three",
        ):
            xyz.root_of(*parts)
    with pytest.raises(ValueError, match="not a tile of the grid"):
        xyz.root_of(4, 16, 0)


def test_the_count_guard_judges_only_the_tiles_under_the_root(raster):
    import morecantile

    # the whole pyramid at z18 is over the guard; the pyramid under one z18 tile is that tile and its children
    tile = morecantile.tms.get("WebMercatorQuad").tile(11.0, 49.0, 18)
    with MemoryFile(raster) as mf, mf.open() as ds:
        with pytest.raises(ValueError, match="tile-count"):
            list(xyz.iter_pyramid(ds, 18, 18, "PNG", 32, "bilinear", "none"))
        under = list(
            xyz.iter_pyramid(
                ds, 18, 20, "PNG", 32, "bilinear", "none", f"18/{tile.x}/{tile.y}"
            )
        )
    assert _keys(under)[0] == (18, tile.x, tile.y)
    assert 1 <= len(under) <= 1 + 4 + 16


def test_the_sql_function_takes_a_root(spark):
    from pyspark.sql import functions as f

    from databricks.labs.gbx import manager as gbx_manager
    from databricks.labs.gbx.rasterx import functions as rx

    gbx_manager.register_family(spark, ("gbx_rst_", "gbx_pmtiles_"), level="L3")
    raw = _rgb()
    spark.createDataFrame([(raw,)], ["raster"]).select(
        rx.rst_fromcontent("raster", f.lit("GTiff")).alias("tile")
    ).createOrReplaceTempView("t_root")
    whole = {
        (r.z, r.x, r.y)
        for r in spark.sql(
            "SELECT x.z, x.x, x.y FROM t_root t, LATERAL gbx_rst_xyzpyramid(t.tile, 4, 6, 'PNG', 32) x"
        ).collect()
    }
    key = sorted(k for k in whole if k[0] == 5)[0]
    got = {
        (r.z, r.x, r.y)
        for r in spark.sql(
            f"SELECT x.z, x.x, x.y FROM t_root t, LATERAL gbx_rst_xyzpyramid(t.tile, 4, 6, 'PNG', 32, 'bilinear', 'auto', {key[0]}, {key[1]}, {key[2]}) x"
        ).collect()
    }
    assert got == set(_under(sorted(whole), key))
    assert 0 < len(got) < len(whole)
    # a root of columns: one window a row, each row its own subtree
    df = (
        spark.table("t_root")
        .withColumn("rz", f.lit(key[0]))
        .withColumn("rx", f.lit(key[1]))
        .withColumn("ry", f.lit(key[2]))
    )
    out = rx.rst_xyzpyramid(
        df, "tile", 4, 6, "PNG", 32, "bilinear", "auto", "rz", "rx", "ry"
    )
    assert {(r["z"], r["x"], r["y"]) for r in out.collect()} == got
    with pytest.raises(Exception, match="root_z, root_x and root_y go together"):
        spark.sql(
            "SELECT x.z FROM t_root t, LATERAL gbx_rst_xyzpyramid(t.tile, 4, 6, 'PNG', 32, 'bilinear', 'auto', 5, 17, NULL) x"
        ).collect()
