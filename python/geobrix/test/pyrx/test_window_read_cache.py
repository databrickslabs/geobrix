"""A window read in strips is read through a block cache that holds a row of the source's blocks.

``write_gtiff`` holds GDAL's block cache to its share (4 MiB) while it writes a window bigger than the share. A source read
through that cache decoded each of its blocks again for each strip that touches it: a window of a four-band mosaic of
512-pixel blocks read 8 times the bytes it holds and took three times the cpu. The read now asks for the cache it needs.
"""

import os
import tempfile

import numpy as np
import pytest
import rasterio
import shapely.geometry as sg
from rasterio.enums import Resampling
from rasterio.transform import from_origin
from rasterio.windows import Window

from databricks.labs.gbx.ds._mosaic import mint_vrt
from databricks.labs.gbx.pyrx.core import budget, compression, edit
from databricks.labs.gbx.pyrx.core.clip_read import read_clip

SIZE = 3072


def _io():
    out = {}
    for line in open("/proc/self/io"):
        k, v = line.split(":")
        out[k] = int(v)
    return out


@pytest.fixture(scope="module")
def mosaic():
    d = tempfile.mkdtemp()
    rng = np.random.default_rng(1)
    paths = []
    for i in range(2):
        p = f"{d}/s{i}.tif"
        with rasterio.open(
            p, "w", driver="GTiff", width=SIZE, height=SIZE, count=4, dtype="uint8", crs="EPSG:26913", tiled=True, blockxsize=512,
            blockysize=512, compress="deflate", interleave="pixel", transform=from_origin(500000 + i * SIZE * 0.6, 3600000, 0.6, 0.6),
        ) as dst:  # fmt: skip
            dst.write(rng.integers(0, 255, (4, SIZE, SIZE)).astype("uint8"))
            dst.build_overviews([2, 4], Resampling.average)
        paths.append(p)
    return mint_vrt(paths, out=f"{d}/m.vrt", nodata=0.0)


def test_a_window_bigger_than_the_cache_share_is_read_once_from_its_source(mosaic):
    if not os.path.exists("/proc/self/io"):
        pytest.skip("no /proc/self/io on this platform")
    win = Window(
        SIZE - 1000, 600, 2000, 1800
    )  # over the seam of the two sources: 14 MB decoded, over the 4 MiB share
    decoded = 2000 * 1800 * 4
    assert decoded > budget.block_cache_bytes()
    with rasterio.open(mosaic) as ds:
        cut = sg.box(*ds.window_bounds(win))
        before = _io()["rchar"]
        out = read_clip(ds, cut, "EPSG:26913", False, None)
        read = _io()["rchar"] - before
    assert out is not None
    assert (
        read < 2.5 * decoded
    ), f"read {read / 1e6:.0f} MB for a window of {decoded / 1e6:.0f} MB"  # was 8x


def test_a_clip_bigger_than_the_cache_share_is_read_once_from_its_source(mosaic):
    """`edit.clip_to_geom` (gbx_rst_clip, the tessellation chips, a virtual tile cut to a polygon) writes through the same strips."""
    if not os.path.exists("/proc/self/io"):
        pytest.skip("no /proc/self/io on this platform")
    win = Window(SIZE - 1000, 600, 2000, 1800)
    decoded = 2000 * 1800 * 4
    with rasterio.open(mosaic) as ds:
        cut = sg.box(*ds.window_bounds(win))
        before = _io()["rchar"]
        out = edit.clip_to_geom(ds, cut)
        read = _io()["rchar"] - before
    assert out is not None
    assert (
        read < 2.5 * decoded
    ), f"read {read / 1e6:.0f} MB for a clip of {decoded / 1e6:.0f} MB"  # was 8x


def test_the_strip_cache_is_bounded_by_what_the_task_may_hold(monkeypatch):
    monkeypatch.setattr(
        budget, "streamed_hold_ceiling", lambda: 128 * 2**20
    )  # a small task holding 128 MiB: 32 MiB for a strip's cache
    assert budget.strip_cache_bytes(10**6, 4, 1, 512) == 32 * 2**20
    assert (
        budget.strip_cache_bytes(2647, 4, 1, 128) == 4 * 2647 * 4 * 512
    )  # the NAIP window still gets what it needs
    monkeypatch.setattr(
        budget, "streamed_hold_ceiling", lambda: 8 * 2**20
    )  # a tiny one keeps the share
    assert budget.strip_cache_bytes(10**6, 4, 1, 512) == budget.block_cache_bytes()


def test_the_strip_cache_holds_rows_of_source_blocks_and_never_less_than_the_share():
    assert budget.strip_cache_bytes(2647, 4, 1, 128) >= 4 * 2647 * 4 * 512
    assert (
        budget.strip_cache_bytes(10, 1, 1, 1) == budget.block_cache_bytes()
    )  # a tiny window keeps the share
    assert (
        budget.strip_cache_bytes(10**6, 4, 1, 512) == budget._BLOCK_CACHE_MAX
    )  # and a huge one the ceiling


def test_write_gtiff_caps_the_cache_at_what_the_strips_ask_for_when_it_is_over_the_share(
    monkeypatch,
):
    from databricks.labs.gbx.pyrx import _env

    seen = []
    real = _env.capped_block_cache

    def spy(max_bytes):
        seen.append(max_bytes)
        return real(max_bytes)

    monkeypatch.setattr(_env, "capped_block_cache", spy)
    h, w = 2048, 2048

    def parts(band=None):
        yield 0, np.zeros((4 if band is None else 1, h, w), "uint8")

    prof = dict(
        driver="GTiff",
        width=w,
        height=h,
        count=4,
        dtype="uint8",
        crs="EPSG:26913",
        transform=from_origin(0, 0, 1, 1),
    )
    compression.write_gtiff(
        prof, compression.RowStrips((4, h, w), "uint8", parts, cache_bytes=20 * 2**20)
    )
    assert seen == [20 * 2**20]  # not the 4 MiB share
    seen.clear()
    compression.write_gtiff(prof, compression.RowStrips((4, h, w), "uint8", parts))
    assert seen == [budget.block_cache_bytes()]
