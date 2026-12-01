"""A scene read, clipped and cut into windows is never held whole, and its bytes are the ones a whole read gives.

The crop-yield chain reads three bands of a full 3660 x 3660 scene with ``gbx_rst_fromfile`` (a clip), computes NDVI and cuts
the result with ``gbx_rst_retile``. Each step held the window as data, as a mask and as a filled copy at once, and left the
whole raster in GDAL's block cache (a share of the machine's RAM): about 6 x the window's decoded size on a 1 GiB Serverless
task that already holds 470 MB.

(a) the clip, read in bands of rows, gives the bytes the whole-window clip gave; (b) a band-wise write gives the bytes of the
same pixels written whole; (c) the cache is held to one row of blocks while a tile is cut into windows, and put back;
(d) a full-size scene's clip and retile grow the process by a bound that the whole-window code passed by a wide margin.
"""

import contextlib
import os
import subprocess
import sys
import textwrap
from unittest import mock

import numpy as np
import pytest
import rasterio
import shapely
from rasterio.io import MemoryFile
from rasterio.mask import mask as rio_mask
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.core import budget, compression, edit, tiling
from databricks.labs.gbx.pyrx.core.clip_read import read_clip


@pytest.fixture(autouse=True)
def _cache_share_of_a_serverless_task(monkeypatch):
    """GDAL's cache share is 4 MiB, as on Serverless: ``SPARK_*_MEMORY`` or a large cgroup on the machine that runs the
    tests would make it 96 MiB or more, and the writes below 24 MiB would never reach the cap.
    """
    monkeypatch.setattr(
        budget, "block_cache_bytes", lambda strategy="auto", *, ceiling=None: 4 << 20
    )


def _bytes(data, count=1, dtype="int16", nodata=-9999, size=96, block=32):
    h = size
    profile = dict(
        driver="GTiff",
        width=size,
        height=h,
        count=count,
        dtype=dtype,
        crs="EPSG:32615",
        transform=from_origin(400000.0, 4600000.0, 30.0, 30.0),
        tiled=True,
        blockxsize=block,
        blockysize=block,
        compress="zstd",
    )
    if nodata is not None:
        profile["nodata"] = nodata
    with MemoryFile() as mf:
        with mf.open(**profile) as dst:
            dst.write(data)
        return mf.read()


def _scene(count=1, dtype="int16", nodata=-9999, size=96):
    rng = np.random.default_rng(3)
    data = rng.integers(0, 2000, size=(count, size, size)).astype(dtype)
    if nodata is not None:
        data[:, 5:20, 7:30] = nodata
    return _bytes(data, count, dtype, nodata, size)


def _reference_clip(ds, shape, all_touched, crop, nodata=None):
    """The clip as it was written: ``rasterio.mask.mask`` on the whole window, then one whole write."""
    nodata = edit.clip_fill(ds) if nodata is None else nodata
    out, transform = rio_mask(
        ds, [shape], crop=crop, all_touched=all_touched, nodata=nodata
    )
    profile = ds.profile.copy()
    profile.update(
        driver="GTiff", height=out.shape[1], width=out.shape[2], transform=transform
    )
    if nodata is not None:
        profile.update(nodata=nodata)
    return compression.write_gtiff(
        profile, out, alpha_like=ds.colorinterp, all_labels=True
    )


_SHAPES = {
    "inside": shapely.box(400300, 4597300, 401900, 4599000),
    "poly": shapely.Polygon(
        [(400200, 4597200), (402500, 4597900), (401500, 4599600), (400400, 4599200)]
    ),
    "past the edge": shapely.box(399000, 4596000, 401000, 4600500),
}


@pytest.mark.parametrize("crop", [True, False])
@pytest.mark.parametrize("all_touched", [False, True])
@pytest.mark.parametrize("shape", sorted(_SHAPES))
@pytest.mark.parametrize(
    "count,dtype,nodata",
    [(1, "int16", -9999), (3, "uint8", None), (2, "float32", -1.5)],
)
def test_the_banded_clip_gives_the_whole_window_clip(
    monkeypatch, count, dtype, nodata, shape, all_touched, crop
):
    monkeypatch.setattr(budget, "STRIP_BYTES", 2048)  # a few rows a band: many bands
    raw = _scene(count, dtype, nodata)
    with MemoryFile(raw) as mf, mf.open() as ds:
        expected = _reference_clip(ds, _SHAPES[shape], all_touched, crop)
        got = edit.clip_masked(ds, _SHAPES[shape], all_touched=all_touched, crop=crop)
    assert got == expected


def test_a_clip_that_misses_the_raster_is_none():
    with MemoryFile(_scene()) as mf, mf.open() as ds:
        assert edit.clip_masked(ds, shapely.box(1, 1, 2, 2)) is None


def test_the_banded_window_read_gives_the_whole_window_bytes(monkeypatch):
    monkeypatch.setattr(budget, "STRIP_BYTES", 2048)
    raw = _scene(2, "int16", -9999)
    with MemoryFile(raw) as mf, mf.open() as ds:
        win = rasterio.windows.Window(10, 7, 60, 71)
        data = ds.read(window=win)
        profile = {
            **ds.profile,
            "width": 60,
            "height": 71,
            "transform": ds.window_transform(win),
        }
        expected = compression.write_gtiff(
            profile, data, alpha_like=ds.colorinterp, all_labels=True
        )
        parts = lambda: (  # noqa: E731
            (
                top,
                ds.read(
                    window=rasterio.windows.Window(10, 7 + top, 60, min(32, 71 - top))
                ),
            )
            for top in range(
                0, 71, 32
            )  # whole block rows of the output, as the library's bands are
        )
        got = compression.write_gtiff(
            profile,
            compression.RowStrips((2, 71, 60), "int16", parts),
            alpha_like=ds.colorinterp,
            all_labels=True,
        )
    assert got == expected


def test_read_clip_gives_the_bytes_of_the_clip_of_the_whole_window(monkeypatch):
    monkeypatch.setattr(budget, "STRIP_BYTES", 2048)
    raw = _scene()
    shape = _SHAPES["poly"]
    with MemoryFile(raw) as mf, mf.open() as ds:
        from databricks.labs.gbx.ds._window import window_for_geom

        win = window_for_geom(ds, shape, None)
        window = compression.write_gtiff(
            {
                **ds.profile,
                "width": int(win.width),
                "height": int(win.height),
                "transform": ds.window_transform(win),
            },
            ds.read(window=win),
            alpha_like=ds.colorinterp,
            all_labels=True,
        )
        with MemoryFile(window) as wmf, wmf.open() as wds:
            expected = _reference_clip(
                wds,
                shape,
                edit.holds_no_pixel_centre(shape, wds.transform, wds.width, wds.height),
                True,
            )
        got = read_clip(ds, shape, None, False, None)
    assert got == expected


def test_strip_rows_are_whole_block_rows():
    assert budget.strip_rows(3660, 1, 2, 256) % 256 == 0
    assert budget.strip_rows(3660, 1, 2, 256) * 3660 * 2 <= budget.STRIP_BYTES
    assert (
        budget.strip_rows(10**7, 4, 8, 1) == 1
    )  # a row over the band is a band of its own
    assert budget.strip_rows(10**7, 4, 8, 256) == 256


def test_a_tile_is_cut_with_the_cache_at_one_row_of_blocks_and_it_is_put_back():
    from rasterio.env import get_gdal_config

    raw = _bytes(
        np.zeros((1, 1024, 1024), "float32"), dtype="float32", size=1024, block=512
    )
    before = get_gdal_config("GDAL_CACHEMAX")
    with MemoryFile(raw) as mf, mf.open() as ds:
        row = 2 * 512 * 512 * 4  # two 512-pixel float32 blocks across
        assert budget.row_cache_bytes(ds) == max(budget.block_cache_bytes(), row)
        with tiling.windows_block_cache(ds):
            assert get_gdal_config("GDAL_CACHEMAX") <= max(
                budget.block_cache_bytes(), row
            )
    assert get_gdal_config("GDAL_CACHEMAX") == before


@contextlib.contextmanager
def _whole_write():
    """``write_gtiff`` as it was before the cap: GDAL's cache at the size the machine gave it."""
    with mock.patch(
        "databricks.labs.gbx.pyrx._env.capped_block_cache",
        lambda n: contextlib.nullcontext(),
    ):
        yield


def _big_scene(interleave, tiled=True):
    """3 bands of uint16, 2048 px (24 MiB decoded): its output is larger than the 4 MiB cache the writes keep."""
    rng = np.random.default_rng(7)
    data = rng.integers(1, 2000, size=(3, 2048, 2048)).astype("uint16")
    data[:, 100:300, 50:400] = 0
    profile = dict(
        driver="GTiff",
        width=2048,
        height=2048,
        count=3,
        dtype="uint16",
        nodata=0,
        crs="EPSG:32615",
        transform=from_origin(400000.0, 4600000.0, 30.0, 30.0),
        compress="zstd",
        interleave=interleave,
    )
    if tiled:
        profile.update(tiled=True, blockxsize=256, blockysize=256)
    else:
        profile.update(tiled=False)  # strips of rows
    with MemoryFile() as mf:
        with mf.open(**profile) as dst:
            dst.write(data)
        return mf.read()


_LARGE_POLY = shapely.Polygon(
    [(400500, 4540000), (450000, 4560000), (430000, 4599000), (401000, 4590000)]
)


@pytest.mark.parametrize("tiled", [True, False], ids=["tiled", "striped"])
@pytest.mark.parametrize("interleave", ["band", "pixel"])
@pytest.mark.parametrize("crop", [True, False])
@pytest.mark.parametrize("all_touched", [False, True])
def test_a_multiband_clip_larger_than_the_cache_gives_the_whole_write_bytes(
    interleave, crop, all_touched, tiled
):
    with MemoryFile(_big_scene(interleave, tiled)) as mf, mf.open() as ds:
        with _whole_write():
            expected = _reference_clip(ds, _LARGE_POLY, all_touched, crop)
        got = edit.clip_masked(ds, _LARGE_POLY, all_touched=all_touched, crop=crop)
    assert got == expected


@pytest.mark.parametrize("tiled", [True, False], ids=["tiled", "striped"])
@pytest.mark.parametrize("interleave", ["band", "pixel"])
def test_a_multiband_window_read_larger_than_the_cache_gives_the_whole_write_bytes(
    interleave, tiled
):
    with MemoryFile(_big_scene(interleave, tiled)) as mf, mf.open() as ds:
        with _whole_write():
            expected = compression.write_gtiff(
                {**ds.profile, "width": ds.width, "height": ds.height},
                ds.read(),
                alpha_like=ds.colorinterp,
                all_labels=True,
            )
        got = read_clip(ds, None, None, False, None)
    assert got == expected


def _strips(shape, parts):
    return compression.RowStrips(shape, "uint16", parts)


def test_a_write_over_the_cache_holds_it_and_a_small_one_leaves_it_alone():
    from rasterio.env import get_gdal_config

    seen = {}

    def parts_of(label, rows, cols):
        def parts(band=None):
            seen[label] = get_gdal_config("GDAL_CACHEMAX")
            yield 0, np.ones((1, rows, cols), "uint16")

        return parts

    profile = dict(driver="GTiff", width=64, height=64, count=1, dtype="uint16")
    before = get_gdal_config("GDAL_CACHEMAX")
    compression.write_gtiff(profile, _strips((1, 64, 64), parts_of("small", 64, 64)))
    big = dict(profile, width=2048, height=2048)
    compression.write_gtiff(big, _strips((1, 2048, 2048), parts_of("big", 2048, 2048)))
    assert seen["small"] == before
    assert seen["big"] == min(before, budget.block_cache_bytes("auto"))
    assert get_gdal_config("GDAL_CACHEMAX") == before


def test_the_cache_is_put_back_when_a_write_over_the_cache_fails():
    from rasterio.env import get_gdal_config

    def parts(band=None):
        yield 0, np.ones((1, 8, 2048), "uint16")
        raise RuntimeError("a band failed")

    before = get_gdal_config("GDAL_CACHEMAX")
    with pytest.raises(RuntimeError, match="a band failed"):
        compression.write_gtiff(
            dict(driver="GTiff", width=2048, height=2048, count=1, dtype="uint16"),
            _strips((1, 2048, 2048), parts),
        )
    assert get_gdal_config("GDAL_CACHEMAX") == before


def test_a_window_smaller_than_one_band_is_one_strip_and_the_same_bytes():
    raw = _scene(2, "int16", -9999)  # 96 px: the default 4 MiB band holds it whole
    tiny = shapely.box(400100, 4597700, 400400, 4598000)  # a few pixels
    with MemoryFile(raw) as mf, mf.open() as ds:
        expected = _reference_clip(ds, tiny, False, True)
        got = edit.clip_masked(ds, tiny, all_touched=False, crop=True)
        with MemoryFile(got) as g, g.open() as out:
            assert out.width < 20 and out.height < 20
    assert got == expected


_GROWTH = textwrap.dedent("""
    import gc, os, sys, tempfile, threading, time, ctypes
    import numpy as np, rasterio
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin
    from databricks.labs.gbx.pyrx import functions as prx, _env
    from databricks.labs.gbx.pyrx._serde import build_tile

    which, N = sys.argv[1], 3660
    box = {"m": 0.0}

    def rss():
        return int(open("/proc/self/statm").read().split()[1]) * 4096 / 1048576

    def sample():
        while True:
            box["m"] = max(box["m"], rss())
            time.sleep(0.003)

    threading.Thread(target=sample, daemon=True).start()
    _env.configure_gdal_env()
    d = tempfile.mkdtemp()
    z = (np.cumsum(np.random.default_rng(1).integers(-3, 4, size=(N, N)), axis=1) % 3000).astype("int16")
    path = os.path.join(d, "s.tif")
    with rasterio.open(path, "w", driver="GTiff", width=N, height=N, count=1, dtype="int16", crs="EPSG:32615",
                       transform=from_origin(400000, 4600000, 30, 30), nodata=-9999, tiled=True,
                       blockxsize=256, blockysize=256, compress="zstd") as dst:
        dst.write(z, 1)
    del z
    W = "POLYGON ((-96.646 40.3287, -90.0372 40.3287, -90.0372 43.5833, -96.646 43.5833, -96.646 40.3287))"
    ff = prx._fromfile_sql_materialized_udf._func
    retile = getattr(prx._RstRetileUDTF, "func", prx._RstRetileUDTF)()
    tiny = os.path.join(d, "t.tif")
    with rasterio.open(tiny, "w", driver="GTiff", width=64, height=64, count=1, dtype="int16", crs="EPSG:32615",
                       transform=from_origin(400000, 4600000, 30, 30), nodata=-9999) as dst:
        dst.write(np.ones((64, 64), "int16"), 1)
    list(retile.eval(ff(tiny, "GTiff", W, "EPSG:4326", None), 32, 32))  # imports and first-use state

    def start():
        gc.collect()
        ctypes.CDLL("libc.so.6").malloc_trim(0)
        box["m"] = rss()
        return rss()

    if which == "fromfile":
        b = start()
        t = ff(path, "GTiff", W, "EPSG:4326", None)
        assert t["raster"], t
    else:
        t = ff(path, "GTiff", W, "EPSG:4326", None)
        with MemoryFile(t["raster"]) as mf, mf.open() as ds:
            a = ds.read(1).astype("float32") / 7.0
            prof = ds.profile
        prof.update(dtype="float32", blockxsize=512, blockysize=512, nodata=-9999.0)
        with MemoryFile() as mf:
            with mf.open(**prof) as ds:
                ds.write(a, 1)
            raw = mf.read()
        del a, t
        tile = build_tile(raw, "GTiff", 0)
        b = start()
        assert sum(1 for _ in retile.eval(tile, 256, 256)) == 225
    time.sleep(0.05)
    print(box["m"] - b)
    """)


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="RSS is sampled from /proc and the heap trimmed on Linux",
)
@pytest.mark.parametrize(
    "which,bound_mb",
    # measured in the dev container, 3660 x 3660 int16 (a 27 MB window): the whole-window code grew the process by
    # 170 MB (the clip) and 74 MB (the retile of the 54 MB float tile); the banded code by 59 and 23 MB
    [("fromfile", 110), ("retile", 45)],
)
def test_a_full_scene_does_not_grow_the_process_by_copies_of_itself(which, bound_mb):
    out = subprocess.run(
        [sys.executable, "-I", "-c", _GROWTH, which],
        env={
            **{k: v for k, v in os.environ.items() if not k.startswith("SPARK_")},
            "IS_SERVERLESS": "true",
        },
        capture_output=True,
        text=True,
        timeout=600,
        check=True,
    )
    growth = float(out.stdout.strip().splitlines()[-1])
    assert (
        growth < bound_mb
    ), f"{which} grew the process by {growth:.0f} MB (bound {bound_mb})"
