"""stack_scene builds a full tile without a full-scene file on local disk, and its output is what the disk-based
implementation wrote: pixel for pixel, with the same layout and tags. `_disk_stack_scene` below is that earlier
implementation, kept as the reference."""

import os
import shutil
import tempfile
import threading
import time
from typing import Dict, Optional, Sequence

import numpy as np
import pytest

rasterio = pytest.importorskip("rasterio")
from land.scenes import (  # noqa: E402
    _DTYPE,
    BLOCKSIZE,
    CATEGORICAL,
    NODATA,
    OVERVIEW_LEVELS,
    S2_BANDS,
    SCL_MASKED,
    STACK_VERSION,
    STACK_VERSION_TAG,
    stack_scene,
)
from test_scenes import _scene_with_scl  # noqa: E402

from databricks.labs.gbx.pyrx.core.compression import creation_opts  # noqa: E402
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir  # noqa: E402


def _disk_stack_scene(
    band_paths: Dict[str, str],
    out_path: str,
    bands: Sequence[str] = S2_BANDS,
    ref: str = "B04",
    boa_offset: int = 0,
    mask_scl: bool = True,
    stats: Optional[dict] = None,
) -> str:
    """The implementation before the in-memory change: an uncompressed intermediate in local scratch."""
    import contextlib

    import rasterio
    from rasterio.enums import Resampling
    from rasterio.shutil import copy as rio_copy
    from rasterio.vrt import WarpedVRT
    from rasterio.windows import Window

    bands = tuple(bands)
    missing = [b for b in bands if b not in band_paths]
    if missing:
        raise ValueError(
            f"stack_scene: no file for band(s) {', '.join(missing)}. "
            f"Fix: pass band_paths with a file for each of {', '.join(bands)}."
        )
    if ref not in bands:
        raise ValueError(
            f"stack_scene: ref band {ref} is not one of {', '.join(bands)}. "
            "Fix: pass a reference band that is in bands."
        )

    scratch = new_local_temp_dir("gbx_scene_")
    try:
        with rasterio.open(band_paths[ref]) as r:
            profile = dict(
                driver="GTiff",
                width=r.width,
                height=r.height,
                count=len(bands),
                dtype=_DTYPE,
                crs=r.crs,
                transform=r.transform,
                nodata=NODATA,
                tiled=True,
                blockxsize=BLOCKSIZE,
                blockysize=BLOCKSIZE,
                BIGTIFF="IF_SAFER",
            )
            height, width = r.height, r.width

        staged = os.path.join(scratch, "stack.tif")
        masking = mask_scl and "SCL" in bands
        data_px = masked_px = 0
        with contextlib.ExitStack() as stack:
            dst = stack.enter_context(rasterio.open(staged, "w", **profile))
            vrts = {}
            for name in bands:
                src = stack.enter_context(rasterio.open(band_paths[name]))
                vrts[name] = stack.enter_context(
                    WarpedVRT(
                        src,
                        crs=profile["crs"],
                        transform=profile["transform"],
                        width=width,
                        height=height,
                        resampling=(
                            Resampling.nearest
                            if name in CATEGORICAL
                            else Resampling.bilinear
                        ),
                        nodata=NODATA,
                        dtype=_DTYPE,
                    )
                )
            # One block row at a time: memory stays bounded for a full scene.
            for row in range(0, height, BLOCKSIZE):
                win = Window(0, row, width, min(BLOCKSIZE, height - row))
                bad = None
                if masking:
                    scl = vrts["SCL"].read(1, window=win)
                    bad = np.isin(scl, SCL_MASKED)
                    data_px += int((scl != NODATA).sum())
                    masked_px += int((bad & (scl != NODATA)).sum())
                for i, name in enumerate(bands, start=1):
                    categorical = name in CATEGORICAL
                    data = vrts[name].read(1, window=win)
                    offset = 0 if categorical else int(boa_offset)
                    if offset:
                        valid = data != NODATA
                        shifted = np.maximum(data.astype("int32") - offset, 1)
                        data = np.where(valid, shifted, NODATA).astype(_DTYPE)
                    if bad is not None and not categorical:
                        data = np.where(bad, NODATA, data).astype(_DTYPE)
                    dst.write(data, i, window=win)
            for i, name in enumerate(bands, start=1):
                dst.set_band_description(i, name)
            dst.update_tags(**{STACK_VERSION_TAG: str(STACK_VERSION)})
        if stats is not None:
            stats.update(
                data_px=data_px,
                masked_px=masked_px,
                masked_pct=round(100.0 * masked_px / data_px, 2) if data_px else 0.0,
            )

        cog = os.path.join(scratch, "scene.tif")
        opts = creation_opts(_DTYPE, compress="auto", driver="COG")
        rio_copy(
            staged,
            cog,
            driver="COG",
            blocksize=BLOCKSIZE,
            overview_resampling="AVERAGE",
            overview_count=len(OVERVIEW_LEVELS),
            bigtiff="IF_SAFER",
            **opts,
        )
        os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
        # A Volume is FUSE: write whole, sequentially, from a local file, then publish by rename.
        part = out_path + ".part"
        shutil.copyfile(cog, part)
        os.replace(part, out_path)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    return out_path


def _levels(ds):
    """Every pixel of every level of band `i`: full resolution, then each overview."""
    out = {}
    for factor in [1] + ds.overviews(1):
        shape = (ds.height // factor, ds.width // factor)
        out[factor] = ds.read(out_shape=(ds.count, *shape))
    return out


def _layout(ds):
    return dict(
        count=ds.count,
        dtype=ds.dtypes,
        block_shapes=ds.block_shapes,
        overviews=[ds.overviews(i) for i in range(1, ds.count + 1)],
        compression=ds.compression,
        crs=ds.crs,
        transform=ds.transform,
        nodata=ds.nodata,
        descriptions=ds.descriptions,
        tags=ds.tags(),
        image_structure=ds.tags(ns="IMAGE_STRUCTURE"),
        band_image_structure=[ds.tags(i, ns="IMAGE_STRUCTURE") for i in (1, 7)],
    )


@pytest.mark.parametrize("mask_scl", [True, False])
def test_in_memory_output_is_pixel_identical_to_the_disk_based_output(
    tmp_path, mask_scl
):
    cells = {(100, 100): 9, (10, 10): 3, (200, 50): 8, (30, 400): 0}
    paths = _scene_with_scl(tmp_path, cells)
    new_stats, old_stats = {}, {}
    new = stack_scene(
        paths,
        str(tmp_path / "new.tif"),
        boa_offset=1000,
        mask_scl=mask_scl,
        stats=new_stats,
    )
    old = _disk_stack_scene(
        paths,
        str(tmp_path / "old.tif"),
        boa_offset=1000,
        mask_scl=mask_scl,
        stats=old_stats,
    )
    assert new_stats == old_stats
    with rasterio.open(new) as a, rasterio.open(old) as b:
        assert a.overviews(1) == [2, 4, 8, 16] == b.overviews(1)
        assert _layout(a) == _layout(b)
        assert a.tags()[STACK_VERSION_TAG] == str(STACK_VERSION)
        la, lb = _levels(a), _levels(b)
        assert (
            la.keys() == lb.keys() and len(la) == 5
        )  # full resolution and four overviews
        for factor in la:
            assert (la[factor] == lb[factor]).all(), factor


def _watch_sizes(root):
    """Poll every file under `root` while a thread runs: returns (stop, result) with the largest size seen."""
    seen = {"max": 0, "names": []}
    stop = threading.Event()

    def poll():
        while not stop.is_set():
            for d, _dirs, files in os.walk(root):
                for f in files:
                    try:
                        size = os.path.getsize(os.path.join(d, f))
                    except OSError:
                        continue
                    if size > seen["max"]:
                        seen["max"], seen["names"] = size, [f]
            time.sleep(0.002)

    t = threading.Thread(target=poll, daemon=True)
    t.start()
    return stop, t, seen


@pytest.fixture
def scratch(tmp_path, monkeypatch):
    """Every temp location the code could use (Python, GDAL, the product's local temp) is this one directory."""
    d = tmp_path / "scratch"
    d.mkdir()
    for var in ("TMPDIR", "CPL_TMPDIR", "GBX_LOCAL_TEMP_DIR"):
        monkeypatch.setenv(var, str(d))
    monkeypatch.setattr(tempfile, "tempdir", str(d))
    return d


def test_the_watcher_sees_the_disk_based_implementation_write_a_big_file(
    tmp_path, scratch
):
    """Calibration: the check below is only worth something if it fails on the old code."""
    paths = _scene_with_scl(tmp_path, {(100, 100): 9})
    stop, t, seen = _watch_sizes(scratch)
    try:
        _disk_stack_scene(paths, str(tmp_path / "old.tif"))
    finally:
        stop.set()
        t.join()
    assert seen["max"] > 1024 * 1024, seen  # the 7-band uncompressed intermediate


def test_stack_scene_writes_no_big_file_into_local_scratch(tmp_path, scratch):
    paths = _scene_with_scl(tmp_path, {(100, 100): 9})
    stop, t, seen = _watch_sizes(scratch)
    try:
        out = stack_scene(paths, str(tmp_path / "Q1" / "new.tif"), boa_offset=1000)
    finally:
        stop.set()
        t.join()
    assert (
        os.path.getsize(out) > 1024 * 1024
    )  # the COG itself is written, to the output path
    assert (
        seen["max"] <= 1024 * 1024
    ), seen  # but nothing that size lands in local scratch
    assert list(scratch.rglob("*")) == []  # and nothing is left there
    assert not os.path.exists(out + ".part")


def test_a_failed_run_leaves_no_part_file_and_no_scratch(
    tmp_path, scratch, monkeypatch
):
    paths = _scene_with_scl(tmp_path, {})
    out = tmp_path / "Q1" / "new.tif"

    import land.scenes as scenes

    real_replace = os.replace

    def boom(src, dst):
        raise OSError("the volume refused the rename")

    monkeypatch.setattr(scenes.os, "replace", boom)
    with pytest.raises(OSError, match="refused"):
        stack_scene(paths, str(out))
    monkeypatch.setattr(scenes.os, "replace", real_replace)
    assert not out.exists() and not os.path.exists(str(out) + ".part")
    assert list(scratch.rglob("*")) == []


def test_stack_scene_runs_inside_the_capped_block_cache(tmp_path, monkeypatch):
    """The whole stack, the block-row reads and the COG copy, runs with GDAL's block cache capped at
    `block_cache_bytes("auto")`, and the size in force before is back afterwards."""
    import rasterio.shutil
    from rasterio.env import get_gdal_config

    from databricks.labs.gbx.pyrx import _env
    from databricks.labs.gbx.pyrx.core.budget import block_cache_bytes

    events = []
    real_cap = _env.capped_block_cache

    def recording_cap(max_bytes):
        class _Ctx:
            def __enter__(self):
                events.append(("enter", max_bytes))
                self._inner = real_cap(max_bytes)
                self._inner.__enter__()

            def __exit__(self, *exc):
                self._inner.__exit__(*exc)
                events.append(("exit", None))

        return _Ctx()

    real_copy = rasterio.shutil.copy

    def copy_in_cache(*args, **kw):
        events.append(("copy", get_gdal_config("GDAL_CACHEMAX")))
        return real_copy(*args, **kw)

    monkeypatch.setattr(_env, "capped_block_cache", recording_cap)
    monkeypatch.setattr(rasterio.shutil, "copy", copy_in_cache)
    before = get_gdal_config("GDAL_CACHEMAX")
    paths = _scene_with_scl(tmp_path, {(100, 100): 9})
    stack_scene(paths, str(tmp_path / "out.tif"))
    cap = block_cache_bytes("auto")
    assert [e[0] for e in events] == ["enter", "copy", "exit"]
    assert events[0][1] == cap
    assert events[1][1] == min(before, cap)  # the copy ran under the cap
    assert get_gdal_config("GDAL_CACHEMAX") == before  # and the size found is put back
    assert cap <= 128 * 1024 * 1024
