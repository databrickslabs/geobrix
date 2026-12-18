"""stack_scene builds a full tile without a full-scene file on local disk, and its output is what the disk-based
implementation wrote: pixel for pixel, with the same layout and tags. `_disk_stack_scene` below is that earlier
implementation, kept as the reference."""

import json
import os
import shutil
import tempfile
import threading
import time
from pathlib import Path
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


@pytest.fixture
def work_in(tmp_path, monkeypatch):
    """`work_in("memory")` makes stack_scene take the in-memory path, `work_in("disk")` the disk path (a scratch directory
    with room, which is a folder of its own under tmp_path)."""
    import land.scenes as scenes

    def choose(path):
        root = tmp_path / "scratch_root"
        root.mkdir(exist_ok=True)
        monkeypatch.setattr(
            scenes, "scratch_dir", lambda need: None if path == "memory" else str(root)
        )
        return str(root)

    return choose


@pytest.mark.parametrize("path", ["memory", "disk"])
@pytest.mark.parametrize("mask_scl", [True, False])
def test_output_of_either_path_is_pixel_identical_to_the_old_disk_based_output(
    tmp_path, mask_scl, path, work_in
):
    root = work_in(path)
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
    assert new_stats.pop("scratch") == (root if path == "disk" else "memory")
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


def test_the_memory_path_writes_no_big_file_into_local_scratch(
    tmp_path, scratch, work_in
):
    work_in("memory")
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


@pytest.mark.parametrize("path", ["memory", "disk"])
def test_a_failed_run_leaves_no_part_file_and_no_scratch(
    tmp_path, scratch, monkeypatch, path
):
    import land.scenes as scenes

    monkeypatch.setattr(
        scenes, "scratch_dir", lambda need: None if path == "memory" else str(scratch)
    )
    paths = _scene_with_scl(tmp_path, {})
    out = tmp_path / "Q1" / "new.tif"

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


# ---- scratch_dir: where the stack works ------------------------------------------------------------------------------


def _fake_disks(monkeypatch, tmp_path, tmp_free, shm_free, shm_exists=True):
    """Two real directories standing in for `/tmp` and `/dev/shm`, with the free space each one reports."""
    import land.scenes as scenes

    tmp_dir, shm_dir = tmp_path / "tmp", tmp_path / "shm"
    tmp_dir.mkdir(exist_ok=True)
    if shm_exists:
        shm_dir.mkdir(exist_ok=True)
    free = {str(tmp_dir): tmp_free, str(shm_dir): shm_free}

    class Usage:
        def __init__(self, f):
            self.free = f

    monkeypatch.delenv("GBX_LOCAL_TEMP_DIR", raising=False)
    monkeypatch.setattr(scenes.tempfile, "gettempdir", lambda: str(tmp_dir))
    monkeypatch.setattr(scenes, "SHM_DIR", str(shm_dir))
    monkeypatch.setattr(scenes.shutil, "disk_usage", lambda d: Usage(free[str(d)]))
    return str(tmp_dir), str(shm_dir)


def test_scratch_dir_picks_the_directory_with_the_most_room(tmp_path, monkeypatch):
    from land.scenes import scratch_dir

    GB = 1 << 30
    tmp, shm = _fake_disks(monkeypatch, tmp_path, tmp_free=1 * GB, shm_free=15 * GB)
    assert scratch_dir(5 * GB) == shm  # /tmp has 1 GB, /dev/shm 15 GB
    tmp, shm = _fake_disks(monkeypatch, tmp_path, tmp_free=40 * GB, shm_free=15 * GB)
    assert scratch_dir(5 * GB) == tmp
    assert scratch_dir(1) == tmp  # the roomier one wins whatever is asked


def test_scratch_dir_is_none_when_no_directory_has_room(tmp_path, monkeypatch):
    from land.scenes import scratch_dir

    GB = 1 << 30
    _fake_disks(monkeypatch, tmp_path, tmp_free=1 * GB, shm_free=2 * GB)
    assert scratch_dir(5 * GB) is None
    assert scratch_dir(2 * GB) is not None  # exactly enough is enough


def test_scratch_dir_without_a_dev_shm_uses_tmp_and_skips_an_unwritable_one(
    tmp_path, monkeypatch
):
    import land.scenes as scenes

    GB = 1 << 30
    tmp, shm = _fake_disks(monkeypatch, tmp_path, 3 * GB, 99 * GB, shm_exists=False)
    assert scenes.scratch_dir(2 * GB) == tmp  # no /dev/shm here
    tmp, shm = _fake_disks(monkeypatch, tmp_path, 3 * GB, 99 * GB)
    real_access = os.access
    monkeypatch.setattr(
        scenes.os,
        "access",
        lambda p, mode: False if str(p) == shm else real_access(p, mode),
    )
    assert scenes.scratch_dir(2 * GB) == tmp  # /dev/shm is read-only


def test_scratch_dir_with_gbx_local_temp_dir_set_uses_only_that_directory(
    tmp_path, monkeypatch
):
    import land.scenes as scenes

    GB = 1 << 30
    tmp, shm = _fake_disks(monkeypatch, tmp_path, 40 * GB, 99 * GB)
    chosen = tmp_path / "chosen"
    monkeypatch.setenv("GBX_LOCAL_TEMP_DIR", str(chosen))
    monkeypatch.setattr(
        scenes.shutil, "disk_usage", lambda d: type("U", (), {"free": 2 * GB})()
    )
    assert scenes.scratch_dir(1 * GB) == str(chosen) and chosen.is_dir()
    assert scenes.scratch_dir(3 * GB) is None  # the others are not tried


# ---- the disk path ---------------------------------------------------------------------------------------------------


def test_the_disk_path_works_in_a_subdirectory_and_leaves_nothing_behind(
    tmp_path, scratch, monkeypatch
):
    import land.scenes as scenes

    monkeypatch.setattr(scenes, "scratch_dir", lambda need: str(scratch))
    paths = _scene_with_scl(tmp_path, {(100, 100): 9})
    out_dir = tmp_path / "Q1"
    stats = {}
    seen = {}
    stop = threading.Event()

    def poll():  # every file over 1 MiB that appears anywhere under the scratch root, and where
        while not stop.is_set():
            for d, _dirs, files in os.walk(scratch):
                for f in files:
                    fp = os.path.join(d, f)
                    try:
                        if os.path.getsize(fp) > 1024 * 1024:
                            seen[fp] = os.path.relpath(fp, scratch)
                    except OSError:
                        pass
            time.sleep(0.002)

    t = threading.Thread(target=poll, daemon=True)
    t.start()
    try:
        out = stack_scene(paths, str(out_dir / "new.tif"), boa_offset=1000, stats=stats)
    finally:
        stop.set()
        t.join()
    assert stats["scratch"] == str(scratch)
    assert seen, "the disk path should have written a big file into its sub-directory"
    assert all(
        rel.split(os.sep)[0].startswith("gbx_stack_") and os.sep in rel
        for rel in seen.values()
    ), seen  # nothing big outside its own sub-directory
    assert (
        list(scratch.rglob("*")) == []
    )  # the sub-directory is gone, and so is everything in it
    assert sorted(p.name for p in out_dir.iterdir()) == ["new.tif"]  # no .part
    assert os.path.getsize(out) > 1024 * 1024


def test_the_disk_path_points_the_cog_overview_file_at_its_subdirectory(
    tmp_path, scratch, monkeypatch
):
    """CPL_TMPDIR is the scratch sub-directory during the COG copy, and what it was is back afterwards."""
    import land.scenes as scenes
    import rasterio
    import rasterio.shutil
    from rasterio.env import get_gdal_config

    monkeypatch.setattr(scenes, "scratch_dir", lambda need: str(scratch))
    monkeypatch.delenv("CPL_TMPDIR", raising=False)
    monkeypatch.setattr(rasterio, "Env", rasterio.Env)
    real_copy = rasterio.shutil.copy
    seen = {}

    def copy(src, dst, **kw):
        seen["tmpdir"] = get_gdal_config("CPL_TMPDIR")
        seen["dst"] = dst
        return real_copy(src, dst, **kw)

    monkeypatch.setattr(rasterio.shutil, "copy", copy)
    paths = _scene_with_scl(tmp_path, {})
    stack_scene(paths, str(tmp_path / "Q1" / "new.tif"))
    assert os.path.dirname(seen["dst"]) == seen["tmpdir"]
    assert os.path.basename(seen["tmpdir"]).startswith("gbx_stack_")
    assert get_gdal_config("CPL_TMPDIR") != seen["tmpdir"]


def test_both_paths_write_the_same_cog(tmp_path, monkeypatch):
    import land.scenes as scenes

    paths = _scene_with_scl(tmp_path, {(100, 100): 9, (10, 10): 3})
    root = tmp_path / "root"
    root.mkdir()
    monkeypatch.setattr(scenes, "scratch_dir", lambda need: None)
    mem = stack_scene(paths, str(tmp_path / "mem.tif"), boa_offset=1000)
    monkeypatch.setattr(scenes, "scratch_dir", lambda need: str(root))
    disk = stack_scene(paths, str(tmp_path / "disk.tif"), boa_offset=1000)
    old = _disk_stack_scene(paths, str(tmp_path / "old.tif"), boa_offset=1000)
    with rasterio.open(mem) as a, rasterio.open(disk) as b, rasterio.open(old) as c:
        assert _layout(a) == _layout(b) == _layout(c)
        la, lb, lc = _levels(a), _levels(b), _levels(c)
        for factor in la:
            assert (la[factor] == lb[factor]).all() and (la[factor] == lc[factor]).all()


# ---- a full tile: peak memory ----------------------------------------------------------------------------------------


def _write_full_tile(folder, size=10980):
    """Seven synthetic band files of a full 10 m tile: four 10 m bands, three 20 m, made block row by block row. The data
    is smooth with a little noise, so it compresses some, not as much as a flat field would.
    """
    from rasterio.transform import from_origin
    from rasterio.windows import Window

    rng = np.random.default_rng(3)
    paths = {}
    for band in S2_BANDS:
        n = size if band in ("B02", "B03", "B04", "B08") else size // 2
        res = 10.0 if n == size else 20.0
        profile = dict(
            driver="GTiff",
            width=n,
            height=n,
            count=1,
            dtype="uint16",
            crs="EPSG:32614",
            transform=from_origin(500000.0, 4000000.0, res, res),
            nodata=0,
            tiled=True,
            blockxsize=512,
            blockysize=512,
            compress="deflate",
        )
        path = os.path.join(folder, f"{band}.tif")
        with rasterio.open(path, "w", **profile) as dst:
            x = np.linspace(0, 3.14, n)
            for row in range(0, n, 512):
                h = min(512, n - row)
                y = np.linspace(row, row + h, h)[:, None] / n
                base = 1500 + 800 * np.sin(x[None, :] * 3 + y * 5)
                if band == "SCL":
                    data = np.full((h, n), 4)
                    data[(rng.random((h, n)) < 0.02)] = 9  # some cloud
                else:
                    data = base + rng.integers(0, 40, size=(h, n))
                dst.write(
                    data.astype("uint16"),
                    1,
                    window=Window(0, row, n, h),
                )
        paths[band] = path
    return paths


@pytest.mark.skipif(
    not os.environ.get("GBX_FULL_TILE_RSS"),
    reason="set GBX_FULL_TILE_RSS=<max MB> to stack a full 10 m tile and check the peak resident memory (about 10 min)",
)
def test_a_full_10m_tile_stacks_on_the_disk_path_within_the_memory_budget(tmp_path):
    """Run in a fresh interpreter so ru_maxrss is this stack's own peak."""
    import subprocess
    import sys

    paths = _write_full_tile(str(tmp_path))
    out = tmp_path / "out" / "tile.tif"
    probe = (
        "import json, resource, sys\n"
        "from land.scenes import stack_scene, scratch_dir\n"
        "paths = json.loads(sys.argv[1]); stats = {}\n"
        "stack_scene(paths, sys.argv[2], ref='B04', boa_offset=1000, stats=stats)\n"
        "kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss\n"
        "print(json.dumps({'peak_mb': kb / 1024.0, 'scratch': stats['scratch']}))\n"
    )
    lakeflow = str(Path(__file__).resolve().parents[1])
    done = subprocess.run(
        [sys.executable, "-c", probe, json.dumps(paths), str(out)],
        capture_output=True,
        text=True,
        cwd=lakeflow,
    )
    assert done.returncode == 0, done.stderr[-1000:]
    got = json.loads(done.stdout.strip().splitlines()[-1])
    print(f"FULL TILE PEAK RSS: {got['peak_mb']:.0f} MB, scratch {got['scratch']}")
    assert got["scratch"] != "memory"
    assert got["peak_mb"] <= float(os.environ["GBX_FULL_TILE_RSS"]), got
    assert out.stat().st_size > 100 * 1024 * 1024


def test_stacks_running_at_once_do_not_all_count_on_the_same_free_space(
    tmp_path, monkeypatch
):
    import land.scenes as scenes

    GB = 1 << 30
    tmp, shm = _fake_disks(monkeypatch, tmp_path, tmp_free=12 * GB, shm_free=1 * GB)
    budget = scenes.ScratchBudget()
    # 12 GB free holds two 5 GB stacks, not four: the others go to memory
    got = [budget.reserve(5 * GB) for _ in range(4)]
    assert got == [tmp, tmp, None, None]
    budget.release(5 * GB)  # one ends: its share is free again
    assert budget.reserve(5 * GB) == tmp
    assert budget.reserve(5 * GB) is None
    for _ in range(2):
        budget.release(5 * GB)
    assert budget.held == 0


def test_threads_reserving_together_never_hold_more_than_the_free_space(
    tmp_path, monkeypatch
):
    from concurrent.futures import ThreadPoolExecutor

    import land.scenes as scenes

    GB = 1 << 30
    tmp, _ = _fake_disks(monkeypatch, tmp_path, tmp_free=21 * GB, shm_free=1 * GB)
    budget = scenes.ScratchBudget()
    with ThreadPoolExecutor(max_workers=8) as pool:
        got = list(pool.map(lambda _: budget.reserve(5 * GB), range(8)))
    assert got.count(tmp) == 4 and got.count(None) == 4
    assert budget.held == 4 * 5 * GB


@pytest.mark.parametrize("fails", [False, True])
def test_a_stack_gives_its_reservation_back_when_it_ends(tmp_path, monkeypatch, fails):
    import land.scenes as scenes

    GB = 1 << 30
    _fake_disks(monkeypatch, tmp_path, tmp_free=100 * GB, shm_free=1 * GB)
    budget = scenes.ScratchBudget()
    paths = _scene_with_scl(tmp_path, {(100, 100): 9})
    held = []
    real = budget.release

    def spy(n):
        held.append(budget.held)  # what was held just before the give-back
        real(n)

    monkeypatch.setattr(budget, "release", spy)
    if fails:
        import rasterio.shutil

        def boom(*a, **k):
            raise RuntimeError("the COG copy failed")

        monkeypatch.setattr(rasterio.shutil, "copy", boom)
        with pytest.raises(RuntimeError, match="COG copy failed"):
            stack_scene(paths, str(tmp_path / "out.tif"), scratch=budget)
    else:
        stack_scene(paths, str(tmp_path / "out.tif"), scratch=budget)
    assert len(held) == 1 and held[0] > 0  # held while it ran, given back at the end
    assert budget.held == 0
