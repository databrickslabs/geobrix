"""The Enhanced tier downloads on the workers and stacks on the driver: the download step returns paths without stacking,
the driver stack runs scenes in threads and writes the COGs a serial run writes, one bad scene does not stop the rest, and
the ledger rows are only for COGs that passed the check."""

import json
import threading
from pathlib import Path

import land.scenes as scenes
import pytest
from land.scenes import (
    MAX_STACK_THREADS,
    band_files_by_item,
    check_stack_threads,
    stack_on_driver,
    stage_scene,
)

rasterio = pytest.importorskip("rasterio")
from test_scenes import _scene_with_scl  # noqa: E402
from test_stack_memory import _layout, _levels  # noqa: E402


def _job(tmp_path, name, cells=None):
    """One scene of synthetic band files under tmp_path/<name>/bands and the job that stacks it."""
    bands = tmp_path / name / "bands"
    bands.mkdir(parents=True)
    paths = _scene_with_scl(bands, cells or {})
    return dict(
        asset_id=f"s2enh_x_{name}_20230101",
        files=paths,
        out=str(tmp_path / name / "out" / f"{name}.tif"),
        baseline="05.10",
    )


@pytest.fixture
def roomy(tmp_path, monkeypatch):
    """A scratch directory with room, so every stack takes the disk path (as on a driver)."""
    root = tmp_path / "scratch_root"
    root.mkdir()
    monkeypatch.setattr(scenes, "scratch_dir", lambda need: str(root))
    return root


# ---- STACK_THREADS ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("n", [1, 3, MAX_STACK_THREADS])
def test_stack_threads_one_to_eight_are_accepted(n):
    assert check_stack_threads(n) == n


@pytest.mark.parametrize("n", [0, -1, 9, 2.5, "3", None, True])
def test_stack_threads_outside_one_to_eight_are_refused_with_a_fix(n):
    with pytest.raises(
        ValueError, match="Fix: set it in config_nb to a whole number from 1 to 8"
    ):
        check_stack_threads(n)


def test_stack_on_driver_refuses_a_bad_thread_count_before_it_starts():
    with pytest.raises(ValueError, match="STACK_THREADS"):
        stack_on_driver([], 0)


# ---- the download step -----------------------------------------------------------------------------------------------


def test_the_download_step_returns_the_band_paths_and_stacks_nothing(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        scenes, "stack_scene", lambda *a, **k: pytest.fail("a download must not stack")
    )
    rows = [
        {
            "item_id": "A",
            "asset_name": "B02",
            "out_file_path": "/v/A_B02.tif",
            "is_out_file_valid": True,
        },
        {
            "item_id": "A",
            "asset_name": "B03",
            "out_file_path": "/v/A_B03.tif",
            "is_out_file_valid": True,
        },
        {
            "item_id": "A",
            "asset_name": "B04",
            "out_file_path": "/v/A_B04.tif",
            "is_out_file_valid": False,
        },
        {
            "item_id": "B",
            "asset_name": "B02",
            "out_file_path": "/v/B_B02.tif",
            "is_out_file_valid": True,
        },
    ]
    assert band_files_by_item(rows) == {
        "A": {
            "B02": "/v/A_B02.tif",
            "B03": "/v/A_B03.tif",
        },  # the invalid band is absent
        "B": {"B02": "/v/B_B02.tif"},
    }
    assert band_files_by_item([]) == {}


# ---- the driver stack ------------------------------------------------------------------------------------------------


def test_threaded_stacks_are_pixel_identical_to_the_serial_stage(tmp_path, roomy):
    cells = [{(100, 100): 9}, {(10, 10): 3, (200, 50): 8}, {}, {(30, 400): 0}]
    jobs = [_job(tmp_path, f"t{i}", c) for i, c in enumerate(cells)]
    serial = []
    for i, c in enumerate(cells):  # the same scenes, one after the other, no threads
        j = _job(tmp_path, f"s{i}", c)
        got = stage_scene(json.dumps(j["files"]), j["out"], j["baseline"])
        assert got[2] is None
        serial.append(j["out"])
    done, failed, where = stack_on_driver(jobs, 3)
    assert failed == [] and [d["asset_id"] for d in done] == sorted(
        j["asset_id"] for j in jobs
    )
    assert where == {str(roomy)}
    for job, ref in zip(jobs, serial):
        with rasterio.open(job["out"]) as a, rasterio.open(ref) as b:
            assert _layout(a) == _layout(b)
            la, lb = _levels(a), _levels(b)
            assert la.keys() == lb.keys()
            for factor in la:
                assert (la[factor] == lb[factor]).all(), (job["asset_id"], factor)
    assert list(roomy.iterdir()) == []  # every scratch sub-directory is gone
    for j in jobs:  # the band files are deleted after a good stack
        assert not any(Path(p).exists() for p in j["files"].values())


def test_the_stacks_overlap_in_time_and_keep_their_own_overview_directory(
    tmp_path, roomy, monkeypatch
):
    """Two stacks hold their COG copy at the same moment (a barrier proves it) and each sees its own CPL_TMPDIR."""
    import rasterio.shutil
    from rasterio.env import get_gdal_config

    gate = threading.Barrier(2, timeout=30)
    seen = []
    real_copy = rasterio.shutil.copy

    def copy(src, dst, **kw):
        gate.wait()  # both threads are inside the COG copy now
        seen.append((get_gdal_config("CPL_TMPDIR"), str(Path(dst).parent)))
        gate.wait()
        return real_copy(src, dst, **kw)

    monkeypatch.setattr(rasterio.shutil, "copy", copy)
    jobs = [_job(tmp_path, "a"), _job(tmp_path, "b")]
    done, failed, _ = stack_on_driver(jobs, 2)
    assert failed == [] and len(done) == 2
    assert (
        len(seen) == 2 and seen[0][0] != seen[1][0]
    )  # different directories at the same time
    assert all(
        tmpdir == target for tmpdir, target in seen
    )  # each overview file goes beside its own COG


def test_one_failed_scene_does_not_stop_the_others_and_is_reported(tmp_path, roomy):
    good1, bad, good2 = (_job(tmp_path, n) for n in ("g1", "bad", "g2"))
    del bad["files"]["B08"]  # a band is missing
    done, failed, _ = stack_on_driver([good1, bad, good2], 3)
    assert [d["asset_id"] for d in done] == sorted(
        [good1["asset_id"], good2["asset_id"]]
    )
    assert len(failed) == 1 and failed[0][0] == bad["asset_id"]
    assert failed[0][1].startswith("ValueError") and "B08" in failed[0][1]
    assert Path(good1["out"]).exists() and Path(good2["out"]).exists()
    assert not Path(bad["out"]).exists()
    assert all(
        Path(p).exists() for p in bad["files"].values()
    )  # its bands stay for the next run
    assert list(roomy.iterdir()) == []


def test_the_ledger_rows_are_only_for_cogs_that_passed_the_check(
    tmp_path, roomy, monkeypatch
):
    real = scenes.stack_scene

    def truncating(files, out_path, **kw):
        real(files, out_path, **kw)
        if "short" in out_path:
            blob = Path(out_path).read_bytes()
            Path(out_path).write_bytes(blob[: len(blob) // 2])  # a copy cut short
        return out_path

    monkeypatch.setattr(scenes, "stack_scene", truncating)
    ok, short = _job(tmp_path, "ok"), _job(tmp_path, "short")
    done, failed, _ = stack_on_driver([ok, short], 2)
    assert [d["asset_id"] for d in done] == [ok["asset_id"]]
    assert done[0] == dict(
        asset_id=ok["asset_id"],
        product="s2_l2a",
        path=ok["out"],
        size=Path(ok["out"]).stat().st_size,
        valid=True,
    )
    assert [f[0] for f in failed] == [short["asset_id"]]
    assert "not a valid master" in failed[0][1]
    assert not Path(
        short["out"]
    ).exists()  # the short file is removed, not left for the ledger


def test_progress_lines_come_every_ten_scenes_with_the_time_left(monkeypatch):
    def quick(files_json, out, baseline, mask_scl=True, ref="B04", block_cache=None, scratch=None):
        return (out, 1, None, "/scratch")

    monkeypatch.setattr(scenes, "stage_scene", quick)
    jobs = [
        dict(asset_id=f"a{i:02d}", files={}, out=f"/o/{i}.tif", baseline="05.10")
        for i in range(25)
    ]
    lines = []
    done, failed, where = stack_on_driver(jobs, 3, say=lines.append)
    assert len(done) == 25 and failed == [] and where == {"/scratch"}
    assert len(lines) == 2  # at 10 and 20 scenes, not at 25: the batch line follows
    assert lines[0].startswith(
        "... stacked 10 of 25 scenes in this batch, 0 failed, about "
    )
    assert lines[1].startswith("... stacked 20 of 25 scenes") and lines[1].endswith(
        " min left"
    )


def test_a_failure_outside_stage_scene_is_still_reported_per_scene(monkeypatch):
    def boom(files_json, out, baseline, mask_scl=True, ref="B04", block_cache=None, scratch=None):
        if "bad" in out:
            raise RuntimeError("the worker thread broke")
        return (out, 1, None, None)

    monkeypatch.setattr(scenes, "stage_scene", boom)
    jobs = [
        dict(asset_id=n, files={}, out=f"/o/{n}.tif", baseline="05.10")
        for n in ("bad", "fine")
    ]
    done, failed, _ = stack_on_driver(jobs, 2)
    assert [d["asset_id"] for d in done] == ["fine"]
    assert failed == [("bad", "RuntimeError: the worker thread broke")]


def test_the_block_cache_cap_survives_overlapping_stacks(tmp_path, roomy):
    """The cap is lock-protected and the size in force before is back after the last overlapping stack ends."""
    from rasterio.env import get_gdal_config

    before = get_gdal_config("GDAL_CACHEMAX")
    done, failed, _ = stack_on_driver([_job(tmp_path, n) for n in "abc"], 3)
    assert len(done) == 3 and failed == []
    assert get_gdal_config("GDAL_CACHEMAX") == before


# ---- the bundle's land task ------------------------------------------------------------------------------------------


def _land_source():
    return (Path(__file__).resolve().parents[1] / "land" / "land_task.py").read_text()


def _function(src, name):
    import ast

    tree = ast.parse(src)
    node = next(
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name
    )
    return ast.get_source_segment(src, node)


def test_the_bundle_stacks_the_enhanced_tier_on_the_driver_and_keeps_the_worker_path_for_the_rest():
    src = _land_source()
    enhanced = _function(src, "stage_enhanced")
    assert "driver_threads=check_stack_threads(STACK_THREADS)" in enhanced
    assert "F.udf" not in enhanced and "cloudpickle" not in enhanced
    batches = _function(src, "stage_batches")
    assert "stack_on_driver(jobs, driver_threads)" in batches
    assert (
        "ledger.record(spark, X.downloads, done)" in batches
        and "one_task_per_row(ready_df" in batches
    )
    # the 20 m Standard tier and the fire keep stacking on their workers
    for name in ("stage_standard", "stage_fire"):
        fn = _function(src, name)
        assert "functools.partial(stage_scene" in fn and "driver_threads" not in fn
    assert "STACK_THREADS = scenes_module.DEFAULT_STACK_THREADS" in src


# ---- stacking from local copies, with a driver-sized cache ----------------------------------------------------------------


def _record_stack_scene(monkeypatch, tmp_path, fail=None):
    """Wrap `scenes.stack_scene` to record the band paths and cache it was given, and whether the files existed."""
    calls = []
    real = scenes.stack_scene

    def wrapper(files, out_path, **kw):
        calls.append(
            dict(
                files=dict(files),
                cache=kw.get("block_cache"),
                existed=all(Path(p).exists() for p in files.values()),
            )
        )
        if fail:
            raise RuntimeError(fail)
        return real(files, out_path, **kw)

    monkeypatch.setattr(scenes, "stack_scene", wrapper)
    return calls


def test_the_driver_stacks_from_local_copies_and_removes_them(
    tmp_path, roomy, monkeypatch
):
    local = tmp_path / "local_temp"
    local.mkdir()
    monkeypatch.setenv("GBX_LOCAL_TEMP_DIR", str(local))
    calls = _record_stack_scene(monkeypatch, tmp_path)
    jobs = [_job(tmp_path, "a", {(100, 100): 9}), _job(tmp_path, "b")]
    volume_paths = {p for j in jobs for p in j["files"].values()}
    done, failed, _ = stack_on_driver(jobs, 2)
    assert failed == [] and len(done) == 2 and len(calls) == 2
    for call in calls:
        assert call["existed"]
        for path in call["files"].values():
            assert path not in volume_paths  # not the Volume paths ...
            assert Path(path).parent == local  # ... local copies, under the local temp
    assert list(local.iterdir()) == []  # the copies are gone
    assert not any(
        Path(p).exists() for p in volume_paths
    )  # and so are the originals, after a good stack


def test_the_local_copies_are_removed_when_the_stack_fails_and_the_originals_stay(
    tmp_path, roomy, monkeypatch
):
    local = tmp_path / "local_temp"
    local.mkdir()
    monkeypatch.setenv("GBX_LOCAL_TEMP_DIR", str(local))
    calls = _record_stack_scene(monkeypatch, tmp_path, fail="the warp broke")
    job = _job(tmp_path, "x")
    done, failed, _ = stack_on_driver([job], 1)
    assert (
        done == []
        and failed[0][0] == job["asset_id"]
        and "the warp broke" in failed[0][1]
    )
    assert calls and calls[0]["existed"]
    assert list(local.iterdir()) == []
    assert all(
        Path(p).exists() for p in job["files"].values()
    )  # the next run need not download again


def test_a_copy_that_fails_leaves_no_local_file_and_the_other_scenes_go_on(
    tmp_path, roomy, monkeypatch
):
    local = tmp_path / "local_temp"
    local.mkdir()
    monkeypatch.setenv("GBX_LOCAL_TEMP_DIR", str(local))
    bad, good = _job(tmp_path, "bad"), _job(tmp_path, "good")
    real_copy = scenes.copy_source_with_sidecars

    def copy(src, dst, *a, **k):
        if "bad" in src and src.endswith("B08.tif"):
            raise OSError("the Volume read failed")
        return real_copy(src, dst, *a, **k)

    monkeypatch.setattr(scenes, "copy_source_with_sidecars", copy)
    done, failed, _ = stack_on_driver([bad, good], 2)
    assert [d["asset_id"] for d in done] == [good["asset_id"]]
    assert failed == [(bad["asset_id"], "OSError: the Volume read failed")]
    assert list(local.iterdir()) == []
    assert all(Path(p).exists() for p in bad["files"].values())


def test_the_driver_passes_the_larger_block_cache_and_the_worker_keeps_its_own(
    tmp_path, roomy, monkeypatch
):
    from databricks.labs.gbx.pyrx.core.budget import (
        block_cache_bytes,
        streaming_cache_bytes,
    )

    calls = _record_stack_scene(monkeypatch, tmp_path)
    stack_on_driver([_job(tmp_path, "a")], 1)
    assert calls[0]["cache"] == streaming_cache_bytes(0, 0) == 128 * 1024 * 1024
    assert calls[0]["cache"] > block_cache_bytes("auto")  # the worker's 4 MiB
    # stage_scene on a worker passes no cache: stack_scene falls back to block_cache_bytes("auto")
    worker = _job(tmp_path, "w")
    stage_scene(json.dumps(worker["files"]), worker["out"], worker["baseline"])
    assert calls[1]["cache"] is None


def test_stack_scene_caps_the_block_cache_at_the_size_it_is_given(
    tmp_path, roomy, monkeypatch
):
    from databricks.labs.gbx.pyrx import _env
    from databricks.labs.gbx.pyrx.core.budget import block_cache_bytes

    seen = []
    real_cap = _env.capped_block_cache

    def cap(max_bytes):
        seen.append(max_bytes)
        return real_cap(max_bytes)

    monkeypatch.setattr(_env, "capped_block_cache", cap)
    a, b = _job(tmp_path, "a"), _job(tmp_path, "b")
    scenes.stack_scene(a["files"], a["out"], block_cache=77 * 1024 * 1024)
    scenes.stack_scene(b["files"], b["out"])
    assert seen == [77 * 1024 * 1024, block_cache_bytes("auto")]


def test_the_default_is_four_threads_for_the_four_cpus_of_the_driver():
    assert scenes.DEFAULT_STACK_THREADS == 4


def test_every_thread_of_one_call_shares_one_scratch_budget(monkeypatch):
    seen = []

    def quick(files_json, out, baseline, mask_scl=True, ref="B04", block_cache=None, scratch=None):
        seen.append(scratch)
        return (out, 1, None, None)

    monkeypatch.setattr(scenes, "stage_scene", quick)
    jobs = [
        dict(asset_id=f"a{i}", files={}, out=f"/o/{i}.tif", baseline="05.10")
        for i in range(6)
    ]
    stack_on_driver(jobs, 3)
    first = seen[0]
    assert isinstance(first, scenes.ScratchBudget) and all(s is first for s in seen)
    seen.clear()
    stack_on_driver(jobs, 3)
    assert seen[0] is not first  # a new call, a new budget
