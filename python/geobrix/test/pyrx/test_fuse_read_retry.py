"""A read of a Volume file that the mount fails for a while is read again; it is NULL only when the file is not there or the failure stays.

The reader is faked (a function that fails N times, then reads), so no mount is needed: the Volume prefix check is patched to say yes.
"""

import errno
import logging
import os
from test._cog_fixture import cog_bytes as _cog_bytes

import pytest
import rasterio
import shapely.geometry as sg

from databricks.labs.gbx.core import _retry
from databricks.labs.gbx.pyrx import _env
from databricks.labs.gbx.pyrx import functions as prx
from databricks.labs.gbx.pyrx.functions import _fromfile_impl


@pytest.fixture
def volume(monkeypatch):
    """Every path is a Volume path; the waits are recorded, not slept."""
    waits = []
    monkeypatch.setattr("databricks.labs.gbx.ds.file_gbx._is_fuse_path", lambda p: True)
    monkeypatch.setattr(_retry.time, "sleep", waits.append)
    monkeypatch.setattr(_retry, "_MISSING", {})
    monkeypatch.setattr(_env, "_fuse_read_logged", set())
    return waits


def failing(times, exc, then="read"):
    calls = []

    def read():
        calls.append(1)
        if len(calls) <= times:
            raise exc
        return then

    read.calls = calls
    return read


def test_a_read_that_fails_n_times_then_succeeds_gives_the_result(
    volume, tmp_path, caplog
):
    before = _env.fuse_read_retries()
    read = failing(3, OSError(errno.EIO, "Input/output error"))
    with caplog.at_level(logging.WARNING, logger=_env.__name__):
        assert _env.retry_fuse_read(read, str(tmp_path / "a.tif")) == "read"
    assert len(read.calls) == 4 and _env.fuse_read_retries() - before == 3
    assert [r.getMessage() for r in caplog.records if "retried" in r.getMessage()] == [
        f"a read of {tmp_path / 'a.tif'} was retried 3 time(s) for a transient Volume read error, then succeeded"
    ]
    assert len(volume) == 3  # a wait between tries


@pytest.mark.parametrize(
    "exc",
    [
        OSError(errno.EIO, "Input/output error"),
        OSError(errno.ETIMEDOUT, "timed out"),
        OSError(errno.EAGAIN, "try again"),
        rasterio.errors.RasterioIOError("Read failed: Input/output error"),
    ],
)
def test_each_transient_failure_is_retried(volume, tmp_path, exc):
    read = failing(2, exc)
    assert _env.retry_fuse_read(read, str(tmp_path / "a.tif")) == "read"
    assert len(read.calls) == 3


def test_a_missing_file_that_exists_on_a_second_look_is_retried(volume, tmp_path):
    p = tmp_path / "there.tif"
    p.write_bytes(b"x")
    read = failing(2, FileNotFoundError(errno.ENOENT, "No such file", str(p)))
    assert _env.retry_fuse_read(read, str(p)) == "read"
    assert len(read.calls) == 3


def test_a_file_that_is_not_there_is_NULL_at_once(volume, tmp_path):
    read = failing(99, FileNotFoundError(errno.ENOENT, "No such file", "gone.tif"))
    with pytest.raises(FileNotFoundError):
        _env.retry_fuse_read(read, str(tmp_path / "gone.tif"))
    assert len(read.calls) == 1 and volume == []


def test_a_file_that_is_no_raster_is_not_retried(volume, tmp_path):
    read = failing(
        99,
        rasterio.errors.RasterioIOError(
            "x is not recognized as being in a supported file format."
        ),
    )
    with pytest.raises(rasterio.errors.RasterioIOError):
        _env.retry_fuse_read(read, str(tmp_path / "a.tif"))
    assert len(read.calls) == 1 and volume == []


def test_a_persistent_error_gives_up_at_the_bound_in_under_thirty_seconds(
    volume, tmp_path
):
    read = failing(10**6, OSError(errno.EIO, "Input/output error"))
    with pytest.raises(OSError):
        _env.retry_fuse_read(read, str(tmp_path / "a.tif"))
    assert len(read.calls) == _env.FUSE_READ_ATTEMPTS
    assert 6 <= _env.FUSE_READ_ATTEMPTS <= 10 and sum(volume) < 30


def test_a_path_that_is_not_a_volume_is_read_once(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "databricks.labs.gbx.ds.file_gbx._is_fuse_path", lambda p: False
    )
    read = failing(1, OSError(errno.EIO, "Input/output error"))
    with pytest.raises(OSError):
        _env.retry_fuse_read(read, str(tmp_path / "a.tif"))
    assert len(read.calls) == 1


def test_a_task_logs_its_retries_once(volume, tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger=_env.__name__):
        for name in ("a", "b"):
            _env.retry_fuse_read(
                failing(1, OSError(errno.EIO, "Input/output error")),
                str(tmp_path / f"{name}.tif"),
            )
    assert sum("retried" in r.getMessage() for r in caplog.records) == 1


# --- through rst_fromfile ---------------------------------------------------------------------------------------------------


def flaky_read_clip(monkeypatch, times, exc):
    """`read_clip` fails `times` times with `exc`, then reads."""
    from databricks.labs.gbx.pyrx.core import clip_read

    real, calls = clip_read.read_clip, []

    def read_clip(*args, **kwargs):
        calls.append(1)
        if len(calls) <= times:
            raise exc
        return real(*args, **kwargs)

    monkeypatch.setattr(clip_read, "read_clip", read_clip)
    return calls


def test_a_window_read_of_a_volume_file_survives_transient_errors(
    volume, tmp_path, monkeypatch
):
    p = tmp_path / "scene.tif"
    p.write_bytes(_cog_bytes())
    window = sg.box(405000, 3990000, 412000, 3996000).wkb
    calls = flaky_read_clip(
        monkeypatch,
        3,
        rasterio.errors.RasterioIOError("Read failed: Input/output error"),
    )
    tile = _fromfile_impl(str(p), "GTiff", True, geom=window)
    assert tile is not None and tile["raster"] is not None and len(calls) == 4


def test_a_window_read_with_a_persistent_error_is_NULL_after_the_bound(
    volume, tmp_path, monkeypatch
):
    p = tmp_path / "scene.tif"
    p.write_bytes(_cog_bytes())
    window = sg.box(405000, 3990000, 412000, 3996000).wkb
    calls = flaky_read_clip(
        monkeypatch, 10**6, OSError(errno.EIO, "Input/output error")
    )
    assert _fromfile_impl(str(p), "GTiff", True, geom=window) is None
    assert len(calls) == _env.FUSE_READ_ATTEMPTS


def test_a_missing_file_is_NULL_without_retrying_the_window_read(
    volume, tmp_path, monkeypatch
):
    window = sg.box(405000, 3990000, 412000, 3996000).wkb
    calls = flaky_read_clip(monkeypatch, 0, OSError("unused"))
    assert (
        _fromfile_impl(str(tmp_path / "gone.tif"), "GTiff", True, geom=window) is None
    )
    assert calls == []


def test_the_whole_file_read_survives_a_transient_error(volume, tmp_path, monkeypatch):
    p = tmp_path / "scene.tif"
    p.write_bytes(_cog_bytes())
    real, calls = open, []

    def flaky_open(file, mode="r", *a, **k):
        if "b" in mode and os.fspath(file) == str(p):
            calls.append(1)
            if len(calls) <= 2:
                raise OSError(errno.EIO, "Input/output error")
        return real(file, mode, *a, **k)

    monkeypatch.setattr(prx, "open", flaky_open, raising=False)
    tile = _fromfile_impl(str(p), "GTiff", True)
    assert tile is not None and tile["raster"] is not None and len(calls) == 3
