"""A VRT mosaic read in a Spark task is opened once for the task, not once a tile.

A mosaic VRT names many files. Opened per call, every tile of it parsed the XML again and opened again the members its
window reads, and the engine judged the file again: on a Volume that is FUSE round trips a tile. The rows hold the
held source to the file's pixels, to one open per task, to a fresh open for a rewritten VRT and for a new task, and the
engine's file check to once per file version.
"""

import os
from test._volume_safe import open_raster

import numpy as np
import pytest
import rasterio
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx import _gdal_policy
from databricks.labs.gbx.engine import run
from databricks.labs.gbx.pyrx.core import open_tile as ot


def _member(path, value=None):
    data = (
        np.arange(4 * 256 * 256, dtype="uint32").reshape(4, 256, 256) % 251 + 1
    ).astype("uint8")
    if value is not None:
        data[:] = value
    prof = dict(driver="GTiff", width=256, height=256, count=4, dtype="uint8", crs="EPSG:26913",
                transform=from_origin(600000.0, 3500000.0, 1.0, 1.0), tiled=True, blockxsize=64, blockysize=64)  # fmt: skip
    with open_raster(path, "w", **prof) as dst:
        dst.write(data)
    return str(path)


def _vrt(path, member, nodata=0, extra=20):
    bands = []
    for b in range(1, 5):
        srcs = [f'<ComplexSource><SourceFilename relativeToVRT="0">{member}</SourceFilename><SourceBand>{b}</SourceBand>'
                '<SrcRect xOff="0" yOff="0" xSize="256" ySize="256"/><DstRect xOff="0" yOff="0" xSize="256" ySize="256"/></ComplexSource>']  # fmt: skip
        srcs += [f'<ComplexSource><SourceFilename relativeToVRT="0">/nowhere/absent_{i}.tif</SourceFilename><SourceBand>{b}</SourceBand>'
                 f'<SrcRect xOff="0" yOff="0" xSize="64" ySize="64"/><DstRect xOff="{256 + 64 * i}" yOff="0" xSize="64" ySize="64"/></ComplexSource>'
                 for i in range(extra)]  # fmt: skip
        bands.append(
            f'<VRTRasterBand dataType="Byte" band="{b}"><NoDataValue>{nodata}</NoDataValue>{"".join(srcs)}</VRTRasterBand>'
        )
    with open(path, "w") as fh:
        fh.write(f'<VRTDataset rasterXSize="{256 + 64 * extra}" rasterYSize="256"><SRS>EPSG:26913</SRS>'
                 f"<GeoTransform>600000, 1, 0, 3500000, 0, -1</GeoTransform>{''.join(bands)}</VRTDataset>")  # fmt: skip
    return str(path)


def _tile(path, window):
    return {"cellid": 0, "raster": None, "path": path, "path_mode": None,
            "window": dict(zip(("col_off", "row_off", "width", "height"), window)),
            "clip_polygon": None, "clip_crs": None, "crs": None, "metadata": {}}  # fmt: skip


WINDOWS = [(0, 0, 64, 64), (64, 0, 64, 64), (64, 64, 128, 128), (192, 192, 64, 64)]


@pytest.fixture
def in_one_task(monkeypatch):
    """Run as inside one Spark task (attempt 1); ``task(n)`` moves to attempt ``n``."""
    state = {"id": 1}
    ot._TASK_SOURCES.reset()
    monkeypatch.setattr(ot, "_task_attempt_id", lambda: state["id"])
    yield lambda n: state.update(id=n)
    ot._TASK_SOURCES.reset()


@pytest.fixture
def vrt_opens(monkeypatch):
    """The opens of a ``.vrt`` file by name (rasterio.open, or the driver policy's multi-driver read of it)."""
    c = {"n": 0}
    real_open, real_read_with = rasterio.open, _gdal_policy._read_with

    def _open(fp, *a, **kw):
        if isinstance(fp, (str, os.PathLike)) and str(fp).endswith(".vrt"):
            c["n"] += 1
        return real_open(fp, *a, **kw)

    def _read_with(fp, drivers, kwargs):
        if isinstance(fp, (str, os.PathLike)) and str(fp).endswith(".vrt"):
            c["n"] += 1
        return real_read_with(fp, drivers, kwargs)

    monkeypatch.setattr(rasterio, "open", _open)
    monkeypatch.setattr(_gdal_policy, "_read_with", _read_with)
    return c


def _read(tile):
    with ot._open(tile) as ds:
        return ds.read()


def _direct(path, window):
    c, r, w, h = window
    with rasterio.open(path) as s:
        return s.read(window=((r, r + h), (c, c + w)))


def test_the_tiles_of_one_vrt_open_it_once_in_a_task(tmp_path, in_one_task, vrt_opens):
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    want = [_direct(vrt, w) for w in WINDOWS]
    vrt_opens.update(n=0)
    got = [_read(_tile(vrt, w)) for w in WINDOWS]
    assert all(np.array_equal(g, x) for g, x in zip(got, want))
    assert vrt_opens["n"] == 1
    with ot.open_header(
        _tile(vrt, WINDOWS[2])
    ) as h:  # the header reads the held source too
        assert (h.width, h.height, h.count) == (128, 128, 4)
    assert vrt_opens["n"] == 1


def test_a_new_task_opens_the_vrt_again(tmp_path, in_one_task, vrt_opens):
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    vrt_opens.update(n=0)
    _read(_tile(vrt, WINDOWS[0]))
    in_one_task(2)
    _read(_tile(vrt, WINDOWS[1]))
    assert vrt_opens["n"] == 2


def test_a_rewritten_vrt_is_opened_again(tmp_path, in_one_task):
    """The held VRT is used again only while the file is the same: rewritten to name another member, the next tile
    reads the new member's pixels."""
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif", value=7))
    assert int(_read(_tile(vrt, WINDOWS[0])).max()) == 7
    st = os.stat(vrt)
    _vrt(tmp_path / "m.vrt", _member(tmp_path / "b.tif", value=9))
    os.utime(
        vrt, ns=(st.st_atime_ns, st.st_mtime_ns)
    )  # the modification time set back: the change time differs
    assert int(_read(_tile(vrt, WINDOWS[0])).max()) == 9


@pytest.mark.parametrize(
    "in_worker", [False, True], ids=["driver", "worker-outside-a-task"]
)
def test_with_no_task_a_vrt_opens_per_call(tmp_path, monkeypatch, vrt_opens, in_worker):
    """A driver call, and a Python worker with no task context, open the VRT per call: nothing bounds a hold there."""
    monkeypatch.setattr(ot, "_task_attempt_id", lambda: None)
    monkeypatch.setattr(ot, "_in_spark_worker", lambda: in_worker)
    ot._TASK_SOURCES.reset()
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    vrt_opens.update(n=0)
    for w in WINDOWS[:2]:
        _read(_tile(vrt, w))
    assert vrt_opens["n"] == 2
    assert ot._TASK_SOURCES._lru is None


def test_a_volume_vrt_is_not_probed_per_call(
    tmp_path, monkeypatch, in_one_task, vrt_opens
):
    """On a Volume (FUSE) path the held VRT is checked once by its opener: no probe open a call, and the raw path it
    returns is read through the held source, not opened again."""
    from databricks.labs.gbx.ds import file_gbx

    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    probes = []
    real = file_gbx._probe_direct_open
    monkeypatch.setattr(file_gbx, "_is_fuse_path", lambda p: str(p).endswith(".vrt"))
    monkeypatch.setattr(
        file_gbx, "_probe_direct_open", lambda p: (probes.append(p), real(p))[1]
    )
    vrt_opens.update(n=0)
    for w in WINDOWS:
        _read(_tile(vrt, w))
    assert probes == [] and vrt_opens["n"] == 1


def test_an_atomic_replace_with_the_same_size_and_mtime_is_read_anew(
    tmp_path, in_one_task
):
    """os.replace of a VRT of the same length and modification time: a new inode, so the next tile opens it again."""
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif", value=7))
    assert int(_read(_tile(vrt, WINDOWS[0])).max()) == 7
    st = os.stat(vrt)
    nxt = _vrt(tmp_path / "next.vrt", _member(tmp_path / "b.tif", value=9))
    assert os.path.getsize(nxt) == st.st_size
    os.utime(nxt, ns=(st.st_atime_ns, st.st_mtime_ns))
    os.replace(nxt, vrt)
    assert int(_read(_tile(vrt, WINDOWS[0])).max()) == 9


def test_a_tile_of_a_plain_file_is_not_held(tmp_path, in_one_task):
    """Only a VRT is held by open_tile: a window of a GeoTIFF reads as it did."""
    path = _member(tmp_path / "a.tif")
    _read(_tile(path, WINDOWS[0]))
    assert ot._TASK_SOURCES._lru is None or path not in ot._TASK_SOURCES._lru._store


def test_the_engine_reads_the_tiles_of_a_vrt_from_one_open(
    tmp_path, in_one_task, vrt_opens
):
    """gbx_rst_ndvi over the windows of one VRT in a task: one open of the VRT, and the pixels of the same calls with
    the VRT never held (no task: opened per call); the engine checks the file once."""
    from databricks.labs.gbx.engine import l3

    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    ndvi = l3.c0("gbx_rst_ndvi")._func
    run._PASSED_SOURCES.clear()
    vrt_opens.update(n=0)
    got = [ndvi(_tile(vrt, w), 1, 4) for w in WINDOWS]
    held_opens = vrt_opens["n"]
    in_one_task(None)  # no task: the VRT is opened per call, never held
    ot._TASK_SOURCES.reset()
    monkey = {"judged": 0}
    real = run._judge_virtual_source
    run._PASSED_SOURCES.clear()
    try:
        run._judge_virtual_source = lambda *a: (
            monkey.update(judged=monkey["judged"] + 1),
            real(*a),
        )[1]
        again = [ndvi(_tile(vrt, w), 1, 4) for w in WINDOWS]
    finally:
        run._judge_virtual_source = real
    assert held_opens == 1
    assert monkey["judged"] == 1
    for a, b in zip(got, again):
        with (
            MemoryFile(bytes(a["raster"])) as ma,
            ma.open() as x,
            MemoryFile(bytes(b["raster"])) as mb,
            mb.open() as y,
        ):
            assert np.array_equal(x.read(), y.read(), equal_nan=True)


def test_a_rewritten_file_is_judged_again(tmp_path):
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    calls = []
    real = run._judge_virtual_source
    run._PASSED_SOURCES.clear()
    try:
        run._judge_virtual_source = lambda *a: (calls.append(a), real(*a))[1]
        run.virtual_source("gbx_rst_ndvi", vrt)
        run.virtual_source("gbx_rst_ndvi", vrt)
        assert len(calls) == 1
        st = os.stat(vrt)
        _vrt(tmp_path / "m.vrt", _member(tmp_path / "b.tif"), extra=3)
        os.utime(vrt, ns=(st.st_atime_ns, st.st_mtime_ns))
        run.virtual_source("gbx_rst_ndvi", vrt)
        assert len(calls) == 2
    finally:
        run._judge_virtual_source = real
        run._PASSED_SOURCES.clear()


class _Stat:
    def __init__(self, st, **over):
        for k in (
            "st_ino",
            "st_size",
            "st_mtime_ns",
            "st_ctime_ns",
            "st_atime_ns",
            "st_mode",
        ):
            setattr(self, k, over.get(k, getattr(st, k)))


@pytest.mark.parametrize("field", ["st_ino", "st_size", "st_mtime_ns", "st_ctime_ns"])
def test_each_part_of_the_identity_keys_the_engine_check(tmp_path, monkeypatch, field):
    """The engine's check is reused only for the same inode, size, modification time and change time: a change of any
    one alone (the others kept) judges the file again."""
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    real_stat, shift = os.stat, {"on": False}

    def stat(p, *a, **kw):
        st = real_stat(p, *a, **kw)
        if shift["on"] and os.fspath(p) == vrt:
            return _Stat(st, **{field: getattr(st, field) + 1})
        return st

    calls, real = [], run._judge_virtual_source
    monkeypatch.setattr(run.os, "stat", stat)
    monkeypatch.setattr(
        run, "_judge_virtual_source", lambda *a: (calls.append(a), real(*a))[1]
    )
    run._PASSED_SOURCES.clear()
    run.virtual_source("gbx_rst_ndvi", vrt)
    run.virtual_source("gbx_rst_ndvi", vrt)
    assert len(calls) == 1
    shift["on"] = True
    run.virtual_source("gbx_rst_ndvi", vrt)
    assert len(calls) == 2
    run._PASSED_SOURCES.clear()


@pytest.mark.parametrize("which", ["virtual_drivers", "refused_drivers"])
def test_another_driver_policy_judges_the_file_again(tmp_path, monkeypatch, which):
    vrt = _vrt(tmp_path / "m.vrt", _member(tmp_path / "a.tif"))
    calls, real = [], run._judge_virtual_source
    monkeypatch.setattr(
        run, "_judge_virtual_source", lambda *a: (calls.append(a), real(*a))[1]
    )
    run._PASSED_SOURCES.clear()
    run.virtual_source("gbx_rst_ndvi", vrt)
    policy = getattr(run, which)()
    monkeypatch.setattr(run, which, lambda: tuple(policy) + ("GBX_TEST_DRIVER",))
    run.virtual_source("gbx_rst_ndvi", vrt)
    assert len(calls) == 2
    run._PASSED_SOURCES.clear()


def test_the_passed_files_stay_bounded(tmp_path, monkeypatch):
    monkeypatch.setattr(run, "_PASSED_MAX", 2)
    run._PASSED_SOURCES.clear()
    for i in range(3):
        run.virtual_source(
            "gbx_rst_ndvi",
            _vrt(tmp_path / f"m{i}.vrt", _member(tmp_path / f"a{i}.tif")),
        )
    assert len(run._PASSED_SOURCES) <= 2
    run._PASSED_SOURCES.clear()
