"""mint_vrt reads the member headers on a bounded pool of threads, and writes the VRT a serial scan writes.

A few hundred small GTiffs sit in two UTM zones either side of lon -102 (zone 13 is the majority by area), so the
mixed set takes the warped path and the single-zone set the plain one. The parallel run is compared with the serial
run (``workers=1``) byte for byte, then for the error it raises, then for how many threads it ever uses.

Pure Python (no Spark, no JAR).

Run (in Docker):
    bash scripts/commands/gbx-test-python.sh \\
        --path python/geobrix/test/ds/test_mosaic_mint_parallel.py \\
        --log mosaic-mint-parallel.log
"""

from __future__ import annotations

import os
import threading
import time
from test._volume_safe import open_raster

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from databricks.labs.gbx import _gdal_policy
from databricks.labs.gbx.ds import _mosaic as mosaic_mod
from databricks.labs.gbx.ds._mosaic import mint_vrt, minted_vrt

N13, N14 = 200, 100  # members in zone 13 (the majority) and in zone 14
SIZE = 8  # pixels a side
RES = 10.0


def _tile(path, crs, left, top):
    data = (np.arange(SIZE * SIZE, dtype="float32").reshape(SIZE, SIZE)) + left % 97
    profile = dict(
        driver="GTiff",
        width=SIZE,
        height=SIZE,
        count=1,
        dtype="float32",
        crs=crs,
        transform=from_origin(left, top, RES, RES),
        nodata=-9999.0,
    )
    with open_raster(str(path), "w", **profile) as ds:
        ds.write(data, 1)
    return str(path)


@pytest.fixture(scope="module")
def members(tmp_path_factory):
    """(zone-13 paths, zone-14 paths): a row-major grid of abutting tiles in each, zone 14 east of zone 13's."""
    root = tmp_path_factory.mktemp("members")
    step = SIZE * RES
    z13 = [
        _tile(
            root / f"z13_{i:03d}.tif",
            "EPSG:32613",
            744000.0 + (i % 20) * step,
            4440000.0 - (i // 20) * step,
        )
        for i in range(N13)
    ]
    z14 = [
        _tile(
            root / f"z14_{i:03d}.tif",
            "EPSG:32614",
            238000.0 + (i % 10) * step,
            4440000.0 - (i // 10) * step,
        )
        for i in range(N14)
    ]
    return z13, z14


def _interleave(a, b):
    """The members of both zones alternating, so a failure position says nothing about the zone."""
    out = []
    for i in range(max(len(a), len(b))):
        out += a[i : i + 1] + b[i : i + 1]
    return out


def _files_under(folder):
    return {
        os.path.relpath(os.path.join(dp, f), folder): open(
            os.path.join(dp, f), "rb"
        ).read()
        for dp, _, fs in os.walk(folder)
        for f in fs
    }


# ---------------------------------------------------------------------------
# 1. The VRT is the one a serial scan writes
# ---------------------------------------------------------------------------


def test_single_crs_vrt_is_byte_identical_to_serial(tmp_path, members):
    z13, _ = members
    serial = mint_vrt(z13, out=str(tmp_path / "s" / "m.vrt"), workers=1)
    parallel = mint_vrt(z13, out=str(tmp_path / "p" / "m.vrt"), workers=8)
    assert open(serial, "rb").read() == open(parallel, "rb").read()
    assert open(serial, "rb").read().count(b"<SimpleSource>") + open(
        serial, "rb"
    ).read().count(b"<ComplexSource>") >= len(z13)


def test_mixed_crs_vrt_and_warped_members_are_byte_identical_to_serial(
    tmp_path, members
):
    paths = _interleave(*members)
    serial = mint_vrt(paths, out=str(tmp_path / "s" / "m.vrt"), workers=1)
    parallel = mint_vrt(paths, out=str(tmp_path / "p" / "m.vrt"), workers=8)
    s, p = _files_under(tmp_path / "s"), _files_under(tmp_path / "p")
    assert s.keys() == p.keys()
    assert sum(k.endswith(".vrt") and "warp_" in k for k in s) == N14
    assert s == p, [k for k in s if s[k] != p[k]][:3]
    assert open(serial, "rb").read() == open(parallel, "rb").read()


def test_mixed_crs_transient_vrt_is_identical_to_serial(members):
    paths = _interleave(*members)
    with minted_vrt(paths, workers=1) as s, minted_vrt(paths, workers=6) as p:
        sd, pd = os.path.dirname(s), os.path.dirname(p)
        a = _files_under(sd)
        b = _files_under(pd)
        assert a.keys() == b.keys()
        # the member files of the two runs differ only by the folder they sit in
        norm = lambda blob, d: blob.replace(d.encode(), b"<DIR>")  # noqa: E731
        assert {k: norm(v, sd) for k, v in a.items()} == {
            k: norm(v, pd) for k, v in b.items()
        }


def test_the_default_worker_count_writes_the_serial_vrt(tmp_path, members):
    paths = _interleave(*members)
    mint_vrt(paths, out=str(tmp_path / "s" / "m.vrt"), workers=1)
    mint_vrt(paths, out=str(tmp_path / "d" / "m.vrt"))
    assert _files_under(tmp_path / "s") == _files_under(tmp_path / "d")


def test_member_order_is_the_order_of_the_call(tmp_path, members):
    """Reversing the list reverses the sources; the pool does not reorder them."""
    z13, _ = members
    fwd = mint_vrt(z13, out=str(tmp_path / "f" / "m.vrt"), workers=8)
    rev = mint_vrt(z13[::-1], out=str(tmp_path / "r" / "m.vrt"), workers=8)
    rev_serial = mint_vrt(z13[::-1], out=str(tmp_path / "rs" / "m.vrt"), workers=1)
    assert open(rev, "rb").read() == open(rev_serial, "rb").read()
    assert open(fwd, "rb").read() != open(rev, "rb").read()


# ---------------------------------------------------------------------------
# 2. A member that cannot be read: the serial error, the first in order
# ---------------------------------------------------------------------------


def _corrupt(tmp_path, names):
    out = []
    for n in names:
        p = tmp_path / n
        p.write_text("not a raster")
        out.append(str(p))
    return out


def _raised(paths, **kw):
    with pytest.raises(Exception) as ei:
        mint_vrt(paths, **kw)
    return ei.value


def test_an_unreadable_member_raises_what_serial_raises(tmp_path, members):
    z13, _ = members
    bad = _corrupt(tmp_path, ["bad.tif"])[0]
    paths = z13[:150] + [bad] + z13[150:]
    serial = _raised(paths, workers=1)
    parallel = _raised(paths, workers=8)
    assert type(parallel) is type(serial)
    assert str(parallel) == str(serial)
    assert "bad.tif" in str(parallel)


def test_a_missing_member_raises_what_serial_raises(tmp_path, members):
    z13, _ = members
    paths = z13[:90] + [str(tmp_path / "gone.tif")] + z13[90:]
    serial, parallel = _raised(paths, workers=1), _raised(paths, workers=8)
    assert type(parallel) is type(serial) and str(parallel) == str(serial)
    assert "gone.tif" in str(parallel)


def test_the_error_is_the_first_in_member_order_whatever_the_timing(
    tmp_path, members, monkeypatch
):
    """Three members fail; the LAST fails at once and the first only after a delay. The first in order is raised."""
    z13, _ = members
    first, second, third = _corrupt(tmp_path, ["bad_a.tif", "bad_b.tif", "bad_c.tif"])
    paths = z13[:30] + [first] + z13[30:100] + [second] + z13[100:] + [third]
    real = mosaic_mod._tile_meta

    def slow_first(path, **kw):
        if path == first:
            time.sleep(0.4)  # the earliest failure is the slowest to arrive
        return real(path, **kw)

    monkeypatch.setattr(mosaic_mod, "_tile_meta", slow_first)
    serial = _raised(paths, workers=1)
    assert "bad_a.tif" in str(serial)
    for _ in range(3):
        err = _raised(paths, workers=16)
        assert type(err) is type(serial) and str(err) == str(serial)


def test_a_failure_stops_the_scan(tmp_path, members, monkeypatch):
    """After a failure no new member is opened (the in-flight ones finish), so a bad list does not scan on."""
    z13, _ = members
    (bad,) = _corrupt(tmp_path, ["bad.tif"])
    paths = [bad] + z13
    seen = []
    real = mosaic_mod._tile_meta

    def counting(path, **kw):
        seen.append(path)
        if path != bad:
            time.sleep(
                0.1
            )  # the bad member fails at once, while the others are still in flight
        return real(path, **kw)

    monkeypatch.setattr(mosaic_mod, "_tile_meta", counting)
    _raised(paths, workers=4)
    assert len(seen) <= 4, len(
        seen
    )  # the bad one and the three opens already under way


def test_a_mint_error_after_the_scan_is_the_serial_one(tmp_path, members):
    """A member with no CRS among members that have one is refused by the grid rule, not the scan."""
    z13, _ = members
    nocrs = tmp_path / "nocrs.tif"
    with open_raster(
        str(nocrs),
        "w",
        driver="GTiff",
        width=SIZE,
        height=SIZE,
        count=1,
        dtype="float32",
        transform=from_origin(744000.0, 4440000.0, RES, RES),
    ) as ds:
        ds.write(np.zeros((SIZE, SIZE), "float32"), 1)
    paths = z13[:50] + [str(nocrs)]
    serial, parallel = _raised(paths, workers=1), _raised(paths, workers=8)
    assert str(parallel) == str(serial) and "Fix:" in str(parallel)


# ---------------------------------------------------------------------------
# 3. The pool is bounded, and its size is a setting
# ---------------------------------------------------------------------------


class _Gauge:
    """Wraps ``_tile_meta`` to record how many calls run at once."""

    def __init__(self, real, nap=0.02):
        self.real, self.nap = real, nap
        self.lock = threading.Lock()
        self.now = self.peak = self.calls = 0
        self.threads = set()

    def __call__(self, *args, **kwargs):
        with self.lock:
            self.now += 1
            self.calls += 1
            self.peak = max(self.peak, self.now)
            self.threads.add(threading.get_ident())
        try:
            time.sleep(self.nap)
            return self.real(*args, **kwargs)
        finally:
            with self.lock:
                self.now -= 1


@pytest.mark.parametrize("workers", [1, 3, 8])
def test_no_more_than_workers_opens_run_at_once(members, monkeypatch, workers):
    z13, _ = members
    gauge = _Gauge(mosaic_mod._tile_meta)
    monkeypatch.setattr(mosaic_mod, "_tile_meta", gauge)
    mint_vrt(z13[:60], workers=workers)
    assert gauge.calls == 60
    assert gauge.peak <= workers
    if workers > 1:
        assert gauge.peak > 1  # the pool is used (each open naps, so they overlap)
    else:
        assert gauge.threads == {threading.get_ident()}  # serial: the calling thread


def test_warped_member_writes_are_bounded_too(members, monkeypatch):
    z13, z14 = members
    paths = _interleave(z13[:60], z14[:30])
    gauge = _Gauge(mosaic_mod._write_warped)
    monkeypatch.setattr(mosaic_mod, "_write_warped", gauge)
    mint_vrt(paths, workers=4)
    assert gauge.calls == 30  # the zone-14 members: the others need no warp
    assert 1 < gauge.peak <= 4


def test_the_default_is_bounded_by_the_cpus_and_a_cap(monkeypatch):
    monkeypatch.delenv(mosaic_mod.WORKERS_ENV, raising=False)
    n = mosaic_mod._worker_count(None)
    assert 1 <= n <= mosaic_mod._WORKERS_DEFAULT_CAP
    monkeypatch.setattr(mosaic_mod, "_cpus", lambda: 1000)
    assert mosaic_mod._worker_count(None) == mosaic_mod._WORKERS_DEFAULT_CAP
    monkeypatch.setattr(mosaic_mod, "_cpus", lambda: 2)
    assert mosaic_mod._worker_count(None) == 2 * mosaic_mod._WORKERS_PER_CPU


def test_the_environment_sets_the_size_and_the_call_overrides_it(members, monkeypatch):
    z13, _ = members
    monkeypatch.setenv(mosaic_mod.WORKERS_ENV, "2")
    gauge = _Gauge(mosaic_mod._tile_meta)
    monkeypatch.setattr(mosaic_mod, "_tile_meta", gauge)
    mint_vrt(z13[:40])
    assert gauge.peak == 2
    gauge = _Gauge(gauge.real)
    monkeypatch.setattr(mosaic_mod, "_tile_meta", gauge)
    mint_vrt(z13[:40], workers=5)
    assert 2 < gauge.peak <= 5


@pytest.mark.parametrize("bad", [0, -1, 129, 2.5, "x", True])
def test_a_bad_worker_count_is_refused_with_a_fix(members, bad):
    z13, _ = members
    err = _raised(z13[:3], workers=bad)
    assert isinstance(err, ValueError) and "Fix:" in str(err)


def test_a_bad_environment_value_is_refused_with_a_fix(members, monkeypatch):
    z13, _ = members
    monkeypatch.setenv(mosaic_mod.WORKERS_ENV, "many")
    err = _raised(z13[:3])
    assert "Fix:" in str(err) and mosaic_mod.WORKERS_ENV in str(err)


def test_one_member_or_one_worker_never_starts_a_pool(members, monkeypatch):
    z13, _ = members

    def no_pool(*a, **k):
        raise AssertionError("a pool was started")

    monkeypatch.setattr(mosaic_mod, "ThreadPoolExecutor", no_pool)
    assert mint_vrt(z13[:1], workers=8)
    assert mint_vrt(z13[:5], workers=1)


# ---------------------------------------------------------------------------
# 4. A worker opens as the call would have
# ---------------------------------------------------------------------------


def test_a_worker_sees_the_remote_path_switch_of_the_call(members, monkeypatch):
    z13, _ = members
    seen = []
    real = mosaic_mod._tile_meta

    def probe(path, **kw):
        seen.append(_gdal_policy.remote_paths_allowed())
        return real(path, **kw)

    monkeypatch.setattr(mosaic_mod, "_tile_meta", probe)
    for allowed in (True, False):
        seen.clear()
        with _gdal_policy.carried(allowed):
            mint_vrt(z13[:30], workers=6)
        assert seen == [allowed] * 30


def test_a_worker_runs_in_the_rasterio_env_of_the_call(members, monkeypatch):
    from rasterio.env import getenv, hasenv

    z13, _ = members
    seen = []
    real = mosaic_mod._tile_meta

    def probe(path, **kw):
        seen.append(getenv().get("GBX_PROBE_OPTION") if hasenv() else None)
        return real(path, **kw)

    monkeypatch.setattr(mosaic_mod, "_tile_meta", probe)
    with rasterio.Env(GBX_PROBE_OPTION="kept"):
        mint_vrt(z13[:30], workers=6)
    assert seen == ["kept"] * 30
    seen.clear()
    mint_vrt(z13[:30], workers=6)
    assert seen == [None] * 30  # no Env in the call, none in a worker


def test_no_thread_is_left_running(members):
    z13, _ = members
    before = {t.name for t in threading.enumerate()}
    mint_vrt(z13[:40], workers=8)
    after = {t.name for t in threading.enumerate() if t.name.startswith("gbx-mint")}
    assert not (after - before)


# ---------------------------------------------------------------------------
# 5. An unreadable member: a Fix naming it, the first in order, on every path
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("workers", [1, 8])
def test_an_unreadable_member_raises_a_fix_naming_it(tmp_path, members, workers):
    from rasterio.errors import RasterioIOError

    z13, _ = members
    bad = _corrupt(tmp_path, ["cut_short.tif"])[0]
    err = _raised(z13[:40] + [bad] + z13[40:60], workers=workers)
    assert isinstance(
        err, RasterioIOError
    )  # still an OSError for callers that catch it
    text = str(err)
    assert f"the member {bad}" in text
    assert "Fix: re-write or remove this member; it may be cut short" in text


def test_a_cut_short_tiff_is_a_fix_too(tmp_path, members):
    z13, _ = members
    whole = open(z13[0], "rb").read()
    cut = tmp_path / "cut.tif"
    cut.write_bytes(whole[: len(whole) // 3])
    serial = _raised([z13[1], str(cut)], workers=1)
    parallel = _raised([z13[1], str(cut)], workers=4)
    assert "Fix:" in str(serial) and str(serial) == str(parallel)


def test_the_first_unreadable_member_in_order_is_named(tmp_path, members, monkeypatch):
    z13, _ = members
    first, second = _corrupt(tmp_path, ["first_bad.tif", "second_bad.tif"])
    paths = z13[:20] + [first] + z13[20:80] + [second]
    real = mosaic_mod._tile_meta

    def slow_first(path, **kw):
        if path == first:
            time.sleep(0.3)
        return real(path, **kw)

    monkeypatch.setattr(mosaic_mod, "_tile_meta", slow_first)
    for w in (1, 16):
        err = _raised(paths, workers=w)
        assert "first_bad.tif" in str(err) and "second_bad.tif" not in str(err)


# ---------------------------------------------------------------------------
# 6. The pool is used where it helps
# ---------------------------------------------------------------------------


@pytest.fixture
def clean_env(monkeypatch):
    monkeypatch.delenv(mosaic_mod.WORKERS_ENV, raising=False)
    monkeypatch.setattr(mosaic_mod, "_cpus", lambda: 4)  # default pool: 16


def test_a_few_local_files_are_read_serially_by_default(clean_env):
    local = [
        f"/tmp/gbx_local/t{i}.tif" for i in range(mosaic_mod._POOL_MIN_MEMBERS - 1)
    ]
    assert mosaic_mod._scan_workers(None, local) == 1


def test_many_local_files_use_the_pool_by_default(clean_env):
    local = [f"/tmp/gbx_local/t{i}.tif" for i in range(mosaic_mod._POOL_MIN_MEMBERS)]
    assert mosaic_mod._scan_workers(None, local) == 16


@pytest.mark.parametrize(
    "path",
    [
        "/Volumes/c/s/v/a.tif",
        "/dbfs/mnt/a.tif",
        "/vsis3/bucket/a.tif",
        "/vsicurl/https://h/a.tif",
        "dbfs:/Volumes/c/s/v/a.tif",
        "s3://bucket/a.tif",
        "abfss://c@a.dfs.core.windows.net/a.tif",
    ],
)
def test_a_waiting_path_uses_the_pool_whatever_the_count(clean_env, path):
    assert mosaic_mod._scan_workers(None, [path]) == 16
    assert mosaic_mod._scan_workers(None, ["/tmp/a.tif", path]) == 16


@pytest.mark.parametrize(
    "name", ["a.nc", "a.NC4", "a.cdf", "a.h5", "a.hdf5", "a.he5", "a.hdf", "a.H5"]
)
def test_a_netcdf_or_hdf_member_is_read_one_by_one(clean_env, monkeypatch, name):
    # GDAL's netCDF and HDF5 drivers crash when two threads of a process are in them at once
    many = [f"/Volumes/c/s/v/t{i}.tif" for i in range(mosaic_mod._POOL_MIN_MEMBERS)]
    assert mosaic_mod._scan_workers(None, many + [f"/Volumes/c/s/v/{name}"]) == 1
    assert mosaic_mod._scan_workers(8, [f"/tmp/{name}"]) == 1
    monkeypatch.setenv(mosaic_mod.WORKERS_ENV, "5")
    assert mosaic_mod._scan_workers(None, [f"/tmp/{name}"]) == 1


def test_a_setting_is_used_as_given(clean_env, monkeypatch):
    assert mosaic_mod._scan_workers(8, ["/tmp/a.tif"]) == 8
    assert mosaic_mod._scan_workers(1, ["/Volumes/c/s/v/a.tif"]) == 1
    monkeypatch.setenv(mosaic_mod.WORKERS_ENV, "5")
    assert mosaic_mod._scan_workers(None, ["/tmp/a.tif"]) == 5
    assert mosaic_mod._scan_workers(2, ["/tmp/a.tif"]) == 2


def test_a_default_call_over_a_few_local_files_starts_no_pool(
    members, monkeypatch, clean_env
):
    z13, _ = members

    def no_pool(*a, **k):
        raise AssertionError("a pool was started")

    monkeypatch.setattr(mosaic_mod, "ThreadPoolExecutor", no_pool)
    assert mint_vrt(z13[:20])


def test_a_default_call_over_many_local_files_starts_the_pool(
    members, monkeypatch, clean_env
):
    z13, z14 = members
    gauge = _Gauge(mosaic_mod._tile_meta, nap=0.005)
    monkeypatch.setattr(mosaic_mod, "_tile_meta", gauge)
    paths = (z13 + z14)[: mosaic_mod._POOL_MIN_MEMBERS + 4]
    assert len(paths) >= mosaic_mod._POOL_MIN_MEMBERS
    mint_vrt(paths, crs="EPSG:32613")
    assert 1 < gauge.peak <= 16
