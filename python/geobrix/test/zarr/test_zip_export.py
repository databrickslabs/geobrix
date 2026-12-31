"""Zip snapshots: stored entries, canonical keys, root documents, streaming with no seek, Zip64, cleanup."""

import io
import os
import zipfile

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import (  # noqa: E402
    _zip,
    gbx_zarr_export,
    gbx_zarr_pyramid,
)


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


class NoSeek(io.RawIOBase):
    def __init__(self, f):
        self.f = f

    def writable(self):
        return True

    def write(self, b):
        return self.f.write(b)

    def seekable(self):
        return False

    def tell(self):
        raise OSError("no tell")


def test_zip_of_a_pyramid_reads_with_zipstore_and_gdal(spark_delta, tmp_path):
    from osgeo import gdal

    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta, str(H.era5_box_store(tmp_path / "s.zarr", hours=2)), pyr
    )
    out = str(tmp_path / "snap.zip")
    got = gbx_zarr_export(spark_delta, pyr, out, method="zip")
    with zipfile.ZipFile(out) as z:
        assert all(i.compress_type == zipfile.ZIP_STORED for i in z.infolist())
        names = z.namelist()
        assert "zarr.json" in names and "3/mean_sea_level_pressure/zarr.json" in names
        assert names[-1] == "zarr.json"  # the root document last
    g = zarr.open_group(zarr.storage.ZipStore(out, mode="r"), mode="r")
    assert g["3/mean_sea_level_pressure"].shape[0] == 2 and got["entries"] == len(names)
    # GDAL reads the snapshot as it reads the pyramid itself (overviews from the coarser levels)
    ours, theirs = (
        gdal.Open(f'ZARR:"{p}":/3/mean_sea_level_pressure')
        for p in (f"/vsizip/{out}", pyr)
    )
    assert ours is not None and theirs is not None
    assert (
        ours.GetRasterBand(1).GetOverviewCount()
        == theirs.GetRasterBand(1).GetOverviewCount()
        >= 1
    )
    np.testing.assert_array_equal(
        ours.GetRasterBand(1).ReadAsArray(), theirs.GetRasterBand(1).ReadAsArray()
    )


def _files(root):
    return {
        os.path.relpath(os.path.join(d, n), root)
        .replace(os.sep, "/"): open(os.path.join(d, n), "rb")
        .read()
        for d, _, ns in os.walk(root)
        for n in ns
    }


def test_zip_of_a_managed_table_pinned_to_a_version(spark_delta, drop, tmp_path):
    table, _, version = H.managed_cube(spark_delta, drop, tmp_path, hours=2)
    H.append_hours(spark_delta, table, hours=1)
    out = str(tmp_path / "snap.zip")
    gbx_zarr_export(spark_delta, table, out, method="zip", version_as_of=version)
    g = zarr.open_group(zarr.storage.ZipStore(out, mode="r"), mode="r")
    assert g["mean_sea_level_pressure"].shape[0] == 2
    assert "proj:code" in g["mean_sea_level_pressure"].attrs  # GeoZarr as in a copy
    # the objects are those of the pinned version: the zip equals a copy at that version, which is not the latest
    pinned, latest = tmp_path / "pinned", tmp_path / "latest"
    gbx_zarr_export(spark_delta, table, str(pinned), version_as_of=version)
    gbx_zarr_export(spark_delta, table, str(latest))
    with zipfile.ZipFile(out) as z:
        zipped = {n: z.read(n) for n in z.namelist()}
    assert zipped == _files(pinned) and zipped != _files(latest)


def test_write_zip_streams_with_no_seek(tmp_path):
    path = tmp_path / "s.zip"
    with open(path, "wb") as raw:
        n, size = _zip.write_zip(
            NoSeek(raw),
            [("a/zarr.json", lambda: b"{}"), ("a/c/0", lambda: b"x" * 1000)],
        )
    assert (
        n == 2 and size == 1002 and zipfile.ZipFile(path).read("a/c/0") == b"x" * 1000
    )


def test_write_zip_to_a_path_never_seeks(tmp_path):
    path = tmp_path / "s.zip"
    n, _ = _zip.write_zip(
        str(path),
        [
            ("a", lambda: b"1"),
            ("b", _zip.Streamed(3, lambda: iter([b"2", b"3", b"4"]))),
        ],
    )
    with zipfile.ZipFile(path) as z:
        assert n == 2 and z.read("b") == b"234"
        assert all(
            i.flag_bits & 0x08 for i in z.infolist()
        )  # data descriptors: the sizes follow the data


class SparseSink(io.RawIOBase):
    """A stream that cannot seek, over a file: an all-zero part becomes a hole, so a huge zip of zeros writes almost nothing."""

    def __init__(self, f):
        super().__init__()
        self.f = f

    def writable(self):
        return True

    def seekable(self):
        return False

    def tell(self):
        raise OSError("no tell")

    def write(self, b):
        n = len(b)
        if bytes(b).count(0) == n:
            self.f.seek(n, 1)
        else:
            self.f.write(b)
        return n

    def finish(self):
        self.f.truncate(self.f.tell())  # a hole at the end still counts toward the size
        self.f.close()


def _sparse_file(path, size):
    with open(path, "wb") as f:  # no real bytes on disk
        f.truncate(size)
    return str(path)


def _write_sparse(path, entries):
    sink = SparseSink(open(path, "wb"))
    try:
        return _zip.write_zip(sink, entries)
    finally:
        sink.finish()


def _gdal_size(path, name):
    from osgeo import gdal

    st = gdal.VSIStatL(f"/vsizip/{path}/{name}")
    return None if st is None else st.size


def _gdal_read(path, name, n):
    from osgeo import gdal

    f = gdal.VSIFOpenL(f"/vsizip/{path}/{name}", "rb")
    try:
        return gdal.VSIFReadL(1, n, f)
    finally:
        gdal.VSIFCloseL(f)


def test_zip64_at_the_boundary(tmp_path):
    """Just over 4 GiB, then a small entry at an offset past 4 GiB: written to a sparse sink, read back by zipfile and GDAL."""
    pytest.importorskip("osgeo")
    big = _sparse_file(tmp_path / "big.bin", _zip.ZIP64_LIMIT + 10)
    path = tmp_path / "z.zip"
    _write_sparse(path, [("big", big), ("small", lambda: b"ok")])
    with zipfile.ZipFile(path) as z:
        assert (
            z.getinfo("big").file_size == _zip.ZIP64_LIMIT + 10
            and z.read("small") == b"ok"
        )
        assert z.getinfo("small").header_offset > _zip.ZIP64_LIMIT
    assert (
        _gdal_size(path, "big") == _zip.ZIP64_LIMIT + 10
        and _gdal_read(path, "small", 2) == b"ok"
    )
    assert os.stat(path).st_blocks * 512 < 64 << 20  # almost nothing was written


def test_zip64_between_two_and_four_gib(tmp_path):
    """Between the stdlib's 2 GiB limit and 4 GiB a stored entry needs Zip64 however the size was estimated."""
    pytest.importorskip("osgeo")
    size = 5 << 29  # 2.5 GiB
    part = bytes(8 << 20)
    entries = [
        ("file", _sparse_file(tmp_path / "f.bin", size)),
        (
            "short_estimate",
            _zip.Streamed(10, lambda: iter([part] * (size // len(part)))),
        ),
        ("small", lambda: b"ok"),
    ]
    path = tmp_path / "z.zip"
    assert _write_sparse(path, entries) == (3, 2 * size + 2)
    with zipfile.ZipFile(path) as z:
        assert (
            z.getinfo("file").file_size == size
            and z.getinfo("short_estimate").file_size == size
        )
        assert z.read("small") == b"ok"
    assert (
        _gdal_size(path, "short_estimate") == size
        and _gdal_read(path, "small", 2) == b"ok"
    )


def test_a_streamed_entry_with_a_3_gib_estimate_is_zip64_in_a_real_file(tmp_path):
    """Cheap end to end over a real file: one entry that says 3 GiB and holds 5 bytes, read by zipfile and GDAL.

    It pins the 3 GiB estimate only (between the stdlib's 2 GiB limit and 4 GiB); the size bands are
    ``test_zip64_between_two_and_four_gib``."""
    pytest.importorskip("osgeo")
    path = tmp_path / "z.zip"
    _zip.write_zip(
        str(path),
        [("s", _zip.Streamed(3 << 30, lambda: iter([b"hello"]))), ("t", lambda: b"x")],
    )
    with zipfile.ZipFile(path) as z:
        assert z.read("s") == b"hello" and z.read("t") == b"x"
    assert _gdal_read(path, "s", 5) == b"hello"


def test_write_zip_never_opens_an_existing_file(tmp_path):
    path = tmp_path / "there.zip"
    path.write_bytes(b"mine")
    with pytest.raises(FileExistsError):
        _zip.write_zip(str(path), [("a", lambda: b"1")])
    assert path.read_bytes() == b"mine"


def test_a_failure_removes_the_partial_file(spark_delta, tmp_path, monkeypatch):
    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    monkeypatch.setattr(
        _zip, "_read_path", lambda *a: (_ for _ in ()).throw(OSError("gone"))
    )
    with pytest.raises(OSError, match="gone"):
        gbx_zarr_export(spark_delta, pyr, str(tmp_path / "x.zip"), method="zip")
    assert not os.path.exists(tmp_path / "x.zip")


@pytest.mark.parametrize(
    "to, kw, match",
    [
        ("snap.tar", {}, "end in .zip"),
        ("exists.zip", {}, "exists"),
        ("snap.zip", {"method": "copy"}, "copy of a path"),
    ],
)
def test_zip_refusals(spark_delta, tmp_path, to, kw, match):
    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    (tmp_path / "exists.zip").write_bytes(b"")
    with pytest.raises(ValueError, match=match):
        gbx_zarr_export(spark_delta, pyr, str(tmp_path / to), **{"method": "zip", **kw})


def test_v2_source_with_geozarr_true_is_refused(spark_delta, drop, tmp_path):
    table = H.registered_v2_table(
        spark_delta, drop, tmp_path
    )  # as test_export's registered_v2 scenario
    with pytest.raises(ValueError, match="v2.*geozarr"):
        gbx_zarr_export(
            spark_delta, table, str(tmp_path / "s.zip"), method="zip", geozarr=True
        )


@pytest.mark.parametrize("kind", ["managed", "registered_v2"])
@pytest.mark.parametrize("inline", [None, 1])
def test_a_zip_holds_what_a_copy_holds(
    spark_delta, drop, tmp_path, monkeypatch, kind, inline
):
    """Shards copied as bytes, assembled from chunk rows, tombstones left out: the zip's entries are the copy's files."""
    from test.zarr.test_export import _scenario

    if inline is not None:  # every object takes the part-by-part path
        monkeypatch.setattr(_zip, "INLINE", inline)
    table, _ = _scenario(spark_delta, drop, tmp_path, kind)
    copy = tmp_path / "copy"
    gbx_zarr_export(spark_delta, table, str(copy))
    out = str(tmp_path / "snap.zip")
    got = gbx_zarr_export(spark_delta, table, out, method="zip")
    with zipfile.ZipFile(out) as z:
        zipped = {n: z.read(n) for n in z.namelist()}
        assert z.namelist()[-1] in ("zarr.json", ".zgroup") and len(
            z.namelist()
        ) == len(set(z.namelist()))
    assert zipped == _files(copy)
    seconds = got.pop("seconds")
    assert got == {
        "path": out,
        "entries": len(zipped),
        "bytes": sum(map(len, zipped.values())),
    }
    assert {"open_s", "list_s", "read_wait_s", "write_s", "total_s"} <= set(seconds)


def test_a_zip_that_cannot_be_removed_after_a_failure_says_so(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr.errors import ZarrError

    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    out = str(tmp_path / "x.zip")
    real = os.unlink

    def stuck(p, *a, **k):
        if str(p) == out:
            raise PermissionError("busy")
        return real(p, *a, **k)

    monkeypatch.setattr(
        _zip, "_read_path", lambda *a: (_ for _ in ()).throw(OSError("gone"))
    )
    monkeypatch.setattr(os, "unlink", stuck)
    with pytest.raises(ZarrError, match="could not be removed") as e:
        gbx_zarr_export(spark_delta, pyr, out, method="zip")
    assert (
        out in e.value.fix
        and "Fix:" in str(e.value)
        and isinstance(e.value.__cause__, OSError)
    )
    monkeypatch.undo()
    assert zipfile.is_zipfile(
        out
    )  # the truncated zip is still there, which is why it must be said
    os.unlink(out)


def test_a_file_that_appears_after_the_check_is_not_clobbered_or_removed(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _export

    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    out = tmp_path / "x.zip"
    out.write_bytes(b"theirs")
    monkeypatch.setattr(
        _export, "_check_zip_target", lambda *a: None
    )  # the check passed a moment ago
    with pytest.raises(ValueError, match="exists"):
        gbx_zarr_export(spark_delta, pyr, str(out), method="zip")
    assert out.read_bytes() == b"theirs"


def test_a_zip_inside_the_store_it_snapshots_is_refused(spark_delta, tmp_path):
    pyr = tmp_path / "p.zarr"
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        str(pyr),
        tms="native",
    )
    for inside in (pyr / "snap.zip", pyr / "3" / "snap.zip"):
        with pytest.raises(ValueError, match="lies inside the store.*Fix:"):
            gbx_zarr_export(spark_delta, str(pyr), str(inside), method="zip")
        assert not inside.exists()


def test_a_zip_inside_the_store_is_refused_in_the_dbfs_spelling(spark_delta):
    """``/dbfs/Volumes/...`` is the same file as ``/Volumes/...``: the self-listing check sees through it."""
    import shutil
    import uuid

    base = f"/Volumes/_gbx_zip_self_{uuid.uuid4().hex[:8]}"
    try:
        os.makedirs(base)
    except OSError:
        pytest.skip("/Volumes is not writable here")
    try:
        pyr = f"{base}/p.zarr"
        gbx_zarr_pyramid(
            spark_delta,
            str(H.era5_box_store(f"{base}/s.zarr", hours=1)),
            pyr,
            tms="native",
        )
        inside = f"/dbfs{pyr}/snap.zip"
        with pytest.raises(ValueError, match="lies inside the store.*Fix:"):
            gbx_zarr_export(spark_delta, pyr, inside, method="zip")
        assert not os.path.exists(f"{pyr}/snap.zip")
    finally:
        shutil.rmtree(base, ignore_errors=True)


def test_write_zip_takes_a_stream_with_no_seekable_method(tmp_path):
    """A sink that only writes (no ``seekable``, no ``tell``) is a stream that cannot seek."""

    class WriteOnly:
        def __init__(self, f):
            self.f = f

        def write(self, b):
            return self.f.write(b)

        def flush(self):
            self.f.flush()

    path = tmp_path / "w.zip"
    with open(path, "wb") as raw:
        n, _ = _zip.write_zip(WriteOnly(raw), [("a", lambda: b"1")])
    assert n == 1 and zipfile.ZipFile(path).read("a") == b"1"


# --- the read path: sizes, opens and reads on the pool, bytes held by size, double-buffered large objects ------------------


def _files_dir(tmp_path, sizes):
    """A folder of files of the given sizes (distinct bytes), as ``[(name, path)]``."""
    folder = tmp_path / "objs"
    folder.mkdir()
    out = []
    for i, n in enumerate(sizes):
        p = folder / f"o{i:03d}"
        p.write_bytes(bytes([i % 251]) * n)
        out.append((f"a/c/{i}", str(p)))
    return out


def test_a_local_files_size_check_and_read_run_in_the_pool(tmp_path, monkeypatch):
    """No stat in the thread that feeds the pool, and the stats of the files are in flight together: eight meet at a
    barrier that only opens when they do (24 files, so every group of eight is whole), with no clock.
    """
    import threading

    named = _files_dir(tmp_path, [1000] * 24)
    seen = []
    real_fstat, real_stat = os.fstat, os.stat
    meet = threading.Barrier(8, timeout=10)

    def fstat(fd):
        seen.append(threading.current_thread() is threading.main_thread())
        meet.wait()
        return real_fstat(fd)

    def stat(*a, **k):
        seen.append(threading.current_thread() is threading.main_thread())
        return real_stat(*a, **k)

    monkeypatch.setattr(os, "fstat", fstat)
    monkeypatch.setattr(os, "stat", stat)
    entries = [(n, _zip.local_entry(p)) for n, p in named]
    assert not seen  # making an entry looks at nothing
    out = io.BytesIO()
    n, _ = _zip.write_zip(NoSeek(out), entries)
    assert (
        n == 24 and len(seen) >= 24 and not any(seen)
    )  # every stat ran on a pool thread, 8 at a time


def test_reads_overlap_under_the_smallest_budget(monkeypatch):
    """Serverless's budget is 64 MiB: the entry floor still lets four reads meet at a barrier (no clock)."""
    import threading

    from databricks.labs.gbx.zarr import _read

    monkeypatch.setattr(_read, "_budget_bytes", lambda: 64 << 20)
    meet = threading.Barrier(_zip.MIN_AHEAD, timeout=10)

    def make(i):
        def read():
            meet.wait()  # opens only when MIN_AHEAD reads are in flight at once
            return bytes([i]) * 10

        return (f"k/{i}", read)

    n, _ = _zip.write_zip(NoSeek(io.BytesIO()), [make(i) for i in range(32)])
    assert n == 32


def test_bytes_held_follow_the_real_sizes_and_never_deadlock(monkeypatch):
    """Sized entries are held by their size against half the budget; one bigger than that goes through alone."""
    import threading
    import time

    from databricks.labs.gbx.zarr import _read

    monkeypatch.setattr(_read, "_budget_bytes", lambda: 8 << 20)  # half is 4 MiB
    lock, state = threading.Lock(), {"now": 0, "max": 0}

    def sized(i, size):
        def read():
            with lock:
                state["now"] += size
                state["max"] = max(state["max"], state["now"])
            time.sleep(0.02)
            with lock:
                state["now"] -= size
            return bytes([i % 251]) * 16

        return (f"k/{i}", _zip.Sized(size, read))

    sizes = [1 << 20] * 20 + [6 << 20] + [1 << 20] * 6
    n, _ = _zip.write_zip(
        NoSeek(io.BytesIO()), [sized(i, s) for i, s in enumerate(sizes)]
    )
    assert n == len(sizes)
    assert (
        state["max"] <= 6 << 20
    )  # the 6 MiB entry alone, else at most 4 MiB at a time


def test_a_large_streamed_object_reads_while_the_previous_part_is_written():
    """The second part is being read while the first is written: the sink waits for the reader's event (serial code
    never sets it during the write, and the wait times out)."""
    import threading

    read_second = threading.Event()
    saw = []

    class Sink(NoSeek):
        def write(self, b):
            if len(b) == 100 and not saw:  # the first part
                saw.append(read_second.wait(5))
            return len(b)

    def parts():
        yield b"x" * 100
        read_second.set()  # runs on the reader thread, while the first part is being written
        yield b"x" * 100

    _zip.write_zip(Sink(io.BytesIO()), [("big", _zip.Streamed(200, parts))])
    assert saw == [True]


def test_an_error_in_a_streamed_part_reaches_the_caller_and_nothing_hangs():
    def parts():
        yield b"a"
        raise OSError("gone mid-object")

    with pytest.raises(OSError, match="gone mid-object"):
        _zip.write_zip(
            NoSeek(io.BytesIO()),
            [("big", _zip.Streamed(10, parts)), ("t", lambda: b"x")],
        )


@pytest.mark.parametrize("inline", [None, 600])
def test_the_zip_bytes_do_not_depend_on_how_it_is_read(tmp_path, monkeypatch, inline):
    """The same entries give the same bytes on 1 thread and on 32, and the bytes of a plain serial writer."""
    if inline is not None:  # the 1,000 and 5,000 byte files become part-by-part entries
        monkeypatch.setattr(_zip, "INLINE", inline)
    named = _files_dir(tmp_path, [10, 1000, 300, 5000, 0, 599, 601, 42] * 3)

    def make(threads):
        out = io.BytesIO()
        entries = [(n, _zip.local_entry(p)) for n, p in named]
        _zip.write_zip(NoSeek(out), entries, threads=threads)
        return out.getvalue()

    ref = io.BytesIO()
    with zipfile.ZipFile(
        _zip._Sequential(ref), "w", compression=zipfile.ZIP_STORED, allowZip64=True
    ) as z:
        for n, p in named:
            data = open(p, "rb").read()
            _zip._put(z, n, (data,), len(data) > _zip.INLINE)
    assert make(1) == make(32) == make(4) == ref.getvalue()


def test_a_zip_to_a_dbfs_or_remote_target_says_where_a_snapshot_goes(
    spark_delta, tmp_path
):
    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    for to in ("/dbfs/FileStore/x.zip", "s3://bucket/x.zip"):
        with pytest.raises(ValueError, match=r"Volume.*Fix:|Fix:.*Volume"):
            gbx_zarr_export(spark_delta, pyr, to, method="zip")


def test_the_zip_bytes_of_every_kind_of_entry_do_not_depend_on_how_it_is_read(
    tmp_path, monkeypatch
):
    """A path, a plain callable, a Sized and a Streamed, large and small, in one zip: the same bytes on 1, 4 and 32
    threads and from a plain serial writer."""
    monkeypatch.setattr(_zip, "INLINE", 600)
    named = _files_dir(tmp_path, [10, 1000, 300, 5000, 0, 599, 601])
    blob = bytes(range(256)) * 9

    def entries():
        out = [(n, _zip.local_entry(p)) for n, p in named]
        out += [("call/a", lambda: b"alpha"), ("call/b", lambda: blob[:500])]
        out += [
            ("sized/a", _zip.Sized(500, lambda: blob[:500])),
            ("sized/b", _zip.Sized(3, lambda: b"abc")),
        ]
        out += [
            ("str/a", _zip.Streamed(2304, lambda: iter([blob[:1000], blob[1000:]]))),
            ("str/b", _zip.Streamed(5, lambda: iter([b"12345"]))),
        ]
        return out

    def make(threads):
        out = io.BytesIO()
        _zip.write_zip(NoSeek(out), entries(), threads=threads)
        return out.getvalue()

    ref = io.BytesIO()
    with zipfile.ZipFile(
        _zip._Sequential(ref), "w", compression=zipfile.ZIP_STORED, allowZip64=True
    ) as z:
        for n, p in named:
            data = open(p, "rb").read()
            _zip._put(z, n, (data,), len(data) > _zip.INLINE)
        _zip._put(z, "call/a", (b"alpha",), False)
        _zip._put(z, "call/b", (blob[:500],), False)
        _zip._put(z, "sized/a", (blob[:500],), False)
        _zip._put(z, "sized/b", (b"abc",), False)
        _zip._put(z, "str/a", (blob[:1000], blob[1000:]), True)
        _zip._put(z, "str/b", (b"12345",), True)
    assert make(1) == make(4) == make(32) == ref.getvalue()


@pytest.mark.parametrize("kind", ["managed", "registered_v2"])
def test_a_table_zip_has_the_same_bytes_on_one_thread_and_many(
    spark_delta, drop, tmp_path, monkeypatch, kind
):
    """The table path (Sized entries read on the pool, Streamed ones part by part) is deterministic across threads."""
    from test.zarr.test_export import _scenario

    monkeypatch.setattr(
        _zip, "INLINE", 2000
    )  # some shards are Sized, the bigger ones Streamed
    table, _ = _scenario(spark_delta, drop, tmp_path, kind)
    outs = {}
    for threads in (1, 32):
        monkeypatch.setitem(_zip.write_zip.__kwdefaults__, "threads", threads)
        out = tmp_path / f"t{threads}.zip"
        gbx_zarr_export(spark_delta, table, str(out), method="zip")
        outs[threads] = out.read_bytes()
    assert outs[1] == outs[32]


def test_write_zip_to_a_path_fills_the_timings(tmp_path):
    t = {}
    _zip.write_zip(
        str(tmp_path / "t.zip"),
        [("a", lambda: b"1"), ("b", _zip.Streamed(1, lambda: iter([b"2"])))],
        timings=t,
    )
    assert {"read_wait_s", "write_s", "close_s"} <= set(t) and all(
        v >= 0 for v in t.values()
    )


def test_an_entry_is_freed_before_the_gate_releases_its_bytes(monkeypatch):
    """R2: once an entry is written and its bytes are released to the gate, nothing holds them (the Future is dropped)."""
    import weakref

    class Payload(bytearray):
        pass

    refs, alive_at_release = [], []

    def make(i):
        def read():
            b = Payload(b"x" * 64)
            refs.append(weakref.ref(b))
            return b

        return (f"k/{i}", _zip.Sized(64, read))

    real = _zip._ByteGate.release

    def release(self, n):
        alive_at_release.append(sum(r() is not None for r in refs))
        real(self, n)

    monkeypatch.setattr(_zip._ByteGate, "release", release)
    # serial, so that "alive" counts only the entry being released and those read ahead (none are before it)
    _zip.write_zip(NoSeek(io.BytesIO()), [make(i) for i in range(12)], threads=1)
    assert len(alive_at_release) == 12
    # the k-th release (k = 1..12) happens with its entry gone: at most the entries after it are still alive
    for k, alive in enumerate(alive_at_release, start=1):
        assert alive <= len(refs) - k, (k, alive, len(refs))


def test_a_table_entry_that_joins_its_parts_counts_twice_in_the_gate(
    spark_delta, drop, tmp_path, monkeypatch
):
    from test.zarr.test_export import _scenario

    from databricks.labs.gbx.zarr import _export

    monkeypatch.setattr(_zip, "INLINE", 1 << 30)  # every shard is a joined, Sized entry
    table, _ = _scenario(spark_delta, drop, tmp_path, "managed")
    props, src = _export._open_version(spark_delta, table, None)
    units = _export._version_units(spark_delta, table, props, src)
    sizes = {_export._entry_name(u["array"], u["key"]): u["size"] for u in units}
    stores = []
    try:
        entries = _export._table_entries(src, units, stores)
    finally:
        for st in stores:
            st.close()
    sized = [(n, r) for n, r in entries if isinstance(r, _zip.Sized)]
    assert sized and _export._JOIN_FACTOR == 2
    assert all(r.size == _export._JOIN_FACTOR * sizes[n] for n, r in sized)


def test_the_export_logs_its_phases_and_returns_them(spark_delta, tmp_path, caplog):
    import logging

    pyr = str(tmp_path / "p.zarr")
    gbx_zarr_pyramid(
        spark_delta,
        str(H.era5_box_store(tmp_path / "s.zarr", hours=1)),
        pyr,
        tms="native",
    )
    with caplog.at_level(logging.INFO, logger="databricks.labs.gbx.zarr._export"):
        got = gbx_zarr_export(spark_delta, pyr, str(tmp_path / "o.zip"), method="zip")
    assert {"open_s", "list_s", "read_wait_s", "write_s", "close_s", "total_s"} <= set(
        got["seconds"]
    )
    line = [r.getMessage() for r in caplog.records if "zip export" in r.getMessage()]
    assert line and all(
        w in line[0] for w in ("open", "list", "read wait", "write", "close", "total")
    )


def test_a_store_folder_that_cannot_be_read_fails_the_export_with_a_fix(
    tmp_path, monkeypatch
):
    """A snapshot that silently lacked a folder of chunks would be worse than no snapshot."""
    from databricks.labs.gbx.ds import _listing
    from databricks.labs.gbx.zarr import _export
    from databricks.labs.gbx.zarr.errors import ZarrError

    root = H.era5_box_store(tmp_path / "s.zarr", hours=1)
    real = os.scandir

    def scandir(path):
        if os.path.basename(path) == "mean_sea_level_pressure":
            raise PermissionError(13, "denied", path)
        return real(path)

    monkeypatch.setattr(_listing.os, "scandir", scandir)
    with pytest.raises(ZarrError, match="could not be listed") as e:
        list(_export._plain_entries(str(root)))
    assert "Fix:" in str(e.value) and e.value.fix
