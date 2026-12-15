import os
import tempfile

from pmtiles.reader import MmapSource, Reader
from pmtiles.tile import Compression, TileType, zxy_to_tileid

from databricks.labs.gbx.ds.tiles._header import build_header_info
from databricks.labs.gbx.ds.tiles.backend import PMTilesBackend
from databricks.labs.gbx.ds.tiles.grid import SlippyGrid

PNG = b"\x89PNG\r\n\x1a\n"


def test_pmtiles_backend_round_trip():
    g = SlippyGrid()
    tiles = [(6, 32, 21), (6, 33, 21)]
    # sorted-by-tileid stream of (tileid, bytes)
    payload = {t: PNG + bytes([i]) for i, t in enumerate(tiles)}
    stream = sorted(
        ((zxy_to_tileid(z, x, y), payload[(z, x, y)]) for (z, x, y) in tiles)
    )
    info = build_header_info(tiles, g, TileType.PNG, Compression.NONE, {"name": "t"})

    with tempfile.TemporaryDirectory() as d:
        out = os.path.join(d, "shard.pmtiles")
        PMTilesBackend().assemble(iter(stream), info, out)
        assert os.path.getsize(out) > 0
        with open(out, "rb") as f:
            r = Reader(MmapSource(f))
            assert r.get(6, 32, 21) == payload[(6, 32, 21)]
            assert r.get(6, 33, 21) == payload[(6, 33, 21)]
            assert r.header()["min_zoom"] == 6
            assert r.metadata()["name"] == "t"


# ---- streaming assembly: byte-compatible with the pmtiles Writer, no local staging ----
import errno  # noqa: E402

import pytest  # noqa: E402
from pmtiles.tile import tileid_to_zxy  # noqa: E402
from pmtiles.writer import Writer  # noqa: E402

from databricks.labs.gbx.ds.tiles import backend as backend_mod  # noqa: E402


def _stream(n_distinct=40, dups=True):
    """Ascending (tileid, bytes): distinct tiles, runs of an identical tile, a repeat apart from its first."""
    out = []
    tid = 0
    for i in range(n_distinct):
        tid += 1 + (i % 3 == 0)  # some gaps
        out.append((tid, PNG + (b"%05d" % i) * (3 + i % 7)))
    if dups:
        same = PNG + b"same" * 50
        for _ in range(5):  # a run of one identical tile
            tid += 1
            out.append((tid, same))
        tid += 4
        out.append((tid, same))  # the same bytes again, not adjacent
        tid += 1
        out.append((tid, PNG + b"tail"))
    return out


def _info(stream):
    tiles = [tileid_to_zxy(t) for t, _ in stream]
    return build_header_info(
        tiles, SlippyGrid(), TileType.PNG, Compression.NONE, {"name": "t", "n": 2}
    )


class _Clock:
    """A stand-in for the ``time`` module of ``gzip``: ``time()`` is ``start`` and advances ``step`` per call."""

    def __init__(self, start=0, step=0):
        self.now, self.step = start, step

    def time(self):
        self.now += self.step
        return self.now


def _reference(stream, info, path):
    """The pmtiles Writer's archive, its gzip clock held at 0 (our archives carry MTIME 0, not the wall clock)."""
    import gzip
    from unittest import mock

    with mock.patch.object(gzip, "time", _Clock()), open(path, "wb") as f:
        w = Writer(f)
        for tid, data in stream:
            w.write_tile(tid, data)
        w.finalize(info.header_dict(), info.metadata)


@pytest.mark.parametrize("dups", [False, True])
@pytest.mark.parametrize("form", ["factory", "list", "iterator"])
def test_streaming_assembly_is_byte_identical_to_the_pmtiles_writer(
    tmp_path, dups, form
):
    stream = _stream(dups=dups)
    info = _info(stream)
    ref, out = str(tmp_path / "ref.pmtiles"), str(tmp_path / "out.pmtiles")
    _reference(stream, info, ref)
    src = {
        "factory": lambda: iter(stream),
        "list": stream,
        "iterator": iter(stream),
    }[form]
    PMTilesBackend().assemble(src, info, out)
    assert open(out, "rb").read() == open(ref, "rb").read()
    assert not (tmp_path / ".gbx_scratch").exists() or not list(
        (tmp_path / ".gbx_scratch").iterdir()
    )


def _leafy_stream(n=30000):
    """Ascending tiles with gaps and uneven lengths: the directory does not compress, so the root spills into leaves."""
    import random

    rng = random.Random(7)
    out, tid = [], 0
    for i in range(n):
        tid += 1 + rng.randrange(40)
        out.append((tid, PNG + i.to_bytes(4, "big") * (1 + rng.randrange(9))))
    return out


def test_many_leaf_directories_are_byte_identical(tmp_path):
    stream = _leafy_stream()
    info = _info(stream[:50])
    ref, out = str(tmp_path / "ref.pmtiles"), str(tmp_path / "out.pmtiles")
    _reference(stream, info, ref)
    PMTilesBackend().assemble(lambda: iter(stream), info, out)
    assert open(out, "rb").read() == open(ref, "rb").read()


def test_an_archive_is_the_same_bytes_whatever_the_clock_says(tmp_path):
    """Two assemblies of the same tiles, seconds apart, are byte-identical (no wall-clock MTIME in any gzip member)."""
    import gzip
    from unittest import mock

    stream = (
        _leafy_stream()
    )  # the root spills into leaf directories: every kind of gzip member is written
    info = _info(stream[:50])
    a, b = str(tmp_path / "a.pmtiles"), str(tmp_path / "b.pmtiles")
    with mock.patch.object(gzip, "time", _Clock(start=1_700_000_000, step=1)):
        PMTilesBackend().assemble(lambda: iter(stream), info, a)
        PMTilesBackend().assemble(lambda: iter(stream), info, b)
    assert open(a, "rb").read() == open(b, "rb").read()

    from pmtiles.tile import deserialize_header

    data = open(a, "rb").read()
    h = deserialize_header(data[:127])
    assert h["leaf_directory_length"] > 0
    members = {
        "root": h["root_offset"],
        "metadata": h["metadata_offset"],
        "first leaf": h["leaf_directory_offset"],
    }
    for name, at in members.items():
        assert data[at : at + 2] == b"\x1f\x8b", name
        assert data[at + 4 : at + 8] == b"\x00\x00\x00\x00", f"{name} gzip MTIME is set"


def test_assembly_stages_nothing_on_a_tiny_local_disk(tmp_path, monkeypatch):
    """The local disk reports 1 KiB free and refuses every temp file; a 30 MiB archive is still written."""
    import shutil
    import tempfile

    local = tmp_path / "local"
    local.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(local))
    monkeypatch.setenv("GBX_LOCAL_TEMP_DIR", str(local))

    def refuse(*a, **k):
        raise AssertionError("a local temp file was created")

    for name in (
        "TemporaryFile",
        "NamedTemporaryFile",
        "SpooledTemporaryFile",
        "mkstemp",
        "mkdtemp",
    ):
        monkeypatch.setattr(tempfile, name, refuse)
    real = shutil.disk_usage

    def tiny_local(path):
        if str(path).startswith(str(local)):
            return shutil._ntuple_diskusage(1 << 20, (1 << 20) - 1024, 1024)
        return real(path)

    monkeypatch.setattr(shutil, "disk_usage", tiny_local)

    blob = bytes(range(256)) * 400  # 100 KB, distinct per tile through the id prefix
    stream = [(t, t.to_bytes(4, "big") + blob) for t in range(1, 301)]  # ~30 MB
    info = _info(stream[:10])
    dest = tmp_path / "dest"
    dest.mkdir()
    out = str(dest / "big.pmtiles")
    PMTilesBackend().assemble(lambda: iter(stream), info, out)
    assert os.path.getsize(out) > 30_000_000
    assert (
        list(local.iterdir()) == []
    )  # nothing, at any point, was left on the local disk
    with open(out, "rb") as f:
        r = Reader(MmapSource(f))
        z, x, y = tileid_to_zxy(300)
        assert r.get(z, x, y) == stream[-1][1]


def test_an_archive_that_does_not_fit_fails_with_a_fix_line_before_writing(
    tmp_path, monkeypatch
):
    stream = _stream()
    info = _info(stream)
    out = str(tmp_path / "x.pmtiles")
    monkeypatch.setattr(backend_mod, "_free_bytes", lambda path: 1024)
    with pytest.raises(backend_mod.ArchiveSpaceError) as e:
        PMTilesBackend().assemble(lambda: iter(stream), info, out)
    msg = str(e.value)
    assert "Fix:" in msg and "needs" in msg and out in msg and "free" in msg
    assert not os.path.exists(out)


def test_enospc_mid_write_is_reported_with_a_fix_line_and_leaves_no_file(
    tmp_path, monkeypatch
):
    stream = _stream()
    info = _info(stream)
    out = str(tmp_path / "x.pmtiles")
    real_open = open

    class Full:
        def __init__(self, f):
            self.f = f

        def __enter__(self):
            return self

        def __exit__(self, *a):
            self.f.close()

        def write(self, b):
            if len(b) > 200 and b.startswith(PNG):  # the first tile's bytes
                raise OSError(errno.ENOSPC, "No space left on device")
            return self.f.write(b)

    import builtins

    def fake_open(path, mode="r", *a, **k):
        f = real_open(path, mode, *a, **k)
        return Full(f) if path == out and "w" in mode else f

    monkeypatch.setattr(builtins, "open", fake_open)
    with pytest.raises(backend_mod.ArchiveSpaceError, match="Fix:"):
        PMTilesBackend().assemble(lambda: iter(stream), info, out)
    monkeypatch.undo()
    assert not os.path.exists(out)


def test_a_stream_that_changes_between_passes_is_refused(tmp_path):
    stream = _stream()
    info = _info(stream)
    calls = []

    def factory():
        calls.append(1)
        return iter(stream if len(calls) == 1 else stream[:-1])

    out = str(tmp_path / "x.pmtiles")
    with pytest.raises(RuntimeError, match="changed between passes"):
        PMTilesBackend().assemble(factory, info, out)
    assert not os.path.exists(out)
