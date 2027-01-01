"""lazrs 0.9.0 raises on damaged GPS-time data instead of killing the process.

lazrs 0.8.2 and earlier overflow the stack when the GPS-time data of a LAZ file is
damaged (a run of 0xFF bytes from erased flash or a failed copy): the process dies
with SIGSEGV, SIGBUS or SIGILL, and no ``except`` catches it (laz-rs-python#45).
lazrs 0.9.0 (the ``laz`` crate 0.14) caps the recursion and raises a ``LazrsError``.

Every decode here runs in a CHILD process and calls lazrs or laspy directly, with no
GeoBrix guard in front of it, so a regression shows up as a dead child (a negative
return code) and cannot take pytest down.
"""

import io
import os
import struct
import subprocess
import sys

import numpy as np
import pytest

from databricks.labs.gbx.ds import lidar as L


@pytest.fixture(autouse=True)
def _lazrs_0_9_is_installed():
    """These tests prove that lazrs survives damaged GPS-time data, so they fail,
    not skip, where lazrs is older than 0.9.0: a skip would go green on an
    environment that the lock failed to update. Set ``GBX_ALLOW_OLD_LAZRS=1`` only
    where an old lazrs is expected (the DCS image until it is relocked); it turns
    the failure into a skip."""
    if not L._lazrs_bounds_gps_recursion():
        if os.environ.get("GBX_ALLOW_OLD_LAZRS"):
            pytest.skip("lazrs before 0.9.0 is expected here (GBX_ALLOW_OLD_LAZRS)")
        pytest.fail("lazrs 0.9.0 or later is not installed; the floor is lazrs>=0.9.0")


_LAZRS_CHILD = r"""
import io, sys
import lazrs

path, record_path, parallel, n, item = (
    sys.argv[1], sys.argv[2], sys.argv[3] == "1", int(sys.argv[4]), int(sys.argv[5])
)
cls = lazrs.ParLasZipDecompressor if parallel else lazrs.LasZipDecompressor
try:
    d = cls(io.BytesIO(open(path, "rb").read()), open(record_path, "rb").read())
    d.decompress_many(bytearray(n * item))
    print("decoded")
except lazrs.LazrsError as e:
    print("LazrsError")
"""

_LASPY_CHILD = r"""
import sys
import laspy

path, backend = sys.argv[1], sys.argv[2]
try:
    with laspy.open(path, laz_backend=getattr(laspy.LazBackend, backend)) as r:
        rows = sum(len(c) for c in r.chunk_iterator(50000))
    print("decoded", rows)
except BaseException as e:  # a Python-level error (a Rust panic too): the process is alive
    print(type(e).__name__)
"""


def _run(code, *args):
    run = subprocess.run(
        [sys.executable, "-c", code, *map(str, args)],
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert run.returncode == 0, (
        f"the decoder killed its process (return code {run.returncode}; a negative "
        f"one is a signal, -11 = SIGSEGV): {run.stderr[-300:]}"
    )
    return run.stdout.strip()


def _section_with_ff(tmp_path, point_format, n=100, ff_bytes=4096):
    """The point data of a LAZ file (its first point stored raw, then ``ff_bytes``
    of 0xFF, and a chunk table to match) and its LASzip record, as two files.
    Built with lazrs's own compressor, so no laspy and no GeoBrix code is involved.
    """
    import lazrs

    vlr = lazrs.LazVlr.new_for_compression(point_format, 0)
    item = vlr.item_size()
    out = io.BytesIO()
    comp = lazrs.LasZipCompressor(out, vlr)
    comp.compress_many(bytes(item * n))
    comp.done()
    data = out.getvalue()
    at = struct.unpack_from("<q", data, 0)[0]
    body = data[8:at][:item] + b"\xff" * ff_bytes
    table = io.BytesIO()
    lazrs.write_chunk_table(table, [(n, len(body))], vlr)
    section = struct.pack("<q", 8 + len(body)) + body + table.getvalue()
    points, record = tmp_path / "points.bin", tmp_path / "record.bin"
    points.write_bytes(section)
    record.write_bytes(vlr.record_data())
    return str(points), str(record), item


@pytest.mark.parametrize("parallel", [False, True], ids=["sequential", "parallel"])
@pytest.mark.parametrize("point_format", [1, 3])
def test_a_4_kib_run_of_ff_is_an_error_not_a_dead_process(
    tmp_path, point_format, parallel
):
    """The smallest lazrs-only repro of laz-rs-python#45: 100 points, the first
    raw, then 4,096 bytes of 0xFF. lazrs 0.8.2 dies on it with SIGSEGV
    (sequential) or SIGBUS (parallel); 0.9.0 raises a LazrsError."""
    points, record, item = _section_with_ff(tmp_path, point_format)
    out = _run(_LAZRS_CHILD, points, record, "1" if parallel else "0", 100, item)
    assert out in ("LazrsError", "decoded")


def _make_laz(path, point_format, n=210_000):
    """A LAZ file of ``n`` points (five chunks of 50,000) with GPS time."""
    import laspy

    header = laspy.LasHeader(
        point_format=point_format, version="1.4" if point_format >= 6 else "1.2"
    )
    header.offsets = np.array([500000.0, 4000000.0, 100.0])
    header.scales = np.array([0.01, 0.01, 0.01])
    las = laspy.LasData(header)
    rng = np.random.default_rng(3)
    las.x = rng.uniform(500000, 500100, n)
    las.y = rng.uniform(4000000, 4000100, n)
    las.z = rng.uniform(100, 110, n)
    las.gps_time = np.cumsum(rng.uniform(0, 1e-3, n)) + 1e5
    las.write(str(path))
    return str(path)


def _points_span(path):
    """``(offset of the compressed points, their length)`` of a LAZ file."""
    import laspy
    import lazrs

    with laspy.open(path) as r:
        vlr = lazrs.LazVlr(r.header.vlrs.get("LasZipVlr")[0].record_data)
        start = r.header.offset_to_point_data
    with open(path, "rb") as fh:
        fh.seek(start)
        entries = lazrs.read_chunk_table(fh, vlr)
    return start + 8, sum(nbytes for _, nbytes in entries)


@pytest.mark.parametrize("backend", ["Lazrs", "LazrsParallel"])
@pytest.mark.parametrize("point_format", [1, 3, 6, 7, 8])
def test_a_laz_file_with_ff_over_its_points_is_an_error_not_a_dead_process(
    tmp_path, point_format, backend
):
    """Through laspy, as GeoBrix reads: 4 KiB and 64 KiB of 0xFF laid over the
    compressed points of a 210,000-point file, at nine places. On lazrs 0.8.2 the
    same files end the process in about half of the reads (formats 6 to 8 less
    often, as their GPS time has a layer of its own). Each read here gives the
    points or a Python error."""
    path = _make_laz(tmp_path / "base.laz", point_format)
    base = open(path, "rb").read()
    begin, length = _points_span(path)
    outcomes = set()
    for size in (4096, 65536):
        for k in range(1, 10):
            at = begin + length * k // 10
            damaged = bytearray(base)
            damaged[at : at + size] = b"\xff" * size
            bad = tmp_path / f"d{size}_{k}.laz"
            bad.write_bytes(bytes(damaged))
            outcomes.add(_run(_LASPY_CHILD, bad, backend).split()[0])
    assert outcomes <= {"decoded", "LazrsError", "PanicException"}
    assert "LazrsError" in outcomes  # the damage did reach the GPS-time decoder
