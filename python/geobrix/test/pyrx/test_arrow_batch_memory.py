"""An Arrow batch of full-size tiles does not hold its results as Python values all at once.

A tile UDF's batch is as many rows as the platform packs into one Arrow batch (on Serverless, every scene that hashed to a
partition). Moving all the row results into Arrow at the end kept each as Python bytes until the last row was done, and the
builder held a second copy, so a batch of K full scenes held about 3 x K x (one output). The batch moves its results into
Arrow a chunk at a time (``RESULT_CHUNK_BYTES``), and the rows of the chunk leave Python as it is built.

(a) the Python values of results held at once stay at one chunk, whatever the batch's rows; (b) the chunked batch answers
what an unchunked build of the same rows gives, for tiles, NULL rows, empty batches and column results; (c) a row
function of full-size tiles leaves nothing behind it: the process grows by the outputs and not by the tiles decoded.
"""

import gc
import subprocess
import sys
import textwrap

import numpy as np
import pyarrow as pa
import pytest

from databricks.labs.gbx import _transport
from databricks.labs.gbx.pyrx._serde import V2_TILE_SCHEMA


class _Blob(bytes):
    """Bytes that count the instances alive: the Python values a batch holds at once."""

    alive = 0
    peak = 0

    def __new__(cls, data):
        obj = super().__new__(cls, data)
        cls.alive += 1
        cls.peak = max(cls.peak, cls.alive)
        return obj

    def __del__(self):
        type(self).alive -= 1


def _tile(i, raster):
    return {
        "cellid": i,
        "raster": raster,
        "path": None,
        "path_mode": None,
        "window": None,
        "clip_polygon": None,
        "clip_crs": None,
        "crs": None,
        "metadata": None,
    }


@pytest.fixture
def blobs():
    gc.collect()
    _Blob.alive = _Blob.peak = 0
    yield _Blob
    gc.collect()


def _run(func, n, return_type=V2_TILE_SCHEMA):
    return _transport._arrow_batch(func, return_type)(
        pa.array(range(n), type=pa.int64())
    )


def test_results_are_held_a_chunk_at_a_time(monkeypatch, blobs):
    monkeypatch.setattr(_transport, "RESULT_CHUNK_BYTES", 4 * 1024)
    n, size = 40, 1024  # a chunk is four rows; 40 rows are 40 KB

    out = _run(lambda i: _tile(i, _Blob(bytes([i % 251]) * size)), n)

    assert len(out) == n
    # one chunk, plus the row being built, plus the one that closed it
    assert blobs.peak <= 6, f"{blobs.peak} results were Python values at once"


def test_a_row_over_the_chunk_is_a_chunk_of_its_own(monkeypatch, blobs):
    monkeypatch.setattr(_transport, "RESULT_CHUNK_BYTES", 1024)

    out = _run(lambda i: _tile(i, _Blob(b"x" * 8192)), 12)

    assert [r["cellid"] for r in out.to_pylist()] == list(range(12))
    assert blobs.peak <= 3


def test_the_chunked_batch_gives_the_unchunked_array(monkeypatch):
    def row(i):
        if i % 7 == 3:
            return None  # a NULL row
        return _tile(i, bytes([i % 251]) * (100 + i))

    expected = _transport._output_converter(V2_TILE_SCHEMA)([row(i) for i in range(50)])
    monkeypatch.setattr(_transport, "RESULT_CHUNK_BYTES", 700)

    got = _run(row, 50)

    assert got.type == expected.type
    assert got.equals(expected)


def test_an_empty_batch_is_an_empty_array(monkeypatch):
    monkeypatch.setattr(_transport, "RESULT_CHUNK_BYTES", 1)

    out = _run(lambda i: _tile(i, b"x"), 0)

    assert (
        len(out) == 0 and out.type == _transport._output_converter(V2_TILE_SCHEMA).atype
    )


def test_column_results_chunk_too(monkeypatch):
    from pyspark.sql.types import ArrayType, LongType, StructField, StructType

    struct = StructType([StructField("v", LongType())])
    rtype = ArrayType(struct)

    def row(i):
        v = np.arange(i, i + 5, dtype=np.int64)
        return _transport.StructColumns({"v": v}) if i % 4 else None

    monkeypatch.setattr(_transport, "RESULT_CHUNK_BYTES", 80)
    got = _run(row, 20, rtype)
    whole = _transport._arrow_batch(row, rtype)
    monkeypatch.setattr(_transport, "RESULT_CHUNK_BYTES", 1 << 30)
    expected = whole(pa.array(range(20), type=pa.int64()))

    assert got.equals(expected)
    assert got.to_pylist()[1] == [{"v": v} for v in range(1, 6)]
    assert got.to_pylist()[4] is None


def test_the_result_size_is_counted_by_its_bytes():
    n = _transport._result_nbytes
    assert n(None) == 0
    assert n(b"abc") == 3
    assert n(_tile(1, b"x" * 1000)) >= 1000
    assert n((1, b"y" * 500, None)) >= 500
    cols = _transport.StructColumns({"a": np.zeros(10, dtype=np.int64)})
    assert n(cols) == 80
    assert n(list(range(10_000))) < 1_000_000  # a long list of numbers is not walked


_LEAVES_NOTHING = textwrap.dedent("""
    import resource, sys
    import numpy as np
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin
    from databricks.labs.gbx import _transport

    K, N = int(sys.argv[1]), 2048
    z = np.random.default_rng(0).random((1, N, N), dtype="float32")  # 16 MB decoded
    profile = dict(driver="GTiff", width=N, height=N, count=1, dtype="float32", crs="EPSG:32615",
                   transform=from_origin(400000.0, 4600000.0, 30.0, 30.0))
    with MemoryFile() as mf:
        with mf.open(**profile) as ds:
            ds.write(z)
        raster = bytes(mf.read())
    del z

    def row(i):
        with MemoryFile(raster) as mf, mf.open() as ds:
            data = ds.read()  # the tile decoded, as a row function does
            return float(data.mean()) + i

    def peak():
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024

    import pyarrow as pa
    from pyspark.sql.types import DoubleType

    batch = _transport._arrow_batch(row, DoubleType())
    batch(pa.array([0], type=pa.int64()))  # warm: imports and the GDAL cache
    before = peak()
    batch(pa.array(range(K), type=pa.int64()))
    print(peak() - before)
    """)


@pytest.mark.skipif(
    sys.platform != "linux", reason="ru_maxrss and the allocator are measured on Linux"
)
def test_decoded_tiles_do_not_pile_up_across_the_rows_of_a_batch():
    def growth(k):
        out = subprocess.run(
            [sys.executable, "-I", "-c", _LEAVES_NOTHING, str(k)],
            capture_output=True,
            text=True,
            timeout=300,
            check=True,
        )
        return float(out.stdout.strip().splitlines()[-1])

    one_tile_mb = 16
    g16 = growth(16)
    # 16 rows decoded one after another: the peak is about one decode, not sixteen
    assert (
        g16 < 4 * one_tile_mb
    ), f"peak grew {g16:.0f} MB over 16 rows of a 16 MB decode"
