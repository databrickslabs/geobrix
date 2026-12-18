"""The cells of a raster->grid partial call are built and handed to Spark once, not three or four times over.

A call gives one struct (band, cellid, count, sum, m2, min, max: 52 bytes) per band and cell. The crop-yield layer's gridMET
tile (365 daily bands, 160 x 79 pixels) gave 14.5 M of them in one call, and a batch of 32 HLS sub-tiles 4 M: the per-band
states, the columns joined from them, the Arrow array of each row and the concatenated array were all alive at once, about 3 x
the output on a 1 GiB Serverless task that already holds 470 MB.

(a) the columns and the Arrow array are the values the old build gave; (b) each band and each row is released as it is
copied, so a build holds about the output once (a subprocess RSS bound the old build failed); (c) a call whose cells would
not fit the compute's budget is refused before it runs, with a Fix that names the tile size; a call that fits is not.
"""

import os
import subprocess
import sys
import textwrap

import numpy as np
import pyarrow as pa
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx import _transport
from databricks.labs.gbx.pyrx import _serde, functions
from databricks.labs.gbx.pyrx.core import budget, gridagg

FIELDS = gridagg.PARTIAL_FIELDS


def _states(n, rng, empty=False, strings=False):
    state = rng.random((n, 5))
    ids = (
        np.array([f"TQ{i:04d}" for i in range(n)], dtype=object)
        if strings
        else rng.integers(0, 2**62, n, dtype=np.int64)
    )
    gone = None
    if empty:
        gone = rng.random(n) < 0.3
        state[gone, 1:] = np.nan
    return gridagg.CellStates(ids, state, gone)


def _old_partial_struct_columns(bands):
    """The build before this change: every band held, the columns joined from them."""
    held = [(i, b) for i, b in enumerate(bands, start=1) if len(b)]
    state = np.concatenate([b.state for _, b in held])
    empty = np.concatenate(
        [np.zeros(len(b), bool) if b.empty is None else b.empty for _, b in held]
    )
    columns = {
        "band": np.concatenate([np.full(len(b), i, np.int32) for i, b in held]),
        "cellid": np.concatenate([b.ids for _, b in held]),
        **{k: state[:, j] for j, k in enumerate(FIELDS)},
    }
    nulls = {k: empty for k in ("sum", "m2", "min", "max")} if empty.any() else {}
    return columns, nulls


def _old_list_of_structs(results, atype):
    lengths = np.array([0 if r is None else len(r) for r in results], dtype=np.int64)
    offsets = np.concatenate([[0], np.cumsum(lengths)])
    parts = [r.to_arrow(atype.value_type) for r in results if r is not None and len(r)]
    values = (
        pa.concat_arrays(parts)
        if len(parts) > 1
        else parts[0] if parts else pa.array([], type=atype.value_type)
    )
    mask = pa.array([r is None for r in results], type=pa.bool_())
    return pa.ListArray.from_arrays(
        pa.array(offsets.astype(np.int32)), values, type=atype, mask=mask
    )


ATYPE = _transport._output_converter(functions._GRID_PARTIAL_SCHEMA).atype


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("strings", [False, True])
def test_the_columns_are_the_ones_the_old_build_gave(empty, strings):
    rng = np.random.default_rng(3)
    mk = lambda: [  # noqa: E731
        _states(40, rng, empty, strings),
        _states(0, rng, empty, strings),
        _states(25, rng, False, strings),
        _states(7, rng, empty, strings),
    ]
    rng = np.random.default_rng(3)
    want, want_nulls = _old_partial_struct_columns(mk())
    rng = np.random.default_rng(3)
    got = functions._partial_struct_columns(mk())
    assert list(got.columns) == list(want)
    for k, v in want.items():
        assert got.columns[k].dtype == v.dtype, k
        assert np.array_equal(got.columns[k], v, equal_nan=v.dtype.kind == "f"), k
    assert sorted(got.nulls) == sorted(want_nulls)
    for k, v in want_nulls.items():
        assert np.array_equal(got.nulls[k], v)


def test_no_cell_gives_empty_columns():
    got = functions._partial_struct_columns([_states(0, np.random.default_rng(1))] * 2)
    assert len(got) == 0 and list(got.columns)[:2] == ["band", "cellid"]


def test_each_band_is_released_as_it_is_copied():
    bands = [_states(10, np.random.default_rng(i)) for i in range(3)]
    bands.insert(1, _states(0, np.random.default_rng(9)))
    functions._partial_struct_columns(bands)
    assert bands[0] is None and bands[2] is None and bands[3] is None


def _rows(rng, sizes, empty=False):
    out = []
    for n in sizes:
        if n is None:
            out.append(None)
        else:
            out.append(functions._partial_struct_columns([_states(n, rng, empty)]))
    return out


@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize(
    "sizes",
    [[30], [30, None, 0, 12, 50], [None, None], [0, 0], [5, 6, 7, 8]],
)
def test_the_arrow_array_is_the_one_the_old_build_gave(sizes, empty):
    want = _old_list_of_structs(_rows(np.random.default_rng(4), sizes, empty), ATYPE)
    got = _transport._list_of_structs(
        _rows(np.random.default_rng(4), sizes, empty), ATYPE
    )
    assert got.type == want.type and got.equals(want)


def test_a_row_is_released_once_it_is_in_the_array():
    rows = _rows(np.random.default_rng(5), [20, None, 30, 0, 10])
    _transport._list_of_structs(rows, ATYPE)
    assert all(
        r is None or len(r) == 0 for r in rows
    )  # a row with cells is released; an empty one is no memory


def test_a_row_of_strings_takes_the_plain_path():
    rng = np.random.default_rng(6)
    str_type = pa.list_(
        pa.struct(
            [("band", pa.int32()), ("cellid", pa.string()), ("count", pa.float64())]
        )
    )
    rows = [
        _transport.StructColumns(
            {
                "band": np.full(n, 1, np.int32),
                "cellid": np.array([f"c{i}" for i in range(n)], dtype=object),
                "count": rng.random(n),
            }
        )
        for n in (4, 3)
    ]
    want = _old_list_of_structs(list(rows), str_type)
    assert _transport._list_of_structs(list(rows), str_type).equals(want)


# --- (b) the memory of a build ------------------------------------------------------------------------------------------

_GROWTH = textwrap.dedent("""
    import ctypes, gc, sys, threading, time
    import numpy as np
    from databricks.labs.gbx import _transport
    from databricks.labs.gbx.pyrx import functions
    from databricks.labs.gbx.pyrx.core import gridagg

    which = sys.argv[1]
    box = {"m": 0.0}

    def rss():
        return int(open("/proc/self/statm").read().split()[1]) * 4096 / 1048576

    def sample():
        while True:
            box["m"] = max(box["m"], rss())
            time.sleep(0.003)

    threading.Thread(target=sample, daemon=True).start()
    rng = np.random.default_rng(1)
    ATYPE = _transport._output_converter(functions._GRID_PARTIAL_SCHEMA).atype

    def bands(nb, n):
        return [gridagg.CellStates(rng.integers(0, 2**62, n, dtype=np.int64), rng.random((n, 5)))
                for _ in range(nb)]

    def start():
        gc.collect()
        ctypes.CDLL("libc.so.6").malloc_trim(0)
        box["m"] = rss()
        return rss()

    if which == "one_call":
        b = bands(8, 400_000)  # 3.2 M cells: 166 MB as structs, the input 154 MB
        s = start() - 154
        cols = functions._partial_struct_columns(b)
        del b
        out = _transport._list_of_structs([cols], ATYPE)
        n, size = len(out.values), out.nbytes
    else:
        # 24 rows of 150 k cells in one batch (the HLS sub-tiles of a partition): the rows are the input, 187 MB
        rows = [functions._partial_struct_columns(bands(1, 150_000)) for _ in range(24)]
        s = start() - 187
        out = _transport._list_of_structs(rows, ATYPE)
        n, size = len(out.values), out.nbytes
    time.sleep(0.05)
    print(round((box["m"] - s) / (size / 1048576), 2), round(size / 1048576))
    """)


@pytest.mark.skipif(
    sys.platform != "linux",
    reason="RSS is sampled from /proc and the heap trimmed on Linux",
)
@pytest.mark.parametrize(
    "which,bound",
    # the peak growth of the process, from before the input was built, as a multiple of the output's size (the input is
    # about 1 x that, and is released as it is copied). Measured in the dev container: the old build 1.9 (one call) and
    # 3.1 (a batch of rows); this one 1.1 and 1.2
    [("one_call", 1.6), ("batch", 1.6)],
)
def test_a_build_holds_about_the_output_once(which, bound):
    out = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            "import sys\nsys.path[:0]=%r\n" % (sys.path,) + _GROWTH,
            which,
        ],
        env={k: v for k, v in os.environ.items() if not k.startswith("SPARK_")},
        capture_output=True,
        text=True,
        timeout=600,
        check=True,
    )
    ratio, size = out.stdout.strip().splitlines()[-1].split()
    assert (
        float(ratio) < bound
    ), f"{which}: grew {ratio} x the {size} MB output (bound {bound})"


# --- (c) the refusal ----------------------------------------------------------------------------------------------------


def _tif(n=64, bands=2, tr=None, crs="EPSG:32615", width=None):
    rng = np.random.default_rng(2)
    tr = tr or from_origin(446000.0, 4650000.0, 30.0, 30.0)
    w = width or n
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=w,
            height=n,
            count=bands,
            dtype="float32",
            crs=crs,
            transform=tr,
            nodata=-9999.0,
        ) as dst:
            for i in range(1, bands + 1):
                dst.write((1000 + rng.random((n, w)) * 50).astype("float32"), i)
        return mf.read()


def _call(tile_bytes, res=12, coverage="sparse", assignment="covering", grid="h3"):
    tile = _serde.build_tile(tile_bytes, "GTiff")
    return functions._rastertogrid_partial_columns(
        tile, res, grid, coverage, assignment
    )


def test_the_estimate_is_near_the_cells_a_covering_call_gives():
    b = _tif(n=64, bands=3)
    with MemoryFile(b) as mf, mf.open() as ds:
        est = gridagg.partial_structs_estimate(ds, 12, "h3", "covering")
    got = len(_call(b))
    assert 0.5 * got < est < 2 * got, (est, got)


def test_a_centroid_call_is_estimated_at_a_cell_a_pixel_at_most():
    with MemoryFile(_tif(n=64, bands=3)) as mf, mf.open() as ds:
        assert gridagg.partial_structs_estimate(ds, 12, "h3", "centroid") == 3 * 64 * 64


def test_the_estimate_is_none_where_a_grid_has_no_cell_area():
    with MemoryFile(_tif()) as mf, mf.open() as ds:
        assert gridagg.partial_structs_estimate(ds, 18, "quadbin", "covering") is None


def test_a_call_over_the_budget_is_refused_before_it_runs_with_the_tile_size_to_cut_to(
    monkeypatch,
):
    monkeypatch.setattr(budget, "partial_output_cap_bytes", lambda: 2 << 20)
    called = []
    monkeypatch.setattr(
        gridagg,
        "raster_to_grid_partial_columns",
        lambda *a, **k: called.append(1),
    )
    with pytest.raises(ValueError) as e:
        _call(_tif(n=256, bands=40))
    msg = str(e.value)
    assert not called
    assert "40 bands" in msg and "Fix:" in msg and "gbx_rst_retile" in msg
    assert "2.0 MiB" in msg or "2 MiB" in msg


def test_the_tile_size_named_in_the_fix_fits_the_budget(monkeypatch):
    cap = 4 << 20
    monkeypatch.setattr(budget, "partial_output_cap_bytes", lambda: cap)
    b = _tif(n=256, bands=40)
    with pytest.raises(ValueError) as e:
        _call(b)
    import re

    px = int(re.search(r"tiles of (\d+) x \1 pixels", str(e.value)).group(1))
    small = _tif(n=px, bands=40)
    assert len(_call(small)) * budget.PARTIAL_STRUCT_BYTES <= cap


def test_a_call_that_fits_is_not_refused(monkeypatch):
    monkeypatch.setattr(budget, "partial_output_cap_bytes", lambda: 64 << 20)
    assert len(_call(_tif(n=128, bands=4))) > 1000


def test_the_cap_is_the_compute_s_decoded_budget_times_four(monkeypatch):
    monkeypatch.setattr(budget, "call_decoded_budget", lambda: 100)
    assert budget.partial_output_cap_bytes() == 400


# the cap a Serverless task has (a 64 MiB decoded budget, times four): the crop-yield layer's two shapes


def test_a_real_hls_sub_tile_is_not_refused_at_the_serverless_cap(monkeypatch):
    monkeypatch.setattr(budget, "call_decoded_budget", lambda: 64 << 20)
    cells = _call(_tif(n=256, bands=1), res=12)
    assert 100_000 < len(cells) < 250_000
    assert len(cells) * budget.PARTIAL_STRUCT_BYTES < 20 << 20


def test_a_whole_gridmet_tile_is_refused_at_the_serverless_cap(monkeypatch):
    monkeypatch.setattr(budget, "call_decoded_budget", lambda: 64 << 20)
    tr = from_origin(
        -96.646, 43.5833, 1 / 24, 1 / 24
    )  # 160 x 79 pixels over Iowa, a band a day
    b = _tif(n=79, width=160, bands=365, tr=tr, crs="EPSG:4326")
    with pytest.raises(ValueError) as e:
        _call(b, res=7, coverage="complete")
    msg = str(e.value)
    assert (
        "365 bands of 160 x 79 pixels" in msg
        and "Fix:" in msg
        and "gbx_rst_retile" in msg
    )
