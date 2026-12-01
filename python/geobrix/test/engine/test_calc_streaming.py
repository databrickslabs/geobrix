"""`gbx_rst_mapalgebra` over the decoded budget: GDAL's `raster calc` writes its output on local disk, block by block, so
a call whose inputs and output do not fit the budget at once streams, as a reprojection does, to the tile the in-memory
call gives.

These rows run the engine, so they skip where `osgeo` is not rasterio's GDAL (the payload's, in the dev container).
"""

import os

import numpy as np
import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.engine import run

M = manifest.load().functions
CALC = M["gbx_rst_mapalgebra"]


@pytest.fixture
def engine():
    why = run.unavailable_reason()
    if why:
        pytest.skip(why)
    return run


def _tile(w, h, dtype, bands=1, seed=0, nodata="auto", epsg="EPSG:32615", px=30.0):
    from databricks.labs.gbx.bench import oracles

    if nodata == "auto":  # the type's own fill value: -9999 where the type holds it
        nodata = {"uint8": 255.0, "uint16": 65535.0}.get(dtype, -9999.0)

    rng = np.random.default_rng(seed)
    hi = 200 if dtype != "uint8" else 250
    z = rng.integers(1, hi, size=(bands, h, w)).astype("float64")
    if nodata is not None:
        z[:, :3, :5] = nodata  # a NoData corner on every band
    return oracles._gtiff(
        z, epsg, nodata=nodata, origin=(400000.0, 4600000.0), px=px, dtype=dtype
    )


def _decoded(raster):
    from rasterio.io import MemoryFile

    with MemoryFile(bytes(raster)) as mf, mf.open() as ds:
        return {
            "data": ds.read(),
            "masks": ds.read_masks(),
            "transform": ds.transform,
            "crs": ds.crs,
            "size": (ds.width, ds.height, ds.count),
            "nodata": ds.nodata,
            "dtypes": ds.dtypes,
        }


def _same(a, b):
    assert a["size"] == b["size"] and a["dtypes"] == b["dtypes"]
    assert a["transform"] == b["transform"] and a["crs"] == b["crs"]
    assert a["nodata"] == b["nodata"]
    assert np.array_equal(a["data"], b["data"], equal_nan=True)
    assert np.array_equal(a["masks"], b["masks"])


def _spy_scratch(monkeypatch):
    """The folders `run._local_scratch` hands out during a call."""
    made = []
    real = run._local_scratch

    def spy():
        folder = real()
        made.append(folder)
        return folder

    monkeypatch.setattr(run, "_local_scratch", spy)
    return made


NDVI = "(B - A) / (B + A)"
MASKED = (
    "((rint(C / 2 - 0.5) - 2 * rint(C / 4 - 0.5)) == 1 || (A + B) == 0 || A == -9999 || B == -9999)"
    " ? -9999 : (B - A) / (B + A)"
)
BANDED = '{"calc": "(A - B) / (A + B)", "A_index": 0, "B_index": 0, "A_band": 3, "B_band": 2}'


NDVI_FN, THRESHOLD_FN = M["gbx_rst_ndvi"], M["gbx_rst_threshold"]


def _cases():
    # (id, function, inputs, values): 2 and 3 inputs, a band count over 1 in and out, Float32 out of integer in, and the
    # single-input functions on the same route
    return [
        (
            "two_float",
            CALC,
            [_tile(96, 80, "float32", seed=1), _tile(96, 80, "float32", seed=2)],
            {"expression": NDVI},
        ),
        (
            "three_mixed_int",
            CALC,
            [
                _tile(96, 80, "int16", seed=3),
                _tile(96, 80, "int16", seed=4),
                _tile(96, 80, "uint8", seed=5),
            ],
            {"expression": MASKED},
        ),
        (
            "one_four_band",
            CALC,
            [_tile(96, 80, "uint16", bands=4, seed=6)],
            {"expression": BANDED},
        ),
        (
            "four_band_out",
            CALC,
            [_tile(96, 80, "uint16", bands=4, seed=8)],
            {"expression": "A * 2"},
        ),
        (
            "no_nodata",
            CALC,
            [_tile(96, 80, "uint8", seed=7, nodata=None)],
            {"expression": "A * 2.5"},
        ),
        (
            "ndvi",
            NDVI_FN,
            [_tile(96, 80, "uint16", bands=2, seed=9)],
            {"red_idx": 1, "nir_idx": 2},
        ),
        (
            "threshold",
            THRESHOLD_FN,
            [_tile(96, 80, "int16", bands=2, seed=10)],
            {"op": ">", "value": 100.0},
        ),
    ]


@pytest.mark.parametrize("case", _cases(), ids=lambda c: c[0])
def test_a_calc_over_the_decoded_budget_streams_to_the_in_memory_tile(
    engine, monkeypatch, case
):
    _id, fn, rasters, values = case
    made = _spy_scratch(monkeypatch)
    whole = engine.run(fn, rasters, values)
    assert whole.error is None, whole.error
    assert made == []  # the call that fits the budget writes nothing on local disk
    monkeypatch.setattr(run, "decoded_budget", lambda: 1)
    streamed = engine.run(fn, rasters, values)
    assert streamed.error is None, streamed.error
    assert len(made) == 1 and not os.path.exists(made[0])  # its folder is removed
    _same(_decoded(streamed.raster), _decoded(whole.raster))
    assert streamed.command == whole.command


def test_the_scratch_folder_of_a_streamed_calc_that_fails_is_removed(
    engine, monkeypatch
):
    made = _spy_scratch(monkeypatch)
    monkeypatch.setattr(run, "decoded_budget", lambda: 1)
    rasters = [_tile(64, 48, "float32", seed=1), _tile(64, 48, "float32", seed=2)]

    def failing(*args, **kwargs):  # GDAL has written its output; reading it back fails
        raise run.DataError("gbx_rst_mapalgebra: GDAL failed")

    monkeypatch.setattr(run, "_read", failing)
    res = engine.run(CALC, rasters, {"expression": NDVI})
    assert res.raster is None and "GDAL failed" in res.error
    assert len(made) == 1 and not os.path.exists(made[0])


def test_a_streamed_calc_holds_gdals_block_cache_to_the_budget(engine, monkeypatch):
    seen = []
    real = run._streaming_cache

    def spy(on_path, budget=0, held=0):
        seen.append((on_path, budget, held))
        return real(on_path, budget, held)

    monkeypatch.setattr(run, "_streaming_cache", spy)
    rasters = [_tile(64, 48, "float32", seed=1), _tile(64, 48, "float32", seed=2)]
    engine.run(CALC, rasters, {"expression": NDVI})
    assert seen[-1][0] is False  # in memory: no cap
    monkeypatch.setattr(run, "decoded_budget", lambda: 1)
    engine.run(CALC, rasters, {"expression": NDVI})
    assert seen[-1][0] is True and seen[-1][1] == 1


def test_a_calc_whose_output_is_over_the_read_cap_is_refused_with_a_fix(
    engine, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import budget

    # Byte inputs (3072 B decoded each) and a Float32 output (12288 B): a cap between them admits the inputs and
    # refuses the output tile, in the budget's own words (an input over the cap is refused earlier, as a read).
    rasters = [_tile(64, 48, "uint8", seed=1), _tile(64, 48, "uint8", seed=2)]
    tile = 64 * 48 * 4
    monkeypatch.setattr(run, "decoded_budget", lambda: 1)
    monkeypatch.setattr(budget, "tile_read_cap", lambda: tile - 1)
    res = engine.run(CALC, rasters, {"expression": NDVI})
    assert res.raster is None and res.over_cap
    assert "decoded (input and output)" in res.error and "Fix:" in res.error
    assert "read cap" not in res.error  # the inputs were not the refusal
    monkeypatch.setattr(budget, "tile_read_cap", lambda: tile)
    assert engine.run(CALC, rasters, {"expression": NDVI}).error is None


def test_the_output_tile_of_a_calc_is_sized_by_its_largest_input(engine, monkeypatch):
    from databricks.labs.gbx.pyrx.core import budget

    # The first input is the small one: the output (the larger grid, 128 x 96 Float32 = 49152 B) is judged by every input
    rasters = [_tile(64, 48, "uint8", seed=1), _tile(128, 96, "uint8", seed=2)]
    monkeypatch.setattr(run, "decoded_budget", lambda: 1)
    monkeypatch.setattr(budget, "tile_read_cap", lambda: 128 * 96 * 4 - 1)
    res = engine.run(CALC, rasters, {"expression": NDVI})
    assert res.raster is None and res.over_cap
    assert "decoded (input and output)" in res.error
    monkeypatch.setattr(budget, "tile_read_cap", lambda: 128 * 96 * 4)
    assert engine.run(CALC, rasters, {"expression": NDVI}).error is None


def test_a_streamed_calc_that_would_hold_more_than_the_ceiling_is_refused_with_a_fix(
    engine, monkeypatch
):
    from databricks.labs.gbx.pyrx.core import budget

    # the budget values are pinned: a 1 byte decoded budget (every call streams), a read cap the output tile fits
    monkeypatch.setattr(budget, "tile_read_cap", lambda: 256 << 20)
    rasters = [_tile(64, 48, "uint8", seed=k) for k in range(6)]
    expression = "A + B + C + D + E + F"
    held = (
        sum(len(r) for r in rasters) + 64 * 48 * 4
    )  # the inputs' bytes and the output tile
    monkeypatch.setattr(run, "decoded_budget", lambda: 1)
    monkeypatch.setattr(budget, "streamed_hold_ceiling", lambda: held - 1)
    res = engine.run(CALC, rasters, {"expression": expression})
    assert res.raster is None and res.over_cap
    assert "Fix: retile the inputs (gbx_rst_retile) or use fewer inputs" in res.error
    monkeypatch.setattr(budget, "streamed_hold_ceiling", lambda: held)
    assert engine.run(CALC, rasters, {"expression": expression}).error is None


def test_the_streamed_hold_ceiling_is_half_the_tasks_memory(monkeypatch):
    from databricks.labs.gbx.pyrx.core import budget

    monkeypatch.setattr(budget, "_cgroup_task_limit_bytes", lambda: 1 << 30)
    assert budget.streamed_hold_ceiling() == 512 << 20
    monkeypatch.setattr(budget, "_cgroup_task_limit_bytes", lambda: None)
    assert (
        budget.streamed_hold_ceiling() == 768 << 20
    )  # half the classic decoded budget, 1536 MiB


def test_inputs_on_other_grids_give_the_result_they_give_in_memory(engine, monkeypatch):
    rasters = [_tile(96, 80, "float32", seed=1), _tile(64, 48, "float32", seed=2)]
    whole = engine.run(CALC, rasters, {"expression": NDVI})
    monkeypatch.setattr(run, "decoded_budget", lambda: 1)
    streamed = engine.run(CALC, rasters, {"expression": NDVI})
    assert (whole.raster is None) == (streamed.raster is None)
    if whole.raster is None:
        assert streamed.error == whole.error
    else:
        _same(_decoded(streamed.raster), _decoded(whole.raster))


# The peak memory of a call, in a process of its own (the allocator keeps what a call before it freed): the RSS a sampler
# sees above what the process held with the inputs loaded. The tile is 3000 x 3000 (two Int16 inputs and a Byte one, a
# 36 MB output); the inputs are written to files by the test, so the child builds nothing.
_PEAK = """
import sys, threading, time
from databricks.labs.gbx import manifest
from databricks.labs.gbx.engine import run
from databricks.labs.gbx.pyrx.core import budget

def rss():
    with open("/proc/self/status") as f:
        for line in f:
            if line.startswith("VmRSS"):
                return int(line.split()[1]) * 1024

expression, limit, *paths = sys.argv[1:]
rasters = [open(p, "rb").read() for p in paths]
run.decoded_budget = lambda: int(limit)
budget.tile_read_cap = lambda: 64 << 20
fn = manifest.load().functions["gbx_rst_mapalgebra"]
from databricks.labs.gbx.bench import oracles
import numpy as np
small = oracles._gtiff(np.ones((1, 8, 8)), "EPSG:32615", nodata=-9999.0, dtype="int16")
run.run(fn, [small], {"expression": "A * 2"})  # GDAL and PROJ load before the base is read
base, peak, stop = rss(), [0], [False]
def watch():
    while not stop[0]:
        peak[0] = max(peak[0], rss())
        time.sleep(0.002)
t = threading.Thread(target=watch)
t.start()
res = run.run(fn, rasters, {"expression": expression})
stop[0] = True
t.join()
assert res.error is None, res.error
print(peak[0] - base)
"""


def _peak_deltas(tmp_path, budgets):
    """The peak RSS growth (bytes) of the 3-input call under each budget, each in its own process."""
    import subprocess
    import sys

    n, rng = 3000, np.random.default_rng(1)
    yy, xx = np.mgrid[0:n, 0:n]
    smooth = (np.sin(xx / 300.0) + np.cos(yy / 250.0)) * 500 + 1500
    from databricks.labs.gbx.bench import oracles

    def tile(z, dtype, nodata):
        return oracles._gtiff(
            z.astype("float32")[None], "EPSG:32615", nodata=nodata, px=30.0, dtype=dtype
        )

    rasters = [
        tile((smooth + rng.normal(0, 20, (n, n))).clip(1, 6000), "int16", -9999.0),
        tile((smooth + rng.normal(0, 20, (n, n))).clip(1, 6000), "int16", -9999.0),
        tile(rng.choice([0, 2, 4, 8, 34], (n, n)), "uint8", 255.0),
    ]
    paths = []
    for k, raster in enumerate(rasters):
        paths.append(str(tmp_path / f"in{k}.tif"))
        (tmp_path / f"in{k}.tif").write_bytes(raster)
    del yy, xx, smooth, rasters
    return [
        int(
            subprocess.run(
                [sys.executable, "-c", _PEAK, MASKED, str(b), *paths],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.split()[-1]
        )
        for b in budgets
    ]


def test_a_streamed_calc_peaks_far_below_the_in_memory_call(engine, tmp_path):
    whole, streamed = _peak_deltas(tmp_path, (0, 1))  # no budget; over every budget
    assert streamed < whole * 0.6, (streamed >> 20, whole >> 20)
