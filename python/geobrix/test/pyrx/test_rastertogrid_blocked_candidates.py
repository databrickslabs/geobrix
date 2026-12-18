"""The H3 covering passes build their candidate cells a block of pixels at a time, never the whole tile's at once.

A tile whose cells fit one block takes the old single pass (same cells, same order). A larger one is cut into
blocks of pixels; a cell that more than one block's box reaches is built by each, and kept by the first only, so every
cell is gridded once and its state is the one the single pass gives, bit for bit (only the order of the cells differs).
"""

import numpy as np
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.core import gridagg

FIELDS = gridagg.PARTIAL_FIELDS


def _tif(data, crs, transform, nodata=-9999.0):
    h, w = data.shape
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=w,
            height=h,
            count=1,
            dtype="float32",
            crs=crs,
            transform=transform,
            nodata=nodata,
        ) as dst:
            dst.write(data.astype("float32"), 1)
        return mf.read()


def _scene(n, seed=3, valid=0.5):
    """An n x n tile of 64-pixel-ish valid blocks and holes (a cloud-masked scene)."""
    rng = np.random.default_rng(seed)
    y, x = np.mgrid[0:n, 0:n]
    data = (1000 + (x * 13 + y * 7) % 400 + rng.random((n, n))).astype("float64")
    blocks = np.kron(rng.random((-(-n // 8), -(-n // 8))) < valid, np.ones((8, 8)))
    data[~blocks[:n, :n].astype(bool)] = -9999.0
    return data


def _utm(n=96):
    return _tif(_scene(n), "EPSG:32615", from_origin(446000.0, 4650000.0, 30.0, 30.0))


def _lonlat(n=96):
    return _tif(_scene(n), "EPSG:4326", from_origin(-93.70, 42.05, 0.0003, 0.0003))


def _antimeridian(n=64):
    # a lon/lat raster across 180: its cells are built by the native frame, which repeats them by turns
    return _tif(_scene(n), "EPSG:4326", from_origin(179.99, 10.0, 0.0003, 0.0003))


def _zero360(n=64):
    # a 0..360 raster: longitudes past 180, so the native frame wraps them a turn back
    return _tif(_scene(n), "EPSG:4326", from_origin(359.99, 10.0, 0.0003, 0.0003))


def _high_north(n=64):
    # lon/lat at 89.2 N: a cell near the pole is long in longitude, and the native frame takes it
    return _tif(_scene(n), "EPSG:4326", from_origin(10.0, 89.3, 0.002, 0.0003))


def _run(
    b, coverage, block_cells, monkeypatch, res=12, grid="h3", assignment="covering"
):
    """The partial states of band 1; ``_run.blocks`` the number of blocks each candidate pass of this run was cut into."""
    monkeypatch.setattr(gridagg, "_BLOCK_CELLS", block_cells)
    real = gridagg._blocked_cells
    _run.blocks = []

    def spy(boxes, cells_of, resolution, *a, **k):
        _run.blocks.append(len(boxes))
        return real(boxes, cells_of, resolution, *a, **k)

    monkeypatch.setattr(gridagg, "_blocked_cells", spy)
    with MemoryFile(b) as mf, mf.open() as ds:
        return gridagg.raster_to_grid_partial(
            ds, res, grid, coverage=coverage, assignment=assignment
        )[0]


def _arrays(cells):
    ids = np.array([c["cellID"] for c in cells])  # int64, or the strings of BNG
    o = np.argsort(ids, kind="stable")
    out = {"ids": ids[o]}
    for f in FIELDS:
        out[f] = np.array(
            [np.nan if c[f] is None else c[f] for c in cells], dtype="float64"
        )[o]
    return out


def _assert_same(a, b):
    assert a["ids"].size == b["ids"].size
    for k in a:
        assert np.array_equal(a[k], b[k], equal_nan=k != "ids"), k


ONE_BLOCK = 10**12


@pytest.mark.parametrize("coverage", ["sparse", "complete"])
@pytest.mark.parametrize(
    "make,res",
    [
        (_utm, 12),
        (_lonlat, 12),
        (_antimeridian, 12),
        (_zero360, 12),
        (_high_north, 13),
    ],
    ids=["utm", "lonlat", "antimeridian", "zero360", "high_north"],
)
def test_blocked_candidates_give_the_single_pass_states_bit_for_bit(
    make, res, coverage, monkeypatch
):
    b = make()
    whole = _run(b, coverage, ONE_BLOCK, monkeypatch, res=res)
    blocked = _run(b, coverage, 6000, monkeypatch, res=res)  # about 25 pixels a side
    assert max(_run.blocks) > 1  # it was cut
    assert len(whole) > 3000  # the case is not vacuous
    assert len({c["cellID"] for c in blocked}) == len(blocked)  # each cell once
    _assert_same(_arrays(whole), _arrays(blocked))


def test_a_tile_inside_one_block_keeps_the_single_pass_order(monkeypatch):
    b = _utm(48)
    a = _run(b, "sparse", ONE_BLOCK, monkeypatch)
    c = _run(b, "sparse", 10**9, monkeypatch)
    assert [x["cellID"] for x in a] == [x["cellID"] for x in c]


def test_the_candidates_of_a_pass_are_bounded_by_the_block(monkeypatch):
    # the biggest candidate list a block builds is a fraction of the tile's cells
    built = []
    real = gridagg._box_cells

    def spy(boxes, resolution, grid):
        out = real(boxes, resolution, grid)
        built.append(len(out))
        return out

    monkeypatch.setattr(gridagg, "_box_cells", spy)
    b = _utm()
    whole = _run(b, "sparse", ONE_BLOCK, monkeypatch)
    n_whole = built[0]
    built.clear()
    _run(b, "sparse", 6000, monkeypatch)
    assert len(built) > 4 and max(built) * 4 < n_whole
    assert len(whole) > 0


def test_a_block_without_a_valid_pixel_builds_no_candidate(monkeypatch):
    data = np.full((96, 96), -9999.0)
    data[2:6, 2:6] = 5.0  # two far corners hold the only valid pixels
    data[90:94, 90:94] = 7.0
    b = _tif(data, "EPSG:32615", from_origin(446000.0, 4650000.0, 30.0, 30.0))
    built = []
    real = gridagg._box_cells
    monkeypatch.setattr(
        gridagg,
        "_box_cells",
        lambda boxes, r, g: built.append(1) or real(boxes, r, g),
    )
    out = _run(b, "sparse", 6000, monkeypatch)
    assert (
        0 < len(built) < 9 and len(out) > 0
    )  # of the 3 x 3 blocks, the empty ones build nothing


def test_blocked_cells_yields_every_cell_once_and_drops_what_is_no_longer_near(
    monkeypatch,
):
    # three boxes in a row: 0 and 1 share cells, 1 and 2 share cells, 0 and 2 are far apart
    sets = {
        0: [1, 2, 3, 4],
        1: [3, 4, 5, 6],
        2: [6, 7, 8],
    }
    boxes = [[(0.0, 0.0, 1.0, 1.0)], [(0.9, 0.0, 2.0, 1.0)], [(1.9, 0.0, 3.0, 1.0)]]
    order = iter(range(3))
    got = list(gridagg._blocked_cells(boxes, lambda b: sets[next(order)], 12))
    assert got == [[1, 2, 3, 4], [5, 6], [7, 8]]
    flat = [c for part in got for c in part]
    assert len(flat) == len(set(flat))


def test_blocked_cells_a_cell_across_the_antimeridian_is_yielded_once():
    boxes = [[(170.0, 0.0, 180.0, 1.0)], [(-180.0, 0.0, -170.0, 1.0)]]
    sets = [[1, 2, 3], [3, 4]]
    it = iter(sets)
    got = list(gridagg._blocked_cells(boxes, lambda b: next(it), 12))
    assert got == [[1, 2, 3], [4]]


HRAP = "+proj=stere +lat_0=90 +lat_ts=60 +lon_0=-105 +x_0=0 +y_0=0 +R=6371200 +units=m +no_defs"


def _hrap(n=96):
    return _tif(_scene(n), HRAP, from_origin(-1900000.0, -1000000.0, 4762.5, 4762.5))


def _pole(n=48):
    # EPSG:3413 (NSIDC polar stereographic), 1 km pixels: the tile holds the North Pole, which every longitude meets.
    # Small on purpose: a cell that holds the pole is moved with thousands of points, and the rings of its chunk are
    # padded to that length (the 100 m / res 11 / 80 px tile of the first version peaked at 5.2 GB; this one at 0.3 GB).
    return _tif(
        _scene(n),
        "EPSG:3413",
        from_origin(-n / 2 * 1000.0, n / 2 * 1000.0, 1000.0, 1000.0),
    )


@pytest.mark.parametrize("coverage", ["sparse", "complete"])
@pytest.mark.parametrize(
    "make,res,block,least",
    [(_hrap, 7, 6000, 3000), (_pole, 8, 3000, 1000)],
    ids=["hrap", "holds_the_pole"],
)
def test_blocks_on_a_curved_frame_give_the_states_to_rounding(
    make, res, block, least, coverage, monkeypatch
):
    # In a polar stereographic frame the moved edges bend, so rings differ in vertex count from chunk to chunk and
    # the rows of a chunk are padded to the longest: the sum of a ring's area then associates differently. That
    # is true of any change of chunk (the single pass with another _H3_VEC_CHUNK_CELLS differs the same way), so
    # blocks are held to the rounding of a pixel's weight, not to the bit.
    b = make()
    if make is _pole:
        with MemoryFile(b) as mf, mf.open() as ds:
            left, bottom, right, top = ds.bounds
        assert (
            left < 0.0 < right and bottom < 0.0 < top
        )  # the tile holds the pole (0, 0)
    whole = _arrays(_run(b, coverage, ONE_BLOCK, monkeypatch, res=res))
    blocked = _arrays(_run(b, coverage, block, monkeypatch, res=res))
    assert max(_run.blocks) > 1  # it was cut
    assert whole["ids"].size > least
    assert np.array_equal(whole["ids"], blocked["ids"])
    assert len(set(blocked["ids"].tolist())) == blocked["ids"].size
    for f, atol in (("count", 1e-12), ("sum", 1e-9), ("m2", 1e-6)):
        assert np.allclose(
            whole[f], blocked[f], rtol=1e-12, atol=atol, equal_nan=True
        ), f
    for f in ("min", "max"):
        assert np.array_equal(whole[f], blocked[f], equal_nan=True), f


def _gb(n=96):
    # UTM 30N, 30 m, over Wiltshire: inside the BNG grid, a frame foreign to it
    return _tif(_scene(n), "EPSG:32630", from_origin(600000.0, 5700000.0, 30.0, 30.0))


@pytest.mark.parametrize("coverage", ["sparse", "complete"])
@pytest.mark.parametrize(
    "grid,res,make,assignment",
    [
        ("quadbin", 18, _utm, "covering"),
        ("quadbin", 18, _utm, "centroid"),
        ("bng", 4, _gb, "covering"),
        ("bng", 4, _gb, "centroid"),
    ],
    ids=["quadbin-covering", "quadbin-centroid", "bng-covering", "bng-centroid"],
)
def test_blocks_of_quadbin_and_bng_in_a_native_frame_give_the_single_pass_states(
    grid, res, make, assignment, coverage, monkeypatch
):
    b = make()
    kw = dict(res=res, grid=grid, assignment=assignment)
    whole = _run(b, coverage, ONE_BLOCK, monkeypatch, **kw)
    blocked = _run(b, coverage, 100, monkeypatch, **kw)
    if coverage == "complete":
        assert max(_run.blocks) > 1  # the complete pass was cut
    assert len(whole) > 300
    assert len({c["cellID"] for c in blocked}) == len(blocked)  # each cell once
    _assert_same(_arrays(whole), _arrays(blocked))
