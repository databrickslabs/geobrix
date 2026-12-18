"""The lon/lat (EPSG:4326) complete-coverage pass builds its candidate cells a block at a time.

The reference below is the pass as it was: one polyfill of the raster's bounding box, then a shapely test of each cell
that is not already in the result. The blocked pass must give the same extra cells (as a set; the order of cells is not
part of the result) and no cell twice.
"""

import numpy as np
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.core import gridagg
from databricks.labs.gbx.pyrx.core.tessellate import (
    _cell_geom,
    _cell_is_valid,
    _encode_cellid,
    _has_positive_area_overlap,
    _polyfill_cells,
)


def _tif(
    n=96,
    seed=3,
    valid=0.2,
    origin=(-93.70, 42.05),
    px=0.0003,
    nodata=-9999.0,
    crs="EPSG:4326",
):
    rng = np.random.default_rng(seed)
    data = (1000 + rng.random((n, n)) * 100).astype("float32")
    blocks = np.kron(rng.random((-(-n // 8), -(-n // 8))) < valid, np.ones((8, 8)))
    data[~blocks[:n, :n].astype(bool)] = nodata
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=n,
            height=n,
            count=1,
            dtype="float32",
            crs=crs,
            transform=from_origin(origin[0], origin[1], px, px),
            nodata=nodata,
        ) as dst:
            dst.write(data, 1)
        return mf.read()


def _reference_extra(result_ids, ds, resolution, grid, conf=None):
    """The cell ids the pass as it was adds to a result that holds ``result_ids``."""
    from shapely.geometry import box

    bbox = box(*ds.bounds)
    known = set(result_ids)
    out = []
    for cell in _polyfill_cells(bbox, resolution, grid, conf=conf):
        if not _cell_is_valid(cell, grid, conf=conf):
            continue
        encoded = _encode_cellid(cell, grid, conf=conf)
        if encoded in known:
            continue
        if _has_positive_area_overlap(_cell_geom(cell, grid, conf=conf), bbox):
            out.append(encoded)
    return out


def _sparse(ds, res, grid, assignment):
    return gridagg.raster_to_grid_partial(
        ds, res, grid, coverage="sparse", assignment=assignment
    )[0]


@pytest.mark.parametrize("assignment", ["covering", "centroid"])
@pytest.mark.parametrize("agg", [gridagg._PARTIAL, "count", "avg"])
@pytest.mark.parametrize("block", [10**12, 4000], ids=["one-block", "blocks"])
def test_the_blocked_pass_adds_the_cells_the_reference_adds(
    assignment, agg, block, monkeypatch
):
    monkeypatch.setattr(gridagg, "_BLOCK_CELLS", block)
    with MemoryFile(_tif()) as mf, mf.open() as ds:
        band = gridagg._raster_to_grid(
            ds, 12, "h3", agg, coverage="sparse", assignment=assignment
        )[0]
        full = gridagg._raster_to_grid(
            ds, 12, "h3", agg, coverage="complete", assignment=assignment
        )[0]
        ids = [r["cellID"] for r in band]
        got = [r["cellID"] for r in full][len(band) :]
        want = _reference_extra(ids, ds, 12, "h3")
    assert len(want) > 1000  # the case is not vacuous
    assert len(got) == len(set(got))  # each cell once
    assert set(got) == set(want)
    assert [r["cellID"] for r in full][
        : len(band)
    ] == ids  # the cells already there, in place


def test_a_raster_larger_than_a_block_is_cut_into_several(monkeypatch):
    monkeypatch.setattr(gridagg, "_BLOCK_CELLS", 4000)
    calls = []
    real = gridagg._blocked_cells
    monkeypatch.setattr(
        gridagg,
        "_blocked_cells",
        lambda boxes, *a, **k: calls.append(len(boxes)) or real(boxes, *a, **k),
    )
    with MemoryFile(_tif()) as mf, mf.open() as ds:
        gridagg.raster_to_grid_partial(
            ds, 12, "h3", coverage="complete", assignment="centroid"
        )
    assert calls and max(calls) > 1


def test_the_known_cells_are_not_turned_back_into_a_python_set(monkeypatch):
    # a band of columns stays columns: no set of its ids is built for the complete pass
    real = set
    built = []

    class Spy(set):
        def __init__(self, *a):
            super().__init__(*a)
            built.append(len(self))

    monkeypatch.setattr(gridagg, "set", Spy, raising=False)
    with MemoryFile(_tif()) as mf, mf.open() as ds:
        gridagg.raster_to_grid_partial(
            ds, 12, "h3", coverage="complete", assignment="covering"
        )
    assert real is set and not [n for n in built if n > 1000]


def test_complete_columns_hold_the_extras_as_columns():
    with MemoryFile(_tif()) as mf, mf.open() as ds:
        (band,) = gridagg.raster_to_grid_partial_columns(
            ds, 12, "h3", coverage="complete", assignment="covering"
        )
    assert isinstance(band, gridagg.CellStates) and band.empty is not None
    assert band.ids.dtype == np.int64 and int(band.empty.sum()) > 1000


@pytest.mark.parametrize(
    "grid,res",
    [("quadbin", 20), ("h3", 9)],
    ids=["quadbin", "h3-coarse"],
)
def test_the_other_lonlat_grids_add_the_cells_the_reference_adds(grid, res):
    with MemoryFile(_tif(px=0.0003)) as mf, mf.open() as ds:
        band = _sparse(ds, res, grid, "centroid")
        full = gridagg.raster_to_grid_partial(
            ds, res, grid, coverage="complete", assignment="centroid"
        )[0]
        want = _reference_extra([r["cellID"] for r in band], ds, res, grid)
    got = [r["cellID"] for r in full][len(band) :]
    assert set(got) == set(want) and len(got) == len(set(got))


@pytest.mark.parametrize(
    "lo,hi,side",
    [
        (
            0.0,
            0.3,
            0.1,
        ),  # 0.3 / 0.1 is 2.9999999999999996: arange gives a point past hi
        (-93.7, -93.67, 0.01),
        (42.0, 42.3, 0.1),
        (10.0, 10.0, 0.5),  # a zero-width box
        (0.0, 0.05, 1.0),  # narrower than a block
        (-180.0, 180.0, 90.0),
    ],
)
def test_block_edges_never_leave_an_empty_or_reversed_block(lo, hi, side):
    edges = gridagg._block_edges(lo, hi, side)
    assert edges[0] == lo and edges[-1] == hi and len(edges) >= 2
    widths = np.diff(edges)
    if hi > lo:
        assert (widths > 0).all()
        assert (widths <= side * (1 + 1e-9)).all()
    else:
        assert len(edges) == 2


def test_the_old_edges_could_leave_a_reversed_block():
    # the case the helper exists for: arange reaches the end by rounding, so the appended end gives a block of width 0
    old = np.append(np.arange(0.0, 0.07, 0.01), 0.07)
    assert (np.diff(old) <= 0).any()


@pytest.mark.parametrize("res", [4, 5], ids=["100m", "10m"])
@pytest.mark.parametrize("assignment", ["covering", "centroid"])
def test_the_bng_complete_pass_adds_the_cells_the_reference_adds(res, assignment):
    # a raster in EPSG:27700 is gridded planar: the reference is the loop as it was, over the BNG references (strings)
    b = _tif(crs="EPSG:27700", origin=(530000.0, 180000.0), px=10.0, valid=0.15)
    with MemoryFile(b) as mf, mf.open() as ds:
        band = _sparse(ds, res, "bng", assignment)
        full = gridagg.raster_to_grid_partial(
            ds, res, "bng", coverage="complete", assignment=assignment
        )[0]
        want = _reference_extra([r["cellID"] for r in band], ds, res, "bng")
    got = [r["cellID"] for r in full][len(band) :]
    assert len(want) > 50  # the case is not vacuous
    assert isinstance(got[0], str)
    assert set(got) == set(want) and len(got) == len(set(got))
    assert [r["cellID"] for r in full][: len(band)] == [r["cellID"] for r in band]
