"""A cell whose ring lies wholly inside one pixel takes a shorter way to its weight, with the same bits.

The overlap of a ring and a box is the contour integral of ``_box_overlap_area``; for a ring strictly inside the box
the clamps are the identity and the separating-axis tests find nothing, so the integral is the ring's own area,
``|sum(dy * (x + dx / 2))|``. ``_box_pairs`` computes that for those pairs only, and the full routine for the rest, so
the weights are bit for bit the ones the full routine gives all of them.
"""

import numpy as np
import pytest
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.core import gridagg


def _hexes(lon, lat, res, k=1):
    from h3.api import basic_int as h3i

    centre = h3i.latlng_to_cell(lat, lon, res)
    cells = list(h3i.grid_disk(centre, k))
    return cells, gridagg._h3_hexagons(cells)


def _grid(n=20, px=0.0003, seed=1):
    rng = np.random.default_rng(seed)
    gt = (-93.70, px, 0.0, 42.05, 0.0, -px)
    band = rng.normal(size=(n, n))
    mask = rng.random((n, n)) < 0.8
    return band, mask, gt


def _pairs(cells_vxvy, band, mask, gt):
    vx, vy = cells_vxvy
    return gridagg._box_pairs(vx, vy, band, mask, gt, abs(gt[1] * gt[5]))


@pytest.mark.parametrize("res,px", [(12, 0.0003), (13, 0.0003), (9, 0.002)])
def test_the_short_way_gives_the_same_weights_bit_for_bit(res, px, monkeypatch):
    band, mask, gt = _grid(24, px)
    cells, rings = _hexes(-93.70 + 12 * px, 42.05 - 12 * px, res, k=12)
    monkeypatch.setattr(gridagg, "_H3_INSIDE_PIXEL_FAST", True)
    new = _pairs(rings, band, mask, gt)
    monkeypatch.setattr(gridagg, "_H3_INSIDE_PIXEL_FAST", False)
    old = _pairs(rings, band, mask, gt)
    assert len(new[0]) > 100
    for a, b in zip(new, old):
        assert np.array_equal(a, b)


def test_a_cell_inside_one_pixel_is_taken_the_short_way_and_the_rest_are_not(
    monkeypatch,
):
    band, mask, gt = _grid(24, 0.0003)
    mask[:] = True
    cells, rings = _hexes(-93.70 + 12 * 0.0003, 42.05 - 12 * 0.0003, 12, k=12)
    seen = []
    real = gridagg._box_overlap_area

    def spy(vx, vy, cell, *a):
        seen.append(len(cell))
        return real(vx, vy, cell, *a)

    monkeypatch.setattr(gridagg, "_box_overlap_area", spy)
    monkeypatch.setattr(gridagg, "_H3_INSIDE_PIXEL_FAST", True)
    cell, w, _ = _pairs(rings, band, mask, gt)
    short = sum(seen)
    seen.clear()
    monkeypatch.setattr(gridagg, "_H3_INSIDE_PIXEL_FAST", False)
    _pairs(rings, band, mask, gt)
    assert 0 < short < sum(seen)  # some pairs skipped the full routine, not all


def test_an_inside_cells_weight_is_its_area_over_the_pixel(monkeypatch):
    from shapely.geometry import Polygon

    band, mask, gt = _grid(24, 0.0003)
    mask[:] = True
    cells, (vx, vy) = _hexes(-93.70 + 12 * 0.0003, 42.05 - 12 * 0.0003, 13, k=3)
    cell, w, _ = _pairs((vx, vy), band, mask, gt)
    px = abs(gt[1] * gt[5])
    counts = np.bincount(cell, minlength=len(cells))
    for i in np.flatnonzero(counts == 1):  # a cell of one pair is inside one pixel
        area = Polygon(zip(vx[i], vy[i])).area
        assert w[cell == i][0] == pytest.approx(area / px, rel=1e-9)


def test_a_cell_near_a_pixel_edge_takes_the_full_routine(monkeypatch):
    # a unit square ring 1e-12 inside its box's west edge: inside, but within the margin of the edge
    vx = np.array([[1e-12, 0.5, 0.5, 1e-12]])
    vy = np.array([[0.2, 0.2, 0.8, 0.8]])
    seen = []
    real = gridagg._box_overlap_area
    monkeypatch.setattr(
        gridagg,
        "_box_overlap_area",
        lambda *a: seen.append(len(a[2])) or real(*a),
    )
    mask = np.array([[True]])
    gt = (0.0, 1.0, 0.0, 1.0, 0.0, -1.0)
    cell, w, _ = gridagg._box_pairs(vx, vy, np.array([[3.0]]), mask, gt, 1.0)
    assert seen == [1]
    assert w[0] == pytest.approx(0.3, abs=1e-9)


def test_end_to_end_partial_states_are_identical_with_and_without_it(monkeypatch):
    rng = np.random.default_rng(5)
    n = 80
    data = (1000 + rng.random((n, n)) * 100).astype("float32")
    data[rng.random((n, n)) < 0.2] = -9999.0
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=n,
            height=n,
            count=1,
            dtype="float32",
            crs="EPSG:32615",
            transform=from_origin(446000.0, 4650000.0, 30.0, 30.0),
            nodata=-9999.0,
        ) as dst:
            dst.write(data, 1)
        b = mf.read()

    def run(flag):
        monkeypatch.setattr(gridagg, "_H3_INSIDE_PIXEL_FAST", flag)
        with MemoryFile(b) as mf, mf.open() as ds:
            return gridagg.raster_to_grid_partial(
                ds, 12, "h3", coverage="sparse", assignment="covering"
            )[0]

    assert run(True) == run(False)  # same cells, same order, same floats
