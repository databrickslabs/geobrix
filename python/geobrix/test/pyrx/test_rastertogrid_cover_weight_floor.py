"""The per-pixel covering loops keep a (cell, pixel) pair only above ``_COVER_WEIGHT_FLOOR``, as the vectorised pass does.

GEOS reports an overlap of ~1e-20 of a pixel for a pair that only touches (near a distorted cell, or where two cells'
edges meet): the loops used to keep it as a weight. A real overlap that small carries no measurable mass, so dropping it
changes a cell's state by at most the floor per pixel, and the cells it alone made appear are gone.
"""

import numpy as np
import shapely
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.pyrx.core import gridagg, tessellate

FLOOR = gridagg._COVER_WEIGHT_FLOOR


def test_the_loop_drops_a_pair_whose_overlap_is_below_the_floor(monkeypatch):
    # one 1 x 1 pixel; the only candidate cell is a strip 1e-20 wide along its west edge
    strip = shapely.box(-1.0, 0.0, 1e-20, 1.0)
    monkeypatch.setattr(gridagg, "_H3_COVERING_VECTORISED", False)
    monkeypatch.setattr(tessellate, "_polyfill_cells", lambda *a, **k: [7])
    monkeypatch.setattr(tessellate, "_cell_geom", lambda *a, **k: strip)
    monkeypatch.setattr(tessellate, "_encode_cellid", lambda c, *a, **k: c)
    monkeypatch.setattr(gridagg, "_missed_cells", lambda *a, **k: [])
    band, mask = np.array([[5.0]]), np.array([[True]])
    gt = (0.0, 1.0, 0.0, 1.0, 0.0, -1.0)
    out = gridagg._covering_band(None, 1, band, mask, 7, "h3", "avg", gt)
    assert (
        out == []
    )  # without the floor the sliver's cell is kept, with a weight of 1e-20


def test_the_loop_keeps_a_pair_above_the_floor(monkeypatch):
    half = shapely.box(-1.0, 0.0, 0.5, 1.0)  # half the pixel
    monkeypatch.setattr(gridagg, "_H3_COVERING_VECTORISED", False)
    monkeypatch.setattr(tessellate, "_polyfill_cells", lambda *a, **k: [7])
    monkeypatch.setattr(tessellate, "_cell_geom", lambda *a, **k: half)
    monkeypatch.setattr(tessellate, "_encode_cellid", lambda c, *a, **k: c)
    monkeypatch.setattr(gridagg, "_missed_cells", lambda *a, **k: [])
    band, mask = np.array([[5.0]]), np.array([[True]])
    gt = (0.0, 1.0, 0.0, 1.0, 0.0, -1.0)
    out = gridagg._covering_band(None, 1, band, mask, 7, "h3", "count", gt)
    assert out == [{"cellID": 7, "measure": 0.5}]


def test_the_native_loop_keeps_only_weights_above_the_floor(monkeypatch):
    # the native per-pixel loop (a rotated geotransform): the GEOS weights of its pairs go through the same floor.
    # Every third candidate cell gets only 1e-20 slivers, the others 0.25 a pair.
    def fake(frame, cells, pair_cell, pair_pix, *a):
        return np.where(np.asarray(pair_cell) % 3 == 0, 1e-20, 0.25)

    monkeypatch.setattr(gridagg, "_native_pair_weights", fake)
    b = _rotated_tile()

    def least_count(floor):
        monkeypatch.setattr(gridagg, "_COVER_WEIGHT_FLOOR", floor)
        with MemoryFile(b) as mf, mf.open() as ds:
            out = gridagg.raster_to_grid_partial(
                ds, 12, "h3", coverage="sparse", assignment="covering"
            )[0]
        return min(c["count"] for c in out)

    assert least_count(0.0) < 1e-10  # the old rule: a cell made of slivers appears
    assert least_count(FLOOR) >= 0.25  # the floor: it does not


def _rotated_tile():
    from rasterio.transform import Affine

    data = np.arange(36, dtype="float32").reshape(6, 6) + 1.0
    tr = Affine(30.0, 3.0, 446000.0, 3.0, -30.0, 4650000.0)  # a rotated geotransform
    with MemoryFile() as mf:
        with mf.open(
            driver="GTiff",
            width=6,
            height=6,
            count=1,
            dtype="float32",
            crs="EPSG:32615",
            transform=tr,
            nodata=-9999.0,
        ) as dst:
            dst.write(data, 1)
        return mf.read()


def _utm_tile(n=40):
    y, x = np.mgrid[0:n, 0:n]
    data = (1.0 + (x * 7 + y * 3) % 17).astype("float32")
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
        return mf.read()


def test_the_floor_changes_a_state_by_at_most_the_floor_a_pixel(monkeypatch):
    # res 9 cells (~0.1 km2) hold many 30 m pixels, so the per-pixel loop runs; the old rule is the floor at 0
    b = _utm_tile()

    def run(floor):
        monkeypatch.setattr(gridagg, "_COVER_WEIGHT_FLOOR", floor)
        with MemoryFile(b) as mf, mf.open() as ds:
            cells = gridagg.raster_to_grid_partial(
                ds, 9, "h3", coverage="sparse", assignment="covering"
            )[0]
        return {c["cellID"]: c for c in cells}

    new, old = run(FLOOR), run(0.0)
    assert set(new) <= set(old)
    pixels = 40 * 40
    for cid, c in old.items():
        n = new.get(cid)
        if n is None:  # a cell only slivers reached
            assert c["count"] <= FLOOR * pixels
            continue
        assert abs(n["count"] - c["count"]) <= FLOOR * pixels
        assert (
            abs(n["sum"] - c["sum"]) <= FLOOR * pixels * 20.0
        )  # values are at most 17
