"""The session helpers of the terrain functions: the tile-grid check and the one warning per worker process."""

import warnings

import pytest

from databricks.labs.gbx.pyrx import functions as fx


@pytest.mark.parametrize(
    "z,x,y,ok",
    [
        (0, 0, 0, True),
        (10, 511, 340, True),
        (20, 2**20 - 1, 2**20 - 1, True),
        (21, 0, 0, False),  # past the zoom cap
        (-1, 0, 0, False),
        (10, 1024, 0, False),  # a column past 2^z - 1
        (10, 0, 1024, False),
        (10, -1, 0, False),
        (0, 1, 0, False),
    ],
)
def test_a_tile_is_in_the_grid_when_z_is_capped_and_x_and_y_fit_the_zoom(z, x, y, ok):
    assert fx._terrain_in_grid(z, x, y) is ok


def test_an_unreadable_tile_warns_once_per_function_in_a_process(monkeypatch):
    monkeypatch.setattr(fx, "_TERRAIN_UNREADABLE_WARNED", set())
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for _ in range(3):
            fx._warn_terrain_unreadable("gbx_rst_terrainxyz", "bad bytes")
        fx._warn_terrain_unreadable("gbx_rst_terrainpyramid", "bad bytes")
    texts = [str(w.message) for w in caught]
    assert len(texts) == 2
    assert all("gives NULL, not an image" in t and "Fix:" in t for t in texts)
