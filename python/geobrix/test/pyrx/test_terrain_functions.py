"""The session helpers of the terrain functions: the one warning per worker process."""

import warnings

from databricks.labs.gbx.pyrx import functions as fx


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


def test_a_clamp_warns_once_per_function_in_a_process(monkeypatch):
    monkeypatch.setattr(fx, "_TERRAIN_CLAMP_WARNED", set())
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for n in (5, 9, 1):
            fx._warn_terrain_clamped("gbx_rst_terrainxyz", "terrain-rgb", n)
        fx._warn_terrain_clamped(
            "gbx_rst_terrainxyz", "terrain-rgb", 0
        )  # nothing clamped: no warning
        fx._warn_terrain_clamped("gbx_rst_terrainpyramid", "terrarium", 3)
    texts = [str(w.message) for w in caught]
    assert len(texts) == 2
    assert "5 pixels" in texts[0] and "terrain-rgb height range" in texts[0]
    assert all("were clamped. Fix:" in t for t in texts)
