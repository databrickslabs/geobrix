"""The session helpers of the terrain functions: the one warning per worker process."""

import warnings

import pytest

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


# --- a source that opens but cannot be read: NULL, one warning ----------------------------------------------------
def _truncated():
    from databricks.labs.gbx.bench import oracles

    return oracles._build("tile_dem_truncated", "/unused")


def _unreadable(caught):
    return [
        str(w.message) for w in caught if "gives NULL, not an image" in str(w.message)
    ]


def test_terrainxyz_of_a_truncated_source_is_null_with_one_warning(monkeypatch):
    monkeypatch.setattr(fx, "_TERRAIN_UNREADABLE_WARNED", set())
    tile = _truncated()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        got = [fx._terrainxyz_udf.func(tile, 10, 511, 340) for _ in range(3)]
    assert got == [None, None, None]
    assert len(_unreadable(caught)) == 1


def test_terrainxyz_still_renders_a_tile_of_the_truncated_source_that_reads(
    monkeypatch,
):
    """The intact top rows of the file render: a damaged file is not damaged everywhere."""
    monkeypatch.setattr(fx, "_TERRAIN_UNREADABLE_WARNED", set())
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        png = fx._terrainxyz_udf.func(_truncated(), 12, 2047, 1360)
    assert png is not None and png[:4] == b"\x89PNG"
    assert not _unreadable(caught)


def test_terrainpyramid_of_a_truncated_source_skips_the_tiles_that_fail(monkeypatch):
    monkeypatch.setattr(fx, "_TERRAIN_UNREADABLE_WARNED", set())
    udtf = getattr(fx._RstTerrainPyramidUDTF, "_f", fx._RstTerrainPyramidUDTF)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        rows = list(udtf._cls().eval(_truncated(), 10, 12, None, None, 64))
    # 21 tiles over zooms 10 to 12: the top block rows read, the rest do not
    assert 0 < len(rows) < 21
    assert all(z >= 11 for z, _, _, _ in rows)
    assert all(b[:4] == b"\x89PNG" for _, _, _, b in rows)
    assert len(_unreadable(caught)) == 1


def test_a_failure_of_the_render_that_is_not_gdals_still_raises(monkeypatch):
    from databricks.labs.gbx.pyrx.core import terrain

    def broken(*_a, **_k):
        raise RuntimeError("render failed")

    monkeypatch.setattr(terrain, "render_terrain_tile", broken)
    with pytest.raises(RuntimeError, match="render failed"):
        fx._terrainxyz_udf.func(_truncated(), 12, 2047, 1360)
    udtf = getattr(fx._RstTerrainPyramidUDTF, "_f", fx._RstTerrainPyramidUDTF)
    with pytest.raises(RuntimeError, match="render failed"):
        list(udtf._cls().eval(_truncated(), 11, 11, None, None, 64))


def test_a_fill_warns_once_per_function_in_a_process_and_names_n_and_m(monkeypatch):
    monkeypatch.setattr(fx, "_TERRAIN_FILL_WARNED", set())
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for n in (37, 12):
            fx._warn_terrain_filled("gbx_rst_terrainxyz", n, 65536, 0.0)
        fx._warn_terrain_filled(
            "gbx_rst_terrainpyramid", 0, 65536, 0.0
        )  # nothing filled: no warning
    texts = [str(w.message) for w in caught]
    assert texts == ["gbx_rst_terrainxyz: 37 pixels of 65536 had no height and took nodata_height=0.0 m. "
                     "Fix: lay a coarser DEM under the source (mint_vrt with it first) so every pixel has a height, or pass nodata_height"]  # fmt: skip
