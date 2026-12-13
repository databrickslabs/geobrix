"""mint_vrt lists the overviews its members share, and gbx_rst_fromfile judges a read of a level by its sources.

GDAL shows no overview of a VRT of two or more sources unless the VRT lists them. mint_vrt lists the factors every
member has (``<OverviewList>``), and a read at a level decodes each member's own overview. The read cap of
``gbx_rst_fromfile`` counts what the sources the window covers decode, so a listed level over a source with no
overview is refused, as the full-resolution read it is.

Pure Python (no Spark, no JAR).

Run (in Docker):
    bash scripts/commands/gbx-test-python.sh \\
        --path python/geobrix/test/ds/test_mosaic_mint_overviews.py \\
        --log mosaic-mint-overviews.log
"""

from __future__ import annotations

import os
from test._volume_safe import open_raster

import numpy as np
import pytest
import rasterio
import shapely.geometry as sg
from rasterio.enums import Resampling
from rasterio.io import MemoryFile
from rasterio.transform import from_origin

from databricks.labs.gbx.ds._mosaic import mint_vrt
from databricks.labs.gbx.ds.file_gbx import StageTooLargeError
from databricks.labs.gbx.pyrx.functions import _fromfile_impl

SIZE = 512  # pixels a side of a member
LEFT, TOP = 500000.0, 4000000.0
ND = -9999.0
# One member at full resolution decodes to 1 MiB (512 x 512 float32), over this cap; at 1/8 the whole 2 x 2 grid is
# 64 KiB, under it.
CAP = 512 * 1024


def _profile(col, row, crs="EPSG:32613", left=LEFT, top=TOP, res=1.0, size=SIZE):
    return dict(
        driver="GTiff",
        width=size,
        height=size,
        count=1,
        dtype="float32",
        crs=crs,
        transform=from_origin(
            left + col * size * res, top - row * size * res, res, res
        ),
        nodata=ND,
        tiled=True,
        blockxsize=256,
        blockysize=256,
    )


def _cog(path, col=0, row=0, levels=(2, 4, 8), seed=0, **grid):
    """A tiled GTiff of noise (an overview of it is no decimation of it), with internal overviews at ``levels``."""
    data = np.random.default_rng(seed).integers(0, 1000, (SIZE, SIZE)).astype("float32")
    with open_raster(str(path), "w", **_profile(col, row, **grid)) as ds:
        ds.write(data, 1)
        if levels:
            ds.build_overviews(list(levels), Resampling.average)
    return str(path)


def _marked(path, col=0, row=0, **grid):
    """Full resolution all 1, its overviews (an external .ovr) all 7: a read that is 7 came from the overviews."""
    prof = _profile(col, row, **grid)
    with open_raster(str(path), "w", **prof) as ds:
        ds.write(np.ones((SIZE, SIZE), "float32"), 1)
    marker = f"{path}.marker.tif"
    with open_raster(marker, "w", **prof) as ds:
        ds.write(np.full((SIZE, SIZE), 7, "float32"), 1)
    with rasterio.Env(TIFF_USE_OVR=True), open_raster(marker, "r+") as ds:
        ds.build_overviews([2, 4, 8], Resampling.nearest)
    os.replace(marker + ".ovr", f"{path}.ovr")
    os.remove(marker)
    return str(path)


def _grid(tmp_path, levels=((2, 4, 8),) * 4):
    return [
        _cog(tmp_path / f"t{i}.tif", i % 2, i // 2, lv, seed=i)
        for i, lv in enumerate(levels)
    ]


def _overviews(vrt):
    with rasterio.open(vrt) as ds:
        return ds.overviews(1)


def _read(vrt, resolution=8.0, geom=None):
    t = _fromfile_impl(
        vrt, "GTiff", True, cap_bytes=CAP, geom=geom, resolution=resolution
    )
    with MemoryFile(bytes(t["raster"])) as mf, mf.open() as ds:
        return ds.read(1)


def _at_level(paths, level, factor, cols=2):
    """Each member's own overview ``level``, placed as the grid places it."""
    side = SIZE // factor
    rows = (len(paths) + cols - 1) // cols
    out = np.full((rows * side, cols * side), ND, "float32")
    for i, p in enumerate(paths):
        with rasterio.open(p, overview_level=level) as ds:
            r, c = divmod(i, cols)
            out[r * side : (r + 1) * side, c * side : (c + 1) * side] = ds.read(1)
    return out


def test_a_mosaic_of_cogs_lists_the_overviews_they_all_have(tmp_path):
    paths = _grid(tmp_path)
    vrt = mint_vrt(paths)
    assert _overviews(vrt) == [2, 4, 8]
    assert '<OverviewList resampling="nearest">2 4 8</OverviewList>' in open(vrt).read()
    out = str(tmp_path / "o" / "m.vrt")
    assert _overviews(mint_vrt(paths, out=out)) == [2, 4, 8]


def test_a_read_at_one_eighth_passes_the_cap_and_is_each_sources_overview(tmp_path):
    paths = _grid(tmp_path)
    vrt = mint_vrt(paths)
    got = _read(vrt)
    want = _at_level(paths, 2, 8)
    assert got.shape == (128, 128)
    assert np.array_equal(got, want)
    with rasterio.open(
        vrt
    ) as ds:  # not a decimation of full resolution: the overviews were read
        assert not np.array_equal(got, ds.read(1)[::8, ::8])


def test_a_mosaic_of_sources_without_overviews_lists_none_and_is_refused(tmp_path):
    vrt = mint_vrt(_grid(tmp_path, levels=((),) * 4))
    assert _overviews(vrt) == []
    assert "OverviewList" not in open(vrt).read()
    with pytest.raises(StageTooLargeError, match="Fix:"):
        _read(vrt)


def test_one_member_without_overviews_lists_none_and_is_refused(tmp_path):
    vrt = mint_vrt(_grid(tmp_path, levels=((2, 4, 8),) * 3 + ((),)))
    assert _overviews(vrt) == []
    with pytest.raises(StageTooLargeError, match="Fix:"):
        _read(vrt)


def test_the_finest_common_levels_are_listed_and_read(tmp_path):
    paths = _grid(tmp_path, levels=((2, 4),) + ((2, 4, 8),) * 3)
    vrt = mint_vrt(paths)
    assert _overviews(vrt) == [2, 4]
    got = _read(
        vrt, resolution=8.0
    )  # the coarsest listed level at least that fine: 1/4
    assert np.array_equal(got, _at_level(paths, 1, 4))


def _list_overviews(vrt):
    """The VRT as another tool may write it: an <OverviewList> whatever its sources hold."""
    text = (
        open(vrt)
        .read()
        .replace("</VRTDataset>", "<OverviewList>2 4 8</OverviewList></VRTDataset>")
    )
    with open(vrt, "w") as fh:
        fh.write(text)


def test_a_listed_level_over_sources_without_overviews_is_refused(tmp_path):
    vrt = mint_vrt(_grid(tmp_path, levels=((),) * 4), out=str(tmp_path / "m.vrt"))
    _list_overviews(vrt)
    assert _overviews(vrt) == [
        2,
        4,
        8,
    ]  # GDAL reports the level, and would read every source at full resolution
    with pytest.raises(StageTooLargeError, match="have no overview at 1/8") as err:
        _read(vrt)
    assert "4 of the 4 sources" in str(err.value) and "Fix:" in str(err.value)


def test_a_listed_level_is_judged_by_the_sources_the_window_covers(tmp_path):
    vrt = mint_vrt(
        _grid(tmp_path, levels=((2, 4, 8),) * 3 + ((),)), out=str(tmp_path / "m.vrt")
    )
    _list_overviews(vrt)
    inside_first = sg.box(LEFT + 50, TOP - SIZE + 50, LEFT + SIZE - 50, TOP - 50)
    assert _read(vrt, geom=inside_first.wkb).shape == (52, 52)
    last = sg.box(
        LEFT + SIZE + 50, TOP - 2 * SIZE + 50, LEFT + 2 * SIZE - 50, TOP - SIZE - 50
    )
    with pytest.raises(StageTooLargeError, match="1 of the 1 sources.*t3.tif"):
        _read(vrt, geom=last.wkb)


def _warped_set(tmp_path, foreign=_marked):
    """Two members in UTM 13 and one in UTM 14 beside them, which the mosaic warps; each with overviews."""
    a = _marked(tmp_path / "a.tif", 0, 0)
    b = _marked(tmp_path / "b.tif", 1, 0)
    # UTM 14 at the same place, in its own coordinates (a warp, not a copy)
    from pyproj import Transformer

    x, y = Transformer.from_crs(32613, 32614, always_xy=True).transform(
        LEFT + 2 * SIZE, TOP
    )
    c = foreign(tmp_path / "c.tif", 0, 0, crs="EPSG:32614", left=round(x), top=round(y))
    return [a, b, c]


def test_warped_members_carry_their_sources_overviews(tmp_path):
    paths = _warped_set(tmp_path)
    vrt = mint_vrt(paths, out=str(tmp_path / "o" / "m.vrt"), crs="EPSG:32613")
    assert any(f.startswith("m_warped_") for f in os.listdir(tmp_path / "o"))
    assert _overviews(vrt) == [2, 4, 8]
    got = _read(vrt)
    valid = got[got != ND]
    assert valid.size and set(np.unique(valid)) == {
        7.0
    }  # every member, the warped one too, read at its overview


def test_a_warped_member_without_overviews_lists_none(tmp_path):
    def plain(path, col, row, **grid):
        return _cog(path, col, row, levels=(), **grid)

    paths = _warped_set(tmp_path, foreign=plain)
    vrt = mint_vrt(paths, crs="EPSG:32613")
    assert _overviews(vrt) == []
    with pytest.raises(StageTooLargeError, match="Fix:"):
        _read(vrt)


def test_a_member_rewritten_in_place_is_judged_again_in_the_next_task(
    tmp_path, monkeypatch
):
    """The headers are opened once in a task: a member rewritten without overviews under the same VRT stays trusted
    in that task, and the next task judges it again."""
    from databricks.labs.gbx.pyrx.core import vrt_decode

    task = [(1, 1)]
    monkeypatch.setattr(vrt_decode, "_task", lambda: task[0])
    paths = _grid(tmp_path)
    vrt = mint_vrt(paths, out=str(tmp_path / "m.vrt"))
    assert _read(vrt).shape == (128, 128)
    _cog(paths[3], 1, 1, levels=(), seed=3)  # the VRT is unchanged
    assert _read(vrt).shape == (128, 128)  # the same task
    task[0] = (1, 2)
    with pytest.raises(StageTooLargeError, match="1 of the 4 sources.*t3.tif"):
        _read(vrt)
