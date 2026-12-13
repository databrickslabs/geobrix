"""The 1 m terrain of the scale tier: the jobs of the web tiles to z14 and the products of the slope step.

The GeoBrix calls are the raster and terrain tasks' (tested in test_raster.py and test_terrain.py); the dev run checks them at scale.
"""

from shapely.geometry import box

from tiles import _terrain as X
from tiles import scale_terrain as S

AOI = box(-103.8, 31.4, -103.0, 31.9)  # about Loving and Ward


def test_each_zoom_reads_windows_of_z11_tiles_at_its_pixel_size_from_z12():
    jobs = S.jobs_for("dem.vrt", AOI)
    assert {j.zmin for j in jobs} == set(range(12, 15)) and all(j.zmin == j.zmax for j in jobs)
    for z in range(12, 15):
        mine = [j for j in jobs if j.zmin == z]
        assert mine and all(j.geom and j.owner[0] == X.PARENT_ZOOM for j in mine)
        assert {j.res for j in mine} == {round(X.pixel_m(z), 3)}
    # the coarsest window: a z11 tile and a z14 tile of margin each side, read at z12's pixel size (32 m) from the 1/8 (8 m) overview
    assert round(X.pixel_m(12)) == 32


def test_a_vrt_minted_before_the_overview_list_is_minted_again(tmp_path):
    v = tmp_path / "m.vrt"
    v.write_text("<VRTDataset><VRTRasterBand/></VRTDataset>")
    assert not S.lists_overviews(str(v)) and not S.lists_overviews(str(tmp_path / "none.vrt"))
    v.write_text('<VRTDataset><VRTRasterBand><OverviewList resampling="nearest">2 4 8</OverviewList></VRTRasterBand></VRTDataset>')
    assert S.lists_overviews(str(v))


def test_the_slope_step_makes_the_grade_and_its_overlay_on_overlapping_tiles():
    names = [n for n, _, _ in S.products()]
    assert names == ["slope_1m", "slope_overlay_1m"]
    assert all(overlap >= 1 for _, overlap, _ in S.products())
    p = S.paths({"catalog": "c", "schema": "s", "volume": "v"})
    assert p["dem"] == "/Volumes/c/s/v/cogs/scale/dem1m.vrt" and p["slope"].endswith("slope_1m.vrt")


def test_hero_does_nothing(capsys):
    assert S.main(["--step", "slope", "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out


def test_slope_parts_are_whole_tile_rows_that_cover_the_mosaic_once():
    height = 10 * 1024 + 300  # 11 tile rows, the last one short
    got = [S.part_rows(height, k, 4) for k in range(1, 5)]
    assert got[0] == (0, 3 * 1024) and got[-1][1] >= height
    assert all(a[1] == b[0] for a, b in zip(got, got[1:])) and all(r0 % 1024 == 0 for r0, _ in got)
    import pytest

    with pytest.raises(SystemExit, match="Fix"):
        S.part_rows(height, 5, 4)


def test_a_part_run_again_makes_only_the_tiles_it_has_no_cog_for(tmp_path):
    wins = [(0, 0, 1024, 1024), (1013, 0, 1024, 1024), (0, 1013, 1024, 1024)]
    (tmp_path / f"{S.tile_stem('slope_1m', wins[1])}.tif").write_bytes(b"x")
    assert S.missing(wins, "slope_1m", str(tmp_path)) == [wins[0], wins[2]]
    assert S.tile_stem("slope_1m", (1013, 2026, 5, 5)) == "slope_1m_r02026_c01013"
    assert S.missing(wins, "slope_1m", str(tmp_path / "none")) == wins


def test_a_cog_that_does_not_open_is_found_and_its_window_named(tmp_path):
    good, cut = tmp_path / "slope_1m_r00000_c01013.tif", tmp_path / "slope_1m_r01013_c00000.tif"
    good.write_bytes(b"g")
    cut.write_bytes(b"c")

    class D:
        width = height = 4

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

    def opener(path):
        if path.endswith("c00000.tif"):
            raise OSError("not recognized as being in a supported file format")
        return D()

    assert S.unreadable([str(good), str(cut)], opener=opener) == [str(cut)]
    wins = [(0, 0, 1024, 1024), (1013, 0, 1024, 1024), (0, 1013, 1024, 1024)]
    assert S.window_of(cut.stem, wins) == (0, 1013, 1024, 1024) and S.window_of("slope_1m", wins) is None


def test_a_mosaic_of_the_same_cogs_is_kept(tmp_path):
    v = tmp_path / "m.vrt"
    assert S.vrt_sources(str(v)) == -1
    v.write_text('<VRTDataset><VRTRasterBand><ComplexSource><SourceFilename>a</SourceFilename></ComplexSource><ComplexSource><SourceFilename>b</SourceFilename></ComplexSource></VRTRasterBand></VRTDataset>')
    assert S.vrt_sources(str(v)) == 2


def test_a_re_registered_mosaic_replaces_its_own_row_and_keeps_the_others():
    old = [{"name": "naip_2012", "x": 1}, {"name": "slope_1m", "x": 2}]
    got = S.merged_rows(old, [{"name": "slope_1m", "x": 3}])
    assert got == [{"name": "naip_2012", "x": 1}, {"name": "slope_1m", "x": 3}]


def test_a_file_that_shows_late_on_the_driver_is_waited_for():
    seen = {"a": 0, "b": 0}

    def exists(p):
        seen[p] += 1
        return p == "a" or seen[p] >= 3  # b shows on the third look

    assert S.wait_for(["a", "b"], exists=exists, sleep=lambda s: None) == []
    assert S.wait_for(["c"], tries=3, exists=lambda p: False, sleep=lambda s: None) == ["c"]


def test_a_cog_made_on_the_driver_by_the_writer_commit_counts_as_the_tiles_cog():
    assert S.cog_stem("/d/USGS_1M_13_x61y353.tif.cog") == "USGS_1M_13_x61y353" == S.cog_stem("/d/USGS_1M_13_x61y353.tif")
    assert S.cog_stem("/d/slope_1m_r00000_c01013.tif") == "slope_1m_r00000_c01013"
