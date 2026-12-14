"""The 1 m terrain of the scale tier: the jobs of the web tiles to z14 and the products of the slope step.

The GeoBrix calls are the raster and terrain tasks' (tested in test_raster.py and test_terrain.py); the dev run checks them at scale.
"""

import pytest
from shapely.geometry import box

from tiles import _terrain as X
from tiles import scale_terrain as S

AOI = box(-103.8, 31.4, -103.0, 31.9)  # about Loving and Ward


def test_each_zoom_reads_windows_of_z12_tiles_at_its_pixel_size():
    jobs = S.dem_jobs("dem.vrt", AOI)
    assert {j.zmin for j in jobs} == set(range(12, 15)) and all(j.zmin == j.zmax for j in jobs)
    for z in range(12, 15):
        mine = [j for j in jobs if j.zmin == z]
        assert mine and all(j.geom and j.owner[0] == S.DEM_ROOT_ZOOM for j in mine)
        assert {j.res for j in mine} == {round(X.pixel_m(z), 3)}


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


def _vrt(tmp_path, sources):
    body = "".join(
        f'<ComplexSource><SourceFilename relativeToVRT="0">{n}</SourceFilename>'
        f'<DstRect xOff="{x}" yOff="{y}" xSize="{dx}" ySize="{dy}"/></ComplexSource>'
        for n, (x, y, dx, dy) in sources
    )
    vrt = tmp_path / "dem1m.vrt"
    vrt.write_text(f'<VRTDataset rasterXSize="4000" rasterYSize="4000"><VRTRasterBand band="1">{body}</VRTRasterBand></VRTDataset>')
    return str(vrt)


def test_a_square_landed_again_names_both_states_tiles_and_only_their_windows_are_made_again(tmp_path):
    vrt = _vrt(tmp_path, [
        ("/v/USGS_1M_13_x60y355_NM_Project_2018.tif", (0, 0, 1000, 1000)),
        ("/v/USGS_1M_13_x60y355_TX_Project_2019.tif", (0, 0, 1000, 1000)),
        ("/v/USGS_1M_13_x61y354_TX_Project_2019.tif", (2000, 2000, 1000, 1000)),
    ])  # fmt: skip
    rects = S.square_rects(vrt, ["x60y355"])
    assert rects == [(0, 0, 1000, 1000)] * 2
    wins = [(0, 0, 512, 512), (900, 900, 512, 512), (1500, 0, 512, 512), (2000, 2000, 512, 512)]
    out = tmp_path / "p1"
    out.mkdir()
    for w in wins:
        (out / f"{S.tile_stem('slope_1m', w)}.tif").write_bytes(b"x")
    todo, redo = S.redo_plan(wins, "slope_1m", str(out), rects)
    assert redo == wins[:2] and todo == wins[:2]  # the window across the square's edge too, not the others
    S.drop_cogs(str(out), [S.tile_stem("slope_1m", w) for w in redo])
    assert sorted(p.name for p in out.iterdir()) == sorted(f"{S.tile_stem('slope_1m', w)}.tif" for w in wins[2:])
    assert S.redo_plan(wins, "slope_1m", str(out), []) == (wins[:2], [])  # without squares: the plain resume


def test_a_redo_stops_when_the_grid_moved_rather_than_remake_every_tile(tmp_path):
    wins = [(0, 0, 512, 512), (3000, 3000, 512, 512)]
    with pytest.raises(SystemExit, match="grid has moved"):
        S.redo_plan(wins, "slope_1m", str(tmp_path), [(0, 0, 100, 100)])  # no COG at all: the far window is not the square's


def test_a_render_in_batches_says_how_many_jobs_are_done_after_each(spark):
    from pyspark.sql import functions as F
    from tiles import _raster as T

    lines = []
    spark.sql("DROP TABLE IF EXISTS default.rb_probe")
    jobs = list(range(10))
    n = T.render_batches(spark, jobs, lambda b: spark.createDataFrame([(j,) for j in b], "j int").select(F.col("j").alias("z")), "default.rb_probe", batches=4, say=lines.append, label="overlay pyramid")
    assert n == 10 and lines[0] == "overlay pyramid: 10 jobs in 4 batches"
    assert [l.split(" (")[0] for l in lines[1:]] == [f"overlay pyramid: batch {k} of 4, {d} of 10 jobs done" for k, d in ((1, 3), (2, 6), (3, 9), (4, 10))]
    spark.sql("DROP TABLE IF EXISTS default.rb_probe")


def test_a_timed_call_prints_its_start_and_its_end_with_seconds(capsys):
    assert S.timed("PMTILES x export", lambda: 7) == 7
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "PMTILES x export: start" and out[1].startswith("PMTILES x export: done (")


def test_a_phase_past_its_limit_prints_where_it_sits_and_stops():
    import time as _t

    from tiles import _raster as T

    lines = []

    def stuck_in_the_vrt_walk():
        _t.sleep(5)

    with pytest.raises(RuntimeError, match="past its 1s limit"):
        T.run_within(stuck_in_the_vrt_walk, 1, "overlay VRT open", say=lines.append)
    assert "still running after 1s" in lines[0] and "stuck_in_the_vrt_walk" in lines[0]
    assert T.run_within(lambda: 3, 5, "quick") == 3 and T.run_within(lambda: 4, None, "no limit") == 4
    with pytest.raises(ValueError, match="boom"):
        T.run_within(lambda: (_ for _ in ()).throw(ValueError("boom")), 5, "fails")


def test_every_overlay_job_of_aoi_s_reads_a_window_under_the_cap_on_its_grid(monkeypatch):
    """The 1 m overlay (cogs/scale/slope_overlay_1m.vrt: 1 m, 4 bands of Byte, an <OverviewList> of only 2) for z13-14, the 8 m
    coarse overlay (overviews 2 to 16) for z12: each job's window at the level `pick_overview` gives its resolution."""
    import math

    import shapely
    from databricks.labs.gbx.pyrx.core.cog_ranges import pick_overview
    from rasterio.warp import transform_bounds
    from tiles import _raster as T

    class Grid:
        def __init__(self, res, factors):
            self.res, self._f = (res, res), factors

        def overviews(self, band):
            return self._f

    grids = {"/v/slope_overlay_1m.vrt": Grid(1.0, [2]), "/v/slope_overlay_8m.cog": Grid(8.0, [2, 4, 8, 16])}
    aoi = box(-103.99, 31.08, -102.79, 32.0)
    monkeypatch.setattr(T, "raster_bounds", lambda path: aoi.bounds)
    monkeypatch.setattr(T, "pixel_res", lambda path, z, size=256: 40075016.686 * math.cos(math.radians(31.55)) / (size * 2**z))
    jobs = S.overlay_jobs("/v/slope_overlay_1m.vrt", aoi, "/v/slope_overlay_8m.cog")
    by = {(j.path, j.zmin, j.zmax, j.owner[0]) for j in jobs}
    assert by == {("/v/slope_overlay_1m.vrt", 13, 14, 13), ("/v/slope_overlay_8m.cog", 12, 12, 12)}
    worst = {}
    for j in jobs:
        g = grids[j.path]
        level = pick_overview(g, j.res)
        px = g.res[0] * (1 if level is None else g.overviews(1)[level])
        w, s_, e, n = transform_bounds("EPSG:4326", "EPSG:26913", *shapely.from_wkt(j.geom).bounds, densify_pts=21)
        worst[j.path] = max(worst.get(j.path, 0), math.ceil((e - w) / px) * math.ceil((n - s_) / px) * 4)
    assert all(b <= 64 * 2**20 for b in worst.values()), {k: round(v / 1e6, 1) for k, v in worst.items()}
    # a z12 tile from the 1 m overlay alone is over the cap at its 2 m floor, which is why z12 reads the coarse overlay
    assert (40075016.686 * math.cos(math.radians(31.55)) / 2**12 / 2.0) ** 2 * 4 > 64 * 2**20


def test_a_render_run_again_keeps_the_batches_it_finished_and_renders_only_the_rest(spark):
    from pyspark.sql import functions as F
    from tiles import _raster as T

    spark.sql("DROP TABLE IF EXISTS default.rb_resume")
    rendered = []

    def frame_of(batch):
        rendered.append(list(batch))
        return spark.createDataFrame([(j,) for j in batch], "z int")

    jobs = list(range(8))
    calls = {"n": 0}

    def flaky(batch):
        calls["n"] += 1
        if calls["n"] == 3:
            raise RuntimeError("the task ran out of time")
        return frame_of(batch)

    with pytest.raises(RuntimeError):
        T.render_batches(spark, jobs, flaky, "default.rb_resume", batches=4, say=lambda m: None, resume=True)
    assert spark.table("default.rb_resume").select("_batch").distinct().count() == 2  # batches 1 and 2 landed
    rendered.clear()
    lines = []
    n = T.render_batches(spark, jobs, frame_of, "default.rb_resume", batches=4, say=lines.append, resume=True,
                         extra_first=spark.createDataFrame([(99,)], "z int"))  # fmt: skip
    assert [4, 5] in rendered and [6, 7] in rendered and [2, 3] not in rendered and "2 already rendered: kept" in lines[0]
    assert n == 8 and sorted(r.z for r in spark.table("default.rb_resume").collect()) == list(range(8))  # the first batch is not redone
    spark.sql("DROP TABLE IF EXISTS default.rb_resume")


def test_a_coarse_overlay_inside_its_grid_and_newer_than_the_overlay_is_kept(tmp_path):
    import os

    import numpy as np
    import rasterio
    import raster as R

    bounds = (-103.5, 31.5, -103.45, 31.55)
    transform, width, height = R._grid(bounds, R.UTM, S.OVERLAY_COARSE_RES_M)
    overlay = tmp_path / "slope_overlay_1m.vrt"
    overlay.write_text("<VRTDataset/>")
    cog = tmp_path / "slope_overlay_8m.cog"

    def make(w, h, dx=0.0):
        t = rasterio.transform.Affine(transform.a, 0, transform.c - dx, 0, transform.e, transform.f)
        with rasterio.open(cog, "w", driver="GTiff", width=w, height=h, count=4, dtype="uint8", crs=R.UTM, transform=t) as d:
            d.write(np.zeros((4, 1, 1), "uint8"), window=rasterio.windows.Window(0, 0, 1, 1))

    make(width + 2, height - 45, dx=8.0)  # 1 px west, 2 wider, 45 rows short: the 1 m data stops before the box's south edge
    assert S.coarse_is_current(str(cog), str(overlay), bounds)
    assert not R.picture_is_current(str(cog), bounds, res=S.OVERLAY_COARSE_RES_M, tol_px=3)  # the whole-grid test refused it
    os.utime(overlay, (os.path.getmtime(cog) + 60,) * 2)
    assert not S.coarse_is_current(str(cog), str(overlay), bounds)  # an overlay made again since: made again
    os.utime(overlay, (os.path.getmtime(cog) - 60,) * 2)
    make(width + 40, height)  # past the grid by 40 px: another window's picture
    assert not S.coarse_is_current(str(cog), str(overlay), bounds)
    assert S.PHASE_LIMIT_S["coarse"] > 1169 * 2  # its measured build, with room for the chunks' removal


def test_the_dev_coarse_overlay_header_is_kept(tmp_path, capsys):
    """The header of cogs/scale/slope_overlay_8m.cog on dev (14580 x 10334, origin 595952, 3542664, 8 m, 4 bands) against AOI-S's
    bounds from scale_aoi: the 45 rows it lacks to the south are where the 1 m DEM ends. The grid test refused it (0444c80f1 rebuilt it
    each run); this keeps it."""
    import rasterio
    import raster as R

    aoi_s = (-103.98405999984543, 31.266880999731594, -102.76724599957707, 32.000368999800685)
    overlay = tmp_path / "slope_overlay_1m.vrt"
    overlay.write_text("<VRTDataset/>")
    cog = tmp_path / "slope_overlay_8m.cog"
    t = rasterio.transform.Affine(8.0, 0, 595951.999986631, 0, -8.0, 3542664.0000245)
    with rasterio.open(cog, "w", driver="GTiff", width=14580, height=10334, count=4, dtype="uint8", crs=R.UTM, transform=t, tiled=True, sparse_ok=True) as d:
        pass
    assert not R.picture_is_current(str(cog), aoi_s, res=8.0, tol_px=3)
    assert S.coarse_is_current(str(cog), str(overlay), aoi_s)
    cog.unlink()
    assert not S.coarse_is_current(str(cog), str(overlay), aoi_s) and "made again (not there)" in capsys.readouterr().out


def test_a_resume_over_a_scratch_table_of_another_schema_starts_again_and_says_so(spark):
    from tiles import _raster as T

    spark.sql("DROP TABLE IF EXISTS default.rb_mixed")
    spark.createDataFrame([("a", 1)], "other string, _batch int").write.saveAsTable("default.rb_mixed")  # a _batch, other columns
    lines = []
    n = T.render_batches(spark, [1, 2], lambda b: spark.createDataFrame([(j,) for j in b], "z int"), "default.rb_mixed", batches=2,
                         say=lines.append, resume=True)  # fmt: skip
    assert n == 2 and "holds another schema" in lines[0] and set(spark.table("default.rb_mixed").columns) == {"z", "_batch"}
    spark.sql("DROP TABLE IF EXISTS default.rb_mixed")


def test_a_batch_render_replaces_a_scratch_table_an_older_run_left(spark):
    from tiles import _raster as T

    spark.sql("DROP TABLE IF EXISTS default.rb_old")
    spark.createDataFrame([("a",)], "other string").write.saveAsTable("default.rb_old")  # no _batch, another schema
    n = T.render_batches(spark, [1, 2], lambda b: spark.createDataFrame([(j,) for j in b], "z int"), "default.rb_old", batches=2,
                         say=lambda m: None, resume=True)  # fmt: skip
    assert n == 2 and set(spark.table("default.rb_old").columns) == {"z", "_batch"}
    spark.sql("DROP TABLE IF EXISTS default.rb_old")


def test_the_coarse_overlays_chunks_are_removed_off_the_timed_path(tmp_path, monkeypatch):
    import shutil
    import threading
    import time as _t

    folder = tmp_path / ".work_overlay_coarse"
    (folder / "chunks").mkdir(parents=True)
    (folder / "chunks" / "c.tif").write_bytes(b"x")
    gate = threading.Event()
    real = shutil.rmtree

    def slow(path, **kw):
        gate.wait(5)  # a Volume removing files one by one
        real(path, **kw)

    monkeypatch.setattr(shutil, "rmtree", slow)
    t0 = _t.time()
    t = S.remove_soon(str(folder))
    assert _t.time() - t0 < 1 and folder.exists()  # the caller does not wait for it
    gate.set()
    t.join(5)
    assert not folder.exists()


def test_the_dem_cog_mosaic_takes_the_1m_mosaics_order_newest_last(tmp_path):
    names = ["USGS_1M_13_x64y348_TX_WestTexas_2018_D19.tif", "USGS_1M_13_x64y348_TX_Pecos_Dallas_2018_D19.tif"]
    body = "".join(f'<SimpleSource><SourceFilename relativeToVRT="0">/v/dem1m/{n}</SourceFilename></SimpleSource>' for n in names)
    vrt = tmp_path / "dem1m.vrt"
    vrt.write_text(f'<VRTDataset rasterXSize="1" rasterYSize="1"><VRTRasterBand band="1">{body}</VRTRasterBand></VRTDataset>')
    got = S.newest_last(["/v/dem1m/" + names[1], "/v/dem1m/" + names[0], "/v/dem1m/other.tif"], str(vrt))
    assert [p.rsplit("/", 1)[1] for p in got] == ["other.tif", names[0], names[1]]  # the scale_rasters table's own order does not count


def test_the_terrain_mosaic_reads_the_10m_dem_where_no_1m_tile_has_a_height(tmp_path):
    """The terrain tiles' source: the 10 m DEM first, the 1 m tiles on top, so a pixel no 1 m tile covers takes the 10 m height
    (gbx_rst_terrainpyramid writes 0 m for a pixel with none: an 800 m pit beside the ground in 3D)."""
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    ten = tmp_path / "dem_10m.cog"
    with rasterio.open(ten, "w", driver="GTiff", width=40, height=40, count=1, dtype="float32", crs="EPSG:26913",
                       transform=from_origin(640000, 3480000, 10, 10), nodata=-9999) as d:  # fmt: skip
        d.write(np.full((1, 40, 40), 790.0, "float32"))
    one = tmp_path / "USGS_1M_13_x64y348_TX_Pecos_Dallas_2018_D19.tif"
    with rasterio.open(one, "w", driver="GTiff", width=200, height=400, count=1, dtype="float32", crs="EPSG:26913",
                       transform=from_origin(640000, 3480000, 1, 1), nodata=-9999) as d:  # fmt: skip
        d.write(np.full((1, 400, 200), 801.5, "float32"))  # the west 200 m only
    from rasterio.enums import Resampling

    for f in (ten, one):
        with rasterio.open(f, "r+") as d:
            d.build_overviews([2, 4], Resampling.average)
    vrt = S.terrain_source([str(one)], str(ten), str(tmp_path / "dem1m_cog.vrt"), windows=[(640050, 3479650, 640350, 3479950)])
    assert S.lists_overviews(vrt)  # the low zooms still read an overview, not the 1 m pixels
    with rasterio.open(vrt) as d:
        assert d.res == (1.0, 1.0)
        a = d.read(1, masked=True)
        r, c_one = d.index(640100, 3479800)
        _, c_ten = d.index(640300, 3479800)
        assert float(a[r, c_one]) == 801.5  # the 1 m tile, on top
        assert float(a[r, c_ten]) == 790.0  # no 1 m tile here: the 10 m height, not NoData
    from land.scale_task import vrt_members

    assert vrt_members(vrt) == ["dem_10m.cog", one.name]  # the 10 m DEM first


def test_the_underlay_must_cover_every_job_window(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    ten = tmp_path / "dem_10m_aoi_s.cog"
    with rasterio.open(ten, "w", driver="GTiff", width=10, height=10, count=1, dtype="float32", crs="EPSG:26913",
                       transform=from_origin(640000, 3480000, 10, 10), nodata=-9999) as d:  # fmt: skip
        d.write(np.full((1, 10, 10), 790.0, "float32"))
    assert S.uncovered(str(ten), [(640010, 3479910, 640090, 3479990)]) == []
    far = (712000, 3457000, 713000, 3458000)  # the corner of Ward's SE tiles in Pecos County, east of the basin DEM
    assert S.uncovered(str(ten), [far]) == [far]
    with pytest.raises(SystemExit, match="does not cover"):
        S.terrain_source([], str(ten), str(tmp_path / "t.vrt"), windows=[far])


def test_the_underlay_box_is_the_union_of_the_terrain_job_windows():
    aoi = box(-103.99, 31.08, -102.79, 32.0)
    jobs = S.dem_jobs("/v/dem1m_cog.vrt", aoi)
    import shapely

    w, s_, e, n = S.underlay_bbox(aoi)
    for j in jobs:
        b = shapely.from_wkt(j.geom).bounds
        assert w <= b[0] and s_ <= b[1] and e >= b[2] and n >= b[3]


def test_every_terrain_job_reads_its_window_under_the_cap_with_the_underlay():
    """dem1m_cog.vrt: 1 m, Float32, an <OverviewList> of 2 to 32, and the 10 m DEM under the 1 m tiles across every window (a warped
    member the read counts at the same level): a window decodes twice its pixels at the level its resolution picks. A z11 window read
    at 1/8 for z14 was 68.8 MB; the jobs are rooted at z12."""
    import math

    import shapely
    from databricks.labs.gbx.pyrx.core.cog_ranges import pick_overview
    from rasterio.warp import transform_bounds

    class Grid:
        res = (1.0, 1.0)

        def overviews(self, band):
            return [2, 4, 8, 16, 32]

    aoi = box(-103.99, 31.08, -102.79, 32.0)
    jobs = S.dem_jobs("/v/dem1m_cog.vrt", aoi)
    assert {j.zmin for j in jobs} == {12, 13, 14} and all(j.owner[0] == 12 and j.zmin == j.zmax for j in jobs)
    worst = 0
    for j in jobs:
        level = pick_overview(Grid(), j.res)
        px = 1.0 * (1 if level is None else Grid().overviews(1)[level])
        w, s_, e, n = transform_bounds("EPSG:4326", "EPSG:26913", *shapely.from_wkt(j.geom).bounds, densify_pts=21)
        worst = max(worst, math.ceil((e - w) / px) * math.ceil((n - s_) / px) * 4 * 2)  # Float32, the 1 m tiles and the underlay
    assert worst <= 64 * 2**20, worst / 1e6
