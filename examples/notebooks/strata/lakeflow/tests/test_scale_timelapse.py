"""The Lease A timelapse of the scale tier: the slices of the vintages and the parts of the pictures.

The pictures and the pyramids are the raster task's GeoBrix calls (`raster.naip_picture`, `tiles/_raster.py`), tested in test_raster.py.
"""

import pytest

from tiles import scale_timelapse as S


def test_a_slice_is_a_texas_vintage_with_the_new_mexico_flight_of_its_year_only():
    by = {(2011, "nm"): ["n11"], (2012, "tx"): ["t12"], (2014, "nm"): ["n14"], (2014, "tx"): ["t14"], (2018, "nm"): ["n18"]}
    assert S.slices(by) == {2012: ["t12"], 2014: ["n14", "t14"]}  # 2011 New Mexico does not paint over 2012; 2018 NM alone is no slice


def test_the_state_comes_from_the_file_name_the_downloader_gives():
    assert S.state_of("/v/2012/image_tx_m_3210357_se_13_1_20120811.tif") == "tx"
    assert S.state_of("/v/2011/image_nm_m_3210358_sw_13_1_20110515_20110823.tif") == "nm"
    assert S.state_of("/v/x.tif") is None


def test_the_picture_parts_share_the_years_and_cover_each_once():
    years = [2012, 2014, 2016, 2018, 2020, 2022, 2024]
    got = [S.part_years(years, k, 4) for k in range(1, 5)]
    assert got == [[2012, 2020], [2014, 2022], [2016, 2024], [2018]]
    with pytest.raises(SystemExit, match="Fix"):
        S.part_years(years, 5, 4)


def test_the_tiles_are_one_table_keyed_by_a_date_and_hero_does_nothing(capsys):
    assert (S.TABLE, S.TILESET, S.TIME_COL, S.VINTAGE_COL) == ("scale_tiles_timelapse", "naip_lease_a", "year", "vintage") and S.ZOOMS == (12, 16)
    assert S.main(["--step", "land", "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out


def test_the_input_year_becomes_the_first_of_january_of_that_year_in_a_date_column(spark):
    from pyspark.sql import functions as F

    frame = spark.createDataFrame([(2012,), (2014,), (2024,)], "year int")
    got = S.with_vintage(frame)
    assert got.columns == ["vintage"] and dict(got.dtypes) == {"vintage": "date"}
    assert [str(r["vintage"]) for r in got.orderBy("vintage").collect()] == ["2012-01-01", "2014-01-01", "2024-01-01"]
    assert S.TIME_COL not in S.with_vintage(frame.withColumn("z", F.lit(1))).columns


def test_the_series_root_names_every_step_and_the_period_the_writer_inferred(tmp_path):
    import json

    for y, n in ((2012, 5), (2014, 7)):
        (tmp_path / f"{y}.pmtiles").write_bytes(bytes(n))
    (tmp_path / "series.json").write_text(json.dumps({"time": {"values": ["2012-01-01", "2014-01-01"], "tokens": ["2012", "2014"], "default": "2014", "period": "P2Y", "unit": "year"}}))
    got = S.series_summary(str(tmp_path))
    assert got == {"tokens": ["2012", "2014"], "period": "P2Y", "unit": "year", "bytes": {"2012": 5, "2014": 7}}
    (tmp_path / "2014.pmtiles").unlink()
    with pytest.raises(RuntimeError, match="Fix"):
        S.series_summary(str(tmp_path))


def test_each_phase_of_the_tiles_step_prints_its_own_time_and_the_total_so_far(capsys):
    ticks = iter([100.0, 112.4, 580.0, 583.1, 603.4])
    ph = S.Phases(clock=lambda: next(ticks))
    for name in ("plan", "render and write", "counts", "export"):
        ph.lap(name)
    assert capsys.readouterr().out.splitlines() == [
        "TIMING plan: 12s (12s since the step began)",
        "TIMING render and write: 468s (480s since the step began)",
        "TIMING counts: 3s (483s since the step began)",
        "TIMING export: 20s (503s since the step began)",
    ]


def test_the_parent_windows_are_read_at_the_finest_zoom_with_a_small_margin(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin
    from tiles import _raster as T

    cog = tmp_path / "p.tif"
    with rasterio.open(cog, "w", driver="GTiff", width=64, height=64, count=1, dtype="uint8", crs="EPSG:32613", transform=from_origin(500000, 3540000, 8, 8)) as d:
        d.write(np.zeros((1, 64, 64), "uint8"))
    assert (S.READ_ZOOM, S.MARGIN_ZOOM) == (16, 18) and S.READ_ZOOM == S.ZOOMS[1]
    jobs = T.shard_jobs(str(cog), T.raster_bounds(str(cog)), S.ZOOMS[0], S.ZOOMS[1], S.PARENT, S.LOW_RES_M, buffer_zoom=S.MARGIN_ZOOM, read_zoom=S.READ_ZOOM)
    parents = [j for j in jobs if j.owner]
    assert parents and all(j.res == pytest.approx(T.pixel_res(str(cog), 16)) and 1.9 < j.res < 2.2 for j in parents)
    assert [j.res for j in jobs if not j.owner] == [S.LOW_RES_M]


def test_a_picture_two_pixels_wider_than_the_grid_is_the_windows_picture(tmp_path):
    import numpy as np
    import rasterio
    import raster as R
    from land.sources import NAIP_BBOX

    transform, width, height = R._grid(NAIP_BBOX, R.UTM, R.NAIP_RES_M)
    cog = tmp_path / "p.tif"
    for w, ok in ((width + 2, True), (width + 9, False)):
        with rasterio.open(cog, "w", driver="GTiff", width=w, height=height + 1, count=1, dtype="uint8", crs=R.UTM, transform=transform) as d:
            d.write(np.zeros((1, 1, 1), "uint8"), window=rasterio.windows.Window(0, 0, 1, 1))
        assert S.picture_ok(str(cog), NAIP_BBOX) is ok
    assert not S.picture_ok(str(tmp_path / "none.cog"), NAIP_BBOX)


def test_the_render_lands_in_a_plain_table_once_before_the_tile_writer_reads_it(spark):
    from pyspark.sql import functions as F
    from tiles import _raster as T

    renders = spark.sparkContext.accumulator(0)

    @F.udf("binary")
    def render(i):
        renders.add(1)
        return bytes([i])

    frame = spark.range(5).select(F.lit(12).alias("z"), F.col("id").cast("int").alias("x"), F.lit(0).alias("y"), render(F.col("id").cast("int")).alias("bytes"))
    seen = {}

    def write(df):
        seen["plan"] = df._jdf.queryExecution().optimizedPlan().toString()
        seen["rows"] = df.count()
        return "written"

    got = T.render_then_write(spark, frame, "default.tl_render_probe", write)
    assert got.out == "written" and got.tiles == 5 and renders.value == 5  # rendered once, into the table
    assert seen["rows"] == 5 and "tl_render_probe" in seen["plan"] and renders.value == 5  # the writer reads the table, not the render
    assert got.render_s >= 0 and got.write_s >= 0 and got.render_s_per_tile == pytest.approx(got.render_s / 5)
    assert not spark.catalog.tableExists("default.tl_render_probe")
