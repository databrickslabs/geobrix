"""The Enhanced-tier helpers: month periods, scene selection, asset ids, the worker that stages a scene with the cloud mask,
COG naming, the index percentiles and the wells reader. Real small rasters and files; no network."""

import datetime
import json
from pathlib import Path

import pytest
from land import cogs, ledger, sources, stats
from land.scenes import (
    enhanced_asset_id,
    enhanced_selection,
    items_from_rows,
    month_periods,
    stage_scene,
)


def _item(item_id, tile, when, cloud, nodata="0.5"):
    return {
        "id": item_id,
        "properties": {
            "s2:mgrs_tile": tile,
            "eo:cloud_cover": cloud,
            "s2:nodata_pixel_percentage": nodata,
            "datetime": when,
        },
        "baseline": "05.10",
        "hrefs": {},
    }


# ---- month_periods -------------------------------------------------------------------------------------------------


def test_month_periods_cover_every_month_of_every_year_in_order():
    got = month_periods((2024, 2023))
    assert list(got)[:2] == ["2023-01", "2023-02"] and len(got) == 24
    assert got["2023-01"] == ("2023-01-01", "2023-01-31")
    assert got["2023-02"] == ("2023-02-01", "2023-02-28")
    assert got["2024-02"] == ("2024-02-01", "2024-02-29")  # a leap year
    assert got["2024-12"] == ("2024-12-01", "2024-12-31")


def test_month_periods_leave_no_day_out_and_no_day_twice():
    days = {}
    for key, (a, b) in month_periods((2023,)).items():
        d = datetime.date.fromisoformat(a)
        while d <= datetime.date.fromisoformat(b):
            assert d not in days
            days[d] = key
            d += datetime.timedelta(days=1)
    assert len(days) == 365


# ---- enhanced_selection ----------------------------------------------------------------------------------------------


ITEMS = [
    _item("a1", "14SLE", "2023-01-03T17:00:00Z", "12.0"),
    _item("a2", "14SLE", "2023-01-18T17:00:00Z", "3.0"),  # the clearest of 2023-01
    _item("a3", "14SLE", "2023-01-28T17:00:00Z", "25.0"),  # over the limit
    _item("a4", "14SLE", "2023-02-02T17:00:00Z", "8.0"),
    _item("b1", "14SME", "2023-01-05T17:00:00Z", "6.0"),
    _item("c1", "14SLE", "2022-12-30T17:00:00Z", "1.0"),  # a year that is not asked for
    _item(
        "d1", "14SLE", "2024-01-09T17:00:00Z", "2.0", nodata="9.0"
    ),  # too much no data
    _item("e1", "14SLE", "2024-03-09T17:00:00Z", "4.0"),
]


def test_monthly_takes_the_clearest_scene_of_each_tile_each_month():
    got = enhanced_selection(ITEMS, "monthly", (2023, 2024), 20, 5)
    assert [i["id"] for i in got] == ["a2", "a4", "e1", "b1"]  # by tile, then date


def test_all_takes_every_clear_scene_of_the_years_asked():
    got = enhanced_selection(ITEMS, "all", (2023, 2024), 20, 5)
    assert [i["id"] for i in got] == ["a1", "a2", "a4", "e1", "b1"]
    assert [i["id"] for i in enhanced_selection(ITEMS, "all", (2024,), 20, 5)] == ["e1"]


def test_all_keeps_one_scene_per_tile_and_day():
    twins = [
        _item("x2", "14SLE", "2023-05-01T17:00:00Z", "5.0"),
        _item("x1", "14SLE", "2023-05-01T17:10:00Z", "5.0"),
        _item("x3", "14SLE", "2023-05-01T17:20:00Z", "9.0"),
    ]
    assert [i["id"] for i in enhanced_selection(twins, "all", (2023,), 20, 5)] == ["x1"]


def test_an_unknown_cadence_names_the_fix():
    with pytest.raises(ValueError, match="Fix: set ENHANCED_CADENCE"):
        enhanced_selection(ITEMS, "weekly", (2023,), 20, 5)


def test_an_empty_search_selects_nothing():
    assert enhanced_selection([], "monthly", (2023,), 20, 5) == []
    assert enhanced_selection([], "all", (2023,), 20, 5) == []


def test_enhanced_asset_id_names_the_focus_tile_and_day():
    assert (
        enhanced_asset_id("permian", "13SGR", "2023-01-18T17:11:00Z")
        == "s2enh_permian_13SGR_20230118"
    )


# ---- items_from_rows -------------------------------------------------------------------------------------------------


def _row(**over):
    row = dict(
        item_id="S2A_X",
        bbox=[-103.0, 31.0, -102.0, 32.0],
        tile="13SGR",
        cloud="3.5",
        nodata="0.2",
        datetime="2023-01-18T17:11:00Z",
        baseline="05.09",
        hrefs={"B02": "u", "B03": "u"},
    )
    row.update(over)
    return row


def test_items_from_rows_builds_the_items_the_selection_reads():
    got = items_from_rows([_row()], 2, lambda b: True)
    assert got == [
        {
            "id": "S2A_X",
            "properties": {
                "s2:mgrs_tile": "13SGR",
                "eo:cloud_cover": "3.5",
                "s2:nodata_pixel_percentage": "0.2",
                "datetime": "2023-01-18T17:11:00Z",
            },
            "baseline": "05.09",
            "hrefs": {"B02": "u", "B03": "u"},
        }
    ]
    assert enhanced_selection(got, "monthly", (2023,), 20, 5) == got


def test_items_from_rows_drops_a_row_with_a_missing_part():
    rows = [
        _row(item_id="no-bbox", bbox=None),
        _row(item_id="no-tile", tile=None),
        _row(item_id="short", hrefs={"B02": "u"}),
        _row(item_id="misses"),
        _row(item_id="ok"),
    ]
    got = items_from_rows(rows, 2, lambda b: True)
    assert [i["id"] for i in got] == ["misses", "ok"]
    only_ok = items_from_rows(rows, 2, lambda b: False)
    assert only_ok == []


# ---- stage_scene (the worker) ----------------------------------------------------------------------------------------


def test_stage_scene_masks_cloud_by_default_and_deletes_the_band_files(tmp_path):
    rasterio = pytest.importorskip("rasterio")
    from test_scenes import _scene_with_scl

    paths = _scene_with_scl(tmp_path, {(100, 100): 9})  # a cloud pixel at 20 m
    out = tmp_path / "permian" / "s2enh_permian_13SGR_20230118.tif"
    got = stage_scene(json.dumps(paths), str(out), "05.10")
    assert got[:3] == (str(out), out.stat().st_size, None)
    assert got[3]  # where the stack worked: a directory or "memory"
    with rasterio.open(out) as ds:
        assert ds.count == 7
        assert (ds.read(3)[200:202, 200:202] == 0).all()  # masked to nodata
        assert (ds.read(3) > 0).mean() > 0.9  # clear ground stays
        assert (ds.read(7)[200:202, 200:202] == 9).all()  # SCL itself is untouched
    assert not any(Path(p).exists() for p in paths.values())


def test_stage_scene_without_the_mask_keeps_the_cloud(tmp_path):
    rasterio = pytest.importorskip("rasterio")
    from test_scenes import _scene_with_scl

    paths = _scene_with_scl(tmp_path, {(100, 100): 9})
    out = tmp_path / "raw.tif"
    stage_scene(json.dumps(paths), str(out), "05.10", mask_scl=False)
    with rasterio.open(out) as ds:
        assert (ds.read(3)[200:202, 200:202] > 0).all()


def test_stage_scene_reports_the_error_and_keeps_the_band_files(tmp_path):
    pytest.importorskip("rasterio")
    from test_scenes import _scene_with_scl

    paths = _scene_with_scl(tmp_path, {})
    del paths["B08"]
    path, size, error, scratch = stage_scene(
        json.dumps(paths), str(tmp_path / "x.tif"), "05.10"
    )
    assert size is None and "B08" in error and error.startswith("ValueError")
    assert all(Path(p).exists() for p in paths.values())


# ---- ledger ----------------------------------------------------------------------------------------------------------


def test_the_ledger_ddl_comments_the_table_and_every_column():
    ddl = ledger.create_table_sql("main.raster_genie.downloads")
    assert "CREATE TABLE IF NOT EXISTS `main`.`raster_genie`.`downloads`" in ddl
    columns = [
        ln.strip()
        for ln in ddl[ddl.index("(") + 1 : ddl.rindex(")")].splitlines()
        if ln.strip()
    ]
    assert len(columns) == 5 and all(" COMMENT '" in ln for ln in columns)
    assert "\n    COMMENT '" in ddl


def test_merge_by_key_updates_every_match_unless_told_otherwise():
    sql = ledger.merge_by_key_sql("c.s.aois", "v", ["aoi_id"])
    assert sql == (
        "MERGE INTO `c`.`s`.`aois` t USING v s ON t.`aoi_id` = s.`aoi_id` "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def test_merge_by_key_can_leave_matched_rows_alone_and_takes_a_composite_key():
    sql = ledger.merge_by_key_sql(
        "c.s.aois", "v", ["aoi_id"], update_when="s.kind = 'focus'"
    )
    assert "WHEN MATCHED AND s.kind = 'focus' THEN UPDATE SET *" in sql
    sql = ledger.merge_by_key_sql("c.s.index_summary", "v", ["asset_id", "index"])
    assert "t.`asset_id` = s.`asset_id` AND t.`index` = s.`index`" in sql


# ---- cogs ------------------------------------------------------------------------------------------------------------


def test_safe_name_keeps_letters_and_digits():
    assert cogs.safe_name("n31w103-1/x y!") == "n31w103_1_x_y"


def test_master_cogs_names_assets_after_their_source_and_refuses_a_stranger():
    def fake(sources_, out_dir, **kw):
        assert kw["blocksize"] == 512 and kw["skip_if_exists"] is True
        return {
            "results": [
                {
                    "source": s,
                    "output_path": f"{out_dir}/{s.rsplit('/', 1)[-1]}.cog",
                    "status": "ok" if "new" in s else "skipped",
                }
                for s in sources_
            ],
            "ok": 1,
            "skipped": 1,
        }

    files = {"/raw/new_a.tif": "a_tile", "/raw/old_b.tif": "b_tile"}
    got = cogs.master_cogs(files, "/out", "dem10_permian", "elevation", prepare=fake)
    assert [(a["asset_id"], a["written"]) for a in got] == [
        ("dem10_permian_a_tile", True),
        ("dem10_permian_b_tile", False),
    ]

    def stranger(sources_, out_dir, **kw):
        return {
            "results": [
                {"source": "/raw/other.tif", "output_path": "/x", "status": "ok"}
            ],
            "ok": 1,
            "skipped": 0,
        }

    with pytest.raises(RuntimeError, match="elevation COG"):
        cogs.master_cogs(files, "/out", "dem10", "elevation", prepare=stranger)


# ---- stats -----------------------------------------------------------------------------------------------------------


def test_percentiles_of_a_uniform_histogram_are_the_quantiles():
    counts = [10] * 200  # uniform over [-1, 1]
    assert stats.percentile_from_buckets(counts, -1, 1, 0.5) == pytest.approx(0.0)
    assert stats.percentile_from_buckets(counts, -1, 1, 0.10) == pytest.approx(-0.8)
    assert stats.percentile_from_buckets(counts, -1, 1, 0.90) == pytest.approx(0.8)


def test_percentile_lands_in_the_bucket_that_holds_the_value():
    counts = [0] * 200
    counts[150] = 100  # every value in [0.50, 0.51)
    for q in (0.1, 0.9):
        assert 0.50 <= stats.percentile_from_buckets(counts, -1, 1, q) <= 0.51


def test_percentile_edges_and_empty():
    counts = [0, 5, 0, 5]
    assert stats.percentile_from_buckets(counts, 0, 4, 0.0) == pytest.approx(1.0)
    assert stats.percentile_from_buckets(counts, 0, 4, 1.0) == pytest.approx(4.0)
    assert stats.percentile_from_buckets([0, 0], 0, 1, 0.5) is None
    assert stats.percentile_from_buckets([], 0, 1, 0.5) is None
    with pytest.raises(ValueError):
        stats.percentile_from_buckets([1], 0, 1, 1.5)


def test_focus_cover_pct_is_the_share_of_the_box_the_footprint_covers():
    wkt = "POLYGON((0 0, 1 0, 1 2, 0 2, 0 0))"
    assert stats.focus_cover_pct(wkt, (0, 0, 2, 2)) == pytest.approx(50.0)
    assert stats.focus_cover_pct(wkt, (0, 0, 1, 1)) == pytest.approx(100.0)
    assert stats.focus_cover_pct(wkt, (5, 5, 6, 6)) == pytest.approx(0.0)


def test_index_summary_row_holds_the_documented_columns():
    row = stats.index_summary_row(
        "s2enh_permian_13SGR_20230118",
        "permian",
        datetime.date(2023, 1, 18),
        "ndvi",
        0.234567,
        [10] * 200,
        950,
        1000,
        87.66,
    )
    assert row == {
        "asset_id": "s2enh_permian_13SGR_20230118",
        "aoi_id": "permian",
        "date": datetime.date(2023, 1, 18),
        "index": "ndvi",
        "mean": 0.2346,
        "p10": -0.8,
        "p90": 0.8,
        "valid_pct": 95.0,
        "focus_cover_pct": 87.7,
    }


def test_index_summary_row_of_an_empty_read_has_no_numbers_not_nan():
    row = stats.index_summary_row(
        "a", "permian", None, "nbr", float("nan"), [0] * 200, 0, 1000, 10.0
    )
    assert row["mean"] is None and row["p10"] is None and row["p90"] is None
    assert row["valid_pct"] == 0.0
    row = stats.index_summary_row("a", "permian", None, "nbr", None, None, None, 0, 0.0)
    assert row["valid_pct"] is None and row["p10"] is None


# ---- wells -----------------------------------------------------------------------------------------------------------


def test_read_wells_maps_the_layer_fields(tmp_path):
    gj = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [-103.2, 31.58]},
                "properties": {
                    "API": 4247536324,
                    "CompanyName": "WPX ENERGY PERMIAN, LLC",
                    "ZoneStatus": "OA",
                    "HoleDirection": "H",
                    "SpudDate": 1366416000000,
                    "County": "Ward",
                },
            },
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [-102.4, 31.5]},
                "properties": {
                    "API": 4210305412,
                    "ZoneStatus": "PA",
                    "HoleDirection": "V",
                    "SpudDate": -977961600000,  # before 1970
                    "County": "Crane",
                },
            },
            {"type": "Feature", "geometry": None, "properties": {"API": 1}},
            {
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [-101.0, 30.0]},
                "properties": {"API": 42001000, "SpudDate": None},
            },
        ],
    }
    path = tmp_path / "wells.geojson"
    path.write_text(json.dumps(gj))
    got = sources.read_wells(str(path))
    assert len(got) == 3  # the feature with no point is left out
    assert got[0] == {
        "api": "4247536324",
        "operator": "WPX ENERGY PERMIAN, LLC",
        "status": "OA",
        "type": "H",
        "spud_date": datetime.date(2013, 4, 20),
        "county": "Ward",
        "lon": -103.2,
        "lat": 31.58,
    }
    assert got[1]["spud_date"] == datetime.date(1939, 1, 5)
    assert got[1]["operator"] is None
    assert got[2]["api"] == "0042001000" and got[2]["spud_date"] is None


# ---- SAVI on reflectance -----------------------------------------------------------------------------------------------


def _gbx_savi(nir, red, soil):
    """What gbx_rst_savi computes on pixel values as they are: (N - R) / (N + R + L) * (1 + L)."""
    nir, red = nir.astype("float64"), red.astype("float64")
    return (nir - red) / (nir + red + soil) * (1 + soil)


def _dense_vegetation(n=20000):
    """Reflectance x 10000 as the master COGs hold it: dense green cover (NDVI about 0.8 to 0.9) and some bare ground."""
    import numpy as np

    rng = np.random.default_rng(7)
    nir = rng.uniform(3500, 5500, n)
    red = rng.uniform(200, 600, n)
    nir[: n // 5] = rng.uniform(1800, 2600, n // 5)  # bare ground: NIR close to red
    red[: n // 5] = rng.uniform(1400, 2200, n // 5)
    return nir.round(), red.round()


def test_savi_scale_returns_the_scaled_soil_factor_and_the_factor_back():
    l_scaled, k = stats.savi_scale()
    assert l_scaled == 5000.0
    assert k == pytest.approx(1.5 / 5001.0)
    assert stats.savi_scale(0.25, 255.0)[0] == pytest.approx(63.75)


def test_scaled_savi_times_k_is_the_reflectance_savi():
    import numpy as np

    nir, red = _dense_vegetation()
    l_scaled, k = stats.savi_scale(0.5, 10000.0)
    scaled = _gbx_savi(nir, red, l_scaled)  # what the query reads from the DN tile
    reflectance = _gbx_savi(
        nir / 10000.0, red / 10000.0, 0.5
    )  # SAVI as defined, on reflectance
    np.testing.assert_allclose(scaled * k, reflectance, rtol=1e-9, atol=1e-12)
    # the same identity holds for every statistic except a count
    assert scaled.mean() * k == pytest.approx(reflectance.mean())
    assert np.percentile(scaled, 90) * k == pytest.approx(
        np.percentile(reflectance, 90)
    )


def test_dense_vegetation_savi_is_not_clipped_by_the_histogram():
    import numpy as np

    nir, red = _dense_vegetation()
    l_scaled, k = stats.savi_scale()
    reflectance = _gbx_savi(nir / 10000.0, red / 10000.0, 0.5)
    assert reflectance.max() <= 1.5  # SAVI on reflectance stays in its range
    # the histogram of the summary: 300 buckets over +-(1 + L) / k, then the values times k
    lo, hi = -1.5 / k, 1.5 / k
    counts, _ = np.histogram(_gbx_savi(nir, red, l_scaled), bins=300, range=(lo, hi))
    assert counts.sum() == len(nir)  # no pixel falls outside the range
    for q in (0.1, 0.9):
        got = stats.percentile_from_buckets(counts, lo, hi, q) * k
        assert got == pytest.approx(np.percentile(reflectance, 100 * q), abs=0.011)
    # the mistake this guards against: L = 0.5 on DN values is about 1.5 x NDVI, past 1, and an [-1, 1] histogram drops it
    naive = _gbx_savi(nir, red, 0.5)
    assert naive.max() > 1.0
    clipped, _ = np.histogram(naive, bins=200, range=(-1, 1))
    assert clipped.sum() < len(
        nir
    )  # pixels lost, so the percentiles would be biased low


def test_index_summary_row_scales_the_mean_and_percentiles_only():
    row = stats.index_summary_row(
        "a",
        "permian",
        None,
        "savi",
        1000.0,  # the mean of the scaled tile
        [0] * 150 + [10] * 150,  # upper half of [-5001, 5001]
        90,
        100,
        50.0,
        lo=-5001.0,
        hi=5001.0,
        scale=1.5 / 5001.0,
    )
    assert row["mean"] == pytest.approx(0.3, abs=1e-4)
    assert 0.0 < row["p10"] < row["p90"] <= 1.5
    assert row["valid_pct"] == 90.0 and row["focus_cover_pct"] == 50.0
    plain = stats.index_summary_row("a", "b", None, "ndvi", 0.5, [10] * 200, 1, 1, 1.0)
    assert plain["mean"] == 0.5  # scale defaults to 1


# ---- the staging worker, shipped the way the notebook ships it ---------------------------------------------------------


def test_stage_scene_survives_a_by_value_pickle_in_a_fresh_interpreter(tmp_path):
    """The notebook registers `land.scenes` for pickling by value, so a worker that has no `land` can run it. Dump it that
    way, load it in an isolated interpreter whose path has no `land`, and run it on a real scene.
    """
    import subprocess
    import sys

    pytest.importorskip("rasterio")
    import land.scenes as scenes_module
    from pyspark import cloudpickle
    from test_scenes import _scene_with_scl

    cloudpickle.register_pickle_by_value(scenes_module)
    try:
        blob = cloudpickle.dumps(scenes_module.stage_scene)
    finally:
        cloudpickle.unregister_pickle_by_value(scenes_module)
    pkl = tmp_path / "stage.pkl"
    pkl.write_bytes(blob)
    bands = tmp_path / "bands"
    bands.mkdir()
    paths = _scene_with_scl(bands, {(100, 100): 9})
    out = tmp_path / "out" / "scene.tif"
    probe = (
        "import json, pickle, sys\n"
        "assert not any(m == 'land' or m.startswith('land.') for m in sys.modules)\n"
        "fn = pickle.load(open(sys.argv[1], 'rb'))\n"
        "print(json.dumps(fn(sys.argv[2], sys.argv[3], '05.10')))\n"
        "assert not any(m == 'land' or m.startswith('land.') for m in sys.modules)\n"
    )
    done = subprocess.run(
        [sys.executable, "-I", "-c", probe, str(pkl), json.dumps(paths), str(out)],
        capture_output=True,
        text=True,
        cwd=str(tmp_path),
    )
    assert done.returncode == 0, done.stderr[-800:]
    path, size, error, scratch = json.loads(done.stdout.strip().splitlines()[-1])
    assert error is None and path == str(out) and size == out.stat().st_size
    assert not any(
        Path(p).exists() for p in paths.values()
    )  # the worker also cleaned up
