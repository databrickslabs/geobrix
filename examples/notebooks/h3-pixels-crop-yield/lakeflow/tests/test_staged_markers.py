"""The staged-part markers: land writes `<raw>/_staged/<dataset>@<season>.json` for a part it holds whole."""
import json
import os

import pytest

from land import land as L
from transformations import _config as C

RAW = "/Volumes/c/s/data/h3-pixels-crop-yield"
HLS = "HLS.{s}30.T15TVG.2023216T165851.v2.0.{b}.tif"


def row(ds, season, name, valid=True, sz=10):
    return {"dataset": ds, "season": season, "out_file_path": f"{RAW}/{ds}/{name}", "is_out_file_valid": valid, "out_file_sz": sz}


def hls_rows(sensor, bands, season=2023):
    return [row("hls", season, HLS.format(s=sensor, b=b)) for b in bands]


def ledger(season=2023):
    return ([row("stage4", season, "nws_precip_1day_20230502_conus.nc"), row("stage4", season, "nws_precip_1day_20230503_conus.nc"),
             row("gridmet", season, f"vs_{season}.nc"), row("grace", season, "g.A20230501.nc4"),
             row("gridmet_heat", season, f"tmmx_{season}.nc"), row("gridmet_heat", season, f"vpd_{season}.nc"),
             row("normals", None, "prcp-2006_2020-monthly-normals-v1.0.nc", sz=7)]
            + hls_rows("L", ("B04", "B05", "Fmask")) + hls_rows("S", ("B04", "B8A", "Fmask")))


def fake_fit(res=None, calls=None):
    """A stand-in for `describe_part`: the keys of a part with a fixed resolution (`res` maps a dataset to its own)."""
    from transformations import _layer as LY

    def describe(part):
        if calls is not None:
            calls.append(part)
        dataset = part.rpartition("@")[0]
        r = (res or {}).get(dataset, 7)
        extra = {"n_scenes": 4, "n_partitions": 512} if dataset.startswith("hls") else {}
        return {"h3_res": r, "keys": {k: {"h3_res": r, "retile_px": 256, "band_date_rule": "tile_date", "schema_file": "/raw/x.nc" if k in LY.FILE_READ_KEYS else None, **extra}
                                      for k in LY.part_keys(dataset)}}

    return describe


def mark(raw, rows, seasons=(2023,), **kw):
    return L.mark_staged(raw, rows, list(seasons), exists=lambda p: True, describe=kw.pop("describe", fake_fit()), **kw)


def plan(rows, seasons=(2023,)):
    return L.staged_plan(rows, list(seasons), exists=lambda p: True)


def test_every_part_that_is_whole_is_planned_with_its_counts():
    got = plan(ledger())
    assert set(got) == {"stage4@2023", "gridmet@2023", "grace@2023", "gridmet_heat@2023", "normals@2023", "hls_l30@2023", "hls_s30@2023",
                        "precip_anomaly@2023"}
    assert got["stage4@2023"] == (2, 20) and got["normals@2023"] == (1, 7) and got["gridmet_heat@2023"] == (2, 20)
    assert got["hls_l30@2023"] == (3, 30) and got["precip_anomaly@2023"] == (3, 27)


def test_a_lone_hls_band_is_no_part():
    got = plan([r for r in ledger() if r["dataset"] != "hls"] + hls_rows("L", ("B04",)))
    assert not [p for p in got if p.startswith("hls")]


def test_the_hls_sensors_of_a_season_are_marked_together_or_not_at_all():
    base = [r for r in ledger() if r["dataset"] != "hls"]
    both = plan(base + hls_rows("L", ("B04", "B05", "Fmask")) + hls_rows("S", ("B04", "B8A", "Fmask")))
    assert {"hls_l30@2023", "hls_s30@2023"} <= set(both)
    one_incomplete = plan(base + hls_rows("L", ("B04", "B05", "Fmask")) + hls_rows("S", ("B04", "Fmask")))
    assert not [p for p in one_incomplete if p.startswith("hls")]  # a sensor in the ledger without a complete scene holds both back
    only_landsat = plan(base + hls_rows("L", ("B04", "B05", "Fmask")))
    assert [p for p in only_landsat if p.startswith("hls")] == ["hls_l30@2023"]  # a sensor with no file at all is not waited for


def test_the_hls_sensors_of_a_season_must_share_a_resolution(tmp_path):
    raw = str(tmp_path)
    with pytest.raises(L.ResolutionMismatch, match=r"HLS sensors of 2023 fit different H3 resolutions.*Fix: check the staged HLS files") as e:
        mark(raw, ledger(), describe=fake_fit({"hls_l30": 12, "hls_s30": 11}))
    assert "Deleting" not in str(e.value) and ".json" not in str(e.value), "no marker exists yet, so none is named"
    assert not [p for p in C.staged_parts(raw) if p.startswith("hls")]
    held = {"hls_l30@2023": {"h3_res": 12, "keys": {}}}  # a held marker counts too
    with pytest.raises(L.ResolutionMismatch, match="HLS sensors of 2023"):
        L.check_resolutions({"hls_s30@2023": {"h3_res": 11, "keys": {}}}, held, raw="/r")
    L.check_resolutions({"hls_s30@2024": {"h3_res": 11, "keys": {}}}, {"hls_l30@2023": {"h3_res": 12, "keys": {}}})  # other season


def test_the_fix_names_only_the_held_markers_and_says_the_pipeline_does_not_rebuild(tmp_path):
    raw = str(tmp_path)
    held = {"hls_l30@2023": {"h3_res": 12, "keys": {}}}
    with pytest.raises(L.ResolutionMismatch) as e:
        L.check_resolutions({"hls_s30@2023": {"h3_res": 11, "keys": {}}}, held, raw=raw)
    msg = str(e.value)
    assert f"{raw}/_staged/hls_l30@2023.json" in msg and "hls_s30@2023.json" not in msg
    assert "does not rebuild a part it already gridded" in msg and "use a fresh schema or drop the pipeline tables" in msg
    held = {"stage4@2023": {"h3_res": 7, "keys": {}}}
    with pytest.raises(L.ResolutionMismatch) as e:
        L.check_resolutions({"stage4@2024": {"h3_res": 6, "keys": {}}}, held, raw=raw)
    msg = str(e.value)
    assert f"{raw}/_staged/stage4@2023.json" in msg and "stage4@2024.json" not in msg


def test_gridmet_heat_needs_both_variables():
    rows = [r for r in ledger() if not r["out_file_path"].endswith("vpd_2023.nc")]
    got = plan(rows)
    assert "gridmet_heat@2023" not in got and "gridmet@2023" in got


def test_an_invalid_row_or_a_missing_file_holds_the_part_back():
    rows = ledger()
    next(r for r in rows if r["dataset"] == "stage4")["is_out_file_valid"] = False
    got = plan(rows)
    assert "stage4@2023" not in got and "precip_anomaly@2023" not in got and "gridmet@2023" in got
    gone = L.staged_plan(ledger(), [2023], exists=lambda p: "vs_2023" not in p)
    assert "gridmet@2023" not in gone and "stage4@2023" in gone


def test_a_season_with_no_rows_is_no_part():
    assert [p for p in plan(ledger(), seasons=(2023, 2024)) if p.endswith("@2024")] == ["normals@2024"]


def test_markers_hold_files_bytes_and_what_land_measured(tmp_path):
    raw = str(tmp_path)
    written = mark(raw, ledger())
    assert "stage4@2023" in written and C.staged_parts(raw) == set(written)
    path = C.staged_marker_path(raw, "stage4@2023")
    assert path == f"{raw}/_staged/stage4@2023.json"
    assert json.load(open(path)) == {"files": 2, "bytes": 20, "h3_res": 7, "keys": {"stage4": {
        "h3_res": 7, "retile_px": 256, "band_date_rule": "tile_date", "schema_file": None}}}
    info = C.staged_part_info(raw)
    assert (info["normals@2023"]["files"], info["normals@2023"]["bytes"]) == (1, 7)
    assert set(info["gridmet_heat@2023"]["keys"]) == {"gridmet_tmmx", "gridmet_vpd"}
    assert info["hls_l30@2023"]["keys"]["hls_l30"]["n_partitions"] == 512
    assert info["precip_anomaly@2023"] == {"files": 3, "bytes": 27, "h3_res": 7}


def test_a_measured_marker_is_kept_and_its_part_is_not_measured_again(tmp_path):
    raw, seen = str(tmp_path), []
    mark(raw, ledger())
    path = C.staged_marker_path(raw, "stage4@2023")
    bigger = ledger() + [row("stage4", 2023, "nws_precip_1day_20230504_conus.nc")]  # files that arrive later are not counted in
    assert mark(raw, bigger, describe=fake_fit(calls=seen)) == [] and seen == []
    assert json.load(open(path))["files"] == 2


def test_a_marker_from_an_older_land_is_written_again_with_its_parameters(tmp_path):
    raw = str(tmp_path)
    C.write_staged_marker(raw, "stage4@2023", 2, 20)  # no measured values
    assert "h3_res" not in C.staged_part_info(raw)["stage4@2023"]
    assert "stage4@2023" in mark(raw, ledger())
    assert C.staged_part_info(raw)["stage4@2023"]["h3_res"] == 7


def test_a_part_marked_later_is_a_new_marker_and_the_old_ones_stay(tmp_path):
    raw = str(tmp_path)
    mark(raw, [r for r in ledger() if r["dataset"] != "hls"])
    before = C.staged_parts(raw)
    assert "hls_l30@2023" not in before
    assert mark(raw, ledger()) == ["hls_l30@2023", "hls_s30@2023"]
    assert C.staged_parts(raw) == before | {"hls_l30@2023", "hls_s30@2023"}


def test_the_anomaly_follows_stage4_and_normals_marked_in_different_runs(tmp_path):
    raw = str(tmp_path)
    mark(raw, [r for r in ledger() if r["dataset"] == "stage4"])
    assert "precip_anomaly@2023" not in C.staged_parts(raw)
    mark(raw, [r for r in ledger() if r["dataset"] == "normals"])
    assert C.staged_part_info(raw)["precip_anomaly@2023"]["h3_res"] == 7


def test_no_marker_directory_means_no_parts(tmp_path):
    assert C.staged_parts(str(tmp_path)) == set() and C.staged_part_info(str(tmp_path)) == {} and not os.path.exists(tmp_path / "_staged")


# ---- the resolution guards, before any marker is written ----------------------------------------------------------------------

def test_stage4_and_normals_at_different_resolutions_raise_and_write_nothing(tmp_path):
    raw = str(tmp_path)
    with pytest.raises(L.ResolutionMismatch, match=r"Stage IV fits H3 res 7 and the normals res 8 in 2023"):
        mark(raw, ledger(), describe=fake_fit({"stage4": 7, "normals": 8}))
    assert C.staged_parts(raw) == set()


def test_a_new_season_at_another_resolution_than_the_held_markers_raises(tmp_path):
    raw = str(tmp_path)
    mark(raw, ledger(2023))
    with pytest.raises(L.ResolutionMismatch, match=r"gridmet@2024 fits H3 res 6, but gridmet is held at res \[7\] \(gridmet@2023\)"):
        mark(raw, ledger(2023) + [row("gridmet", 2024, "vs_2024.nc")], seasons=(2023, 2024),
             describe=fake_fit({"gridmet": 6}))
    assert "gridmet@2024" not in C.staged_parts(raw)


def test_a_new_season_at_the_same_resolution_adds_its_markers(tmp_path):
    raw = str(tmp_path)
    mark(raw, ledger(2023))
    assert "gridmet@2024" in mark(raw, ledger(2023) + [row("gridmet", 2024, "vs_2024.nc")], seasons=(2023, 2024))


def test_the_keys_of_a_part_must_fit_one_resolution():
    new = {"gridmet_heat@2023": {"h3_res": 7, "keys": {"gridmet_tmmx": {"h3_res": 7}, "gridmet_vpd": {"h3_res": 8}}}}
    with pytest.raises(L.ResolutionMismatch, match="its keys fit different H3 resolutions"):
        L.check_resolutions(new, {})


# ---- describe_part: what land measures, with a fake fit ---------------------------------------------------------------------------

def test_describe_part_records_each_keys_measurements(monkeypatch):
    from unittest.mock import MagicMock

    import _fit
    import _layer as LY

    seen = []
    monkeypatch.setattr(LY, "listing_inventory", lambda spark, folder, source: ("inv", source))
    monkeypatch.setattr(LY, "schema_file_for", lambda raw, key: f"{raw}/{key}.nc" if key != "stage4" else None)
    monkeypatch.setattr(LY, "part_tiles", lambda spark, key, season, inv, bbox, wkt, bits, sf, stage4_dir=None: seen.append((key, season, sf)) or key)
    monkeypatch.setattr(LY, "hls_scene_rows", lambda inv, key, season: ("scenes", key))
    monkeypatch.setattr(_fit, "key_params", lambda tiles, key, scenes=None: {"h3_res": {"gridmet_tmmx": 7, "gridmet_vpd": 7}.get(key, 12),
                                                                              "retile_px": 100, "band_date_rule": "day_of_year"})
    c = {"bbox": (0, 0, 1, 1), "aoi_wkt": "W", "hls_mask_bits": [1]}
    got = L.describe_part(MagicMock(), c, "/raw", "gridmet_heat@2023")
    assert got["h3_res"] == 7 and set(got["keys"]) == {"gridmet_tmmx", "gridmet_vpd"}
    assert got["keys"]["gridmet_vpd"]["schema_file"] == "/raw/gridmet_vpd.nc" and seen[0] == ("gridmet_tmmx", 2023, "/raw/gridmet_tmmx.nc")
    monkeypatch.setattr(_fit, "key_params", lambda tiles, key, scenes=None: {"h3_res": 7 if key == "gridmet_tmmx" else 8})
    with pytest.raises(L.ResolutionMismatch, match="its keys fit different H3 resolutions"):
        L.describe_part(MagicMock(), c, "/raw", "gridmet_heat@2023")


def test_key_params_measure_resolution_sub_tile_rule_and_hls_partitions(monkeypatch):
    from unittest.mock import MagicMock

    import _fit
    import _layer as LY

    monkeypatch.setattr(_fit, "fitted_resolution", lambda tiles, rule="not_larger", key=None: 12)
    monkeypatch.setattr(_fit, "stop_on_failed_tiles", lambda tiles, key: tiles)
    tiles = MagicMock()
    tiles.select.return_value.first.return_value = {"band_date_rule": "tile_date"}
    scenes = MagicMock()
    scenes.count.return_value = 40
    got = _fit.key_params(tiles, "hls_l30", scenes, check=None)
    assert got == {"h3_res": 12, "retile_px": 256, "band_date_rule": "tile_date", "n_scenes": 40,
                   "n_partitions": LY.call_partitions(40, 256)}
    monkeypatch.setattr(_fit, "fitted_resolution", lambda tiles, rule="not_larger", key=None: None)
    with pytest.raises(ValueError, match="no tile to fit a resolution on"):
        _fit.key_params(tiles, "stage4", check=None)


def test_key_params_check_the_fitted_cell_against_the_pixel(monkeypatch):
    from unittest.mock import MagicMock

    import _fit

    monkeypatch.setattr(_fit, "fitted_resolution", lambda tiles, rule="not_larger", key=None: 7)
    monkeypatch.setattr(_fit, "stop_on_failed_tiles", lambda tiles, key: tiles)
    monkeypatch.setattr(_fit, "retile_px", lambda tiles: 256)
    tiles = MagicMock()
    tiles.select.return_value.first.return_value = {"band_date_rule": "tile_date"}
    seen = []
    _fit.key_params(tiles, "stage4", check=lambda t, key, res: seen.append((key, res)))
    assert seen == [("stage4", 7)]


@pytest.mark.parametrize("pixel,cell,ok", [(1000.0, 1000.0, True), (960.0, 1000.0, True), (940.0, 1000.0, False)])
def test_cell_check_allows_a_cell_five_percent_over_its_pixel(monkeypatch, pixel, cell, ok):
    from unittest.mock import MagicMock

    import _fit

    monkeypatch.setattr(_fit, "centre_pixel", lambda src: (pixel, -93.0, 42.0))
    tiles = MagicMock()
    tiles.sparkSession.sql.return_value.first.return_value = {"a": cell}
    if ok:
        assert _fit.cell_check(tiles, "stage4", 7) == pytest.approx(pixel / cell)
    else:
        with pytest.raises(L.ResolutionMismatch, match=r"stage4: the fitted H3 res 7 has a cell of .*larger than its pixel.*Fix:"):
            _fit.cell_check(tiles, "stage4", 7)
    assert "h3_pointash3(concat('POINT (', -93.0, ' ', 42.0, ')'), 7)" in tiles.sparkSession.sql.call_args.args[0]


# ---- the field resolution (NB02 cell 5) -----------------------------------------------------------------------------------------

def test_a_field_resolution_coarser_than_a_dataset_raises_before_any_write(tmp_path):
    raw = str(tmp_path)
    with pytest.raises(L.ResolutionMismatch, match=r"field_h3_res\) is 11.*hls_l30@2023.*fit H3 res 12.*Fix: set field_h3_res to at least 12"):
        mark(raw, ledger(), describe=fake_fit({"hls_l30": 12, "hls_s30": 12}), field_h3_res=11)
    assert C.staged_parts(raw) == set()
    assert "stage4@2023" in mark(raw, ledger(), describe=fake_fit({"hls_l30": 12, "hls_s30": 12}), field_h3_res=12)


def test_the_field_resolution_counts_the_held_markers_too(tmp_path):
    raw = str(tmp_path)
    mark(raw, ledger(), describe=fake_fit({"hls_l30": 12, "hls_s30": 12}))
    with pytest.raises(L.ResolutionMismatch, match="Fix: set field_h3_res to at least 12"):
        mark(raw, ledger(), field_h3_res=10)


def test_run_land_passes_the_field_resolution(tmp_path, monkeypatch):
    seen = {}
    monkeypatch.setattr(L, "mark_staged", lambda *a, **k: seen.update(k) or [])
    import test_land as TL

    spark, c = TL.held_env(tmp_path)
    L.run_land(spark, c, "a.b.c", describe=TL.fake_describe)
    assert seen["field_h3_res"] == c["field_h3_res"] == 13


# ---- atomic markers, and a damaged one --------------------------------------------------------------------------------------------

def test_a_marker_is_written_whole_through_a_temp_file_and_a_rename(tmp_path, monkeypatch):
    raw = str(tmp_path)
    calls = []
    real = os.replace
    monkeypatch.setattr(os, "replace", lambda a, b: calls.append((a, b)) or real(a, b))
    C.write_staged_marker(raw, "stage4@2023", 1, 2, {"h3_res": 7})
    path = C.staged_marker_path(raw, "stage4@2023")
    assert calls == [(path + ".tmp", path)] and os.listdir(f"{raw}/_staged") == ["stage4@2023.json"]
    (tmp_path / "_staged" / "normals@2023.json.tmp").write_text("{")  # a write that stopped half-way is no marker
    assert C.staged_parts(raw) == {"stage4@2023"}


def test_a_marker_that_is_not_json_names_the_file_and_the_fix(tmp_path):
    raw = str(tmp_path)
    mark(raw, ledger())
    bad = C.staged_marker_path(raw, "stage4@2023")
    open(bad, "w").write('{"files": 2, "by')
    with pytest.raises(ValueError, match=rf"the staged marker {bad} is not valid JSON.*Fix: delete that file and run the land task again"):
        C.staged_part_info(raw)
    with pytest.raises(ValueError, match="not valid JSON"):  # land does not write over it blindly either
        mark(raw, ledger())


def test_describe_part_stops_on_a_file_read_with_no_schema_file(monkeypatch):
    from unittest.mock import MagicMock

    import _layer as LY

    monkeypatch.setattr(LY, "listing_inventory", lambda spark, folder, source: None)
    monkeypatch.setattr(LY, "schema_file_for", lambda raw, key: None)
    c = {"bbox": (0, 0, 1, 1), "aoi_wkt": "W", "hls_mask_bits": [1]}
    for part in ("normals@2023", "gridmet@2023", "grace@2023"):
        with pytest.raises(ValueError, match=rf"{part}: no staged file of .* to take the read schema from.*Fix: run the land task"):
            L.describe_part(MagicMock(), c, "/raw", part)


def test_a_tile_that_fits_to_null_is_an_error_naming_the_key():
    from unittest.mock import MagicMock

    import _fit

    tiles = MagicMock()
    tiles.limit.return_value.selectExpr.return_value.first.return_value = {"r": None}
    with pytest.raises(ValueError, match=r"stage4: the first tile could not be opened.*Fix: check that the staged files"):
        _fit.fitted_resolution(tiles, key="stage4")
    tiles.limit.return_value.selectExpr.return_value.first.return_value = {"r": 7}
    assert _fit.fitted_resolution(tiles) == 7
    tiles.limit.return_value.selectExpr.return_value.first.return_value = None
    assert _fit.fitted_resolution(tiles) is None
