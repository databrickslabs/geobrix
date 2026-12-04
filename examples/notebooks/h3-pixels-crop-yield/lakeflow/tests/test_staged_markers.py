"""The staged-part markers: land writes `<raw>/_staged/<dataset>@<season>.json` for a part it holds whole."""
import json
import os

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


def test_an_hls_sensor_needs_a_complete_scene_of_its_own():
    rows = [r for r in ledger() if r["dataset"] != "hls"] + hls_rows("L", ("B04", "B05", "Fmask")) + hls_rows("S", ("B04", "Fmask"))
    got = plan(rows)
    assert "hls_l30@2023" in got and "hls_s30@2023" not in got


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


def test_markers_hold_files_and_bytes_and_a_marker_that_is_there_stays(tmp_path):
    raw = str(tmp_path)
    written = L.mark_staged(raw, ledger(), [2023], exists=lambda p: True)
    assert "stage4@2023" in written and C.staged_parts(raw) == set(written)
    path = C.staged_marker_path(raw, "stage4@2023")
    assert path == f"{raw}/_staged/stage4@2023.json" and json.load(open(path)) == {"files": 2, "bytes": 20}
    assert json.load(open(C.staged_marker_path(raw, "normals@2023"))) == {"files": 1, "bytes": 7}
    bigger = ledger() + [row("stage4", 2023, "nws_precip_1day_20230504_conus.nc")]  # files that arrive later are not counted in
    assert L.mark_staged(raw, bigger, [2023], exists=lambda p: True) == []
    assert json.load(open(path)) == {"files": 2, "bytes": 20}


def test_a_part_marked_later_is_a_new_marker_and_the_old_ones_stay(tmp_path):
    raw = str(tmp_path)
    L.mark_staged(raw, [r for r in ledger() if r["dataset"] != "hls"], [2023], exists=lambda p: True)
    before = C.staged_parts(raw)
    assert "hls_l30@2023" not in before
    assert L.mark_staged(raw, ledger(), [2023], exists=lambda p: True) == ["hls_l30@2023", "hls_s30@2023"]
    assert C.staged_parts(raw) == before | {"hls_l30@2023", "hls_s30@2023"}


def test_the_anomaly_follows_stage4_and_normals_marked_in_different_runs(tmp_path):
    raw = str(tmp_path)
    L.mark_staged(raw, [r for r in ledger() if r["dataset"] == "stage4"], [2023], exists=lambda p: True)
    assert "precip_anomaly@2023" not in C.staged_parts(raw)
    L.mark_staged(raw, [r for r in ledger() if r["dataset"] == "normals"], [2023], exists=lambda p: True)
    assert "precip_anomaly@2023" in C.staged_parts(raw)


def test_no_marker_directory_means_no_parts(tmp_path):
    assert C.staged_parts(str(tmp_path)) == set() and not os.path.exists(tmp_path / "_staged")
