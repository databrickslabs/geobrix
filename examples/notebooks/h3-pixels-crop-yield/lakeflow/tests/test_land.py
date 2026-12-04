"""land: what it downloads, what it refuses, and what it says about a season NASS has not published."""
import os

import pytest

from land import land as L
from transformations import _config as C
from transformations import _downloads as D

SEASONS = [2022, 2023, 2024, 2025, 2026]
IOWA = C.IOWA_BBOX
DEMO = C.DEMO_BBOX
RAW = "/Volumes/c/s/data/h3-pixels-crop-yield"
SEASONAL = ("stage4", "gridmet", "gridmet_heat", "grace", "hls")


def ledger(bbox=IOWA, seasons=SEASONS, skip=()):
    """`downloads` rows for every dataset and season land plans, every one valid, and the scope each dataset records."""
    rows = []
    for ds in SEASONAL:
        for season in seasons:
            if (ds, season) in skip:
                continue
            aoi, months = D.download_scope(ds, bbox)
            rows += [{"dataset": ds, "season": season, "out_file_path": f"{RAW}/{ds}/{ds}_{season}_{i}.f", "is_out_file_valid": True,
                      "aoi": aoi, "months": months} for i in (1, 2)]
    for ds in ("normals", "csb"):
        rows.append({"dataset": ds, "season": None, "out_file_path": f"{RAW}/{ds}/{ds}.f", "is_out_file_valid": True, "aoi": None, "months": None})
    return rows


def plan(rows, **kw):
    return L.plan_downloads(rows, SEASONS, IOWA, exists=lambda p: True, **kw)


def test_every_dataset_and_season_held_plans_no_call():
    assert plan(ledger()) == []


def test_one_hls_season_missing_plans_exactly_that_call():
    assert plan(ledger(skip={("hls", 2024)})) == [("hls", 2024)]


def test_a_missing_file_or_an_invalid_row_plans_the_call():
    gone = lambda p: "stage4_2023_1" not in p
    assert L.plan_downloads(ledger(), SEASONS, IOWA, exists=gone) == [("stage4", 2023)]
    rows = ledger()
    next(r for r in rows if r["dataset"] == "gridmet" and r["season"] == 2025)["is_out_file_valid"] = False
    assert plan(rows) == [("gridmet", 2025)]


def test_an_empty_ledger_plans_every_season_in_the_notebooks_order_then_the_unseasoned():
    calls = plan([])
    assert calls[:5] == [("stage4", 2022), ("gridmet", 2022), ("grace", 2022), ("hls", 2022), ("gridmet_heat", 2022)]
    assert calls[-2:] == [("normals", None), ("csb", None)] and len(calls) == 5 * 5 + 2


def test_a_new_season_alone_is_the_only_call():
    assert plan(ledger(seasons=SEASONS[:-1])) == [(ds, 2026) for ds in ("stage4", "gridmet", "grace", "hls", "gridmet_heat")]


def test_rows_staged_for_another_area_plan_the_call_again():
    assert {c for c in plan(ledger(bbox=DEMO))} == {("grace", s) for s in SEASONS} | {("hls", s) for s in SEASONS}


def test_force_plans_everything():
    assert len(plan(ledger(), force=True)) == 5 * 5 + 2


# ---- a season NASS has not published ------------------------------------------------------------------------------------------

def test_a_season_after_nass_latest_year_is_pending_and_does_not_raise():
    lines, pending = L.nass_report(SEASONS, {2022, 2023, 2024, 2025})
    assert pending == [2026]
    assert lines[-1] == "... nass_yields 2026: pending (NASS not published)"
    assert all(f"nass_yields {y}: held" in ln for y, ln in zip(range(2022, 2026), lines))


def test_a_gap_below_the_latest_year_raises():
    with pytest.raises(ValueError, match="no yield for"):
        L.nass_report([2023, 2024], {2022, 2024})


def test_the_log_lines_name_the_dataset_season_and_outcome():
    assert L.log_line("hls", 2024, "held", 12) == "... hls 2024: held (12 files)"
    assert L.log_line("hls", 2024, "downloaded", 12) == "... hls 2024: downloaded 12"
    assert L.log_line("normals", None, "held", 1) == "... normals: held (1 files)"


# ---- the AOI guard (a demo or small-AOI run on the full-Iowa raw dir) ---------------------------------------------------------

def test_a_demo_run_on_a_raw_dir_the_ledger_holds_for_iowa_raises_naming_both():
    with pytest.raises(L.AoiMismatch) as e:
        L.check_aoi(ledger(IOWA), C.aoi_text(DEMO), False, raw_dir=RAW)
    msg = str(e.value)
    assert C.aoi_text(IOWA) in msg and C.aoi_text(DEMO) in msg and "--force-aoi" in msg


def test_the_force_flag_lets_it_through():
    L.check_aoi(ledger(IOWA), C.aoi_text(DEMO), True, raw_dir=RAW)


def test_the_same_area_a_legacy_row_and_another_raw_dir_do_not_raise():
    L.check_aoi(ledger(IOWA), C.aoi_text(IOWA), False, raw_dir=RAW)
    legacy = [{**r, "aoi": None} for r in ledger(IOWA)]
    L.check_aoi(legacy, C.aoi_text(DEMO), False, raw_dir=RAW)
    L.check_aoi(ledger(IOWA), C.aoi_text(DEMO), False, raw_dir="/Volumes/c/other/data/h3-pixels-crop-yield")
    L.check_aoi([], C.aoi_text(DEMO), False, raw_dir=RAW)


class GuardSpark:
    """The calls land makes before it writes: it reads `downloads`, and any other call is a write the guard must stop."""

    def __init__(self, rows):
        self.rows, self.calls, self.catalog = rows, [], self

    def sql(self, q):
        self.calls.append(q)

    def tableExists(self, name):
        return True

    def table(self, name):
        rows = self.rows

        class T:
            columns = ["dataset", "season", "out_file_path", "is_out_file_valid", "aoi", "months"]

            def where(self, cond):
                return self

            def select(self, *cols):
                return self

            def count(self):
                return 0  # no row lacks a scope: nothing to stamp

            def collect(self):
                return [type("R", (), {"asDict": lambda s, r=r: dict(r)})() for r in rows]

        return T()


def test_a_demo_run_aimed_at_the_iowa_raw_dir_refuses_before_it_writes(tmp_path):
    raw = tmp_path / "h3-pixels-crop-yield"
    rows = [{**r, "out_file_path": r["out_file_path"].replace(RAW, str(raw))} for r in ledger(IOWA)]
    spark = GuardSpark(rows)
    c = C.cfg_from_args(L.parse_args(["--catalog", "c", "--schema", "s_demo", "--volume", "data", "--raw-dir", str(raw), "--full-aoi", "false"]))
    with pytest.raises(L.AoiMismatch):
        L.run_land(spark, c, earthdata_secret="a.b.c", force_aoi=False)
    assert not raw.exists(), "land made the raw dir before the guard"
    assert not any(q.upper().startswith(("INSERT", "DELETE", "UPDATE", "ALTER", "CREATE TABLE")) for q in spark.calls)


def test_parse_args_take_the_bundle_parameters():
    a = L.parse_args(["--catalog", "c", "--schema", "s", "--volume", "v", "--raw-dir", "", "--full-aoi", "true",
                      "--seasons", "2025,2026", "--earthdata-secret", "x.y.z", "--force-aoi"])
    assert a.force_aoi is True and a.earthdata_secret == "x.y.z"
    c = C.cfg_from_args(a)
    assert c["seasons"] == [2025, 2026] and c["raw_dir"] == ""
    assert L.parse_args(["--catalog", "c"]).force_aoi is False


def test_the_shared_modules_are_found_from_the_land_folder():
    here = os.path.dirname(L.__file__)
    assert os.path.isfile(os.path.join(L.transformations_dir(here), "_downloads.py"))


# ---- the ledger after a run ---------------------------------------------------------------------------------------------------

def test_final_check_names_an_invalid_file_of_this_runs_seasons_and_a_missing_dataset():
    rows = ledger()
    assert L.final_check(rows, SEASONS, {"hls", "csb"}) == []
    next(r for r in rows if r["dataset"] == "hls" and r["season"] == 2023)["is_out_file_valid"] = False
    assert "invalid files" in L.final_check(rows, SEASONS, {"hls"})[0]
    assert L.final_check(rows, [2024, 2025], {"hls"}) == []  # a season this run does not list is not its problem
    assert L.final_check(ledger(), SEASONS, {"nass_yields"}) == ["no downloads rows for ['nass_yields']"]


class StubSpark(GuardSpark):
    """A session with a ledger for every dataset, for a run where everything is held: nothing may be downloaded."""

    def __init__(self, rows):
        super().__init__(rows)
        self.read = None


def test_a_run_over_a_fully_held_ledger_downloads_nothing_and_never_reads_the_secret(tmp_path, capsys):
    raw = tmp_path / "h3-pixels-crop-yield"
    rows = [{**r, "out_file_path": r["out_file_path"].replace(RAW, str(raw))} for r in ledger(IOWA)]
    for r in rows:
        os.makedirs(os.path.dirname(r["out_file_path"]), exist_ok=True)
        open(r["out_file_path"], "w").close()
    c = C.cfg_from_args(L.parse_args(["--catalog", "c", "--schema", "s", "--volume", "data", "--raw-dir", str(raw), "--full-aoi", "false"]))

    def boom(*a):
        raise AssertionError("the token was read although nothing needs it")

    class Downloaders(dict):
        def __getitem__(self, k):
            raise AssertionError(f"a downloader ({k}) was used although every season is held")

    rows_noscope = [{**r, "aoi": D.download_scope(r["dataset"], DEMO)[0]} for r in rows]  # the ledger of a demo run
    spark = StubSpark(rows_noscope)
    assert L.run_land(spark, c, "a.b.c", secret_reader=boom, downloaders=Downloaders()) == 0
    out = capsys.readouterr().out
    assert "hls 2024: held (2 files)" in out and "downloaded" not in out.replace("0 downloaded", "")
    assert "0 downloaded, 0 skipped" in out
