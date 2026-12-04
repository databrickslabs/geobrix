"""Host-level test of `held_valid` and `recorded_downloads` in the h3-pixels-crop-yield `config_nb`.

NB01 skips a downloader call for a season that `downloads` already holds, every row valid and every file still on the
Volume. `held_valid` is the pure decision; `recorded_downloads` reads the rows it decides on. Both are read from the
notebook's own cell, and the file check is a stub, so nothing here touches a disk or a workspace.
"""

import json
import os
import re
from pathlib import Path

import pytest

CONFIG_NB = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "config_nb.ipynb"


class FakeTable:
    def __init__(self, rows, columns):
        self.rows, self.columns = rows, columns

    def where(self, cond):
        names = re.fullmatch(r"dataset IN \((.*)\)", cond).group(1).replace("'", "").split(", ")
        return FakeTable([r for r in self.rows if r["dataset"] in names], self.columns)

    def select(self, *cols):
        return FakeTable([{c: r[c] for c in cols} for r in self.rows], list(cols))

    def collect(self):
        return [type("Row", (), {"asDict": lambda self, r=r: dict(r)})() for r in self.rows]


class FakeSpark:
    def __init__(self, tables=None):
        self.tables = tables or {}
        self.catalog = self

    def tableExists(self, name):
        return name in self.tables

    def table(self, name):
        return self.tables[name]


@pytest.fixture(scope="module")
def ns():
    nb = json.loads(CONFIG_NB.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if "def held_valid" in "".join(c["source"]))
    env = {"os": os}
    exec(next(ln for ln in cell.splitlines() if ln.startswith("DOWNLOAD_SCOPE_COLS =")), env)  # the scope column names
    exec(cell[cell.index("def recorded_downloads"): cell.index("def utm_zones")], env)  # noqa: S102 - the notebook's own code
    return env


def rec(dataset, season, name, valid=True):
    return {"dataset": dataset, "season": season, "out_file_path": f"/Volumes/c/s/data/{name}", "is_out_file_valid": valid}


ROWS = [rec("hls", 2023, "a.tif"), rec("hls", 2023, "b.tif"), rec("hls", 2024, "c.tif"), rec("stage4", 2023, "s.nc")]


def present(path):
    return True


def test_every_row_valid_and_every_file_present_skips(ns):
    assert ns["held_valid"](ROWS, "hls", 2023, exists=present) == (True, 2)


def test_one_missing_file_downloads(ns):
    assert ns["held_valid"](ROWS, "hls", 2023, exists=lambda p: not p.endswith("b.tif")) == (False, 2)


def test_one_invalid_row_downloads(ns):
    rows = [rec("hls", 2023, "a.tif"), rec("hls", 2023, "b.tif", valid=False)]
    assert ns["held_valid"](rows, "hls", 2023, exists=present) == (False, 2)


def test_a_null_validity_or_path_downloads(ns):
    assert ns["held_valid"]([rec("hls", 2023, "a.tif", valid=None)], "hls", 2023, exists=present)[0] is False
    assert ns["held_valid"]([{**rec("hls", 2023, "a.tif"), "out_file_path": None}], "hls", 2023, exists=present)[0] is False


def test_no_rows_for_the_season_or_dataset_downloads(ns):
    assert ns["held_valid"](ROWS, "hls", 2025, exists=present) == (False, 0)
    assert ns["held_valid"](ROWS, "grace", 2023, exists=present) == (False, 0)
    assert ns["held_valid"]([], "hls", 2023, exists=present) == (False, 0)


def test_force_rebuild_downloads_even_when_held(ns):
    assert ns["held_valid"](ROWS, "hls", 2023, exists=present, force=True) == (False, 2)


def test_another_seasons_or_datasets_bad_row_does_not_block(ns):
    rows = ROWS + [rec("hls", 2024, "d.tif", valid=False), rec("stage4", 2023, "gone.nc")]
    assert ns["held_valid"](rows, "hls", 2023, exists=lambda p: not p.endswith("gone.nc")) == (True, 2)


def test_the_default_check_is_a_stat_of_each_path(ns, tmp_path):
    f = tmp_path / "a.tif"
    f.write_bytes(b"x")
    row = {"dataset": "hls", "season": 2023, "out_file_path": str(f), "is_out_file_valid": True}
    assert ns["held_valid"]([row], "hls", 2023) == (True, 1)
    f.unlink()
    assert ns["held_valid"]([row], "hls", 2023) == (False, 1)


def test_recorded_downloads_reads_only_the_named_datasets(ns):
    cols = ["dataset", "season", "out_file_path", "is_out_file_valid", "item_id"]
    ns["spark"] = FakeSpark({"downloads": FakeTable([{**r, "item_id": "x"} for r in ROWS], cols)})
    got = ns["recorded_downloads"](["hls"])
    assert sorted(r["out_file_path"].rsplit("/", 1)[-1] for r in got) == ["a.tif", "b.tif", "c.tif"]
    assert set(got[0]) == {"dataset", "season", "out_file_path", "is_out_file_valid", "aoi", "months"}
    assert got[0]["aoi"] is None and got[0]["months"] is None  # a table from before the columns


def test_no_table_or_no_season_column_means_nothing_is_held(ns):
    ns["spark"] = FakeSpark()
    assert ns["recorded_downloads"](["hls"]) == []
    ns["spark"] = FakeSpark({"downloads": FakeTable([], ["dataset", "out_file_path"])})
    assert ns["recorded_downloads"](["hls"]) == []


# ---- the area and months of a run ---------------------------------------------------------------------------------------------

AOI, OTHER_AOI = "-96.6,40.3,-90.0,43.5", "-94.2,41.7,-93.1,42.2"


def scoped(dataset, season, name, aoi=None, months=None):
    return {**rec(dataset, season, name), "aoi": aoi, "months": months}


def test_a_row_for_the_same_area_is_held(ns):
    rows = [scoped("hls", 2023, "a.tif", aoi=AOI), scoped("hls", 2023, "b.tif", aoi=AOI)]
    assert ns["held_valid"](rows, "hls", 2023, exists=present, scope=(AOI, None)) == (True, 2)


def test_a_row_for_another_area_is_fetched_again(ns):
    rows = [scoped("hls", 2023, "a.tif", aoi=OTHER_AOI), scoped("hls", 2023, "b.tif", aoi=AOI)]
    assert ns["held_valid"](rows, "hls", 2023, exists=present, scope=(AOI, None)) == (False, 2)


def test_a_row_for_other_months_is_fetched_again(ns):
    rows = [scoped("stage4", 2023, "a.nc", months="5,6,7,8,9")]
    assert ns["held_valid"](rows, "stage4", 2023, exists=present, scope=(None, "5,6,7,8,9")) == (True, 1)
    assert ns["held_valid"](rows, "stage4", 2023, exists=present, scope=(None, "6,7,8")) == (False, 1)


def test_a_legacy_row_with_no_scope_never_matches_a_scope_the_dataset_uses(ns):
    legacy_rows = [rec("hls", 2023, "a.tif")]  # no aoi key at all: a table from before the column
    assert ns["held_valid"](legacy_rows, "hls", 2023, exists=present, scope=(AOI, None)) == (False, 1)
    assert ns["held_valid"]([scoped("hls", 2023, "a.tif")], "hls", 2023, exists=present, scope=(AOI, None)) == (False, 1)


def test_a_dataset_that_ignores_the_area_is_held_whatever_its_rows_record(ns):
    assert ns["held_valid"]([rec("gridmet", 2023, "g.nc")], "gridmet", 2023, exists=present, scope=(None, None)) == (True, 1)
    assert ns["held_valid"]([scoped("gridmet", 2023, "g.nc", aoi=OTHER_AOI)], "gridmet", 2023, exists=present) == (True, 1)


def test_the_scope_never_overrides_force_or_a_missing_file(ns):
    rows = [scoped("hls", 2023, "a.tif", aoi=AOI)]
    assert ns["held_valid"](rows, "hls", 2023, exists=present, scope=(AOI, None), force=True) == (False, 1)
    assert ns["held_valid"](rows, "hls", 2023, exists=lambda p: False, scope=(AOI, None)) == (False, 1)
