"""The download helpers in `transformations/_downloads.py` against the notebook cells they port (config_nb cell 15, NB01
cells 11 and 13), on the fixtures of examples/tests/test_h3px_held_valid.py and test_h3px_record_downloads.py."""
import datetime as dt
import gzip
import os
import re
import zipfile

import pytest
import test_h3px_held_valid as held_fixtures
import test_h3px_record_downloads as rec_fixtures
from _nb import cell_namespace, functions_namespace

from transformations import _downloads as D

BBOX = rec_fixtures.BBOX
MONTHS = rec_fixtures.MONTHS


@pytest.fixture(scope="module")
def nb():
    """config_nb's cell 15, run whole: its top level only imports and defines."""
    return cell_namespace("config_nb.ipynb", 15, preload={"os": os, "spark": rec_fixtures.SPARK, "get_aoi_bbox": lambda: BBOX,
                                                          "MONTHS": MONTHS, "F": rec_fixtures.FStub})


def test_held_valid_equals_the_notebooks(nb):
    rows = held_fixtures.ROWS + [held_fixtures.rec("hls", 2024, "d.tif", valid=False)]
    aoi = "-96.6,40.3,-90.0,43.5"
    scoped = [{**held_fixtures.rec("hls", 2023, "a.tif"), "aoi": aoi, "months": None},
              {**held_fixtures.rec("stage4", 2023, "s.nc"), "aoi": None, "months": "5,6,7,8,9"}]
    for r, ds, season, kw in [(rows, "hls", 2023, {}), (rows, "hls", 2024, {}), (rows, "hls", 2025, {}), (rows, "stage4", 2023, {}),
                              (rows, "hls", 2023, {"force": True}), (rows, "hls", 2023, {"exists": lambda p: not p.endswith("b.tif")}),
                              (scoped, "hls", 2023, {"scope": (aoi, None)}), (scoped, "hls", 2023, {"scope": ("-1,2,3,4", None)}),
                              (scoped, "stage4", 2023, {"scope": (None, "5,6,7,8,9")}), (scoped, "stage4", 2023, {"scope": (None, "6")}),
                              ([], "hls", 2023, {})]:
        kw = {"exists": held_fixtures.present, **kw}
        assert D.held_valid(r, ds, season, **kw) == nb["held_valid"](r, ds, season, **kw), (ds, season, kw)


@pytest.mark.parametrize("dataset", ["hls", "grace", "stage4", "gridmet", "gridmet_heat", "csb", "normals", "sentinel2"])
def test_download_scope_equals_the_notebooks(nb, dataset):
    nb_scope = nb["download_scope"]
    months = {**MONTHS, "gridmet_heat": (7, 8), "sentinel2": (8,)}
    nb["MONTHS"] = months
    assert D.download_scope(dataset, BBOX, months) == nb_scope(dataset)
    assert D.download_scope_stamp_sql(dataset, BBOX, months) == nb["download_scope_stamp_sql"](dataset)


def test_the_default_months_are_the_notebooks():
    import ast
    import json

    from _nb import SERIES

    src = "".join(json.loads((SERIES / "config_nb.ipynb").read_text())["cells"][3]["source"])
    months = next(ast.literal_eval(n.value) for n in ast.parse(src).body
                  if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "MONTHS")
    assert D.MONTHS == months


def test_nass_published_equals_the_notebooks(nb):
    for seasons, years in [([2022, 2023, 2024, 2025, 2026], {2022, 2023, 2024, 2025}), ([2026], {2025}), ([2024, 2025], set()),
                           ([2023, 2024], {2022, 2023, 2024})]:
        want = nb["nass_published"](seasons, years)
        assert D.nass_published(seasons, years) == want
    with pytest.raises(ValueError, match="no yield for \\[2023\\]") as a:
        D.nass_published([2023, 2024], {2022, 2024})
    with pytest.raises(ValueError, match="no yield for \\[2023\\]") as b:
        nb["nass_published"]([2023, 2024], {2022, 2024})
    assert "FORCE_REBUILD" not in str(a.value) and "FORCE_REBUILD" in str(b.value)


@pytest.mark.parametrize("dataset", ["stage4", "hls", "gridmet", "gridmet_heat", "grace", "csb", "normals", "ftw_published"])
def test_the_season_backfill_sql_equals_the_notebooks(nb, dataset):
    assert D.download_season_backfill_sql(dataset) == nb["download_season_backfill_sql"](dataset)


@pytest.mark.parametrize("args", [("x", False, [], True), ("x", True, [2023, 2024], False), ("x", True, [2023], True), ("x", True, [], False),
                                  ("hls", True, [2022, 2026], True)])
def test_the_delete_sql_equals_the_notebooks(nb, args):
    assert D.download_delete_sql(*args) == nb["download_delete_sql"](*args)


# ---- the ledger writes run on the fake session of test_h3px_record_downloads --------------------------------------------------

@pytest.fixture
def spark():
    rec_fixtures.SPARK.tables.clear()
    rec_fixtures.SPARK.updates.clear()
    return rec_fixtures.SPARK


def _snapshot(spark):
    """The ledger as the fake holds it (every row with its season, aoi and months), and the UPDATE statements it was sent."""
    rows = sorted(((r["dataset"], r["out_file_path"].rsplit("/", 1)[-1], r.get("season"), r.get("aoi"), r.get("months"))
                   for r in spark.tables.get("downloads", {"rows": []})["rows"]), key=str)
    return rows, list(spark.updates)


def _legacy_stage4():
    rec_fixtures.legacy([("stage4", "nws_precip_1day_20230502_conus.nc"), ("hls", "HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif"),
                         ("normals", "prcp-2006_2020-monthly-normals-v1.0.nc")])


# (name, set-up, [(rows, dataset, seasonal)]): each run of `upsert` mirrors what record_downloads hands to _upsert_downloads
SCENARIOS = [
    ("a first run", lambda: None, [([("stage4", "nws_20230502.nc", 2023), ("stage4", "nws_20220502.nc", 2022)], "stage4", True)]),
    ("a subset run keeps the other seasons", lambda: None,
     [([("stage4", "nws_20230502.nc", 2023), ("stage4", "nws_20220502.nc", 2022)], "stage4", True), ([("stage4", "nws_20230503.nc", 2023)], "stage4", True)]),
    ("a legacy table", _legacy_stage4, [([("hls", "HLS.S30.T15TVG.2024216T165851.v2.0.B04.tif", 2024)], "hls", True)]),
    ("a legacy table, a dataset with no season", _legacy_stage4, [([("normals", "prcp-2006_2020-monthly-normals-v1.0.nc", None)], "normals", True)]),
    ("a run without a season column", lambda: None,
     [([("nass_yields", "a.gz", None)], "nass_yields", False), ([("nass_yields", "b.gz", None)], "nass_yields", False)]),
]


@pytest.mark.parametrize("name,setup,runs", SCENARIOS, ids=[s[0] for s in SCENARIOS])
def test_upsert_downloads_equals_the_notebooks(spark, nb, name, setup, runs):
    def play(upsert):
        spark.tables.clear()
        spark.updates.clear()
        setup()
        for rows, dataset, seasonal in runs:
            rows = [rec_fixtures.row(d, f, s) for d, f, s in rows]
            found = sorted({r["season"] for r in rows if r["season"] is not None})
            upsert(rec_fixtures.FakeRows(rows), dataset, seasonal, found, any(r["season"] is None for r in rows))
        return _snapshot(spark)

    mine = play(lambda rows, ds, seasonal, seasons, has_null: D._upsert_downloads(spark, rows, ds, seasonal, seasons, has_null, BBOX, MONTHS))
    theirs = play(lambda rows, ds, seasonal, seasons, has_null: nb["_upsert_downloads"](rows, ds, seasonal, seasons, has_null))
    assert mine == theirs and mine[0], name


@pytest.mark.parametrize("dataset,cols", [
    ("hls", ["item_id", "out_file_path", "out_file_sz", "is_out_file_valid", "last_update", "season"]),
    ("stage4", ["item_id", "out_file_path", "out_file_sz", "is_out_file_valid", "last_update", "note", "season"]),
    ("csb", ["item_id", "out_file_path", "out_file_sz", "is_out_file_valid", "last_update"]),  # no season column: the whole dataset is replaced
])
def test_record_downloads_equals_the_notebooks(spark, nb, monkeypatch, capsys, dataset, cols):
    import pyspark.sql.functions as F

    monkeypatch.setattr(F, "lit", rec_fixtures.Lit)
    monkeypatch.setattr(F, "col", rec_fixtures.FStub.col)
    spark.tables["downloads"] = {"columns": ["dataset"], "rows": []}

    def play(call):
        got = {}
        call(lambda *a: got.update(args=a[1:] if a[0] is spark else a))
        return got["args"], capsys.readouterr().out

    def capture_mine(sink):
        monkeypatch.setattr(D, "_upsert_downloads", lambda spark_, rows, ds, seasonal, seasons, has_null, bbox, months=MONTHS:
                            sink(rows.columns, rows.values, ds, seasonal, seasons, has_null))
        D.record_downloads(spark, rec_fixtures.RowsDF(cols), dataset, BBOX)

    def capture_theirs(sink):
        monkeypatch.setitem(nb, "_upsert_downloads", lambda rows, ds, seasonal, seasons, has_null:
                            sink(rows.columns, rows.values, ds, seasonal, seasons, has_null))
        nb["record_downloads"](rec_fixtures.RowsDF(cols), dataset)

    mine, theirs = play(capture_mine), play(capture_theirs)
    assert mine == theirs and mine[0][0][-2:] == ["aoi", "months"]


def test_stamp_download_scope_equals_the_notebooks(spark, nb):
    def run(stamp):
        rec_fixtures.legacy([("hls", "HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif"), ("stage4", "nws_precip_1day_20230502_conus.nc")])
        for r in spark.tables["downloads"]["rows"]:
            r["season"] = 2023
        stamp()
        return sorted((r["dataset"], r["aoi"], r["months"]) for r in spark.tables["downloads"]["rows"])

    mine = run(lambda: D.stamp_download_scope(spark, ["hls", "stage4"], BBOX, MONTHS))
    assert mine == run(lambda: nb["stamp_download_scope"](["hls", "stage4"]))
    assert mine == [("hls", "-96.646,40.3287,-90.0372,43.5833", None), ("stage4", None, "5,6,7,8,9")]


def test_recorded_downloads_equals_the_notebooks(nb):
    cols = ["dataset", "season", "out_file_path", "is_out_file_valid", "item_id"]
    table = held_fixtures.FakeTable([{**r, "item_id": "x"} for r in held_fixtures.ROWS], cols)
    fake = held_fixtures.FakeSpark({"downloads": table})
    nb["spark"] = fake
    assert D.recorded_downloads(fake, ["hls"]) == nb["recorded_downloads"](["hls"])
    empty = held_fixtures.FakeSpark()
    nb["spark"] = empty
    assert D.recorded_downloads(empty, ["hls"]) == nb["recorded_downloads"](["hls"]) == []


# ---- NB01 cell 11 and 13 -----------------------------------------------------------------------------------------------------

@pytest.fixture(scope="module")
def nb01():
    return functions_namespace("01_download.ipynb", 11, ("nass_release_due", "nass_year_looks_right", "iowa_corn_yields", "nass_file_url"),
                               preload={"dt": dt, "re": re, "gzip": gzip, "NASS_YIELD": D.NASS_YIELD, "NASS_DATASETS_URL": D.NASS_DATASETS_URL})


@pytest.mark.parametrize("year,staged,today", [(2025, dt.date(2026, 1, 15), dt.date(2026, 2, 2)), (2025, dt.date(2026, 2, 1), dt.date(2026, 3, 1)),
                                               (2026, dt.date(2026, 11, 1), dt.date(2026, 12, 4)), (2025, dt.date(2026, 1, 1), dt.date(2026, 1, 31))])
def test_nass_release_due_equals_the_notebooks(nb01, year, staged, today):
    assert D.nass_release_due(year, staged, today) == nb01["nass_release_due"](year, staged, today)


@pytest.mark.parametrize("args", [(99, 120.0, 220.0), (49, 120.0, 220.0), (100, 120.0, 220.0), (60, 49.0, 220.0), (60, 80.0, 301.0), (50, 50, 300)])
def test_nass_year_looks_right_equals_the_notebooks(nb01, args):
    assert D.nass_year_looks_right(*args) == nb01["nass_year_looks_right"](*args)


def test_iowa_corn_yields_equals_the_notebooks(nb01, tmp_path):
    head = ["SOURCE_DESC", "SECTOR_DESC", "SHORT_DESC", "AGG_LEVEL_DESC", "STATE_ALPHA", "STATE_ANSI", "ASD_CODE", "ASD_DESC", "COUNTY_ANSI",
            "REFERENCE_PERIOD_DESC", "YEAR", "VALUE"]

    def line(**kw):
        base = dict(SOURCE_DESC="SURVEY", SECTOR_DESC="CROPS", SHORT_DESC=D.NASS_YIELD, AGG_LEVEL_DESC="COUNTY", STATE_ALPHA="IA", STATE_ANSI="19",
                    ASD_CODE="10", ASD_DESC="NORTHWEST", COUNTY_ANSI="169", REFERENCE_PERIOD_DESC="YEAR", YEAR="2024", VALUE="203.5")
        return "\t".join({**base, **kw}[c] for c in head)

    path = tmp_path / "qs.txt.gz"
    with gzip.open(path, "wt") as fh:
        fh.write("\t".join(head) + "\n")
        for r in (line(), line(COUNTY_ANSI="15", VALUE="1,234.5"), line(VALUE="(D)"), line(COUNTY_ANSI=""), line(STATE_ALPHA="NE"),
                  line(SOURCE_DESC="CENSUS"), line(YEAR="2023", COUNTY_ANSI="7", ASD_CODE="30", ASD_DESC="SOUTH CENTRAL")):
            fh.write(r + "\n")
    got = D.iowa_corn_yields(str(path))
    assert got == nb01["iowa_corn_yields"](str(path)) and len(got) == 3 and got[0][0] == "19169"


def test_nass_file_url_reads_the_dated_link(nb01, monkeypatch):
    page = type("P", (), {"text": 'x <a href="/sites/default/files/datasets/qs.crops_20261104.txt.gz">', "raise_for_status": lambda s: None})()
    import requests

    monkeypatch.setattr(requests, "get", lambda url, timeout: page)
    assert D.nass_file_url() == "https://www.nass.usda.gov/sites/default/files/datasets/qs.crops_20261104.txt.gz"


def test_shapefile_zip_valid_equals_the_notebooks(tmp_path):
    nb13 = functions_namespace("01_download.ipynb", 13, ("shapefile_zip_valid",), preload={"zipfile": zipfile})
    whole, partial, bad = tmp_path / "a.zip", tmp_path / "b.zip", tmp_path / "c.zip"
    with zipfile.ZipFile(whole, "w") as z:
        for ext in (".shp", ".shx", ".dbf", ".prj"):
            z.writestr(f"x{ext}", "1")
    with zipfile.ZipFile(partial, "w") as z:
        z.writestr("x.shp", "1")
    bad.write_bytes(b"not a zip")
    for p in (whole, partial, bad, tmp_path / "none.zip"):
        assert D.shapefile_zip_valid(str(p)) == nb13["shapefile_zip_valid"](str(p))
    assert D.shapefile_zip_valid(str(whole)) and not D.shapefile_zip_valid(str(partial))


def test_kept_nass_file_skips_a_whole_file_and_fetches_again_when_needed(tmp_path):
    f = tmp_path / "qs_crops.txt.gz"
    f.write_bytes(b"x" * 10)
    rec = {"name": "qs.crops_20260101.txt.gz", "size": 10}
    all_seasons, held_years = [2022, 2023, 2024, 2025, 2026], {2022, 2023, 2024, 2025}
    staged = dt.date(2026, 1, 15)

    def keep(seasons=all_seasons, recorded=rec, years=held_years, **kw):
        return D.kept_nass_file(seasons, str(f), recorded, years, staged_on=staged, today=kw.pop("today", dt.date(2026, 1, 20)), **kw)

    assert keep() == ("qs.crops_20260101.txt.gz", 10)                          # 2026 pending, not due: the file is kept
    assert keep(force=True) is None
    assert keep(recorded={**rec, "size": 11}) is None                          # a cut-short file
    assert keep(recorded=None) is None                                         # nothing recorded
    assert keep(seasons=[2023, 2024], years={2022, 2024}) is None              # a gap below a later year
    assert keep(seasons=[2025], years={2024}, today=dt.date(2026, 2, 2)) is None  # 2025 published since the file was staged
    assert keep(seasons=[2025], years={2024}, today=dt.date(2026, 1, 20)) == ("qs.crops_20260101.txt.gz", 10)
    assert D.kept_nass_file(all_seasons, str(tmp_path / "gone.gz"), rec, held_years) is None
