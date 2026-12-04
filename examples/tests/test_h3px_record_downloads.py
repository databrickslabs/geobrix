"""Host-level test of the `downloads` ledger upsert in the h3-pixels-crop-yield `config_nb`, on a fake Spark session.

NB01 records each dataset's downloader rows with `record_downloads`: a run replaces the rows of its own seasons and keeps the
rest. Tables written before the `season` column get a season from the year in each file name, and a row with none stays
NULL. The functions are read from the notebook's own cell. The fake holds the table as a list of dicts and understands the
statements the helpers send (ALTER, UPDATE, DELETE); the UPDATE's year pattern is run with Python's `re`.
"""

import json
import re
from pathlib import Path

import pytest

CONFIG_NB = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "config_nb.ipynb"


class FakeRows:
    def __init__(self, rows):
        self.rows = rows
        self.write = self

    def mode(self, m):
        self.m = m
        return self

    def option(self, *a):
        return self

    def saveAsTable(self, name):
        t = SPARK.tables.setdefault(name, {"columns": list(self.rows[0]), "rows": []})
        t["rows"] = list(self.rows) if self.m == "overwrite" else t["rows"] + [{"season": None, **r} for r in self.rows]
        for r in t["rows"]:
            r.setdefault("season", None)
        if "season" not in t["columns"]:
            t["columns"].append("season")


class FakeTable:
    def __init__(self, t):
        self.t = t
        self.columns = t["columns"]

    def where(self, cond):
        if not isinstance(cond, str):  # a Column condition: the dataset's own rows
            return self
        m = re.fullmatch(r"dataset = '(\w+)' AND (\w+) IS NULL", cond)
        return FakeTable({"columns": self.columns, "rows": [r for r in self.t["rows"] if r["dataset"] == m.group(1) and r.get(m.group(2)) is None]})

    def count(self):
        return len(self.t["rows"])


class FakeSpark:
    def __init__(self):
        self.tables = {}
        self.catalog = self
        self.year_re = None
        self.updates = []

    def tableExists(self, name):
        return name in self.tables

    def table(self, name):
        t = self.tables[name]
        return FakeTable(t)

    def sql(self, q):
        t = self.tables["downloads"]
        if q == "ALTER TABLE downloads ADD COLUMNS (season INT)":
            t["columns"].append("season")
            for r in t["rows"]:
                r["season"] = None
            return
        m = re.match(r"ALTER TABLE downloads ADD COLUMNS \((aoi|months) STRING\)$", q)
        if m:
            t["columns"].append(m.group(1))
            for r in t["rows"]:
                r[m.group(1)] = None
            return
        m = re.match(r"UPDATE downloads SET (aoi|months) = '([^']*)' WHERE dataset = '(\w+)' AND \1 IS NULL$", q)
        if m:
            self.updates.append(q)
            for r in t["rows"]:
                if r["dataset"] == m.group(3) and r.get(m.group(1)) is None:
                    r[m.group(1)] = m.group(2)
            return
        m = re.match(r"UPDATE downloads SET season = CAST\(regexp_extract\(regexp_extract\(out_file_path, '\[\^/\]\+\$', 0\), '(.*)', 1\) "
                     r"AS INT\) WHERE dataset = '(\w+)' AND season IS NULL AND .* <> ''$", q)
        if m:
            for r in t["rows"]:
                if r["dataset"] == m.group(2) and r["season"] is None:
                    hit = re.search(m.group(1), r["out_file_path"].rsplit("/", 1)[-1])
                    if hit:
                        r["season"] = int(hit.group(1))
            return
        m = re.match(r"DELETE FROM downloads WHERE dataset = '(\w+)'(?: AND \((.*)\))?$", q)
        if m:
            cond = m.group(2)

            def hit(r):
                if r["dataset"] != m.group(1):
                    return False
                if cond is None:
                    return True
                if cond == "false":
                    return False
                ok = False
                for part in cond.split(" OR "):
                    if part == "season IS NULL":
                        ok |= r["season"] is None
                    else:
                        ok |= r["season"] in {int(x) for x in re.match(r"season IN \((.*)\)", part).group(1).split(", ")}
                return ok

            t["rows"] = [r for r in t["rows"] if not hit(r)]
            return
        raise AssertionError(f"unexpected SQL: {q}")


SPARK = FakeSpark()
BBOX = (-96.646, 40.3287, -90.0372, 43.5833)
MONTHS = {"stage4": (5, 6, 7, 8, 9), "hls": (8,)}


class Lit:
    def __init__(self, v):
        self.v = v

    def cast(self, t):
        return self


class FStub:
    lit = staticmethod(Lit)
    col = staticmethod(lambda name: type("Col", (), {"__eq__": lambda self, other: True})())


@pytest.fixture(autouse=True)
def fresh():
    SPARK.tables.clear()
    SPARK.updates.clear()
    yield


@pytest.fixture(scope="module")
def ns():
    nb = json.loads(CONFIG_NB.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if "def record_downloads" in "".join(c["source"]))
    env = {"spark": SPARK, "get_aoi_bbox": lambda: BBOX, "MONTHS": MONTHS, "F": FStub}
    exec(cell[cell.index("DOWNLOAD_COLS ="): cell.index("def recorded_downloads")], env)
    return env


def row(dataset, path, season=None):
    return {"dataset": dataset, "item_id": path, "out_file_path": f"/Volumes/c/s/data/{path}", "season": season}


def upsert(ns, rows, dataset, seasonal=True):
    found = [r["season"] for r in rows]
    ns["_upsert_downloads"](FakeRows(rows), dataset, seasonal, sorted({s for s in found if s is not None}), None in found)


def table(dataset=None):
    return sorted((r["dataset"], r["out_file_path"].rsplit("/", 1)[-1], r["season"]) for r in SPARK.tables["downloads"]["rows"]
                  if dataset in (None, r["dataset"]))


def test_a_first_run_creates_the_table(ns):
    upsert(ns, [row("stage4", "nws_20230502.nc", 2023)], "stage4")
    assert table() == [("stage4", "nws_20230502.nc", 2023)]


def test_a_run_replaces_its_own_seasons_and_keeps_the_others(ns):
    upsert(ns, [row("stage4", "nws_20230502.nc", 2023), row("stage4", "nws_20220502.nc", 2022)], "stage4")
    upsert(ns, [row("stage4", "nws_20230503.nc", 2023)], "stage4")  # a subset run: only 2023
    assert table() == [("stage4", "nws_20220502.nc", 2022), ("stage4", "nws_20230503.nc", 2023)]


def test_a_rerun_adds_no_duplicate(ns):
    rows = [row("hls", "HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif", 2023), row("hls", "HLS.S30.T15TVG.2022216T165851.v2.0.B04.tif", 2022)]
    upsert(ns, rows, "hls")
    first = table()
    upsert(ns, rows, "hls")
    upsert(ns, rows[:1], "hls")
    assert table() == first


def test_a_run_never_touches_another_dataset(ns):
    upsert(ns, [row("stage4", "nws_20230502.nc", 2023)], "stage4")
    upsert(ns, [row("gridmet", "tmmx_2023.nc", 2023)], "gridmet")
    upsert(ns, [row("gridmet", "tmmx_2023.nc", 2023)], "gridmet")
    assert table() == [("gridmet", "tmmx_2023.nc", 2023), ("stage4", "nws_20230502.nc", 2023)]


def legacy(rows):
    """A downloads table from before the season column: no `season` key at all."""
    SPARK.tables["downloads"] = {"columns": ["dataset", "item_id", "out_file_path"],
                                 "rows": [{"dataset": d, "item_id": p, "out_file_path": f"/Volumes/c/s/data/{p}"} for d, p in rows]}


def test_legacy_rows_get_a_season_from_the_file_name_and_a_subset_run_keeps_them(ns):
    legacy([("stage4", "nws_precip_1day_20230502_conus.nc"), ("hls", "HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif"),
            ("gridmet", "tmmx_2023.nc"), ("ftw_published", "ftw2e_2023_utm15.parquet"), ("grace", "GRC.A20230501.nc")])
    upsert(ns, [row("stage4", "nws_precip_1day_20240502_conus.nc", 2024)], "stage4")  # SEASONS = [2024] only
    assert table("stage4") == [("stage4", "nws_precip_1day_20230502_conus.nc", 2023), ("stage4", "nws_precip_1day_20240502_conus.nc", 2024)]
    upsert(ns, [row("hls", "HLS.S30.T15TVG.2024216T165851.v2.0.B04.tif", 2024)], "hls")
    assert [r[2] for r in table("hls")] == [2023, 2024]
    upsert(ns, [row("gridmet", "tmmx_2024.nc", 2024)], "gridmet")
    upsert(ns, [row("ftw_published", "ftw2e_2024_utm15.parquet", 2024)], "ftw_published")
    upsert(ns, [row("grace", "GRC.A20240501.nc", 2024)], "grace")
    for d in ("gridmet", "ftw_published", "grace"):
        assert [r[2] for r in table(d)] == [2023, 2024], d


def test_a_legacy_row_with_the_same_season_is_replaced_not_doubled(ns):
    legacy([("stage4", "nws_precip_1day_20230502_conus.nc")])
    upsert(ns, [row("stage4", "nws_precip_1day_20230502_conus.nc", 2023)], "stage4")
    assert table() == [("stage4", "nws_precip_1day_20230502_conus.nc", 2023)]


def test_a_dataset_with_no_season_keeps_a_null_season_and_is_replaced_whole(ns):
    legacy([("normals", "prcp-2006_2020-monthly-normals-v1.0.nc"), ("csb", "NationalCSB_2018-2025_rev23.zip")])
    upsert(ns, [row("normals", "prcp-2006_2020-monthly-normals-v1.0.nc")], "normals")
    upsert(ns, [row("csb", "NationalCSB_2018-2025_rev23.zip")], "csb")
    assert table() == [("csb", "NationalCSB_2018-2025_rev23.zip", None), ("normals", "prcp-2006_2020-monthly-normals-v1.0.nc", None)]


def test_a_run_without_the_season_column_replaces_all_of_the_datasets_rows(ns):
    upsert(ns, [row("nass_yields", "qs.crops_20261101.txt.gz"), row("nass_yields", "other.gz")], "nass_yields", seasonal=False)
    upsert(ns, [row("nass_yields", "qs.crops_20261102.txt.gz")], "nass_yields", seasonal=False)
    assert table() == [("nass_yields", "qs.crops_20261102.txt.gz", None)]


def test_sentinel2_keeps_its_calendar_rows_once_and_each_seasons_files(ns):
    cal = row("sentinel2", "sc-sos-3x3-v2-cog.tiff")  # the crop calendar: no season, no year in the name
    legacy([("sentinel2", "sc-sos-3x3-v2-cog.tiff"), ("sentinel2", "S2A_T15TVG_20230320T171909_L2A_B02.tif")])
    upsert(ns, [cal, row("sentinel2", "S2A_T15TVG_20230320T171909_L2A_B02.tif", 2023)], "sentinel2")
    upsert(ns, [cal, row("sentinel2", "S2A_T15TVG_20230320T171909_L2A_B02.tif", 2023)], "sentinel2")
    assert table() == [("sentinel2", "S2A_T15TVG_20230320T171909_L2A_B02.tif", 2023), ("sentinel2", "sc-sos-3x3-v2-cog.tiff", None)]


def test_a_subset_run_keeps_a_null_season_row_it_does_not_rewrite(ns):
    legacy([("gridmet", "unrelated_file.nc")])  # no year in the name: it cannot be given a season
    upsert(ns, [row("gridmet", "tmmx_2024.nc", 2024)], "gridmet")
    assert table() == [("gridmet", "tmmx_2024.nc", 2024), ("gridmet", "unrelated_file.nc", None)]


def test_the_delete_names_only_what_the_run_replaces(ns):
    d = ns["download_delete_sql"]
    assert d("x", False, [], True) == "DELETE FROM downloads WHERE dataset = 'x'"
    assert d("x", True, [2023, 2024], False) == "DELETE FROM downloads WHERE dataset = 'x' AND (season IN (2023, 2024))"
    assert d("x", True, [2023], True).endswith("AND (season IN (2023) OR season IS NULL)")
    assert d("x", True, [], False).endswith("AND false")
    assert ns["download_season_backfill_sql"]("csb") is None and ns["download_season_backfill_sql"]("normals") is None


# ---- the area and months of a run -----------------------------------------------------------------------------------------

BBOX_TEXT = "-96.646,40.3287,-90.0372,43.5833"


def test_the_scope_is_the_area_and_months_a_dataset_depends_on(ns):
    scope = ns["download_scope"]
    assert scope("hls") == (BBOX_TEXT, None) and scope("grace") == (BBOX_TEXT, None)
    assert scope("stage4") == (None, "5,6,7,8,9")
    assert scope("gridmet") == (None, None) and scope("csb") == (None, None) and scope("gridmet_heat") == (None, None)


def table_with_scope(rows):
    SPARK.tables["downloads"] = {"columns": ["dataset", "item_id", "out_file_path", "season", "aoi", "months"], "rows": rows}


def test_an_older_table_gets_the_columns_and_this_runs_scope_once(ns, capsys):
    legacy([("hls", "HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif"), ("stage4", "nws_precip_1day_20230502_conus.nc"), ("csb", "NationalCSB.zip")])
    for r in SPARK.tables["downloads"]["rows"]:
        r["season"] = 2023
    ns["stamp_download_scope"](["hls", "stage4", "csb"])
    rows = {r["dataset"]: r for r in SPARK.tables["downloads"]["rows"]}
    assert rows["hls"]["aoi"] == BBOX_TEXT and rows["hls"]["months"] is None
    assert rows["stage4"]["months"] == "5,6,7,8,9" and rows["stage4"]["aoi"] is None
    assert rows["csb"]["aoi"] is None and rows["csb"]["months"] is None  # it depends on neither
    assert "rows of hls recorded no aoi" in capsys.readouterr().out and len(SPARK.updates) == 2
    ns["stamp_download_scope"](["hls", "stage4", "csb"])  # a second call finds nothing to set
    assert len(SPARK.updates) == 2


def test_stamping_keeps_a_scope_a_row_already_records(ns):
    table_with_scope([{"dataset": "hls", "item_id": "a", "out_file_path": "/a", "season": 2023, "aoi": "-94.2,41.7,-93.1,42.2", "months": None}])
    ns["stamp_download_scope"](["hls"])
    assert SPARK.tables["downloads"]["rows"][0]["aoi"] == "-94.2,41.7,-93.1,42.2" and not SPARK.updates


def test_no_table_means_nothing_to_stamp(ns):
    ns["stamp_download_scope"](["hls"])
    assert not SPARK.tables


def test_a_write_stamps_the_other_seasons_rows_of_its_dataset(ns):
    legacy([("hls", "HLS.S30.T15TVG.2022216T165851.v2.0.B04.tif")])
    upsert(ns, [row("hls", "HLS.S30.T15TVG.2023216T165851.v2.0.B04.tif", 2023)], "hls")
    old = next(r for r in SPARK.tables["downloads"]["rows"] if r["season"] == 2022)
    assert old["aoi"] == BBOX_TEXT


class RowsDF:
    """What record_downloads calls on a DataFrame: columns, withColumn, select, distinct, collect."""

    def __init__(self, cols, values=None):
        self.columns, self.values = list(cols), values or {}

    def withColumn(self, name, lit):
        return RowsDF(self.columns + [name], {**self.values, name: lit.v if isinstance(lit, Lit) else None})

    def select(self, *cols):
        cols = cols[0] if cols and isinstance(cols[0], list) else list(cols)
        return RowsDF(cols, self.values)

    def distinct(self):
        return self

    def collect(self):
        return [{"season": 2023}]


def test_the_rows_a_run_writes_record_its_area_and_months(ns):
    got = {}
    ns["_upsert_downloads"] = lambda rows, dataset, seasonal, seasons, has_null: got.update(rows=rows)
    SPARK.tables["downloads"] = {"columns": ["dataset"], "rows": []}
    ns["record_downloads"](RowsDF(["item_id", "out_file_path", "out_file_sz", "is_out_file_valid", "last_update", "season"]), "hls")
    assert got["rows"].columns[-2:] == ["aoi", "months"] and got["rows"].values["aoi"] == BBOX_TEXT and got["rows"].values["months"] is None
    ns["record_downloads"](RowsDF(["item_id", "out_file_path", "out_file_sz", "is_out_file_valid", "last_update", "season"]), "stage4")
    assert got["rows"].values["aoi"] is None and got["rows"].values["months"] == "5,6,7,8,9"
