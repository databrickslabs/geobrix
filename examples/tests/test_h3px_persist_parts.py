"""Host-level test of `_persist_parts` in the h3-pixels-crop-yield `config_nb`, on a fake Spark session.

The functions are read from the notebook's own cell, so the test follows the notebook. The fake holds a table as a list of
(dataset, value) rows plus its properties, and understands only the statements `_persist_parts` and `_persist_seasons`
send. A row may carry a third value, its season, which the fake reads as `year(collect_date)`; a table of fields has
(field_id, season) rows and a `season` column.
"""

import json
import re
from contextlib import contextmanager
from pathlib import Path

import pytest

CONFIG_NB = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "config_nb.ipynb"
KEY = "gbx.parts_written"


class FakeDF:
    def __init__(self, rows, columns=("dataset", "value"), fail=False):
        self.rows, self.columns, self.fail = list(rows), list(columns), fail
        self.write = FakeWriter(self)


class FakeWriter:
    def __init__(self, df):
        self.df, self.m = df, "append"

    def mode(self, m):
        self.m = m
        return self

    def option(self, *a):
        return self

    def clusterBy(self, *a):
        return self

    def saveAsTable(self, name):
        if self.df.fail:
            raise RuntimeError("a part failed")
        t = SPARK.tables.setdefault(name, {"rows": [], "props": {}, "columns": self.df.columns})
        t["rows"] = list(self.df.rows) if self.m == "overwrite" else t["rows"] + self.df.rows
        t["columns"] = self.df.columns


class FakeTable:
    def __init__(self, t):
        self.t = t
        self.columns = t["columns"]

    def count(self):
        return len(self.t["rows"])


class FakeResult:
    def __init__(self, rows):
        self.rows = rows

    def collect(self):
        return self.rows


class FakeSpark:
    def __init__(self):
        self.tables = {}
        self.catalog = self
        self.deletes = []
        self.distinct_reads = 0

    def tableExists(self, name):
        return name in self.tables

    def table(self, name):
        return FakeTable(self.tables[name])

    def sql(self, q):
        m = re.match(r"SHOW TBLPROPERTIES (\w+)", q)
        if m:
            return FakeResult([{"key": k, "value": v} for k, v in self.tables[m.group(1)]["props"].items()])
        m = re.match(r"ALTER TABLE (\w+) SET TBLPROPERTIES \('([\w.]+)' = '([^']*)'\)", q)
        if m:
            self.tables[m.group(1)]["props"][m.group(2)] = m.group(3)
            return FakeResult([])
        m = re.match(r"DELETE FROM (\w+) WHERE dataset = '(\w+)'$", q)
        if m:
            t = self.tables[m.group(1)]
            t["rows"] = [r for r in t["rows"] if r[0] != m.group(2)]
            return FakeResult([])
        m = re.match(r"DELETE FROM (\w+) WHERE dataset = '(\w+)' AND collect_date >= DATE'(\d{4})-01-01' "
                     r"AND collect_date < DATE'(\d{4})-01-01'$", q)
        if m:
            t = self.tables[m.group(1)]
            assert int(m.group(4)) == int(m.group(3)) + 1
            t["rows"] = [r for r in t["rows"] if not (r[0] == m.group(2) and r[2] == int(m.group(3)))]
            self.deletes.append(q)
            return FakeResult([])
        m = re.match(r"SELECT DISTINCT dataset AS part, year\(collect_date\) AS season FROM (\w+)$", q)
        if m:
            self.distinct_reads += 1
            return FakeResult([{"part": d, "season": y} for d, y in sorted({(r[0], r[2]) for r in self.tables[m.group(1)]["rows"]})])
        m = re.match(r"SELECT DISTINCT season FROM (\w+)$", q)
        if m:
            t = self.tables[m.group(1)]
            i = t["columns"].index("season")
            return FakeResult([{"season": v} for v in sorted({r[i] for r in t["rows"]})])
        m = re.match(r"DELETE FROM (\w+) WHERE season IN \(([\d, ]+)\)$", q)
        if m:
            t = self.tables[m.group(1)]
            i = t["columns"].index("season")
            gone = {int(x) for x in m.group(2).split(",")}
            t["rows"] = [r for r in t["rows"] if r[i] not in gone]
            return FakeResult([])
        raise AssertionError(f"unexpected SQL: {q}")


class _Progress:
    @contextmanager
    def step(self, *a, **k):
        yield type("St", (), {"rows": staticmethod(lambda n: None)})()


SPARK = FakeSpark()


def persist_parts(force=False):
    nb = json.loads(CONFIG_NB.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if "def _persist_parts" in "".join(c["source"]))
    ns = {"spark": SPARK, "progress": _Progress(), "FORCE_REBUILD": force, "_with_twins": lambda df: df}
    exec(cell[cell.index("_PARTS_KEY ="):], ns)
    return ns["_persist_parts"]


def helpers(force=False):
    """The cell's other helpers (parts_pending, _persist_seasons, ...), in one namespace."""
    nb = json.loads(CONFIG_NB.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if "def _persist_parts" in "".join(c["source"]))
    ns = {"spark": SPARK, "progress": _Progress(), "FORCE_REBUILD": force, "_with_twins": lambda df: df}
    exec(cell[cell.index("_PARTS_KEY ="):], ns)
    return ns


@pytest.fixture(autouse=True)
def fresh_spark():
    SPARK.tables.clear()
    SPARK.deletes.clear()
    SPARK.distinct_reads = 0
    yield


def parts(stage4=1, normals=1, anomaly=None, heat=1, fail=()):
    """stage4, normals, the anomaly (derived from both: stage4 - normals), heat and an HLS-like part."""
    anomaly = stage4 - normals if anomaly is None else anomaly
    spec = [("stage4", stage4), ("normals", normals), ("precip_anomaly", anomaly), ("gridmet_heat", heat), ("hls", 7)]
    return [(d, FakeDF([(d, v)], fail=d in fail), "1 min") for d, v in spec]


DERIVED = {"precip_anomaly": ("stage4", "normals")}


def held():
    return SPARK.tables["t"]["props"][KEY].split(",")


def rows():
    return sorted(SPARK.tables["t"]["rows"])


def test_first_write_records_every_label():
    persist_parts()(parts(), "t", part_col="dataset", derived=DERIVED)
    assert held() == ["stage4", "normals", "precip_anomaly", "gridmet_heat", "hls"]
    assert len(rows()) == 5


def test_a_missing_part_is_added_and_the_others_stay():
    p = persist_parts()
    p(parts(), "t", part_col="dataset", derived=DERIVED)
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,hls"  # a table from before gridmet_heat
    SPARK.tables["t"]["rows"] = [r for r in rows() if r[0] != "gridmet_heat"]
    p(parts(heat=9), "t", part_col="dataset", derived=DERIVED)
    assert ("gridmet_heat", 9) in rows() and ("hls", 7) in rows() and len(rows()) == 5
    assert held()[-1] == "gridmet_heat" and set(held()) == {"stage4", "normals", "precip_anomaly", "gridmet_heat", "hls"}


def test_a_derived_part_is_written_again_with_its_input():
    p = persist_parts()
    p(parts(stage4=10, normals=4), "t", part_col="dataset", derived=DERIVED)
    assert ("precip_anomaly", 6) in rows()
    SPARK.tables["t"]["props"][KEY] = "normals,precip_anomaly,gridmet_heat,hls"  # stage4 is missing, the anomaly is held
    SPARK.tables["t"]["rows"] = [r for r in rows() if r[0] != "stage4"]
    p(parts(stage4=20, normals=4), "t", part_col="dataset", derived=DERIVED)
    assert ("precip_anomaly", 16) in rows() and ("precip_anomaly", 6) not in rows()
    assert ("stage4", 20) in rows() and len(rows()) == 5  # no part twice
    assert set(held()) == {"stage4", "normals", "precip_anomaly", "gridmet_heat", "hls"}


def test_a_derived_part_is_not_written_again_without_its_input():
    p = persist_parts()
    p(parts(), "t", part_col="dataset", derived=DERIVED)
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,hls"
    SPARK.tables["t"]["rows"] = [r for r in rows() if r[0] != "gridmet_heat"]
    p(parts(stage4=50, normals=1, heat=9), "t", part_col="dataset", derived=DERIVED)
    assert ("stage4", 1) in rows() and ("precip_anomaly", 0) in rows()  # held parts keep their rows


def test_a_failed_part_is_left_missing_not_stale():
    p = persist_parts()
    p(parts(stage4=10, normals=4), "t", part_col="dataset", derived=DERIVED)
    SPARK.tables["t"]["props"][KEY] = "normals,precip_anomaly,gridmet_heat,hls"
    SPARK.tables["t"]["rows"] = [r for r in rows() if r[0] != "stage4"]
    with pytest.raises(RuntimeError):
        p(parts(stage4=20, normals=4, fail=("precip_anomaly",)), "t", part_col="dataset", derived=DERIVED)
    assert "precip_anomaly" not in held() and "stage4" in held()  # the anomaly is not recorded as held
    assert all(r[0] != "precip_anomaly" for r in rows())  # its old rows are gone
    p(parts(stage4=20, normals=4), "t", part_col="dataset", derived=DERIVED)  # a re-run adds it
    assert ("precip_anomaly", 16) in rows() and len(rows()) == 5


def test_rows_a_stopped_part_left_are_deleted_first():
    p = persist_parts()
    p(parts(), "t", part_col="dataset", derived=DERIVED)
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,hls"  # the heat write stopped after its rows landed
    p(parts(heat=9), "t", part_col="dataset", derived=DERIVED)
    assert [r for r in rows() if r[0] == "gridmet_heat"] == [("gridmet_heat", 9)]


def test_without_part_col_a_missing_part_rewrites_the_table():
    p = persist_parts()
    p(parts(), "t")
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,hls"
    p(parts(heat=9, stage4=3), "t")
    assert ("stage4", 3) in rows() and ("gridmet_heat", 9) in rows() and len(rows()) == 5


def test_every_part_held_keeps_the_table():
    p = persist_parts()
    p(parts(), "t", part_col="dataset", derived=DERIVED)
    before = rows()
    p(parts(stage4=99), "t", part_col="dataset", derived=DERIVED)
    assert rows() == before


# ---- season-key mode ------------------------------------------------------------------------------------------------

SEASON_COLS = ("dataset", "value", "collect_date")  # the third value of a row is the year of its collect_date


def sparts(seasons=(2023,), stage4=1, normals=1, heat=1, fail=(), anomaly=None):
    """The parts of each season: stage4, normals, the anomaly (stage4 - normals of that season), heat and an HLS-like part."""
    out = []
    for s in seasons:
        a = stage4 - normals if anomaly is None else anomaly
        v = {"stage4": stage4 + s % 10, "normals": normals, "gridmet_heat": heat}  # stage4 differs by season
        a = v["stage4"] - v["normals"] if anomaly is None else a
        spec = [("stage4", v["stage4"]), ("normals", v["normals"]), ("precip_anomaly", a), ("gridmet_heat", v["gridmet_heat"]), ("hls", 7)]
        out += [(f"{d}@{s}", FakeDF([(d, x, s)], columns=SEASON_COLS, fail=f"{d}@{s}" in fail), "1 min") for d, x in spec]
    return out


def run(p, seasons=(2023,), **kw):
    return p(sparts(seasons, **kw), "t", part_col="dataset", derived=DERIVED, season_col="collect_date")


def srows():
    return sorted(SPARK.tables["t"]["rows"])


def test_a_season_added_is_written_alone_and_the_held_season_stays():
    p = persist_parts()
    run(p, (2023,))
    before = srows()
    assert held()[0] == "stage4@2023" and len(before) == 5
    SPARK.deletes.clear()
    run(p, (2022, 2023))
    assert set(before) <= set(srows())  # every 2023 row is still there, untouched
    assert len(srows()) == 10 and {r[2] for r in srows() if r[2] == 2022} == {2022}
    assert sorted(held()) == sorted(f"{d}@{s}" for d in ("stage4", "normals", "precip_anomaly", "gridmet_heat", "hls") for s in (2022, 2023))
    # a delete for a label only ever names that dataset and season, never the held one
    assert SPARK.deletes and all("2022-01-01" in q for q in SPARK.deletes)


def test_a_held_season_is_not_written_again():
    p = persist_parts()
    run(p, (2022, 2023))
    before, props = srows(), dict(SPARK.tables["t"]["props"])
    SPARK.deletes.clear()
    run(p, (2022, 2023), stage4=99)  # different data, every label held
    assert srows() == before and SPARK.tables["t"]["props"] == props and SPARK.deletes == []


def test_a_season_the_run_does_not_plan_is_kept():
    p = persist_parts()
    run(p, (2022, 2023))
    before = srows()
    run(p, (2023,))  # fewer seasons: 2022 is not planned, so it stays
    assert srows() == before and "stage4@2022" in held()


def test_the_derived_part_is_written_again_in_its_own_season_only():
    p = persist_parts()
    run(p, (2022, 2023), stage4=10, normals=4)
    a22, a23 = [r for r in srows() if r[0] == "precip_anomaly" and r[2] == 2022], [r for r in srows() if r[0] == "precip_anomaly" and r[2] == 2023]
    SPARK.tables["t"]["props"][KEY] = ",".join(x for x in held() if x != "stage4@2022")  # stage4 of 2022 is missing
    SPARK.tables["t"]["rows"] = [r for r in srows() if not (r[0] == "stage4" and r[2] == 2022)]
    run(p, (2022, 2023), stage4=20, normals=4)
    new22 = [r for r in srows() if r[0] == "precip_anomaly" and r[2] == 2022]
    assert new22 != a22 and new22 == [("precip_anomaly", 20 + 2022 % 10 - 4, 2022)]
    assert [r for r in srows() if r[0] == "precip_anomaly" and r[2] == 2023] == a23  # 2023's anomaly keeps its rows
    assert len(srows()) == 10


def test_a_derived_part_follows_the_input_of_its_season_not_another():
    p = persist_parts()
    run(p, (2022, 2023), stage4=10, normals=4)
    SPARK.tables["t"]["props"][KEY] = ",".join(x for x in held() if x != "gridmet_heat@2022")
    SPARK.tables["t"]["rows"] = [r for r in srows() if not (r[0] == "gridmet_heat" and r[2] == 2022)]
    before = [r for r in srows() if r[0] == "precip_anomaly"]
    run(p, (2022, 2023), stage4=50, normals=4, heat=9)
    assert [r for r in srows() if r[0] == "precip_anomaly"] == before  # no input was added, so no anomaly is written again
    assert ("gridmet_heat", 9, 2022) in srows()


def test_a_table_recorded_by_dataset_is_migrated_without_a_rewrite(capsys):
    p = persist_parts()
    run(p, (2023,))
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,gridmet_heat,hls"  # the table from before seasons
    before = srows()
    SPARK.deletes.clear()
    run(p, (2023,), stage4=99)
    out = capsys.readouterr().out
    assert srows() == before and SPARK.deletes == []  # no row moved
    assert sorted(held()) == sorted(f"{d}@2023" for d in ("stage4", "normals", "precip_anomaly", "gridmet_heat", "hls"))
    assert len([ln for ln in out.splitlines() if "recorded by dataset" in ln]) == 1
    assert "skip" in out  # then every label is held, so the run skips


def test_a_migrated_table_then_adds_a_new_season_and_keeps_the_old_rows():
    p = persist_parts()
    run(p, (2023,))
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,gridmet_heat,hls"
    before = srows()
    run(p, (2022, 2023))
    assert set(before) <= set(srows()) and len(srows()) == 10


def test_migration_claims_only_the_datasets_the_table_recorded():
    p = persist_parts()
    run(p, (2023,))
    SPARK.tables["t"]["props"][KEY] = "stage4,normals"  # gridmet_heat was left part-way: rows exist but are not recorded
    run(p, (2023,), heat=9)
    assert "gridmet_heat@2023" in held()  # it was missing, so it was written again
    assert [r for r in srows() if r[0] == "gridmet_heat"] == [("gridmet_heat", 9, 2023)]


def test_a_failed_season_part_is_left_missing_not_stale():
    p = persist_parts()
    run(p, (2023,), stage4=10, normals=4)
    with pytest.raises(RuntimeError):
        run(p, (2022, 2023), stage4=10, normals=4, fail=("normals@2022",))
    assert "normals@2022" not in held() and "stage4@2022" in held()  # the stage4 part before it landed and is recorded
    assert all(not (r[0] == "normals" and r[2] == 2022) for r in srows())
    run(p, (2022, 2023), stage4=10, normals=4)  # a re-run adds what is missing, and nothing twice
    assert len(srows()) == 10


def test_a_season_written_again_leaves_the_held_property_first():
    p = persist_parts()
    run(p, (2022, 2023), stage4=10, normals=4)
    SPARK.tables["t"]["props"][KEY] = ",".join(x for x in held() if x != "stage4@2022")
    with pytest.raises(RuntimeError):
        run(p, (2022, 2023), stage4=10, normals=4, fail=("stage4@2022",))
    assert "stage4@2022" not in held() and "precip_anomaly@2022" not in held()  # the part and its derived part are both missing
    assert "stage4@2023" in held() and "precip_anomaly@2023" in held()


def test_a_label_without_a_season_is_refused_in_season_mode():
    with pytest.raises(AssertionError):
        persist_parts()(parts(), "t", part_col="dataset", season_col="collect_date")


def test_parts_pending_names_the_labels_a_run_would_write():
    ns = helpers()
    p = persist_parts()
    labels = [f"{d}@{s}" for s in (2022, 2023) for d in ("stage4", "normals", "precip_anomaly", "gridmet_heat", "hls")]
    assert ns["parts_pending"](labels, "t", "dataset", "collect_date") == labels  # no table: all
    run(p, (2023,))
    pending = ns["parts_pending"](labels, "t", "dataset", "collect_date")
    assert pending == [x for x in labels if x.endswith("@2022")]
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,gridmet_heat,hls"  # recorded by dataset: migrated first
    assert ns["parts_pending"](labels, "t", "dataset", "collect_date") == [x for x in labels if x.endswith("@2022")]
    assert "stage4@2023" in held()
    assert helpers(force=True)["parts_pending"](labels, "t", "dataset", "collect_date") == labels


def test_dataset_only_mode_never_reads_the_season_or_renames_a_label():
    p = persist_parts()
    p(parts(), "t", part_col="dataset", derived=DERIVED)
    assert SPARK.distinct_reads == 0 and held() == ["stage4", "normals", "precip_anomaly", "gridmet_heat", "hls"]
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,hls"
    SPARK.tables["t"]["rows"] = [r for r in rows() if r[0] != "gridmet_heat"]
    p(parts(heat=9), "t", part_col="dataset", derived=DERIVED)
    assert ("gridmet_heat", 9) in rows() and SPARK.distinct_reads == 0 and all("@" not in x for x in held())


# ---- _persist_seasons -----------------------------------------------------------------------------------------------

FIELD_COLS = ("field_id", "season")


def field_rows(seasons, n=2):
    return [(f"f{i}", s) for s in seasons for i in range(n)]


def fields(seasons, tag=None):
    """make(seasons): the rows of the fields of those seasons; a tag marks rows made this time."""
    return FakeDF([(f"f{i}" if tag is None else f"{tag}{i}", s) for s in seasons for i in range(2)], columns=FIELD_COLS)


def test_a_season_the_table_lacks_is_appended_and_the_held_season_is_untouched():
    ns = helpers()
    ns["_persist_seasons"](lambda ss: fields(ss, "a"), "g", [2023])
    held_rows = sorted(SPARK.tables["g"]["rows"])
    ns["_persist_seasons"](lambda ss: fields(ss, "b"), "g", [2022, 2023])  # 2022 is new; its rows carry the tag b
    rows_now = sorted(SPARK.tables["g"]["rows"])
    assert [r for r in rows_now if r[1] == 2023] == held_rows  # 2023 keeps its first rows (tag a)
    assert [r for r in rows_now if r[1] == 2022] == [("b0", 2022), ("b1", 2022)]


def test_nothing_to_write_keeps_the_table(capsys):
    ns = helpers()
    ns["_persist_seasons"](lambda ss: fields(ss, "a"), "g", [2022, 2023])
    before = sorted(SPARK.tables["g"]["rows"])
    ns["_persist_seasons"](lambda ss: fields(ss, "b"), "g", [2022, 2023])
    assert sorted(SPARK.tables["g"]["rows"]) == before and "skip" in capsys.readouterr().out


def test_a_season_to_redo_is_deleted_and_written_again_alone():
    ns = helpers()
    ns["_persist_seasons"](lambda ss: fields(ss, "a"), "g", [2022, 2023])
    ns["_persist_seasons"](lambda ss: fields(ss, "b"), "g", [2022, 2023], todo=[2022])
    rows_now = sorted(SPARK.tables["g"]["rows"])
    assert [r for r in rows_now if r[1] == 2022] == [("b0", 2022), ("b1", 2022)]
    assert [r for r in rows_now if r[1] == 2023] == [("a0", 2023), ("a1", 2023)] and len(rows_now) == 4


def test_force_rebuild_writes_every_season_again():
    ns = helpers(force=True)
    ns["_persist_seasons"](lambda ss: fields(ss, "a"), "g", [2022, 2023])
    ns["_persist_seasons"](lambda ss: fields(ss, "b"), "g", [2022, 2023])
    assert {r[0][0] for r in SPARK.tables["g"]["rows"]} == {"b"} and len(SPARK.tables["g"]["rows"]) == 4


def test_changed_columns_rewrite_the_table_only_when_every_season_is_built():
    ns = helpers()
    ns["_persist_seasons"](lambda ss: fields(ss, "a"), "g", [2022, 2023])

    def wider(ss):
        return FakeDF([(f"w{i}", s, 1) for s in ss for i in range(2)], columns=("field_id", "season", "extra"))

    with pytest.raises(ValueError, match="FORCE_REBUILD"):
        ns["_persist_seasons"](wider, "g", [2022, 2023], todo=[2023])  # the other season cannot be rebuilt from this run
    ns["_persist_seasons"](wider, "g", [2022, 2023])  # the default todo trusts make() for every season: a whole rewrite
    assert sorted(SPARK.tables["g"]["rows"]) == sorted((f"w{i}", s, 1) for s in (2022, 2023) for i in range(2))


def test_a_rewrite_that_would_drop_a_held_season_raises_in_season_mode():
    p = persist_parts()
    run(p, (2022, 2023))
    before, props = srows(), dict(SPARK.tables["t"]["props"])
    # The columns changed, so the table would be written again from the planned parts, which hold 2023 only.
    changed = [(lab, FakeDF(df.rows, columns=("dataset", "value", "collect_date", "extra")), t) for lab, df, t in sparts((2023,))]
    with pytest.raises(ValueError, match="FORCE_REBUILD"):
        p(changed, "t", part_col="dataset", derived=DERIVED, season_col="collect_date")
    assert srows() == before and SPARK.tables["t"]["props"] == props  # nothing was touched


def test_the_season_rewrite_guard_names_the_dropped_seasons():
    p = persist_parts()
    run(p, (2022, 2023, 2024))
    SPARK.tables["t"]["columns"] = ["dataset", "value", "collect_date", "old"]
    with pytest.raises(ValueError) as err:
        run(p, (2024,))
    assert "held seasons 2022, 2023," in str(err.value) and "FORCE_REBUILD" in str(err.value)
    assert "parts" not in str(err.value) and "2024" not in str(err.value).split("which")[0]  # 2024 is planned: not named


def test_a_season_table_with_no_parts_record_raises_unless_force_rebuild():
    p = persist_parts()
    run(p, (2022, 2023))
    del SPARK.tables["t"]["props"][KEY]  # a table from before the record: the seasons it holds are unknown
    before = srows()
    with pytest.raises(ValueError, match="FORCE_REBUILD") as err:
        run(p, (2023,))
    assert KEY in str(err.value) and "unknown" in str(err.value)
    assert srows() == before and KEY not in SPARK.tables["t"]["props"]  # nothing was touched
    run(persist_parts(force=True), (2023,))
    assert {r[2] for r in srows()} == {2023} and all(x.endswith("@2023") for x in held())


def test_a_dataset_only_table_with_no_parts_record_is_still_written_again():
    p = persist_parts()
    p(parts(), "t", part_col="dataset", derived=DERIVED)
    del SPARK.tables["t"]["props"][KEY]
    p(parts(), "t", part_col="dataset", derived=DERIVED)  # no season mode: the old behaviour
    assert held() == ["stage4", "normals", "precip_anomaly", "gridmet_heat", "hls"]


def test_force_rebuild_rewrites_in_season_mode_and_drops_what_is_not_planned():
    run(persist_parts(), (2022, 2023))
    run(persist_parts(force=True), (2023,))
    assert {r[2] for r in srows()} == {2023} and all(x.endswith("@2023") for x in held())


def test_a_season_rewrite_with_every_held_season_planned_is_allowed():
    p = persist_parts()
    run(p, (2022, 2023))
    SPARK.tables["t"]["columns"] = ["dataset", "value", "collect_date", "old"]
    run(p, (2022, 2023))  # nothing is dropped, so the table is written again from the plan
    assert len(srows()) == 10


def test_dataset_only_mode_still_drops_unplanned_parts_on_a_rewrite():
    p = persist_parts()
    p(parts(), "t", part_col="dataset", derived=DERIVED)
    SPARK.tables["t"]["props"][KEY] = "stage4,normals,precip_anomaly,hls,extra_part"  # gridmet_heat missing
    p(parts(), "t")  # no part_col, no season mode: the old rewrite
    assert "extra_part" not in held()


def test_force_rebuild_names_the_held_seasons_a_parts_rewrite_drops(capsys):
    run(persist_parts(), (2022, 2023))
    capsys.readouterr()
    run(persist_parts(force=True), (2023,))
    out = capsys.readouterr().out
    assert "written again for the seasons in SEASONS only" in out and "held seasons 2022 are dropped" in out


def test_force_rebuild_names_the_held_seasons_a_season_table_rewrite_drops(capsys):
    ns = helpers()
    ns["_persist_seasons"](lambda ss: fields(ss, "a"), "g", [2022, 2023, 2024])
    capsys.readouterr()
    helpers(force=True)["_persist_seasons"](lambda ss: fields(ss, "b"), "g", [2024])
    out = capsys.readouterr().out
    assert "held seasons [2022, 2023] are dropped" in out
    assert {r[1] for r in SPARK.tables["g"]["rows"]} == {2024}


def test_a_rewrite_that_drops_nothing_prints_no_drop_line(capsys):
    helpers()["_persist_seasons"](lambda ss: fields(ss, "a"), "g", [2022, 2023])
    capsys.readouterr()
    helpers(force=True)["_persist_seasons"](lambda ss: fields(ss, "b"), "g", [2022, 2023])
    assert "dropped" not in capsys.readouterr().out
