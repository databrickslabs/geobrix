"""Host-level test of `_persist_parts` in the h3-pixels-crop-yield `config_nb`, on a fake Spark session.

The function is read from the notebook's own cell, so the test follows the notebook. The fake holds a table as a list of
(dataset, value) rows plus its properties, and understands only the statements `_persist_parts` sends.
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
        m = re.match(r"DELETE FROM (\w+) WHERE dataset = '(\w+)'", q)
        if m:
            t = self.tables[m.group(1)]
            t["rows"] = [r for r in t["rows"] if r[0] != m.group(2)]
            return FakeResult([])
        raise AssertionError(f"unexpected SQL: {q}")


class _Progress:
    @contextmanager
    def step(self, *a, **k):
        yield type("St", (), {"rows": staticmethod(lambda n: None)})()


SPARK = FakeSpark()


def persist_parts():
    nb = json.loads(CONFIG_NB.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if "def _persist_parts" in "".join(c["source"]))
    start = cell.index("def _persist_parts")
    ns = {"spark": SPARK, "progress": _Progress(), "FORCE_REBUILD": False, "_with_twins": lambda df: df}
    exec(cell[start:], ns)
    return ns["_persist_parts"]


@pytest.fixture(autouse=True)
def fresh_spark():
    SPARK.tables.clear()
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
