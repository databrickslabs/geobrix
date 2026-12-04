"""Which append flows `silver_layer` declares (one for every part land marked staged), and its guards. The module runs
against a stand-in `pyspark.pipelines` that records the declarations."""
import importlib
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")

from transformations import _config as C  # noqa: E402

TRANSFORMATIONS = Path(__file__).resolve().parents[1] / "transformations"


class FakePipelines(types.ModuleType):
    def __init__(self):
        super().__init__("pyspark.pipelines")
        self.tables, self.flows, self.views, self.expects = [], [], [], []

    def create_streaming_table(self, name, **kw):
        self.tables.append((name, kw))

    def append_flow(self, target, name, once=False, **kw):
        def deco(fn):
            self.flows.append({"target": target, "name": name, "once": once, "fn": fn})
            return fn

        return deco

    def materialized_view(self, name=None, **kw):
        def deco(fn):
            self.views.append((name, fn))
            return fn

        return deco

    def expect_or_fail(self, name, cond):
        def deco(fn):
            self.expects.append((name, cond))
            return fn

        return deco


def mark(root, *parts, res=7):
    for p in parts:
        C.write_staged_marker(str(root), p, 1, 1, {"h3_res": res, "keys": {}})


def load(monkeypatch, raw, seasons="2022,2023,2024,2025,2026"):
    import pyspark
    from pyspark.sql import SparkSession

    fake = FakePipelines()
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", fake)
    monkeypatch.setattr(pyspark, "pipelines", fake, raising=False)
    conf = {"h3px.raw_dir": str(raw), "h3px.seasons": seasons}
    session = MagicMock()
    session.conf.get.side_effect = lambda k, d=None: conf.get(k, d)
    monkeypatch.setattr(SparkSession, "getActiveSession", staticmethod(lambda: session))
    monkeypatch.syspath_prepend(str(TRANSFORMATIONS))
    for m in ("silver_layer", "_layer", "_config"):
        sys.modules.pop(m, None)
    mod = importlib.import_module("silver_layer")
    return fake, mod


def names(fake):
    return {f["name"] for f in fake.flows}


def test_a_flow_is_declared_for_every_marked_part(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2023", "normals@2023", "gridmet@2023", "gridmet_heat@2023", "grace@2023", "precip_anomaly@2023",
         "hls_l30@2023", "stage4@2024")
    fake, _ = load(monkeypatch, tmp_path)
    assert names(fake) == {"stage4_2023", "normals_2023", "gridmet_2023", "gridmet_heat_2023", "grace_2023", "precip_anomaly_2023",
                           "hls_l30_2023", "stage4_2024"}
    assert all(f["target"] == "h3_dataset_measures" and f["once"] is True for f in fake.flows)
    assert [t[0] for t in fake.tables] == ["h3_dataset_measures"]


def test_a_part_with_no_marker_has_no_flow(tmp_path, monkeypatch):
    (tmp_path / "hls").mkdir()
    (tmp_path / "hls" / "HLS.L30.T15TVG.2023216T165851.v2.0.B04.tif").write_bytes(b"")  # a lone band, and land marked nothing
    assert load(monkeypatch, tmp_path)[0].flows == []


def test_narrowing_seasons_keeps_every_flow_in_the_graph(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2024", "stage4@2025", "normals@2024", "normals@2025")
    wide = names(load(monkeypatch, tmp_path, "2024,2025")[0])
    narrow = names(load(monkeypatch, tmp_path, "2025")[0])
    assert narrow == wide == {"stage4_2024", "stage4_2025", "normals_2024", "normals_2025"}


def test_a_marker_added_later_adds_one_flow_and_renames_none(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2024")
    before = names(load(monkeypatch, tmp_path)[0])
    mark(tmp_path, "stage4@2025")
    after = names(load(monkeypatch, tmp_path)[0])
    assert before == {"stage4_2024"} and after == before | {"stage4_2025"}


def test_a_marker_without_measured_values_stops_the_pipeline_naming_the_fix(tmp_path, monkeypatch):
    C.write_staged_marker(str(tmp_path), "stage4@2024", 1, 1)  # from a land that measured nothing
    with pytest.raises(ValueError, match="stage4@2024: its marker holds no measured parameters. Fix: run the land task again"):
        load(monkeypatch, tmp_path)


def test_an_unknown_marker_is_ignored(tmp_path, monkeypatch):
    mark(tmp_path, "csb@2024", "stage4@x", "stage4@2024")
    assert names(load(monkeypatch, tmp_path)[0]) == {"stage4_2024"}


# ---- the resolution check -----------------------------------------------------------------------------------------------

def test_the_resolution_check_view_fails_the_update_on_a_second_resolution(tmp_path, monkeypatch):
    from pyspark.sql import SparkSession

    SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()  # F.countDistinct needs a context
    fake, mod = load(monkeypatch, tmp_path)
    assert [v[0] for v in fake.views] == ["layer_resolution_check"]
    assert fake.expects == [("one_resolution_per_dataset", "n_res = 1")]
    view = fake.views[0][1]
    session = MagicMock()
    monkeypatch.setattr(mod.SparkSession, "getActiveSession", staticmethod(lambda: session))
    view()
    session.read.table.assert_called_once_with("h3_dataset_measures")
    session.read.table.return_value.groupBy.assert_called_once_with("dataset")


# ---- the anomaly's resolution guard -----------------------------------------------------------------------------------------

def anomaly_with(monkeypatch, tmp_path):
    fake, mod = load(monkeypatch, tmp_path)
    seen = []
    monkeypatch.setattr(mod, "season_rows", lambda spark, c, dataset, season, info, part=None: seen.append((dataset, part)) or MagicMock())
    monkeypatch.setattr(mod, "register_gbx", lambda spark: None)
    monkeypatch.setattr(mod, "precip_anomaly", lambda rows: MagicMock())
    monkeypatch.setattr(mod, "with_h3_string", lambda df: df)
    return mod, seen


def test_the_anomaly_stops_on_two_resolutions_with_a_message(tmp_path, monkeypatch):
    """The pure guard of the flow: both resolutions come from the markers. Land refuses to write such markers; this is the second line."""
    mod, seen = anomaly_with(monkeypatch, tmp_path)
    info = {"stage4@2023": {"h3_res": 7}, "normals@2023": {"h3_res": 8}}
    with pytest.raises(ValueError, match=r"Stage IV is gridded at H3 res 7 and the normals at res 8.*Fix:"):
        mod.build_part(MagicMock(), {}, "precip_anomaly", 2023, info)
    assert seen == []  # stopped before any gridding


def test_the_anomaly_runs_on_one_resolution_under_its_own_view_names(tmp_path, monkeypatch):
    mod, seen = anomaly_with(monkeypatch, tmp_path)
    mod.build_part(MagicMock(), {}, "precip_anomaly", 2023, {"stage4@2023": {"h3_res": 7}, "normals@2023": {"h3_res": 7}})
    assert seen == [("stage4", "precip_anomaly"), ("normals", "precip_anomaly")]


def test_a_flow_body_reads_the_markers_taken_at_import(tmp_path, monkeypatch):
    C.write_staged_marker(str(tmp_path), "stage4@2023", 1, 1, {"h3_res": 9, "keys": {"stage4": {"h3_res": 9}}})
    fake, mod = load(monkeypatch, tmp_path)
    seen = {}
    monkeypatch.setattr(mod, "build_part", lambda spark, c, dataset, season, info: seen.update(info=info) or "PLAN")
    assert fake.flows[0]["fn"]() == "PLAN" and seen["info"]["stage4@2023"]["h3_res"] == 9
