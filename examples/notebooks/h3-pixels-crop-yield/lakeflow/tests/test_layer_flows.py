"""Which append flows `silver_layer` declares: one per (dataset, season) the land task staged files for. The module runs
against a stand-in `pyspark.pipelines` that records the declarations."""
import importlib
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")

TRANSFORMATIONS = Path(__file__).resolve().parents[1] / "transformations"


class FakePipelines(types.ModuleType):
    def __init__(self):
        super().__init__("pyspark.pipelines")
        self.tables, self.flows = [], []

    def create_streaming_table(self, name, **kw):
        self.tables.append((name, kw))

    def append_flow(self, target, name, once=False, **kw):
        def deco(fn):
            self.flows.append({"target": target, "name": name, "once": once, "fn": fn})
            return fn

        return deco


def touch(root, folder, *names):
    (root / folder).mkdir(parents=True, exist_ok=True)
    for n in names:
        (root / folder / n).write_bytes(b"")


def load(monkeypatch, raw, seasons):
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
    importlib.import_module("silver_layer")
    return fake


def test_a_flow_is_declared_for_each_dataset_and_season_that_has_files(tmp_path, monkeypatch):
    touch(tmp_path, "stage4", "nws_precip_1day_20230502_conus.nc", "nws_precip_1day_20240502_conus.nc")
    touch(tmp_path, "normals", "prcp-2006_2020-monthly-normals-v1.0.nc")
    touch(tmp_path, "gridmet", "vs_2023.nc", "tmmx_2023.nc", "vpd_2023.nc", "vs_2024.nc")  # 2024 has no heat files
    touch(tmp_path, "grace", "GRACEDADM_CLSM0125US_7D.A20230501.040.nc4")
    touch(tmp_path, "hls", "HLS.L30.T15TVG.2023216T165851.v2.0.B04.tif")  # only the Landsat sensor is staged
    fake = load(monkeypatch, tmp_path, "2023,2024")
    names = {f["name"] for f in fake.flows}
    assert names == {"stage4_2023", "normals_2023", "gridmet_2023", "gridmet_heat_2023", "grace_2023", "precip_anomaly_2023",
                     "hls_l30_2023", "stage4_2024", "normals_2024", "gridmet_2024", "precip_anomaly_2024"}
    assert all(f["target"] == "h3_dataset_measures" and f["once"] is True for f in fake.flows)
    assert [t[0] for t in fake.tables] == ["h3_dataset_measures"]


def test_a_season_added_later_adds_only_its_flows(tmp_path, monkeypatch):
    touch(tmp_path, "stage4", "nws_precip_1day_20230502_conus.nc", "nws_precip_1day_20240502_conus.nc")
    touch(tmp_path, "normals", "prcp-2006_2020-monthly-normals-v1.0.nc")
    before = {f["name"] for f in load(monkeypatch, tmp_path, "2023").flows}
    after = {f["name"] for f in load(monkeypatch, tmp_path, "2023,2024").flows}
    assert before < after and after - before == {"stage4_2024", "precip_anomaly_2024", "normals_2024"}


def test_nothing_staged_declares_no_flow(tmp_path, monkeypatch):
    assert load(monkeypatch, tmp_path, "2023").flows == []
