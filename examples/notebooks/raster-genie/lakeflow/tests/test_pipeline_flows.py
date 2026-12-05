"""What `reference.py` and `catalog.py` declare, against a stand-in `pyspark.pipelines` that records the declarations."""

import importlib
import os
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
        self.views = []

    def materialized_view(self, name=None, **kw):
        def deco(fn):
            self.views.append({"name": name, "kw": kw, "fn": fn})
            return fn

        return deco


def load(monkeypatch, module, conf=None):
    import pyspark
    from pyspark.sql import SparkSession

    fake = FakePipelines()
    monkeypatch.setitem(sys.modules, "pyspark.pipelines", fake)
    monkeypatch.setattr(pyspark, "pipelines", fake, raising=False)
    session = MagicMock()
    session.conf.get.side_effect = lambda k, d=None: (conf or {}).get(k, d)
    monkeypatch.setattr(SparkSession, "getActiveSession", staticmethod(lambda: session))
    monkeypatch.syspath_prepend(str(TRANSFORMATIONS))
    for m in ("reference", "catalog", "_config", "_index"):
        sys.modules.pop(m, None)
    mod = importlib.import_module(module)
    return fake, mod, session


def test_reference_declares_three_commented_views(monkeypatch):
    fake, _, _ = load(monkeypatch, "reference")
    assert [v["name"] for v in fake.views] == ["aois", "wells", "population_bg"]
    assert all(v["kw"]["comment"] for v in fake.views)


def test_catalog_declares_coverage_and_the_index_summary(monkeypatch):
    fake, _, _ = load(monkeypatch, "catalog")
    assert [v["name"] for v in fake.views] == ["coverage", "index_summary"]


def test_coverage_joins_the_footprints_to_the_areas_and_selects_no_file_column(monkeypatch):
    fake, mod, session = load(monkeypatch, "catalog", {"rg.catalog": "c", "rg.schema": "s"})
    fake.views[0]["fn"]()
    sql = session.sql.call_args[0][0]
    assert "c.s.rasters" in sql and "JOIN aois a ON st_intersects(r.footprint, a.geom)" in sql and "file" not in sql


def test_the_index_summary_registers_inside_its_function_and_reads_the_bundles_rasters(monkeypatch):
    fake, mod, session = load(monkeypatch, "catalog", {"rg.catalog": "c", "rg.schema": "s"})
    calls = []
    monkeypatch.setattr(mod, "register_gbx", lambda spark: calls.append(spark))
    assert calls == []  # never at import
    fake.views[1]["fn"]()
    assert calls == [session]
    assert "c.s.rasters" in session.sql.call_args[0][0]


@pytest.fixture(scope="module")
def spark():
    import os

    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = sys.executable
    s = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    yield s
    s.stop()


def test_the_reference_views_read_the_files_land_stages(monkeypatch, spark, tmp_path):
    """Each view reads the Parquet file at the path `_config` names and returns the table's columns (the st_* geometry functions
    are the product's and are stubbed out)."""
    import _config as C  # noqa: E402
    import pyarrow as pa
    import pyarrow.parquet as pq
    import shapely
    from shapely.geometry import box

    raw = str(tmp_path)
    wkb = shapely.to_wkb(box(0, 0, 1, 1))
    for path, table in (
        (C.counties_path(raw), {"geoid": ["48001"], "name": ["Anderson"], "geom_wkb": [wkb]}),
        (C.state_path(raw), {"geom_wkb": [wkb]}),
        (C.fire_path(raw), {"geom_wkb": [wkb]}),
        (C.block_groups_path(raw), {"geoid": ["480010001001"], "population": [10], "geom_wkb": [wkb]}),
        (
            C.wells_path(raw),
            {
                "api": ["1"],
                "operator": ["o"],
                "status": ["OA"],
                "type": ["V"],
                "spud_date": [None],
                "county": ["c"],
                "lon": [1.0],
                "lat": [2.0],
            },
        ),
    ):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        pq.write_table(pa.table(table), path)
    fake, mod, session = load(monkeypatch, "reference", {"rg.raw_dir": raw})
    monkeypatch.setattr(mod.SparkSession, "getActiveSession", staticmethod(lambda: spark))
    spark.conf.set("rg.raw_dir", raw)
    monkeypatch.setattr(
        mod.F, "expr", lambda e: mod.F.lit(None)
    )  # the st_* functions are the product's: not in a plain local session
    views = {v["name"]: v["fn"] for v in fake.views}
    assert views["aois"]().columns == ["aoi_id", "name", "kind", "geom", "description"]
    assert views["wells"]().columns == ["api", "operator", "status", "type", "spud_date", "county", "geom"]
    assert views["population_bg"]().columns == ["geoid", "population", "geom"]


def test_the_state_row_says_it_is_the_union_of_the_county_polygons():
    text = (TRANSFORMATIONS / "reference.py").read_text()
    assert "the union of its county polygons" in text and 'TIGER cartographic boundary")' not in text
