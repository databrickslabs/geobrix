"""What `silver_fields_scores` and `gold_features` declare, and the guards of the score flows. The modules run against a
stand-in `pyspark.pipelines` that records the declarations (as `test_layer_flows` does for the layer)."""
import importlib
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")

from transformations import _config as C  # noqa: E402

TRANSFORMATIONS = Path(__file__).resolve().parents[1] / "transformations"
ALL = "2022,2023,2024,2025,2026"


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
            self.views.append({"name": name, "kw": kw, "fn": fn})
            return fn

        return deco

    def expect_or_fail(self, name, cond):
        def deco(fn):
            self.expects.append({"name": name, "cond": cond, "fn": fn})
            return fn

        return deco

    def view(self, name):
        return next(v for v in self.views if v["name"] == name)


MODULES = ("silver_fields_scores", "gold_features", "_scores", "_fields", "_features", "_layer", "_config")


def load(monkeypatch, raw, module="silver_fields_scores", seasons=ALL):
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
    for m in MODULES:
        sys.modules.pop(m, None)
    mod = importlib.import_module(module)
    monkeypatch.setattr(mod, "register_gbx", lambda spark: None, raising=False)
    return fake, mod, session


def mark(root, *parts, res=None):
    """Marks parts staged, with the resolution land would record: 12 for HLS, 7 for the rest, or `res[part]`."""
    for p in parts:
        r = (res or {}).get(p, 12 if p.startswith("hls") else 7)
        C.write_staged_marker(str(root), p, 1, 1, {"h3_res": r})


def names(fake):
    return {f["name"] for f in fake.flows}


# ---- the score table and its flows --------------------------------------------------------------------------------------

def test_the_score_table_refuses_a_reset_and_is_clustered_by_field(tmp_path, monkeypatch):
    fake, _, _ = load(monkeypatch, tmp_path)
    (name, kw), = fake.tables
    assert name == "h3_field_scores_otf"
    assert kw["table_properties"] == {"pipelines.reset.allowed": "false"} and kw["cluster_by"] == ["field_id"]


def test_one_once_flow_is_declared_for_each_scored_pair(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2023", "normals@2023", "gridmet@2023", "gridmet_heat@2024", "grace@2023", "precip_anomaly@2023")
    fake, _, _ = load(monkeypatch, tmp_path)
    assert names(fake) == {"score_stage4_precip_mm_2023", "score_normals_precip_normal_mm_2023", "score_gridmet_wind_speed_ms_2023",
                           "score_gridmet_heat_tmax_k_2024", "score_gridmet_heat_vpd_kpa_2024", "score_grace_gws_inst_2023",
                           "score_grace_sfsm_inst_2023", "score_precip_anomaly_precip_anom_mm_2023"}
    assert len(fake.flows) == len(names(fake))
    assert all(f["target"] == "h3_field_scores_otf" and f["once"] is True for f in fake.flows)


def test_each_hls_sensor_is_a_pair_and_the_august_mean_has_a_flow_of_its_own(tmp_path, monkeypatch):
    mark(tmp_path, "hls_l30@2023", "hls_s30@2023", "hls_l30@2024")
    fake, _, _ = load(monkeypatch, tmp_path)
    assert names(fake) == {"score_hls_l30_ndvi_2023", "score_hls_s30_ndvi_2023", "score_hls_ndvi_aug_mean_2023",
                           "score_hls_l30_ndvi_2024", "score_hls_ndvi_aug_mean_2024"}


def test_a_season_without_hls_has_no_august_mean_flow(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2023")
    assert not [n for n in names(load(monkeypatch, tmp_path)[0]) if "aug_mean" in n]


def test_the_attributes_are_the_ones_the_layer_writes(spark_session):
    """Every (dataset, attribute) of the layer has a pair, and the two attributes the layer's builders name inline (the anomaly and
    NDVI) are read from what those builders write."""
    import datetime as dt

    import _layer as L
    import _scores as S

    day = dt.date(2023, 7, 1)
    cols = "dataset string, collect_date date, attr_name string, attr_h3_res int, attr_h3_cellid bigint, attr_measure double, pixel_weight double"
    rows = spark_session.createDataFrame([("stage4", day, "precip_mm", 7, 1, 1.0, 1.0), ("normals", day, "precip_normal_mm", 7, 1, 1.0, 1.0)], cols)
    states = spark_session.createDataFrame([(day, 7, 1, 1.0, 1.0)], "day date, attr_h3_res int, attr_h3_cellid bigint, attr_measure double, pixel_weight double")
    written = L.precip_anomaly(rows).unionByName(L.hls_measures(states, "hls_l30")).unionByName(L.hls_measures(states, "hls_s30"))
    layer = {(r["dataset"], r["attr_name"]) for r in written.select("dataset", "attr_name").distinct().collect()}
    layer |= {(ds, attr) for _, ds, attr, *_ in L.ATTRIBUTES}
    assert {p for part in L.part_names() for p in S.part_attributes(part)} == layer


@pytest.fixture(scope="module")
def spark_session():
    import os

    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    yield SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()


def test_a_part_with_no_marker_or_an_unknown_marker_has_no_flow(tmp_path, monkeypatch):
    mark(tmp_path, "csb@2024", "stage4@x")
    assert load(monkeypatch, tmp_path)[0].flows == []


def test_removing_a_season_from_the_setting_does_not_change_the_declared_flows(tmp_path, monkeypatch):
    """The markers decide, not `seasons`: a flow never leaves the graph, so a held score is never run twice or dropped."""
    mark(tmp_path, "stage4@2024", "stage4@2025", "hls_l30@2024", "hls_l30@2025")
    wide = names(load(monkeypatch, tmp_path, seasons="2024,2025")[0])
    narrow = names(load(monkeypatch, tmp_path, seasons="2025")[0])
    assert narrow == wide and len(wide) == 6


def test_a_marker_added_later_adds_its_flows_and_renames_none(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2024")
    before = names(load(monkeypatch, tmp_path)[0])
    mark(tmp_path, "stage4@2025", "grace@2024")
    after = names(load(monkeypatch, tmp_path)[0])
    assert before == {"score_stage4_precip_mm_2024"} and after == before | {"score_stage4_precip_mm_2025", "score_grace_gws_inst_2024",
                                                                         "score_grace_sfsm_inst_2024"}


def test_a_flow_scores_its_pair_in_its_season_under_names_of_its_own(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2023", "hls_l30@2023", "hls_s30@2023")
    fake, mod, _ = load(monkeypatch, tmp_path)
    seen = []
    monkeypatch.setattr(mod, "season_scores", lambda spark, c, pairs, season, tag, res, **kw: seen.append((pairs, season, tag, {**kw, "res": res})) or "df")
    for f in fake.flows:
        assert f["fn"]() == "df"
    by_tag = {tag: (pairs, season, kw) for pairs, season, tag, kw in seen}
    assert len(by_tag) == len(fake.flows)  # no two flows share a view stem
    assert by_tag["stage4_precip_mm_2023"][:2] == ([("stage4", "precip_mm")], 2023)
    assert by_tag["hls_ndvi_aug_mean_2023"][0] == [("hls_l30", "ndvi"), ("hls_s30", "ndvi")]
    assert by_tag["stage4_precip_mm_2023"][2]["res"] == 7 and by_tag["hls_l30_ndvi_2023"][2]["res"] == 12
    assert by_tag["hls_ndvi_aug_mean_2023"][2]["res"] == 12
    assert by_tag["hls_ndvi_aug_mean_2023"][2]["mean_rows"] == "only" and by_tag["hls_l30_ndvi_2023"][2]["mean_rows"] == "exclude"


# ---- the flow's own views ----------------------------------------------------------------------------------------------

class RecFrame:
    def __init__(self, spark, text):
        self.spark, self.text = spark, text

    def createOrReplaceTempView(self, name):
        self.spark.views.append((name, self.text))

    def where(self, cond):
        return RecFrame(self.spark, f"{self.text} WHERE {cond}")

    def repartition(self, *a):
        return self


class RecSpark:
    """Records the temp views a flow makes and the tables it reads. It has no `readStream`: a stream read would raise."""

    def __init__(self):
        self.views, self.tables, self.sqls = [], [], []
        self.read = types.SimpleNamespace(table=self._table)

    def _table(self, name):
        self.tables.append(name)
        return RecFrame(self, f"TABLE {name}")

    def sql(self, q):
        self.sqls.append(q)
        return RecFrame(self, q)


def score_views(monkeypatch, tmp_path, pairs, season, tag, **kw):
    _, mod, _ = load(monkeypatch, tmp_path)
    import _scores as S

    spark = RecSpark()
    S.season_scores(spark, {"setback_m": 10, "edge_weight_d_m": 30, "field_h3_res": 13}, pairs, season, tag, kw.pop("res", 7), **kw)
    return spark


def test_a_flow_reads_the_fields_and_the_layer_as_batch_tables_for_its_season(monkeypatch, tmp_path):
    spark = score_views(monkeypatch, tmp_path, [("stage4", "precip_mm")], 2023, "stage4_precip_mm_2023", mean_rows="exclude")
    assert spark.tables == ["field_polys", "h3_dataset_measures"]
    texts = dict(spark.views)
    assert "season = 2023" in texts["_otf_fields_stage4_precip_mm_2023"]
    measures = texts["_otf_measures_stage4_precip_mm_2023"]
    assert "dataset = 'stage4' AND attr_name = 'precip_mm'" in measures and "year(collect_date) = 2023" in measures


def test_two_flows_never_share_a_view_name(monkeypatch, tmp_path):
    a = score_views(monkeypatch, tmp_path, [("grace", "gws_inst")], 2023, "grace_gws_inst_2023", mean_rows="exclude")
    b = score_views(monkeypatch, tmp_path, [("grace", "sfsm_inst")], 2023, "grace_sfsm_inst_2023", mean_rows="exclude")
    c = score_views(monkeypatch, tmp_path, [("grace", "gws_inst")], 2024, "grace_gws_inst_2024", mean_rows="exclude")
    stems = [{n for n, _ in s.views} for s in (a, b, c)]
    assert not (stems[0] & stems[1]) and not (stems[0] & stems[2]) and not (stems[1] & stems[2])
    assert all(n.startswith("_otf_") and n.endswith(t) for s, t in zip((a, b, c), ("grace_gws_inst_2023", "grace_sfsm_inst_2023", "grace_gws_inst_2024"))
               for n, _ in s.views)


def test_the_flow_scores_at_the_resolution_it_is_given(monkeypatch, tmp_path):
    spark = score_views(monkeypatch, tmp_path, [("stage4", "precip_mm")], 2023, "t", mean_rows="exclude", res=7)
    scores = next(q for n, q in spark.views if n == "_otf_scores_t")
    assert "h3_tessellateaswkb(g.interior_4326, 7)" in scores and "m.attr_h3_res = 7" in scores


def test_a_pair_takes_its_resolution_from_the_marker_of_its_part(monkeypatch, tmp_path):
    mark(tmp_path, "stage4@2023", "hls_l30@2023", "hls_s30@2023", res={"stage4@2023": 6, "hls_l30@2023": 12, "hls_s30@2023": 12})
    import _config as Cfg
    import _scores as S

    info = Cfg.staged_part_info(str(tmp_path))
    assert S.pair_resolution(info, ["stage4"], 2023) == 6
    assert S.pair_resolution(info, ["hls_l30", "hls_s30"], 2023) == 12


def test_parts_of_one_flow_that_disagree_on_resolution_stop_at_import(monkeypatch, tmp_path):
    mark(tmp_path, "hls_l30@2023", "hls_s30@2023", res={"hls_l30@2023": 12, "hls_s30@2023": 11})
    with pytest.raises(ValueError, match=r"different H3 resolutions.*Fix:.*remove their marker files \(_staged/hls_l30@2023.json, _staged/hls_s30@2023.json\)"):
        load(monkeypatch, tmp_path)


def test_a_marker_with_no_fitted_resolution_stops_at_import_with_a_fix(monkeypatch, tmp_path):
    C.write_staged_marker(str(tmp_path), "stage4@2023", 1, 1)
    with pytest.raises(ValueError, match=r"stage4@2023.*no fitted resolution.*Fix:"):
        load(monkeypatch, tmp_path)


def test_the_august_mean_is_kept_out_of_the_sensor_flows_and_alone_in_its_own(monkeypatch, tmp_path):
    mean = score_views(monkeypatch, tmp_path, [("hls_l30", "ndvi"), ("hls_s30", "ndvi")], 2023, "m", mean_rows="only")
    out = mean.sqls[-1]
    assert out.rstrip().endswith("WHERE attr_name = 'ndvi_aug_mean'")
    own = score_views(monkeypatch, tmp_path, [("hls_l30", "ndvi")], 2023, "o", mean_rows="exclude").sqls[-1]
    assert own.rstrip().endswith("WHERE attr_name <> 'ndvi_aug_mean'")
    other = score_views(monkeypatch, tmp_path, [("stage4", "precip_mm")], 2023, "p", mean_rows="exclude").sqls[-1]
    assert "ndvi_aug_mean'" in other  # the notebook's SQL is unchanged; the filter drops those rows


# ---- fields, the band check and the features ----------------------------------------------------------------------------

def test_field_polys_is_clustered_by_field_and_built_for_the_built_seasons(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2024", "stage4@2026")
    fake, _, session = load(monkeypatch, tmp_path, seasons="2024")  # the setting lists 2024 only; the markers say 2024 and 2026
    view = fake.view("field_polys")
    assert view["kw"]["cluster_by"] == ["field_id"]
    view["fn"]()
    sql = " ".join(session.sql.call_args[0][0].split())
    assert "explode(array(2024, 2026))" in sql and "WHEN 2026 THEN CAST(c.CDL2024 AS INT)" in sql


def test_the_band_check_view_fails_the_update_when_a_season_is_off(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2024")
    fake, _, session = load(monkeypatch, tmp_path)
    view = fake.view("scores_band_check")
    assert [(e["name"], e["cond"]) for e in fake.expects if e["fn"] is view["fn"]] == [("band_total_within_tol", "ok")]
    view["fn"]()
    assert any("season IN (2024)" in " ".join(c[0][0].split()) for c in session.sql.call_args_list)


def test_a_view_of_no_built_season_is_empty_not_a_syntax_error(tmp_path, monkeypatch):
    fake, _, session = load(monkeypatch, tmp_path)
    for name in ("field_polys", "scores_band_check"):
        session.sql.reset_mock()
        fake.view(name)["fn"]()
        session.sql.return_value.limit.assert_called_once_with(0)
    fake, _, session = load(monkeypatch, tmp_path, module="gold_features")
    for v in fake.views:
        session.sql.reset_mock()
        v["fn"]()
        session.sql.return_value.limit.assert_called_once_with(0)


def test_the_feature_views_cover_the_built_seasons_and_read_the_score_table(tmp_path, monkeypatch):
    mark(tmp_path, "stage4@2023", "hls_l30@2025")
    fake, mod, session = load(monkeypatch, tmp_path, module="gold_features", seasons="2025")  # the setting lists 2025 only
    assert [v["name"] for v in fake.views] == ["field_features", "county_features"]
    sqls = {}
    for v in fake.views:
        session.sql.reset_mock()
        v["fn"]()
        sqls[v["name"]] = " ".join(session.sql.call_args[0][0].split())
        assert "season IN (2023, 2025)" in sqls[v["name"]]
    assert "FROM h3_field_scores_otf" in sqls["field_features"]
    assert "FROM field_polys f LEFT JOIN field_features x" in sqls["county_features"] and ", 6) AS ndvi_aug" in sqls["county_features"]


# ---- no flow body, dataset function or view function acts on data -------------------------------------------------------------

BANNED_ACTIONS = (".first(", ".count(", ".collect(", ".toPandas(", "read_scenes(", ".take(", ".head(", ".isEmpty(", ".show(",
                  ".toLocalIterator(", ".foreach(", ".foreachPartition(", ".cache(", ".persist(")
PIPELINE_FILES = ["silver_fields_scores.py", "_scores.py", "gold_features.py", "_features.py", "_fields.py", "bronze_inventory.py"]


@pytest.mark.parametrize("path", PIPELINE_FILES)
def test_no_pipeline_function_acts_on_data(path):
    """A run-once flow that acts on a table its own pipeline produces sees it empty on the first update and never runs again; a
    dataset or view function that acts runs against empty upstreams at analysis. Every number comes from the markers."""
    import ast

    tree = ast.parse((TRANSFORMATIONS / path).read_text())
    found = []
    for call in (n for n in ast.walk(tree) if isinstance(n, ast.Call)):
        name = call.func.attr if isinstance(call.func, ast.Attribute) else getattr(call.func, "id", "")
        if f".{name}(" in BANNED_ACTIONS or f"{name}(" in BANNED_ACTIONS:
            found.append((name, call.lineno))
    assert found == []
