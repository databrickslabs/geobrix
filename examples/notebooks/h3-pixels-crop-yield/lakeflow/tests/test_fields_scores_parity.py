"""`_fields`, `_scores` and `_features` pinned to the notebooks: each builder is compared with the notebook's own cell
(04_field_polys, 07_score_on_the_fly, 09_train_yield_model, config_nb), run through `tests/_nb.py`. A builder is compared by the
SQL it sends. Where a check runs on data (the band tolerance, the link repair), a local Spark session stands in for the
workspace and runs the notebook and the port on the same rows."""
import contextlib
import sys
from pathlib import Path

import pytest

from tests._nb import cell_namespace, functions_namespace

pytest.importorskip("pyspark")

TRANSFORMATIONS = Path(__file__).resolve().parents[1] / "transformations"
if str(TRANSFORMATIONS) not in sys.path:
    sys.path.insert(0, str(TRANSFORMATIONS))

import _features as Fe  # noqa: E402
import _fields as Fd  # noqa: E402
import _layer as L  # noqa: E402
import _scores as S  # noqa: E402

CFG, NB04, NB07, NB09 = "config_nb.ipynb", "04_field_polys.ipynb", "07_score_on_the_fly.ipynb", "09_train_yield_model.ipynb"


def norm(sql):
    return " ".join(sql.split())


@pytest.fixture(scope="module")
def spark():
    import os

    from pyspark.sql import SparkSession

    os.environ["PYSPARK_PYTHON"] = os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    yield SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate()


class Capture:
    """A spark stand-in whose `sql` hands the text back, so a notebook cell that builds a query runs without a cluster."""

    def __init__(self):
        self.queries = []

    def sql(self, q):
        self.queries.append(q)
        return q


def notebook_settings(**over):
    names = ("DEMO_COUNTIES", "DEMO_FIELDS", "STORY_CENTROID", "FIELD_H3_RES", "SETBACK_M", "EDGE_WEIGHT_D_M", "FANOUT", "GRID_COVERAGE",
             "LINK_K", "FULL_AOI")
    return {**functions_namespace(CFG, 3, names), **over}


# ---- fields: NB04 -------------------------------------------------------------------------------------------------------

def nb04(full_aoi=True):
    cfg = notebook_settings(FULL_AOI=full_aoi)
    proxy = functions_namespace(CFG, 17, ("CSB_LAST_SEASON", "proxy_season"))
    ns3 = functions_namespace(NB04, 3, ("cdl_year", "cdl_case"), {"proxy_season": proxy["proxy_season"]})
    lon0, lat0 = cfg["STORY_CENTROID"]
    pre = {**cfg, **ns3, "spark": Capture(), "lon0": lon0, "lat0": lat0}
    return functions_namespace(NB04, 4, ("counties", "limit", "county_filter", "polys"), pre) | {"cdl_year": ns3["cdl_year"], "cdl_case": ns3["cdl_case"]}


@pytest.mark.parametrize("season", [2018, 2023, 2025, 2026, 2027, 2028])
def test_cdl_year_is_the_notebooks(season):
    assert Fd.cdl_year(season) == nb04()["cdl_year"](season)


def test_cdl_year_refuses_a_season_before_the_csb():
    with pytest.raises(AssertionError, match="no crop before 2018"):
        Fd.cdl_year(2017)


@pytest.mark.parametrize("seasons", [[2023], [2024, 2026], [2026, 2022, 2025], [2027, 2028]])
def test_cdl_case_is_the_notebooks(seasons):
    assert Fd.cdl_case(seasons) == nb04()["cdl_case"](seasons)


@pytest.mark.parametrize("full_aoi", [True, False])
@pytest.mark.parametrize("seasons", [[2023], [2024, 2026], [2022, 2023, 2024, 2025, 2026]])
def test_polys_sql_is_the_notebooks(full_aoi, seasons):
    got = Fd.polys_sql(seasons, source="csb_iowa", full_aoi=full_aoi)
    assert got == nb04(full_aoi)["polys"](seasons)


def test_the_demo_area_constants_are_the_notebooks():
    cfg = notebook_settings()
    assert (Fd.DEMO_COUNTIES, Fd.DEMO_FIELDS, Fd.STORY_CENTROID) == (cfg["DEMO_COUNTIES"], cfg["DEMO_FIELDS"], cfg["STORY_CENTROID"])


def test_the_pipeline_reads_the_csb_polys_the_bronze_view_holds():
    assert "FROM csb_fields_raw c" in Fd.polys_sql([2024])


def test_a_season_past_the_csb_takes_the_fields_of_its_proxy_and_keeps_its_own_label():
    """Seasons [2024, 2026]: both read CSB year 2024; the rows are labelled with the season asked for, as NB04 does."""
    sql = norm(Fd.polys_sql([2024, 2026]))
    assert "CASE s.season WHEN 2024 THEN CAST(c.CDL2024 AS INT) WHEN 2026 THEN CAST(c.CDL2024 AS INT) END" in sql
    assert "WITH seasons AS (SELECT explode(array(2024, 2026)) AS season)" in sql
    assert "CDL2026" not in sql and "proxy_season" not in sql
    assert "SELECT field_id, county_fips, season, cdl_code, st_area(poly_5070) AS area_m2" in sql


def test_field_polys_selects_the_notebooks_columns_and_no_proxy_column():
    sql = norm(Fd.polys_sql([2024, 2026]))
    final = sql[sql.rindex("SELECT field_id"):]
    assert final.startswith("SELECT field_id, county_fips, season, cdl_code, st_area(poly_5070) AS area_m2, "
                            "st_transform(poly_5070, 4326) AS field_poly, st_transform(c_5070, 4326) AS field_centroid, "
                            "st_contains(poly_5070, c_5070) AS centroid_in_poly FROM ranked")


def test_field_polys_for_the_built_seasons_goes_through_the_builder_with_those_seasons():
    cap = Capture()
    Fd.field_polys_df(cap, {"full_aoi": True}, [2024, 2026])
    assert len(cap.queries) == 1 and "array(2024, 2026)" in cap.queries[0]


class _Empty:
    def __init__(self, q):
        self.q = q

    def limit(self, n):
        self.n = n
        return self


def test_no_built_season_gives_an_empty_frame_of_the_same_columns():
    class Spark:
        def sql(self, q):
            return _Empty(q)

    out = Fd.field_polys_df(Spark(), {"full_aoi": True}, [])
    assert out.n == 0 and "centroid_in_poly" in out.q


def test_built_seasons_are_the_seasons_of_the_marked_parts(tmp_path):
    from transformations import _config as C

    for part in ("stage4@2022", "hls_l30@2024", "grace@2024", "precip_anomaly@2026"):
        C.write_staged_marker(str(tmp_path), part, 1, 1)
    for part in ("csb@2023", "stage4@x"):  # not a part of the layer
        C.write_staged_marker(str(tmp_path), part, 1, 1)
    assert Fd.built_seasons(str(tmp_path)) == [2022, 2024, 2026]
    assert Fd.built_seasons(str(tmp_path / "nothing")) == []


# ---- scores: NB07 -------------------------------------------------------------------------------------------------------

def nb07(**over):
    cfg = notebook_settings(**over)
    ns = dict(cfg)
    ns.update(functions_namespace(NB07, 5, ("polygons", "in_seasons", "geom_sql"), ns))
    ns.update(functions_namespace(NB07, 7, ("band_cells_sql", "band_cells_for_links"), ns))
    ns.update(functions_namespace(NB07, 11, ("interior_sql", "score_res_sql"), ns))
    ns.update(functions_namespace(NB07, 13, ("final_sql",), ns))
    ns.update(functions_namespace(CFG, 11, ("links_sql",), ns))
    return ns


def kw(ns):
    return dict(setback_m=ns["SETBACK_M"], edge_weight_d_m=ns["EDGE_WEIGHT_D_M"], field_h3_res=ns["FIELD_H3_RES"], fanout=ns["FANOUT"])


def band_kw(ns):
    return {k: v for k, v in kw(ns).items() if k != "setback_m"}


def test_the_settings_the_builders_default_to_are_the_notebooks():
    cfg = notebook_settings()
    assert (S.SETBACK_M, S.EDGE_WEIGHT_D_M, S.FIELD_H3_RES, S.LINK_K) == (cfg["SETBACK_M"], cfg["EDGE_WEIGHT_D_M"], cfg["FIELD_H3_RES"], cfg["LINK_K"])
    assert S.FANOUT == cfg["FANOUT"] and L.GRID_COVERAGE == cfg["GRID_COVERAGE"]


@pytest.mark.parametrize("args", [([2024, 2026],), (None,), ([],), ([2024], " WHERE"), ([2024], " AND", "g.")])
def test_in_seasons_is_the_notebooks(args):
    assert S.in_seasons(*args) == nb07()["in_seasons"](*args)


@pytest.mark.parametrize("over", [{}, {"SETBACK_M": 15, "EDGE_WEIGHT_D_M": 45, "FIELD_H3_RES": 12, "FANOUT": 64}])
def test_the_sql_builders_are_the_notebooks(over):
    ns = nb07(**over)
    k = kw(ns)
    assert S.polygons("x") == ns["polygons"]("x")
    assert S.geom_sql("field_polys", **k) == ns["geom_sql"]("field_polys")
    assert S.geom_sql("field_polys", [2024, 2026], **k) == ns["geom_sql"]("field_polys", [2024, 2026])
    assert S.band_cells_sql("g", [2025], **band_kw(ns)) == ns["band_cells_sql"]("g", [2025])
    assert S.band_cells_sql("g", **band_kw(ns)) == ns["band_cells_sql"]("g")
    assert S.band_cells_for_links("b", seasons=[2025]) == ns["band_cells_for_links"]("b", seasons=[2025])
    assert S.band_cells_for_links("b", "SELECT 7 AS attr_h3_res") == ns["band_cells_for_links"]("b", "SELECT 7 AS attr_h3_res")
    assert S.interior_sql("g", 7, planar=True, seasons=[2024], fanout=k["fanout"]) == ns["interior_sql"]("g", 7, planar=True, seasons=[2024])
    assert S.interior_sql("g", 12, fanout=k["fanout"]) == ns["interior_sql"]("g", 12)
    assert (S.score_res_sql(7, "g", "b", "l", "h3_dataset_measures", "_u", seasons=[2024], fanout=k["fanout"])
            == ns["score_res_sql"](7, "g", "b", "l", "h3_dataset_measures", "_u", seasons=[2024]))
    assert (S.score_res_sql(12, "g", "b", "l", "m", "_u", sparse=["hls_l30"], fanout=k["fanout"])
            == ns["score_res_sql"](12, "g", "b", "l", "m", "_u", sparse=["hls_l30"]))
    assert S.final_sql(["a", "b"], "g", "bd", "_u", [2024]) == ns["final_sql"](["a", "b"], "g", "bd", "_u", [2024])
    assert S.final_sql(["a"], "g", "bd", "_u") == ns["final_sql"](["a"], "g", "bd", "_u")


@pytest.mark.parametrize("k", [1, 2])
def test_links_sql_is_the_notebooks(k):
    assert S.links_sql("SELECT field_h3_cellid, field_h3_res, attr_h3_res FROM c", k) == nb07()["links_sql"]("SELECT field_h3_cellid, field_h3_res, attr_h3_res FROM c", k)


# ---- the field-cell links, run on local Spark -----------------------------------------------------------------------------

def link_fixture(spark):
    """Field cells 1-4 at one dataset resolution. 1 sits in one dataset cell, 2 straddles two (60/40). 3 has a share missing at ring 1
    that ring 2 holds (a true miss). 4 is short of 100 by H3's own gap (99.999) at both rings, so it is rescaled."""
    spark.createDataFrame([(c, 13, 7) for c in (1, 2, 3, 4)], "field_h3_cellid bigint, field_h3_res int, attr_h3_res int").createOrReplaceTempView("fx_cells")
    ring1 = [(1, 13, 7, 10, 100.0, False), (2, 13, 7, 20, 60.0, True), (2, 13, 7, 21, 40.0, True), (3, 13, 7, 30, 60.0, True),
             (4, 13, 7, 40, 50.0, True), (4, 13, 7, 41, 49.999, True)]
    ring2 = ring1[:3] + [(3, 13, 7, 30, 60.0, True), (3, 13, 7, 31, 40.0, True)] + ring1[4:]
    schema = "field_h3_cellid bigint, field_h3_res int, attr_h3_res int, attr_h3_cellid bigint, field_attr_perc double, is_straddle boolean"
    spark.createDataFrame(ring1, schema).createOrReplaceTempView("fx_links_k1")
    spark.createDataFrame(ring2, schema).createOrReplaceTempView("fx_links_k2")


def stub_links(cells_sql, k):
    return (f"SELECT l.* FROM fx_links_k{k} l LEFT SEMI JOIN ({cells_sql}) c "
            "ON l.field_h3_cellid = c.field_h3_cellid AND l.attr_h3_res = c.attr_h3_res")


def rows_of(df):
    return sorted((r["field_h3_cellid"], r["attr_h3_cellid"], round(r["field_attr_perc"], 9), r["is_straddle"] if "is_straddle" in r else None)
                  for r in df.collect())


def test_the_lazy_link_repair_gives_the_rows_of_the_notebooks_linked_cells(spark):
    link_fixture(spark)
    ns = functions_namespace(CFG, 11, ("links_sql", "linked_cells"), {"spark": spark, "LINK_K": 1, "FANOUT": 4})
    ns["links_sql"] = stub_links  # the geometry cut is Databricks SQL; the repair around it is what is compared
    want = ns["linked_cells"]("SELECT * FROM fx_cells", name="t")
    got = spark.sql(S.linked_sql("SELECT * FROM fx_cells", 1, links=stub_links))
    key = lambda df: sorted((r["field_h3_cellid"], r["attr_h3_cellid"], round(r["field_attr_perc"], 9)) for r in df.collect())
    assert key(got) == key(want)
    by_cell = {}
    for r in got.collect():
        by_cell.setdefault(r["field_h3_cellid"], 0.0)
        by_cell[r["field_h3_cellid"]] += r["field_attr_perc"]
    assert all(abs(v - 100) < 1e-9 for v in by_cell.values())  # every field cell sums to 100 after the repair
    assert {r["attr_h3_cellid"] for r in got.collect() if r["field_h3_cellid"] == 3} == {30, 31}  # ring 2 replaced the short cell


def test_the_link_repair_over_a_persisted_raw_cut_gives_the_same_rows(spark):
    """`linked_cells(raw_df=...)`: the repair starts from the stored k-ring cut, and only the wider ring is cut again."""
    link_fixture(spark)
    ns = functions_namespace(CFG, 11, ("links_sql", "linked_cells"), {"spark": spark, "LINK_K": 1, "FANOUT": 4})
    ns["links_sql"] = stub_links
    want = ns["linked_cells"]("SELECT * FROM fx_cells", name="r", raw_df=spark.table("fx_links_k1"))
    calls = []

    def counting(cells_sql, k):
        calls.append(k)
        return stub_links(cells_sql, k)

    got = spark.sql(S.linked_sql("SELECT * FROM fx_cells", 1, links=counting, raw="SELECT * FROM fx_links_k1"))
    key = lambda df: sorted((r["field_h3_cellid"], r["attr_h3_cellid"], round(r["field_attr_perc"], 9)) for r in df.collect())
    assert key(got) == key(want) and calls == [2]


def test_the_link_repair_uses_the_notebooks_thresholds_and_rescale():
    sql = norm(S.linked_sql("SELECT 1", 1))
    nb = norm(S.links_sql("SELECT 1", 1))
    assert nb in sql and "abs(coalesce(l.raw_sum, 0.0D) - 100) > 1e-6" in sql and "> 1e-9" in sql
    assert norm(S.links_sql("SELECT field_h3_cellid, field_h3_res, attr_h3_res FROM lk_off", 2)) in sql  # the ring one step wider
    assert "field_attr_perc * 100.0D / sum(field_attr_perc) OVER (PARTITION BY field_h3_cellid, attr_h3_res)" in sql


# ---- the band total: the notebook's tolerance -----------------------------------------------------------------------------

class _Frame:
    def __init__(self, pdf):
        self.pdf = pdf

    def toPandas(self):
        return self.pdf.copy()


class _NbSpark:
    def __init__(self, pdf):
        self.pdf, self.queries = pdf, []

    def sql(self, q):
        self.queries.append(q)
        return _Frame(self.pdf)


class _Progress:
    @staticmethod
    @contextlib.contextmanager
    def step(*a, **k):
        yield


def run_notebook_band_check(pdf, capsys):
    """NB07's band cell on `pdf` (one season): returns (season line, query, raised an AssertionError)."""
    fake = _NbSpark(pdf)
    ns3 = functions_namespace(NB07, 5, ("in_seasons",))
    pre = {"spark": fake, "in_seasons": ns3["in_seasons"], "GEOM_TABLE": "g", "BANDS_TABLE": "b", "check_seasons": [int(pdf["season"].iloc[0])],
           "area_5070": functions_namespace(NB07, 17, ("area_5070",))["area_5070"], "res": [], "progress": _Progress, "FANOUT": 4}
    raised = False
    try:
        cell_namespace(NB07, 18, pre)
    except AssertionError:
        raised = True
    out = capsys.readouterr().out
    line = next(x for x in out.splitlines() if "tolerance" in x)
    return line, fake.queries[0], raised


def band_frame(season, totals, expected):
    import pandas as pd

    return pd.DataFrame({"field_id": [str(i) for i in range(len(totals))], "season": season, "total": totals, "expected": expected,
                         "l_over_w": 400.0})


FIXTURES = {
    "many fields, noise averages out": (2024, [100 + (i % 7) - 3 for i in range(400)], [100.0] * 400),
    "one field": (2025, [100], [100.001]),
    "a biased season": (2023, [101 + (i % 3) for i in range(50)], [100.0] * 50),
}


@pytest.mark.parametrize("name", FIXTURES)
def test_the_band_tolerance_is_the_notebooks(name, spark, capsys):
    season, totals, expected = FIXTURES[name]
    pdf = band_frame(season, totals, expected)
    line, query, raised = run_notebook_band_check(pdf, capsys)
    spark.createDataFrame(pdf[["season", "total", "expected"]].astype({"total": "int64"}).to_dict("records"),
                          "season int, total bigint, expected double").createOrReplaceTempView("fx_band")
    row = spark.sql(S.band_check_sql("SELECT * FROM fx_band")).first()
    assert f"{row['off']:.1e}" in line and f"tolerance {row['tol']:.1e}" in line
    assert row["ok"] == (not raised)
    assert row["n_fields"] == len(totals) and row["season"] == season


def test_the_fixtures_cover_a_pass_a_floor_and_a_failure(spark, capsys):
    results = {}
    for name, (season, totals, expected) in FIXTURES.items():
        _, _, results[name] = run_notebook_band_check(band_frame(season, totals, expected), capsys)
    assert results == {"many fields, noise averages out": False, "one field": False, "a biased season": True}


def test_the_band_floor_and_bound_are_the_notebooks(capsys):
    ns = cell_namespace(NB07, 18, {"spark": _NbSpark(band_frame(2024, [100], [100.0]).iloc[0:0]), "in_seasons": functions_namespace(NB07, 5, ("in_seasons",))["in_seasons"],
                                   "GEOM_TABLE": "g", "BANDS_TABLE": "b", "check_seasons": [2024], "res": [], "progress": _Progress,
                                   "area_5070": functions_namespace(NB07, 17, ("area_5070",))["area_5070"]})
    assert S.BAND_TOTAL_REL == ns["BAND_TOTAL_REL"] and not hasattr(S, "BAND_K")


def test_the_band_totals_query_is_the_notebooks(capsys):
    _, query, _ = run_notebook_band_check(band_frame(2024, [100] * 3, [100.0] * 3), capsys)
    perimeter = ",\n         st_perimeter(st_transform(st_setsrid(st_geomfromwkb(g.band_4326), 4326), 5070)) / sqrt(g.a13) AS l_over_w"
    assert perimeter in query  # the notebook also reports the band's perimeter over its width; the bundle does not use it
    assert S.band_totals_sql("g", "b", [2024]) == query.replace(perimeter, "")


# ---- features: NB09 -----------------------------------------------------------------------------------------------------

def nb09():
    return functions_namespace(NB09, 4, ("FEATURES", "FEATURE_COLS", "SCORE_COL", "FEATURE_DECIMALS"))


def test_the_feature_definitions_are_the_notebooks():
    ns = nb09()
    assert Fe.FEATURES == ns["FEATURES"] and Fe.FEATURE_COLS == ns["FEATURE_COLS"]
    assert Fe.SCORE_COL == ns["SCORE_COL"] and Fe.FEATURE_DECIMALS == ns["FEATURE_DECIMALS"] == 6


def test_feature_sql_is_the_notebooks():
    ns = nb09()
    fn = functions_namespace(NB09, 10, ("feature_sql",), ns)["feature_sql"]
    for name, spec in ns["FEATURES"].items():
        assert Fe.feature_sql(name, *spec) == fn(name, *spec)


def run_notebook_features(seasons):
    """NB09's feature cell, with the spark and persist stand-ins that capture the two queries it writes."""
    import pandas as pd

    ns = nb09()
    written = []

    class Out:
        def toPandas(self):
            return pd.DataFrame({"season": [1], "county_fips": ["19001"], "n_fields": [1], "n_scored": [1]})

    def persist(df, name, rewrite=False, **kw):
        written.append((name, df))
        return Out()

    pre = {**ns, "spark": Capture(), "_persist": persist, "SCORES_TABLE": "h3_field_scores_otf", "FIELDS_TABLE": "field_polys",
           "seasons_sql": ", ".join(str(s) for s in seasons)}
    cell_namespace(NB09, 10, pre)
    return dict(written)


@pytest.mark.parametrize("seasons", [[2023], [2022, 2024, 2026]])
def test_the_feature_tables_are_the_notebooks(seasons):
    want = run_notebook_features(seasons)
    assert norm(Fe.field_features_sql("h3_field_scores_otf", seasons)) == norm(want["field_features"])
    assert norm(Fe.county_features_sql(seasons)) == norm(want["county_features"])


def test_a_county_feature_is_rounded_to_six_decimals_and_a_field_feature_is_not():
    county = norm(Fe.county_features_sql([2024]))
    for name in Fe.FEATURE_COLS:
        assert (f"round(sum(CASE WHEN x.{name} IS NOT NULL THEN f.area_m2 * x.{name} END) / "
                f"sum(CASE WHEN x.{name} IS NOT NULL THEN f.area_m2 END), 6) AS {name}") in county
    assert county.count(", 6) AS ") == len(Fe.FEATURE_COLS)
    assert "round(" not in Fe.field_features_sql("h3_field_scores_otf", [2024])


# ---- every builder filters on the seasons it is given; the streaming modules delete nothing ---------------------------------

@pytest.mark.parametrize("sql", [
    lambda s: Fd.polys_sql(s),
    lambda s: S.geom_sql("f", s),
    lambda s: S.band_cells_sql("g", s),
    lambda s: S.band_totals_sql("g", "b", s),
    lambda s: Fe.field_features_sql("h3_field_scores_otf", s),
    lambda s: Fe.county_features_sql(s),
])
def test_every_builder_takes_seasons_and_emits_a_season_filter(sql):
    text = sql([2024, 2026])
    assert "season IN (2024, 2026)" in text or "explode(array(2024, 2026))" in text
    assert "2025" not in text


@pytest.mark.parametrize("name", ["silver_fields_scores.py", "_scores.py", "_fields.py", "gold_features.py"])
def test_no_streaming_source_deletes_or_merges(name):
    import ast
    import re

    src = (TRANSFORMATIONS / name).read_text()
    assert not re.search(r"\b(DELETE|MERGE)\b", src, re.I)
    names = {n.attr for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Attribute)}
    assert not names & {"delete", "merge", "whenMatched", "whenNotMatched"}
