"""`chicago.engines`: recall against the exact answer, the call shapes of each engine and the site rules.

The SQL builders produce text for Postgres and the warehouse, which a local Spark cannot run (it has no `st_*` or
`h3_*` functions), so those tests check what the query is made of; the notebook runs them live. The logic that Python
owns (recall, latency percentiles, the fan-out of a query run, the AI Search call, the site class) is tested on
behaviour.
"""

import json
import re

import pandas as pd
import pytest
from chicago import engines


def frame(rows):
    return pd.DataFrame(rows, columns=["query_id", "cand_id", "rank"])


# ---- recall ------------------------------------------------------------------------------------------------------


def test_recall_counts_the_exact_candidates_an_engine_returns():
    oracle = frame([(1, 10, 1), (1, 11, 2), (1, 12, 3), (1, 13, 4), (2, 20, 1), (2, 21, 2)])
    cands = frame([(1, 10, 1), (1, 99, 2), (1, 12, 3), (2, 20, 1), (2, 21, 2)])
    r = engines.recall_at_k(cands, oracle, k=4).set_index("query_id")
    assert r.loc[1, "n_oracle"] == 4 and r.loc[1, "hits"] == 2 and r.loc[1, "recall"] == 0.5
    assert r.loc[2, "recall"] == 1.0


def test_recall_ignores_ranks_beyond_k_on_both_sides():
    oracle = frame([(1, 10, 1), (1, 11, 2), (1, 12, 3)])
    cands = frame([(1, 99, 1), (1, 98, 2), (1, 10, 3)])
    r = engines.recall_at_k(cands, oracle, k=2)
    # the oracle's exact 2 are 10 and 11; the engine's first 2 are 99 and 98: no hit, though 10 is its third
    assert r["hits"].tolist() == [0] and r["recall"].tolist() == [0.0]


def test_recall_counts_a_query_the_engine_returned_nothing_for_as_zero():
    oracle = frame([(1, 10, 1), (2, 20, 1)])
    cands = frame([(1, 10, 1)])
    r = engines.recall_at_k(cands, oracle, k=10).set_index("query_id")
    assert r.loc[2, "recall"] == 0.0 and r.loc[1, "recall"] == 1.0


def test_recall_leaves_out_a_query_the_oracle_has_no_answer_for():
    oracle = frame([(1, 10, 1)])
    cands = frame([(1, 10, 1), (7, 70, 1)])
    assert engines.recall_at_k(cands, oracle)["query_id"].tolist() == [1]


def test_recall_counts_a_duplicated_candidate_once():
    oracle = frame([(1, 10, 1), (1, 11, 2)])
    cands = frame([(1, 10, 1), (1, 10, 2)])
    assert engines.recall_at_k(cands, oracle)["recall"].tolist() == [0.5]


# ---- latency and the fan-out of a query run -------------------------------------------------------------------------


def test_latency_percentiles_are_nearest_rank():
    s = engines.latency_stats(list(range(1, 101)))
    assert s["p50"] == 50 and s["p95"] == 95 and s["n"] == 100
    assert engines.latency_stats([])["n"] == 0


class FakeCursor:
    def __init__(self, log, fail_on=None):
        self.log, self.fail_on, self.last = log, fail_on, None

    def execute(self, sql, params=None):
        if self.fail_on and params and params.get("n") == self.fail_on:
            raise RuntimeError("boom")
        self.log.append((sql, params))
        self.last = params

    def fetchall(self):
        return [(self.last["n"],)] if self.last else []


class FakeConn:
    def __init__(self, log, fail_on=None):
        self.log, self.fail_on, self.closed = log, fail_on, False

    def cursor(self):
        return FakeCursor(self.log, self.fail_on)

    def close(self):
        self.closed = True


def test_run_queries_keeps_the_order_applies_settings_and_closes_every_connection():
    log, conns = [], []

    def connect():
        c = FakeConn(log)
        conns.append(c)
        return c

    params = [{"n": i} for i in range(10)]
    out = engines.run_queries(connect, "SELECT 1", params, settings=("SET a = 1",), threads=3)
    assert [rows for rows, _ in out] == [[(i,)] for i in range(10)]
    assert all(ms >= 0 for _, ms in out)
    assert len(conns) == 3 and all(c.closed for c in conns)
    assert sum(1 for sql, _ in log if sql == "SET a = 1") == 3


def test_run_queries_stops_on_a_failed_query():
    with pytest.raises(RuntimeError):
        engines.run_queries(lambda: FakeConn([], fail_on=4), "SELECT 1", [{"n": i} for i in range(6)], threads=2)


def test_query_params_write_the_embedding_as_a_vector_literal():
    row = {
        "category_family": "fuel",
        "provider": "osm",
        "lon": -87.6,
        "lat": 41.9,
        "emb": [0.5, -0.25],
        "name_norm": "shell",
        "search_text": None,
    }
    p = engines.query_params(row)
    assert p["vec"] == "[0.500000,-0.250000]" and p["fam"] == "fuel" and p["txt"] == ""


# ---- the Postgres engines -----------------------------------------------------------------------------------------


def named_params(sql):
    return set(re.findall(r"%\((\w+)\)s", sql))


def test_lakebase_search_fuses_four_scores_by_reciprocal_rank():
    sql = engines.lakebase_search_sql(k=10, radius_m=3000)
    for term in ("name_cos", "name_trgm", "bm25", "rrf_score"):
        assert term in sql
    assert "<@>" in sql and "to_bm25query" in sql and "poi_serve_bm25" in sql
    assert sql.count("RANK() OVER") == 3  # vector, trigram and keyword rankings
    assert f"1.0 / ({engines.RRF_K} + k.rank)" in sql
    assert "ST_DWithin" in sql and "3000" in sql and "LIMIT 10" in sql
    assert named_params(sql) <= set(engines.PARAMS)


def test_postgres_hybrid_is_the_same_query_without_the_keyword_ranking():
    sql = engines.postgres_hybrid_sql(k=5)
    assert "bm25" not in sql and "<@>" not in sql
    assert sql.count("RANK() OVER") == 2 and "similarity(name_norm" in sql and "LIMIT 5" in sql
    assert "rrf_score" in sql and named_params(sql) <= set(engines.PARAMS)


def test_by_id_queries_read_the_record_from_the_table_and_take_one_parameter():
    for sql in (
        engines.postgres_hybrid_sql(by_id=True),
        engines.pgvector_sql(by_id=True),
        engines.lakebase_search_sql(by_id=True),
    ):
        assert named_params(sql) == {"id"}
        assert "q AS (SELECT * FROM serve.poi_serve WHERE poi_id = %(id)s)" in sql
        assert "(SELECT emb FROM q)::vector" in sql and "(SELECT category_family FROM q)" in sql


def test_the_block_excludes_the_query_provider_and_keeps_the_family():
    for sql in (engines.postgres_hybrid_sql(), engines.pgvector_sql(), engines.lakebase_search_sql()):
        assert "p.category_family = %(fam)s" in sql and "p.provider <> %(prov)s" in sql


def test_pgvector_orders_by_cosine_distance_and_nothing_else():
    sql = engines.pgvector_sql(k=10)
    assert "ORDER BY p.emb <=> %(vec)s::vector" in sql and "WITH" not in sql and "LIMIT 10" in sql
    assert "similarity(" not in sql and "bm25" not in sql
    assert any("iterative_scan" in s for s in engines.PGVECTOR_SETTINGS)


def test_poi_serve_carries_the_point_as_wkb_with_its_srid():
    sql = engines.poi_serve_sql()
    assert sql.startswith("SELECT") and "wkb, 4326 AS srid" in sql and "emb" in sql and "FROM poi_std" in sql


def test_a_branch_index_set_holds_the_vector_index_without_the_spatial_ones():
    ddl = " ".join(engines.serve_indexes(vector_index="hnsw", spatial=False))
    assert "poi_emb_hnsw" in ddl and "gist" not in ddl and "btree" not in ddl


def test_indexes_for_each_vector_index_kind():
    hnsw = " ".join(engines.serve_indexes(vector_index="hnsw"))
    assert "USING hnsw (emb vector_cosine_ops)" in hnsw and "gist_trgm_ops" in hnsw and "::geography" in hnsw
    ann = " ".join(engines.serve_indexes(vector_index="lakebase_ann"))
    assert "lakebase_ann" in ann and "hnsw" not in ann
    assert "hnsw" not in " ".join(engines.serve_indexes(vector_index=None))
    assert "lakebase_bm25" in engines.bm25_index_ddl() and "search_text" in engines.bm25_index_ddl()


# ---- SQL only -----------------------------------------------------------------------------------------------------


def test_approx_nearest_overfetches_then_cuts_to_the_block():
    sql = engines.approx_nearest_sql(k=10, overfetch=100, radius_m=3000)
    assert "APPROX NEAREST 100 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)" in sql
    assert "q_provider <> c_provider" in sql and "q_family = c_family" in sql and "d_m <= 3000" in sql
    assert "rank <= 10" in sql


def test_vector_search_sql_filters_with_the_h3_ring_after_the_call():
    sql = engines.vector_search_sql("main.s.idx", k=100)
    assert "vector_search(index => 'main.s.idx'" in sql and "num_results => 100" in sql
    assert "h3_kring(q.h3_r9, 1)" in sql and "s.provider <> q.provider" in sql


# ---- AI Search ----------------------------------------------------------------------------------------------------


class FakeIndex:
    def __init__(self):
        self.kwargs = None

    def similarity_search(self, **kwargs):
        self.kwargs = kwargs
        return {
            "manifest": {
                "columns": [
                    {"name": "poi_id"},
                    {"name": "provider"},
                    {"name": "category_family"},
                    {"name": "h3_r9"},
                    {"name": "score"},
                ]
            },
            "result": {"row_count": 2, "data_array": [[5, "osm", "fuel", 1, 0.9], [6, "overture", "fuel", 2, 0.5]]},
        }


def test_ai_search_query_sends_text_vector_and_the_h3_ring_as_a_hybrid_query():
    idx = FakeIndex()
    hits = engines.ai_search_query(idx, "shell fuel", [0.1, 0.2], [1, 2, 3], k=7)
    kw = idx.kwargs
    assert kw["query_type"] == "hybrid" and kw["query_text"] == "shell fuel" and kw["num_results"] == 7
    assert kw["query_vector"] == [0.1, 0.2] and kw["filters"] == {"h3_r9": [1, 2, 3]}
    assert [h["poi_id"] for h in hits] == [5, 6] and hits[0]["score"] == 0.9 and "reranker" not in kw


def test_ai_search_query_returns_nothing_for_an_empty_result():
    class Empty(FakeIndex):
        def similarity_search(self, **kwargs):
            return {"manifest": {"columns": [{"name": "poi_id"}]}, "result": {"row_count": 0}}

    assert engines.ai_search_query(Empty(), "x", [0.0], [1]) == []


# ---- the judge ----------------------------------------------------------------------------------------------------


def test_judge_sql_asks_for_a_typed_verdict_and_never_raises():
    sql = engines.judge_sql("databricks-claude-haiku-4-5")
    assert "ai_query('databricks-claude-haiku-4-5'" in sql and "failOnError => false" in sql
    assert "responseFormat =>" in sql and "errorMessage" in sql
    schema = json.loads(engines.JUDGE_SCHEMA)["json_schema"]["schema"]
    assert set(schema["properties"]) == {"match", "confidence", "reason"}
    assert schema["properties"]["match"] == {"type": "boolean"}
    assert "'" not in engines.JUDGE_SCHEMA  # it sits inside a SQL string literal


# ---- sites --------------------------------------------------------------------------------------------------------


def test_site_point_sql_applies_the_rule_in_order():
    sql = engines.site_point_sql("c", "s")
    assert "c.s.site_lots" in sql
    for name in ("st_contains", "h3_polyfillash3", "h3_centeraswkb", "st_distance"):
        assert name in sql
    assert re.search(r"h3_polyfillash3\(lot_wkb, 13\)", sql)
    assert sql.index("centroid_in_lot") < sql.index("lot_interior_cell") < sql.index("anchor_point")


def test_utm_zone_of_chicago_and_the_edges_of_the_region():
    assert engines.utm_epsg(-87.65) == 32616
    assert engines.utm_epsg(-90.1) == 32615 and engines.utm_epsg(-83.9) == 32617


@pytest.mark.parametrize(
    "family,dc,expected",
    [
        ("truck_stop", False, "truck_stop"),
        ("truck_parking", False, "public_parking"),
        ("rest_area", False, "public_parking"),
        ("car_parking", False, "car_lot"),
        ("fuel", False, "fuel"),
        ("warehouse", False, "warehouse"),
        ("ev_charging", True, "ev_dc"),
        ("ev_charging", False, "ev_l2"),
    ],
)
def test_site_class(family, dc, expected):
    assert engines.site_class(family, dc) == expected


def test_site_class_sql_matches_the_python_rule(spark):
    rows = [
        (f, d)
        for f in ("truck_stop", "truck_parking", "rest_area", "car_parking", "fuel", "warehouse", "ev_charging")
        for d in (True, False)
    ]
    df = spark.createDataFrame(rows, "family string, has_dc boolean")
    got = {
        (r.family, r.has_dc): r.c
        for r in df.selectExpr("family", "has_dc", f"{engines.site_class_sql()} AS c").collect()
    }
    assert got == {(f, d): engines.site_class(f, d) for f, d in rows}


def test_anchor_rank_prefers_the_authoritative_provider(spark):
    df = spark.createDataFrame([(p,) for p in ("osm", "afdc", "overture", "ntad", "zzz")], "provider string")
    order = [r.provider for r in df.selectExpr("provider", f"{engines.anchor_rank_sql()} AS r").orderBy("r").collect()]
    assert order == ["afdc", "ntad", "overture", "osm", "zzz"]


def test_footprint_prior_floors_the_lot_area_by_the_stall_area(spark):
    df = spark.createDataFrame(
        [("truck", 1000.0), ("car", 1000.0), ("truck", 69.0)], "class string, lot_area_m2 double"
    )
    got = [r.v for r in df.selectExpr(f"{engines.prior_value_sql()} AS v").collect()]
    assert got == [14, 40, 0]


def test_utm_area_sql_has_one_branch_for_each_zone():
    sql = engines.utm_area_sql("g", "lon", {16, 15, 17})
    assert [int(m) for m in re.findall(r"st_transform\(g, (\d+)\)", sql)] == [32615, 32616, 32617]
    assert "WHEN 16 THEN" in sql and "floor((lon + 180) / 6) + 1" in sql
