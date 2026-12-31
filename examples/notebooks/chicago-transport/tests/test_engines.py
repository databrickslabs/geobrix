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
    assert "to_tsvector('poi_cfg', p.search_text)" in sql and "to_tsvector('poi_cfg', %(txt)s)" in sql
    assert f"1.0 / ({engines.RRF_K} + rank)" in sql
    assert "ST_DWithin" in sql and "3000" in sql and "LIMIT 10" in sql
    assert named_params(sql) <= set(engines.PARAMS)


def test_postgres_hybrid_is_the_same_query_without_the_keyword_ranking():
    sql = engines.postgres_hybrid_sql(k=5)
    assert "bm25" not in sql and "<@>" not in sql
    assert sql.count("RANK() OVER") == 2 and "similarity(" in sql and "LIMIT 5" in sql
    assert "rrf_score" in sql and named_params(sql) <= set(engines.PARAMS)


def cte_names(sql):
    return re.findall(r"(?:WITH|,)\s*(\w+) AS (?:NOT MATERIALIZED |MATERIALIZED )?\(", sql)


def test_each_ranking_reads_the_table_itself_so_its_index_can_serve_the_order():
    """The block is not a CTE shared by the rankings: a CTE used more than once is computed once, whole, and the
    vector sort over it cannot use the table's index. Each ranking carries the block's filters in its own WHERE."""
    for sql, legs in ((engines.lakebase_search_sql(by_id=True), 3), (engines.postgres_hybrid_sql(by_id=True), 2)):
        assert "blk" not in sql
        assert sql.count("ST_DWithin") == legs and sql.count("p.provider <> ") == legs
        assert cte_names(sql) == ["q"]  # the one-row query record; the block is no CTE
    vec = engines.lakebase_search_sql(by_id=True)
    assert "ORDER BY p.emb <=> (SELECT emb FROM q)::vector LIMIT" in vec  # the ordered scan sits on the base table


def test_a_keyword_ranking_on_a_derived_table_reads_the_tsvector_column():
    sql = engines.lakebase_search_sql(keyword_table="chicago_serve.poi_search", by_id=True)
    assert "FROM chicago_serve.poi_search p" in sql and "p.search_tsv <@> to_bm25query" in sql
    assert "to_tsvector('poi_cfg', p.search_text) <@>" not in sql
    assert sql.count("ST_DWithin") == 3  # the derived table carries the block's columns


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


UNITS = [("fuel", "atp"), ("fuel", "osm"), ("rest_area", "osm")]


def test_approx_nearest_asks_one_call_for_each_family_and_target_provider():
    sql = engines.approx_nearest_sql(UNITS, k=10, overfetch=2000, radius_m=3000)
    assert sql.count("APPROX NEAREST 2000 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)") == len(UNITS)
    assert "WHERE category_family = 'fuel' AND provider <> 'atp'" in sql  # the queries: same family, other providers
    assert "WHERE category_family = 'fuel' AND provider = 'atp'" in sql  # the targets: one family, one provider
    assert "WHERE category_family = 'rest_area' AND provider = 'osm'" in sql
    assert "d_m <= 3000" in sql and "rank <= 10" in sql
    assert "q_provider" not in sql  # no post-filter on family or provider: the targets are already that block


def test_approx_nearest_never_lets_the_query_record_take_a_slot_of_its_own_overfetch():
    sql = engines.approx_nearest_sql([("fuel", "atp")], overfetch=100)
    assert "provider <> 'atp'" in sql and "provider = 'atp'" in sql  # a record is never among the targets of its query


def test_approx_nearest_quotes_the_names_it_is_given():
    sql = engines.approx_nearest_sql([("o'brien", "x")])
    assert "'o''brien'" in sql
    with pytest.raises(ValueError):
        engines.approx_nearest_sql([])


def test_approx_units_are_the_families_and_providers_of_the_table():
    assert engines.approx_units_sql("poi_serve") == (
        "SELECT DISTINCT category_family, provider FROM poi_serve ORDER BY category_family, provider"
    )


def test_exact_cosine_is_the_same_block_ranked_by_cosine_with_no_index():
    sql = engines.exact_cosine_sql(k=10, radius_m=3000)
    assert "APPROX" not in sql and "vector_cosine_similarity(q.emb, d.emb)" in sql
    assert "d.category_family = q.category_family AND d.provider <> q.provider" in sql
    assert "d_m <= 3000" in sql and "rank <= 10" in sql


def test_the_approximate_and_the_exact_nearest_are_bare_joins_of_all_the_table():
    ann, exact = engines.ann_nearest_sql(100, "t", "q"), engines.exact_nearest_sql(100, "t", "q")
    assert (
        "FROM q q INNER JOIN t d" in ann
        and "APPROX NEAREST 100 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)" in ann
    )
    assert "WHERE" not in ann and "LIMIT" not in ann  # nothing filters it: a vector index on t can be read
    assert "CROSS JOIN t d" in exact and "rn <= 100" in exact and "APPROX" not in exact


def scored(rows):
    return pd.DataFrame(rows, columns=["qid", "cid", "s"])


def test_an_approximate_top_that_returns_every_exact_id_overlaps_fully():
    exact = scored([(1, 10, 0.9), (1, 11, 0.8), (1, 12, 0.7)])
    r = engines.ann_overlap(scored([(1, 12, 0.7), (1, 10, 0.9), (1, 11, 0.8)]), exact, n=3)
    assert r == {"n_queries": 1, "overlap_ids": 1.0, "overlap_ties": 1.0}


def test_a_result_that_ties_the_exact_nth_counts_by_score_and_not_by_id():
    exact = scored(
        [(1, 10, 0.9), (1, 11, 0.8), (1, 12, 0.8)]
    )  # 11 and 12 share a score: either can take the third place
    r = engines.ann_overlap(scored([(1, 10, 0.9), (1, 11, 0.8), (1, 13, 0.8)]), exact, n=3)
    assert r["overlap_ids"] == pytest.approx(2 / 3) and r["overlap_ties"] == 1.0


def test_a_result_below_the_exact_nth_is_a_miss_by_score_too():
    exact = scored([(1, 10, 0.9), (1, 11, 0.8)])
    r = engines.ann_overlap(scored([(1, 10, 0.9), (1, 99, 0.5)]), exact, n=2)
    assert r["overlap_ids"] == 0.5 and r["overlap_ties"] == 0.5


def test_the_overlap_averages_over_the_queries_and_counts_one_the_approximate_search_missed_as_zero():
    exact = scored([(1, 10, 0.9), (1, 11, 0.8), (2, 20, 0.9), (2, 21, 0.8)])
    approx = scored([(1, 10, 0.9), (1, 11, 0.8)])  # nothing for query 2
    r = engines.ann_overlap(approx, exact, n=2)
    assert r["n_queries"] == 2 and r["overlap_ids"] == 0.5 and r["overlap_ties"] == 0.5


def test_the_unrestricted_join_cuts_to_the_block_after_the_nearest_are_taken():
    sql = engines.approx_nearest_global_sql(k=10, overfetch=100, radius_m=3000)
    assert "APPROX NEAREST 100 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)" in sql
    assert "q_provider <> c_provider AND q_family = c_family AND d_m <= 3000" in sql and "rank <= 10" in sql


# ---- the Delta vector index ---------------------------------------------------------------------------------------

DESCRIBE_EXTENDED = [
    ("poi_id", "bigint", ""),
    ("emb", "array<float>", ""),
    ("", "", ""),
    ("# Detailed Table Information", "", ""),
    ("Table", "poi_serve", ""),
    ("", "", ""),
    ("# Indexes", "", ""),
    (
        "table_c7cf16bc-1254_vector_index_cosine_similarity_emb",
        "geospatial_catalog.chicago_transport.`table_c7cf16bc-1254_vector_index_cosine_similarity_emb`",
        "VECTOR; scoring metric: cosine_similarity; columns: [emb]",
    ),
]


def describe_index(staleness="0", version="0", size="140.9 MiB"):
    return [
        ("Created At", "2026-12-30 18:06:42 UTC"),
        ("Name", "table_c7cf16bc-1254_vector_index_cosine_similarity_emb"),
        ("Latest table version indexed", version),
        ("Columns", "emb"),
        ("Size", size),
        ("Last Refreshed", "2026-12-30 18:06:36 UTC"),
        ("Staleness Percentage", staleness),
        ("Scoring Metric", "cosine_similarity"),
    ]


def test_the_statement_that_enables_the_vector_index_names_the_column_and_the_function_the_query_uses():
    assert engines.enable_vector_index_sql("poi_serve") == (
        "ALTER TABLE poi_serve ALTER COLUMN emb ENABLE VECTOR OPTIMIZATION USING vector_cosine_similarity"
    )
    assert "ALTER COLUMN vec ENABLE" in engines.enable_vector_index_sql("t", column="vec")


def test_the_indexed_join_has_the_bare_indexed_table_on_its_right_and_cuts_to_the_block_after_a_limit():
    sql = engines.approx_nearest_indexed_sql(k=10, overfetch=2000, radius_m=3000)
    join = sql.index("INNER JOIN poi_serve d")
    assert sql[join:].startswith("INNER JOIN poi_serve d\n")  # the table itself, no subquery and no filter on the right
    assert "APPROX NEAREST 2000 BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)" in sql
    barrier = sql.index("LIMIT 1000000000")
    assert sql.index("APPROX NEAREST") < barrier  # the limit closes the join's query block ...
    cut = sql.index("q_provider <> c_provider AND q_family = c_family AND d_m <= 3000")
    assert barrier < cut  # ... so the family, provider and radius filters are applied after it, outside the join
    assert "WHERE" not in sql[:barrier]  # nothing filters the join's own block
    assert "rank <= 10" in sql and "ORDER BY score DESC, cand_id" in sql


def test_the_indexed_join_uses_the_function_of_the_index_and_the_given_tables():
    sql = engines.approx_nearest_indexed_sql(table="serve_t", queries="qv")
    assert "FROM qv q INNER JOIN serve_t d" in sql and sql.count("vector_cosine_similarity") == 2


def test_the_index_name_is_read_from_the_indexes_of_the_table():
    name, ident = engines.vector_index_name(DESCRIBE_EXTENDED, "emb")
    assert name == "table_c7cf16bc-1254_vector_index_cosine_similarity_emb"
    assert ident == "geospatial_catalog.chicago_transport.`table_c7cf16bc-1254_vector_index_cosine_similarity_emb`"


def test_a_table_with_no_index_or_an_index_on_another_column_has_no_index_name():
    assert engines.vector_index_name(DESCRIBE_EXTENDED[:6], "emb") is None
    assert engines.vector_index_name(DESCRIBE_EXTENDED, "other") is None
    assert engines.vector_index_name([], "emb") is None


def test_an_index_with_no_staleness_is_built_and_reports_its_size():
    s = engines.index_state(describe_index())
    assert s["state"] == "built" and s["staleness_pct"] == 0.0 and s["size"] == "140.9 MiB" and s["built_once"] is True


def test_an_index_with_staleness_is_stale_and_one_never_built_says_so():
    s = engines.index_state(describe_index(staleness="4.249"))
    assert s["state"] == "stale" and s["staleness_pct"] == pytest.approx(4.249) and s["built_once"] is True
    fresh = engines.index_state(describe_index(staleness="100", version="-1", size="0.0 B"))
    assert fresh["state"] == "stale" and fresh["built_once"] is False and fresh["staleness_pct"] == 100.0


def test_no_rows_is_an_absent_index():
    assert engines.index_state(None)["state"] == "absent"
    assert engines.index_state([])["state"] == "absent"


def test_the_plan_names_the_index_table_when_the_join_reads_it():
    assert engines.plan_uses_vector_index(
        "PhotonScan __databricks_internal_index_table_abc_vector_index_cosine_similarity_emb_1"
    )
    assert not engines.plan_uses_vector_index(
        "PhotonFusedNearestByPartial\nPhotonScan geospatial_catalog.chicago_transport.poi_serve"
    )


def test_a_run_is_called_indexed_only_when_the_plan_reads_the_index():
    built, stale = engines.index_state(describe_index()), engines.index_state(describe_index(staleness="4.2"))
    building = engines.index_state(describe_index(staleness="100", version="-1", size="0.0 B"))
    assert engines.index_use(built, True)[0] is True and engines.index_use(built, True)[1] == "indexed"
    assert engines.index_use(stale, True)[0] is True and "stale" in engines.index_use(stale, True)[1]
    used, why = engines.index_use(building, False)
    assert used is False and why.startswith("no index") and "still building" in why
    assert engines.index_use(engines.index_state(None), False) == (
        False,
        "no index: none on the table, so an exact scan",
    )
    used, why = engines.index_use(built, False)
    assert used is False and "plan does not read it" in why  # built, but the join did not use it: still not indexed


class FakeSql:
    """`sql(text) -> rows` over a table that may or may not have the index; records every statement."""

    def __init__(self, indexed=False, state=None):
        self.indexed, self.state, self.log = indexed, state or describe_index(), []

    def __call__(self, text):
        self.log.append(text)
        if text.startswith("DESCRIBE EXTENDED"):
            return DESCRIBE_EXTENDED if self.indexed else DESCRIBE_EXTENDED[:6]
        if text.startswith("ALTER TABLE"):
            self.indexed = True
            return []
        if text.startswith("DESCRIBE INDEX"):
            if not self.indexed:
                raise RuntimeError("INDEX_NOT_FOUND_IN_SCHEMA")
            return self.state
        raise AssertionError(text)


def test_enabling_the_index_is_done_once_and_a_second_call_only_reads_its_state():
    sql = FakeSql(indexed=False, state=describe_index(staleness="100", version="-1", size="0.0 B"))
    first = engines.ensure_vector_index(sql, "poi_serve")
    assert first["enabled_now"] is True and first["state"] == "stale"
    assert sum(t.startswith("ALTER TABLE") for t in sql.log) == 1
    second = engines.ensure_vector_index(sql, "poi_serve")
    assert second["enabled_now"] is False and sum(t.startswith("ALTER TABLE") for t in sql.log) == 1


def test_the_state_of_a_table_without_the_index_is_absent_and_asks_nothing_of_the_index():
    sql = FakeSql(indexed=False)
    s = engines.vector_index_state(sql, "poi_serve")
    assert s["state"] == "absent" and not any(t.startswith("DESCRIBE INDEX") for t in sql.log)


def failing_describe_index(sql):
    def sql_fail(t):
        if t.startswith("DESCRIBE INDEX"):
            raise RuntimeError("TEMPORARILY_UNAVAILABLE")
        return sql(t)

    return sql_fail


def test_an_index_the_table_lists_but_whose_describe_fails_is_unreadable_not_absent():
    sql = FakeSql(indexed=True)
    assert engines.vector_index_state(failing_describe_index(sql), "poi_serve")["state"] == "unreadable"


def test_a_flaky_describe_never_makes_the_notebook_enable_the_index_again():
    sql = FakeSql(indexed=True)
    got = engines.ensure_vector_index(failing_describe_index(sql), "poi_serve")
    assert got["state"] == "unreadable" and got["enabled_now"] is False
    assert not any(t.startswith("ALTER TABLE") for t in sql.log)


def test_a_plan_that_reads_an_index_whose_state_could_not_be_read_is_still_indexed_and_says_so():
    for state in (engines.index_state(None), {"state": "unreadable", "staleness_pct": None, "built_once": False}):
        used, note = engines.index_use(state, True)
        assert used is True and note == "indexed (its state could not be read)"
    used, note = engines.index_use({"state": "unreadable", "staleness_pct": None, "built_once": False}, False)
    assert (
        used is False
        and note == "no index: its state could not be read and the plan does not read it, so an exact scan"
    )


def test_the_summary_of_an_unreadable_index_does_not_format_a_missing_number():
    assert engines.index_summary({"state": "unreadable", "staleness_pct": None, "size": None, "built_once": False}) == (
        "its state could not be read"
    )


def never_built(text):
    return (
        DESCRIBE_EXTENDED
        if text.startswith("DESCRIBE EXTENDED")
        else describe_index(staleness="100", version="-1", size="0.0 B")
    )


def test_the_wait_for_the_index_is_bounded_and_stops_when_it_is_built():
    states = iter(
        [
            describe_index(staleness="100", version="-1", size="0.0 B"),
            describe_index(staleness="100", version="-1", size="0.0 B"),
            describe_index(),
        ]
    )

    def sql(text):
        return DESCRIBE_EXTENDED if text.startswith("DESCRIBE EXTENDED") else next(states)

    clock = {"t": 0.0}
    waited = engines.wait_for_vector_index(
        sql, "poi_serve", max_wait_s=60, poll_s=10, sleep=lambda s: clock.__setitem__("t", clock["t"] + s)
    )
    assert waited["state"] == "built" and clock["t"] == 20.0
    never = never_built
    clock["t"] = 0.0
    out = engines.wait_for_vector_index(
        never, "poi_serve", max_wait_s=30, poll_s=10, sleep=lambda s: clock.__setitem__("t", clock["t"] + s)
    )
    assert out["state"] == "stale" and clock["t"] == 30.0  # gives up at the bound and returns what it saw


def test_the_index_summary_reads_as_one_log_line():
    assert engines.index_summary(engines.index_state(describe_index())) == "built, 0% stale, 140.9 MiB"
    assert (
        engines.index_summary(engines.index_state(describe_index(staleness="100", version="-1", size="0.0 B")))
        == "not built yet, 100% stale, 0.0 B"
    )
    assert (
        engines.index_summary(engines.index_state(describe_index(staleness="4.249")))
        == "refreshing, 4.249% stale, 140.9 MiB"
    )
    assert engines.index_summary(engines.index_state(None)) == "none on the table"


def test_the_build_is_timed_from_when_the_index_was_enabled_to_the_first_poll_that_finds_it_built():
    states = iter([describe_index(staleness="100", version="-1", size="0.0 B")] * 3 + [describe_index()])
    clock = {"t": 1000.0}

    def sql(text):
        return DESCRIBE_EXTENDED if text.startswith("DESCRIBE EXTENDED") else next(states)

    def sleep(s):
        clock["t"] += s

    took = engines.index_build_seconds(
        sql, "poi_serve", started=1000.0, poll_s=15, clock=lambda: clock["t"], sleep=sleep
    )
    assert took == 45.0  # three polls found it stale, the fourth, 45 s after the start, built


def test_a_build_that_is_not_done_in_time_or_whose_polls_fail_has_no_time():
    clock = {"t": 0.0}
    stale = never_built

    def sleep(s):
        clock["t"] += s

    assert (
        engines.index_build_seconds(stale, started=0.0, max_wait_s=60, poll_s=20, clock=lambda: clock["t"], sleep=sleep)
        is None
    )

    def broken(text):
        raise RuntimeError("warehouse gone")

    assert engines.index_build_seconds(broken, started=0.0, clock=lambda: 0.0, sleep=lambda s: None) is None


def test_the_duplicate_embeddings_are_counted_by_group():
    sql = engines.duplicate_embeddings_sql("poi_serve")
    assert "GROUP BY emb" in sql and "HAVING count(*) > 1" in sql


# ---- AI Search ----------------------------------------------------------------------------------------------------


class FakeIndex:
    def __init__(self):
        self.kwargs = None

    def similarity_search(self, **kwargs):
        self.kwargs = kwargs
        return {
            "manifest": {
                "columns": [
                    {"name": "poi_key"},
                    {"name": "provider"},
                    {"name": "category_family"},
                    {"name": "lon"},
                    {"name": "lat"},
                    {"name": "score"},
                ]
            },
            "result": {
                "row_count": 2,
                "data_array": [["-5000000000000000005", "osm", "fuel", -87.6, 41.9, 0.9], ["6", "overture", "fuel", -87.7, 41.8, 0.5]],
            },
        }


def test_ai_search_query_sends_text_vector_and_the_h3_ring_as_a_hybrid_query():
    idx = FakeIndex()
    hits = engines.ai_search_query(idx, "shell fuel", [0.1, 0.2], ["89a", "89b", "89c"], k=7)
    kw = idx.kwargs
    assert kw["query_type"] == "hybrid" and kw["query_text"] == "shell fuel" and kw["num_results"] == 7
    assert kw["query_vector"] == [0.1, 0.2] and kw["filters"] == {"h3_r8_str": ["89a", "89b", "89c"]}
    assert [h["poi_id"] for h in hits] == [-5000000000000000005, 6] and hits[0]["score"] == 0.9 and "reranker" not in kw


def test_ai_search_query_asks_the_service_for_no_notice_on_each_call():
    """Without it every query prints the service's notice, thousands of lines in a batch run."""
    idx = FakeIndex()
    engines.ai_search_query(idx, "x", [0.0], ["89a"])
    assert idx.kwargs["disable_notice"] is True


def test_ai_search_query_filters_to_the_family_and_leaves_the_query_provider_out():
    idx = FakeIndex()
    engines.ai_search_query(idx, "x", [0.0], ["89a"], family="fuel", provider="osm")
    assert idx.kwargs["filters"] == {"h3_r8_str": ["89a"], "category_family": "fuel", "provider NOT": "osm"}
    assert {"lon", "lat"} <= set(idx.kwargs["columns"])


def test_haversine_is_a_distance_in_metres():
    assert engines.haversine_m(-87.6, 41.9, -87.6, 41.9) == 0.0
    d = engines.haversine_m(-87.6, 41.9, -87.6, 41.927)   # 0.027 degrees of latitude
    assert 2990 < d < 3010


def test_ai_search_ring_sql_is_the_parent_cell_and_its_neighbours_as_strings():
    sql = engines.ai_search_ring_sql("s.h3_r9")
    assert "h3_toparent(s.h3_r9, 8)" in sql and f"h3_kring(h3_toparent(s.h3_r9, 8), {engines.AI_SEARCH_RING_K})" in sql and "h3_h3tostring" in sql


def test_ai_search_ids_are_read_as_exact_integers_from_the_string_key():
    """A BIGINT key comes back from the service as a double and loses digits, so the index keys on a string."""
    hits = engines.ai_search_query(FakeIndex(), "x", [0.0], ["89a"])
    assert hits[0]["poi_id"] == -5000000000000000005 and isinstance(hits[0]["poi_id"], int)


def test_ai_search_vector_only_query_sends_no_text():
    """The service refuses a query that has both a text and a vector unless it is hybrid."""
    idx = FakeIndex()
    engines.ai_search_query(idx, "shell fuel", [0.1], ["89a"], mode="ann")
    kw = idx.kwargs
    assert kw["query_type"] == "ann" and "query_text" not in kw and kw["query_vector"] == [0.1]


def test_ai_search_query_returns_nothing_for_an_empty_result():
    class Empty(FakeIndex):
        def similarity_search(self, **kwargs):
            return {"manifest": {"columns": [{"name": "poi_key"}]}, "result": {"row_count": 0}}

    assert engines.ai_search_query(Empty(), "x", [0.0], ["89a"]) == []


def test_ai_search_reranks_with_the_reranker_of_the_installed_package():
    """The reranker is imported where the package that is installed (databricks-ai-search) keeps it."""
    pytest.importorskip("databricks.ai_search.reranker")
    from databricks.ai_search.reranker import DatabricksReranker

    idx = FakeIndex()
    engines.ai_search_query(idx, "shell fuel", [0.1], ["89a"], k=5, rerank_columns=["search_text"])
    kw = idx.kwargs
    assert isinstance(kw["reranker"], DatabricksReranker) and kw["reranker"].columns_to_rerank == ["search_text"]
    assert "search_text" in kw["columns"]  # the reranker reads the column, so the index must return it


def test_ai_search_source_keys_the_index_on_a_string_with_a_string_cell():
    sql = engines.ai_search_source_sql("poi_serve")
    assert "CAST(poi_id AS STRING) AS poi_key" in sql and "h3_toparent(h3_r9, 8)" in sql and "search_text" in sql and "emb" in sql
    assert "lon" in sql and "lat" in sql
    assert "poi_id," not in sql.replace("CAST(poi_id AS STRING) AS poi_key", "")  # no BIGINT key leaves the table


class NotFound(Exception):
    """Named as the service's own error is: the helper reads the name, so it needs no import."""


class FakeClient:
    """A stand-in for the vector search client: it keeps endpoints and indexes in two sets and logs its calls."""

    def __init__(self, endpoints=(), indexes=()):
        self.endpoints, self.indexes, self.calls = set(endpoints), set(indexes), []
        self.not_ready = 0   # how many queries are refused as "not ready" before one is answered

    def get_endpoint(self, name):
        if name not in self.endpoints:
            raise NotFound(f"[NOT_FOUND] AI Search endpoint {name} not found.")
        return {"name": name}

    def create_endpoint_and_wait(self, name, endpoint_type="STANDARD", **kw):
        self.calls.append(("create_endpoint", name, endpoint_type))
        self.endpoints.add(name)

    deleted_pending = {}
    deleted_gone = ()

    def get_index(self, endpoint_name=None, index_name=None):
        if index_name in self.deleted_pending:
            if self.deleted_pending[index_name] > 0:
                self.deleted_pending[index_name] -= 1
                self.calls.append(("get_index", index_name))
            else:
                self.indexes.discard(index_name)
                self.deleted_gone = tuple(self.deleted_gone) + (index_name,)
                del self.deleted_pending[index_name]
        if index_name not in self.indexes:
            raise NotFound(f"[RESOURCE_DOES_NOT_EXIST] {index_name} does not exist")
        client = self

        class Idx:
            def describe(self_inner):
                return {"status": {"ready": True}}

            def sync(self_inner):
                client.calls.append(("sync", index_name))

            def wait_until_ready(self_inner, **kw):
                client.calls.append(("wait", index_name, kw))

            def similarity_search(self_inner, **kw):
                client.calls.append(("query", kw["num_results"]))
                if client.not_ready:
                    client.not_ready -= 1
                    raise RuntimeError(f"[BAD_REQUEST] Vector index {index_name} is not ready.")
                return {"result": {}}

        return Idx()

    def create_delta_sync_index_and_wait(self, **kw):
        self.calls.append(("create_index", kw))
        self.indexes.add(kw["index_name"])

    lingering = 0   # get_index calls that still find an index after its deletion was asked for

    def delete_index(self, endpoint_name=None, index_name=None):
        self.calls.append(("delete_index", index_name))
        self.deleted_pending = {index_name: self.lingering}

    def delete_endpoint(self, name):
        self.calls.append(("delete_endpoint", name))
        assert not self.indexes, "the endpoint still has an index"
        self.endpoints.discard(name)


ENSURE = dict(source_table="c.s.poi_serve_vs", dim=1024)


def test_ai_search_ensure_makes_the_endpoint_and_the_index_when_both_are_missing():
    client = FakeClient()
    _, out = engines.ai_search_ensure(client, "ep", "c.s.idx", **ENSURE, log=lambda *a: None)
    kinds = [c[0] for c in client.calls if c[0] != "query"]
    assert kinds == ["create_endpoint", "create_index"] and out["endpoint_created"] and out["index_created"]
    kw = client.calls[1][1]
    assert kw["endpoint_name"] == "ep" and kw["primary_key"] == "poi_key" and kw["pipeline_type"] == "TRIGGERED"
    assert kw["embedding_vector_column"] == "emb" and kw["embedding_dimension"] == 1024
    assert kw["columns_to_sync"] == ["poi_key", "provider", "category_family", "h3_r8_str", "lon", "lat", "search_text"]
    assert kw["source_table_name"] == "c.s.poi_serve_vs"


def test_ai_search_ensure_reuses_what_exists_and_makes_nothing():
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    _, out = engines.ai_search_ensure(client, "ep", "c.s.idx", **ENSURE, log=lambda *a: None)
    assert [c[0] for c in client.calls] == ["query"] and not out["endpoint_created"] and not out["index_created"]


def test_ai_search_ensure_refuses_an_index_named_like_its_table():
    """The service answers "must be created via AI Search APIs" for a name that is a table's: say so before any call."""
    client = FakeClient()
    with pytest.raises(ValueError, match="same name"):
        engines.ai_search_ensure(client, "ep", "c.s.poi_serve_vs", source_table="c.s.poi_serve_vs", dim=1024, log=lambda *a: None)
    assert client.calls == []


def test_ai_search_ensure_syncs_a_reused_index_when_asked():
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    engines.ai_search_ensure(client, "ep", "c.s.idx", **ENSURE, resync=True, log=lambda *a: None)
    assert [c[0] for c in client.calls] == ["sync", "wait", "query"]
    assert client.calls[1][2] == {"wait_for_updates": True}   # the default returns before the sync is done


def test_ai_search_ensure_waits_until_the_index_answers_a_query():
    """A new index is online before it serves: the first queries are refused as not ready."""
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    client.not_ready = 2
    engines.ai_search_ensure(client, "ep", "c.s.idx", **ENSURE, log=lambda *a: None, sleep=lambda s: None)
    assert [c[0] for c in client.calls] == ["query", "query", "query"]


def test_ai_search_ensure_gives_up_when_the_index_never_answers():
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    client.not_ready = 10**6
    with pytest.raises(RuntimeError, match="not ready"):
        engines.ai_search_ensure(client, "ep", "c.s.idx", **ENSURE, log=lambda *a: None, sleep=lambda s: None, ready_wait_s=3, poll_s=1)


def test_ai_search_ensure_asks_for_the_endpoint_by_name_and_does_not_mistake_another_not_found_for_a_missing_one():
    class Odd(FakeClient):
        def get_endpoint(self, name):
            raise RuntimeError("the proxy said: route not found")

    with pytest.raises(RuntimeError, match="route not found"):
        engines.ai_search_ensure(Odd(), "ep", "c.s.idx", **ENSURE, log=lambda *a: None)
    assert engines._missing(NotFound("x")) and engines._missing(RuntimeError("[RESOURCE_DOES_NOT_EXIST] gone"))
    assert not engines._missing(RuntimeError("the proxy said: route not found"))


def test_ai_search_ensure_does_not_swallow_other_errors():
    class Broken(FakeClient):
        def get_index(self, endpoint_name=None, index_name=None):
            raise PermissionError("denied")

    with pytest.raises(PermissionError):
        engines.ai_search_ensure(Broken(endpoints={"ep"}), "ep", "c.s.idx", **ENSURE, log=lambda *a: None)


def test_ai_search_delete_removes_only_what_the_notebook_made_and_waits_for_the_index():
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    client.lingering = 2
    done = engines.ai_search_delete(client, "ep", "c.s.idx", {"index", "endpoint"}, log=lambda *a: None, sleep=lambda s: None)
    kinds = [c[0] for c in client.calls]
    assert done == ["index", "endpoint"] and kinds.index("delete_index") < kinds.index("delete_endpoint")
    assert kinds.count("get_index") >= 2   # it looked again while the index was still there


def test_ai_search_delete_leaves_an_endpoint_the_notebook_did_not_make():
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    done = engines.ai_search_delete(client, "ep", "c.s.idx", {"index"}, log=lambda *a: None, sleep=lambda s: None)
    assert done == ["index"] and "delete_endpoint" not in [c[0] for c in client.calls] and "ep" in client.endpoints


def test_ai_search_delete_does_nothing_for_what_it_did_not_make():
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    assert engines.ai_search_delete(client, "ep", "c.s.idx", set(), log=lambda *a: None, sleep=lambda s: None) == []
    assert client.calls == []


def test_ai_search_delete_stops_when_the_index_does_not_go():
    client = FakeClient(endpoints={"ep"}, indexes={"c.s.idx"})
    client.lingering = 10**6
    with pytest.raises(RuntimeError, match="still there"):
        engines.ai_search_delete(client, "ep", "c.s.idx", {"index", "endpoint"}, log=lambda *a: None, sleep=lambda s: None, wait_s=3, poll_s=1)
    assert "delete_endpoint" not in [c[0] for c in client.calls]


def test_ai_search_cleanup_text_names_the_index_and_the_endpoint():
    text = engines.ai_search_cleanup_text("ep", "c.s.idx")
    assert "delete_index" in text and "c.s.idx" in text and "delete_endpoint" in text and "ep" in text


# ---- Lakebase Search setup ----------------------------------------------------------------------------------------


def test_the_search_setup_makes_the_poi_text_configuration_with_its_synonyms_and_stop_words():
    stmts = engines.lakebase_search_setup()
    text = "\n".join(stmts)
    for ext in ("lakebase_vector", "lakebase_text", "lakebase_tokenizer"):
        assert f"CREATE EXTENSION IF NOT EXISTS {ext}" in text
    assert "tokenizer_ext.lakebase_tokenizer_synonyms" in text and "'poi_synonyms'" in text
    assert "('poi_synonyms', 'ctr', 'center')" in text and "('poi_synonyms', 'hwy', 'highway')" in text
    assert "('poi_stop', 'inc')" in text
    assert "CREATE TEXT SEARCH DICTIONARY poi_dict" in text and "Synonyms = 'poi_synonyms'" in text
    assert "CREATE TEXT SEARCH CONFIGURATION poi_cfg" in text and "ALTER MAPPING FOR" in text
    # every statement can run twice: rows are inserted where missing and the objects made only when absent
    assert all("NOT EXISTS" in x or "IF NOT EXISTS" in x for x in stmts if x.startswith(("INSERT", "DO")))
    assert "pg_ts_dict" in text and "pg_ts_config" in text


def test_the_tokenizer_schema_can_be_the_one_the_extension_already_lives_in():
    text = "\n".join(engines.lakebase_search_setup(schema="public"))
    assert "public.lakebase_tokenizer_synonyms" in text and "tokenizer_wholeword" in text


def test_the_synonyms_are_one_word_to_one_word():
    assert all(" " not in a and " " not in b for a, b in engines.POI_SYNONYMS)
    assert len({a for a, _ in engines.POI_SYNONYMS}) == len(engines.POI_SYNONYMS)  # one replacement for a source word


class Rec:
    """A connection that records its statements and raises on those whose text has `bad`."""

    def __init__(self, log, bad=()):
        self.log, self.bad = log, bad

    def execute(self, sql, *a):
        self.log.append(sql)
        if any(b in sql for b in self.bad):
            raise RuntimeError("a lakebase_bm25 index cannot be built on an expression")

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()


def test_the_keyword_index_is_built_on_the_expression_when_that_works():
    log = []
    got = engines.ensure_bm25(lambda: Rec(log), "s.poi_serve", "s.poi_search", "s")
    assert got == {"mode": "expression", "table": None, "index": "s.poi_serve_bm25"}
    assert len(log) == 1 and "USING lakebase_bm25 ((to_tsvector('poi_cfg', search_text)))" in log[0]


def test_a_refused_expression_index_falls_back_to_a_derived_table_with_its_own_index():
    log = []
    notes = []
    got = engines.ensure_bm25(
        lambda: Rec(log, bad=("((to_tsvector",)), "s.poi_serve", "s.poi_search", "s", log=notes.append
    )
    assert got == {"mode": "derived", "table": "s.poi_search", "index": "s.poi_search_bm25"}
    joined = "\n".join(log)
    assert "CREATE TABLE s.poi_search AS" in joined and "to_tsvector('poi_cfg', search_text) AS search_tsv" in joined
    assert "USING lakebase_bm25 (search_tsv)" in joined
    assert "category_family" in joined and "lon" in joined  # the derived table carries the block's columns
    assert any("expression" in n for n in notes)


def test_both_keyword_index_routes_failing_is_an_error_with_a_fix():
    with pytest.raises(RuntimeError, match="Fix:"):
        engines.ensure_bm25(lambda: Rec([], bad=("lakebase_bm25",)), "s.poi_serve", "s.poi_search", "s")


# ---- what an engine's stored candidates were made from ------------------------------------------------------------


def test_the_serve_fingerprint_changes_with_the_records(spark):
    spark.createDataFrame(
        [(1, "osm", "fuel", 1.0, 2.0, "a", "a st", [0.1, 0.2])],
        "poi_id long, provider string, category_family string, lon double, lat double, name_norm string, "
        "search_text string, emb array<float>",
    ).createOrReplaceTempView("serve_a")
    spark.createDataFrame(
        [(1, "osm", "fuel", 1.0, 2.0, "a", "a st", [0.1, 0.3])],
        "poi_id long, provider string, category_family string, lon double, lat double, name_norm string, "
        "search_text string, emb array<float>",
    ).createOrReplaceTempView("serve_b")
    fa = tuple(spark.sql(engines.serve_fingerprint_sql("serve_a")).first())
    assert fa == tuple(spark.sql(engines.serve_fingerprint_sql("serve_a")).first())
    assert fa != tuple(spark.sql(engines.serve_fingerprint_sql("serve_b")).first())


def test_the_engine_fingerprint_follows_the_records_and_the_query():
    a = engines.engine_fingerprint((3, 99), "SELECT 1")
    assert a == engines.engine_fingerprint((3, 99), "SELECT 1")
    assert a != engines.engine_fingerprint((3, 100), "SELECT 1") and a != engines.engine_fingerprint(
        (3, 99), "SELECT 2"
    )


# ---- the judge ----------------------------------------------------------------------------------------------------


def test_judge_sql_asks_for_a_typed_verdict_and_never_raises():
    sql = engines.judge_sql("databricks-claude-haiku-4-5")
    assert "ai_query('databricks-claude-haiku-4-5'" in sql and "failOnError => false" in sql
    assert "responseFormat =>" in sql and "errorMessage" in sql
    schema = json.loads(engines.JUDGE_SCHEMA)["json_schema"]["schema"]
    assert set(schema["properties"]) == {"match", "confidence", "reason"}
    assert schema["properties"]["match"] == {"type": "boolean"}
    assert "'" not in engines.JUDGE_SCHEMA  # it sits inside a SQL string literal


def test_the_judge_samples_at_temperature_zero():
    sql = engines.judge_sql("databricks-claude-haiku-4-5")
    assert "modelParameters => named_struct('temperature', 0.0)" in sql
    assert engines.JUDGE_VERSION in engines.judge_version()


PAIRS = [
    ("1|2", "a one", "b one", 10.4, 0.61),
    ("1|3", "a two", "b two", 20.0, 0.50),
    ("4|5", "a three", "b three", 5.0, 0.70),
    ("6|7", "a four", "b four", 1.0, 0.65),
]
CACHE_SCHEMA = (
    "pair_key string, input_hash bigint, endpoint string, prompt_version string, match boolean, confidence double, "
    "reason string, error string"
)


def judge_frames(spark, cache_rows):
    spark.createDataFrame(
        PAIRS, "pair_key string, a_text string, b_text string, d_m double, score double"
    ).createOrReplaceTempView("judge_pairs")
    spark.sql(engines.judge_inputs_sql("judge_pairs")).createOrReplaceTempView("judge_inputs")
    spark.createDataFrame(cache_rows, CACHE_SCHEMA).createOrReplaceTempView("verdict_cache")


def hash_of(spark, key):
    return spark.sql(f"SELECT input_hash FROM judge_inputs WHERE pair_key = '{key}'").first()[0]


def test_only_pairs_with_no_verdict_in_the_cache_are_sent_to_the_judge(spark):
    judge_frames(spark, [])
    ver = engines.judge_version()
    ep = "e"
    judge_frames(
        spark,
        [
            ("1|2", hash_of(spark, "1|2"), ep, ver, True, 0.9, "same", None),  # cached: reused
            ("1|3", hash_of(spark, "1|3"), ep, ver, None, None, None, "timeout"),  # a failed call: asked again
            ("4|5", hash_of(spark, "4|5") + 1, ep, ver, True, 0.9, "same", None),  # the texts changed: asked again
            ("6|7", hash_of(spark, "6|7"), "other", ver, True, 0.9, "same", None),  # another endpoint: asked again
        ],
    )
    todo = engines.judge_todo_sql("judge_inputs", "verdict_cache", ep)
    assert sorted(r.pair_key for r in spark.sql(todo).collect()) == ["1|3", "4|5", "6|7"]
    judge_frames(spark, [(k, hash_of(spark, k), ep, ver, True, 0.9, "same", None) for k, *_ in PAIRS])
    assert spark.sql(engines.judge_todo_sql("judge_inputs", "verdict_cache", ep)).count() == 0


def test_a_new_prompt_version_asks_every_pair_again(spark):
    judge_frames(spark, [])
    judge_frames(spark, [(k, hash_of(spark, k), "e", "an-older-version", True, 0.9, "x", None) for k, *_ in PAIRS])
    assert spark.sql(engines.judge_todo_sql("judge_inputs", "verdict_cache", "e")).count() == len(PAIRS)


def test_the_verdicts_of_this_run_are_the_cached_ones_for_the_current_pairs(spark):
    judge_frames(spark, [])
    ver = engines.judge_version()
    rows = [(k, hash_of(spark, k), "e", ver, k != "1|3", 0.9, "r", None) for k, *_ in PAIRS[:3]]
    rows.append(("9|9", 7, "e", ver, True, 0.9, "not a pair of this run", None))
    judge_frames(spark, rows)
    got = {
        r.pair_key: r.match for r in spark.sql(engines.judge_cached_sql("judge_inputs", "verdict_cache", "e")).collect()
    }
    assert got == {"1|2": True, "1|3": False, "4|5": True}


def test_the_hash_follows_the_prompt_and_nothing_else(spark):
    judge_frames(spark, [])
    h = hash_of(spark, "1|2")
    spark.createDataFrame(
        [("1|2", "a one", "b one", 10.4, 0.612), ("1|3", "a two", "b two", 20.0, 0.51)],
        "pair_key string, a_text string, b_text string, d_m double, score double",
    ).createOrReplaceTempView("judge_pairs2")
    h2 = {r.pair_key: r.input_hash for r in spark.sql(engines.judge_inputs_sql("judge_pairs2")).collect()}
    assert h2["1|2"] == h  # a score that rounds to the same two places is the same prompt
    assert h2["1|3"] != hash_of(spark, "1|3")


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


# ---- the fixed sample, the judge's decisions, what they changed ----------------------------------------------------


def test_the_fixed_sample_is_every_mod_th_record_and_the_records_of_the_held_out_pairs():
    ids = list(range(-100, 100))
    got = engines.fixed_sample(ids, [7, 13, 5000], 45)
    assert got == sorted({-90, -45, 0, 45, 90, 7, 13})  # 5000 is not a record, so it is not asked for
    assert got == engines.fixed_sample(reversed(ids), {13, 7}, 45)  # the same sample whatever the order of the inputs


def verdict_frame(rows):
    return pd.DataFrame(rows, columns=["pair_key", "purpose", "match", "confidence", "error"])


def test_the_judge_lifts_what_was_below_and_drops_what_was_above_when_it_is_sure():
    v = verdict_frame(
        [
            ("g1", "grey", True, 0.9, None),  # lifted
            ("b1", "band", True, 0.7, None),  # lifted: exactly as sure as asked
            ("g2", "grey", True, 0.6, None),  # not sure enough
            ("g3", "grey", False, 0.95, None),  # below and different: stays below, nothing to do
            ("a1", "above", False, 0.9, None),  # dropped
            ("a2", "above", False, 0.5, None),  # not sure enough to drop
            ("a3", "above", True, 0.99, None),  # above and the same place: stays
            ("h1", "heldout", True, 0.99, None),  # judged to measure the judge, decides nothing
            ("h2", "heldout", False, 0.99, None),
            ("e1", "grey", True, 0.99, "timeout"),  # a failed call decides nothing
            ("n1", "above", None, 0.99, None),  # no verdict
        ]
    )
    lifted, dropped = engines.judge_decisions(v, 0.7)
    assert lifted == {"g1", "b1"} and dropped == {"a1"}


def test_the_lift_report_counts_what_the_judge_changed_and_what_of_that_is_held_out():
    before = {"p1", "p2", "p3", "h_stay", "h_drop"}
    after = {"p1", "p2", "p3", "h_stay", "x_lift", "h_lift", "x_promoted"}
    r = engines.lift_report(
        before,
        after,
        by_judge={"x_lift", "h_lift"},
        rejected={"h_drop", "not_a_link"},
        held={"h_stay", "h_drop", "h_lift", "h_far"},
        reach={"h_drop", "h_lift", "x_lift", "p9"},
    )
    assert r == {
        "lifted": 3,  # x_lift, h_lift, x_promoted
        "dropped": 1,  # h_drop
        "by_judge": 2,
        "rejected_links": 1,  # h_drop was a link, not_a_link was not
        "promoted": 1,  # x_promoted became a link without a verdict of its own
        "held_in_reach": 2,  # h_drop, h_lift
        "held_lifted": 1,
        "held_dropped": 1,
    }


def test_nothing_in_reach_means_the_judge_cannot_move_the_held_out_f1():
    r = engines.lift_report({"a", "b"}, {"a", "b", "c"}, {"c"}, set(), {"a", "b"}, {"c", "d"})
    assert r["held_in_reach"] == 0 and r["held_lifted"] == 0 and r["held_dropped"] == 0 and r["lifted"] == 1


def test_the_judge_costs_what_its_calls_cost_at_the_measured_rate():
    assert engines.judge_cost_s(0.1, 1200) == pytest.approx(120.0)
    assert engines.judge_cost_s(0.1, 0) == 0.0  # a run that asks nothing is charged nothing at this rate


def test_the_plan_line_names_no_generated_key_and_no_partition():
    plan = [
        "Limit  (cost=1.00..2.00 rows=10 width=8)",
        '  ->  Index Scan using "__db_tmp_poi_serve-pk-9f3" on poi_serve_partition_23687 p  (cost=0.4..5 rows=1)',
        "        ->  CTE Scan on q  (cost=0.0..0.1 rows=1)",
        "  ->  Subquery Scan on x  (cost=0.0..0.1 rows=1)",
        "  ->  Bitmap Heap Scan on partition_23687 p2  (cost=0.0..0.1 rows=1)",
        "  ->  Index Scan using partition_23687_st_setsrid_idx on poi_serve_partition_23687 p4  (cost=0.0..0.1 rows=1)",
        "  ->  Parallel Seq Scan on poi_serve p3  (cost=0.0..0.1 rows=1)",
    ]
    out = engines.plan_scan_nodes(plan)
    assert (
        "__db_tmp" not in out
        and "23687" not in out
        and "partition" not in out
        and "CTE" not in out
        and "Subquery" not in out
    )
    assert "Index Scan using st_setsrid_idx on the table p4" in out
    assert (
        "the primary key index" in out
        and "Parallel Seq Scan on poi_serve" in out
        and "Bitmap Heap Scan on the table" in out
    )


def test_a_later_hybrid_run_can_drop_the_index_that_lakebase_search_adds():
    add = [d for d in engines.serve_indexes("chicago_serve.poi_serve", vector_index="lakebase_ann", spatial=False)]
    name = re.search(r"INDEX IF NOT EXISTS (\w+) ON", add[0]).group(1)
    assert engines.lakebase_ann_drop_ddl("chicago_serve.poi_serve") == f"DROP INDEX IF EXISTS chicago_serve.{name}"
