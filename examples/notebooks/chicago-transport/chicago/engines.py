"""The search engines of the series, as SQL builders and small helpers.

Every engine answers one question for a query record: which records of another provider, in the same family, within
`RADIUS_M`, are the ten most likely to be the same place? The engines retrieve and rank; the rule of the brute-force
notebook (`chicago.resolve`) decides. The same inputs go to each engine: the `poi_serve` table (one row per record with
its name key, search text and 1,024-dimension embedding), the same family and provider filter, the same radius and k.

* `lakebase_search_sql`: Lakebase Search, one Postgres query: a PostGIS block, BM25 keyword rank, vector rank
  (`lakebase_ann`), trigram similarity and reciprocal rank fusion (written and tested against fakes; it needs the
  project setting that is off here, see its docstring), with `lakebase_search_setup` and `ensure_bm25` for the
  extensions, the text search configuration and the keyword index.
* `postgres_hybrid_sql`: the same query on the stock extensions: PostGIS, pgvector and `pg_trgm` (no BM25).
* `pgvector_sql`: pgvector alone, with an HNSW index, on a Lakebase branch.
* `approx_nearest_sql`: SQL only, `APPROX NEAREST ... BY SIMILARITY` with the targets narrowed to the block's family and
  provider, cut to the radius after (without a vector index this is an exact scan).
* `approx_nearest_indexed_sql`: the same join over the whole table, in the one shape that reads the Delta vector index
  (`enable_vector_index_sql`, `vector_index_state`, `index_use`): overfetch, then the block's filters after.
* `ai_search_query`, `ai_search_ensure`, `ai_search_source_sql`: AI Search through the SDK (a hybrid query with a block filter,
  optionally reranked; the endpoint and the Delta Sync index made when missing; the table the index syncs from).
* `judge_sql`: the language-model judge for the pairs either side of the threshold, at temperature 0, with its verdicts
  kept by pair (`judge_todo_sql`, `judge_cached_sql`).
* `fixed_sample`, `judge_decisions`, `lift_report`, `judge_cost_s`, `plan_scan_nodes`: the sample every engine is
  compared on, what the judge decided, what its verdicts changed, what it costs and the readable form of a plan.
* `site_point_sql`, `prior_value_sql`, `utm_area_sql`: the resolved site's point, and its footprint prior.
"""

import hashlib
import math
import re
import time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

K = 10  # candidates per query
RADIUS_M = 3000  # the block: same family, another provider, at most this far (the exhaustive search of the baseline)
RRF_K = 60  # the constant of reciprocal rank fusion: score = sum of 1 / (RRF_K + rank)
POOL = 40  # candidates each ranking contributes to the fusion
STALL_AREA_M2 = {"truck": 70.0, "car": 25.0}  # the footprint prior: lot area divided by this

# ---- poi_serve ---------------------------------------------------------------------------------------------------

SERVE_COLUMNS = (
    "poi_id, provider, category_family, name, name_norm, brand_norm, address_norm, house_number, lon, lat, "
    "wkb, 4326 AS srid, h3_r9, search_text, emb"
)


def poi_serve_sql(std="poi_std"):
    """SELECT for the Delta table every engine reads: `poi_std` with the columns an engine needs.

    A synced table cannot gain columns, and a Postgres table has no geometry type that syncs, so the point travels as
    WKB bytes (SRID in `srid`) and the embedding as an array that the sync turns into a `vector(1024)`.
    """
    return f"SELECT {SERVE_COLUMNS} FROM {std}"


# ---- Postgres queries --------------------------------------------------------------------------------------------

# The named parameters of a Postgres query: fam (family), prov (the query's provider), lon, lat, r (radius, m), vec
# (the query's embedding as text), nm (its name key) and txt (its search text). With `by_id` the query record is read
# from the table by `%(id)s` and no other parameter is sent: the record is already served.
PARAMS = ("fam", "prov", "lon", "lat", "r", "vec", "nm", "txt", "id")

LAKEBASE_SEARCH_SETTINGS = ("SET lakebase_ann.prefilter TO on", "SET lakebase_bm25.prefilter = on")
PGVECTOR_SETTINGS = ("SET hnsw.iterative_scan = strict_order", "SET hnsw.ef_search = 100")

_COLS = {
    "fam": "category_family",
    "prov": "provider",
    "lon": "lon",
    "lat": "lat",
    "vec": "emb",
    "nm": "name_norm",
    "txt": "search_text",
}


def _refs(by_id):
    """How a query refers to its record: a named parameter, or a scalar subquery on the one-row CTE `q`."""
    if by_id:
        return {k: f"(SELECT {c} FROM q)" for k, c in _COLS.items()}
    return {k: f"%({k})s" for k in _COLS}


def _q_cte(table, by_id):
    return f"WITH q AS (SELECT * FROM {table} WHERE poi_id = %(id)s)\n" if by_id else ""


def _block(r, radius_m, alias="p"):
    """The block's filters on the table `alias`: the family, another provider, within `radius_m` (PostGIS)."""
    return f"""{alias}.category_family = {r['fam']} AND {alias}.provider <> {r['prov']}
      AND ST_DWithin(ST_SetSRID(ST_MakePoint({alias}.lon, {alias}.lat), 4326)::geography,
                     ST_SetSRID(ST_MakePoint({r['lon']}, {r['lat']}), 4326)::geography, {radius_m})"""


TEXT_CONFIG = "poi_cfg"  # the text search configuration of the keyword ranking (see `lakebase_search_setup`)


def hybrid_sql(
    k=K,
    radius_m=RADIUS_M,
    table="serve.poi_serve",
    bm25_index=None,
    keyword_table=None,
    by_id=False,
):
    """One query for a record: a vector ranking, a trigram ranking, optionally a BM25 ranking, and RRF.

    Each ranking reads the table itself, with the block's filters (family, another provider, within the radius) in its
    own WHERE, and keeps its best `POOL` records and their rank; the fused score of a record is the sum over the
    rankings of 1 / (`RRF_K` + rank). The block is not a CTE the rankings share: a CTE that is read more than once is
    computed once and whole, and the sort by vector distance over it could not use the table's index. The query
    returns `poi_id`, the raw scores (`name_cos`, `name_trgm`, `bm25` with a BM25 index) and `rrf_score`, the best
    `k` first.

    With `bm25_index` (a `lakebase_bm25` index on the expression `to_tsvector('poi_cfg', search_text)` of `table`) the
    keyword ranking joins the fusion; with `keyword_table` too it reads the `search_tsv` column of that derived table,
    which carries the block's columns, instead of the expression.
    """
    r = _refs(by_id)
    nulls = "NULL::double precision"

    def leg(sel, rank_by, inner):
        return f"SELECT poi_id, {sel}, RANK() OVER (ORDER BY {rank_by}) AS rank\n  FROM ({inner}) x"

    legs = [
        leg(
            f"1 - cos_dist AS name_cos, {nulls} AS name_trgm" + (f", {nulls} AS bm25" if bm25_index else ""),
            "cos_dist",
            f"SELECT p.poi_id, p.emb <=> {r['vec']}::vector AS cos_dist FROM {table} p\n  WHERE {_block(r, radius_m)}\n"
            f"  ORDER BY p.emb <=> {r['vec']}::vector LIMIT {POOL}",
        ),
        leg(
            f"{nulls} AS name_cos, trgm AS name_trgm" + (f", {nulls} AS bm25" if bm25_index else ""),
            "trgm DESC",
            f"SELECT p.poi_id, similarity(p.name_norm, {r['nm']}) AS trgm FROM {table} p\n"
            f"  WHERE {_block(r, radius_m)}\n"
            f"  ORDER BY p.name_norm <-> {r['nm']} LIMIT {POOL}",
        ),
    ]
    cols = ["max(name_cos) AS name_cos", "max(name_trgm) AS name_trgm"]
    if bm25_index:
        tbl, tsv = (
            (keyword_table, "p.search_tsv")
            if keyword_table
            else (table, f"to_tsvector('{TEXT_CONFIG}', p.search_text)")
        )
        score = f"{tsv} <@> to_bm25query(to_tsvector('{TEXT_CONFIG}', {r['txt']}), '{bm25_index}')"
        legs.append(
            leg(
                f"{nulls} AS name_cos, {nulls} AS name_trgm, bm25",
                "bm25",
                f"SELECT p.poi_id, {score} AS bm25 FROM {tbl} p\n  WHERE {_block(r, radius_m)}\n"
                f"  ORDER BY {score} LIMIT {POOL}",
            )
        )
        cols.append("max(bm25) AS bm25")
    union = "\nUNION ALL\n".join(legs)
    return f"""{_q_cte(table, by_id)}SELECT poi_id, {', '.join(cols)},
       sum(1.0 / ({RRF_K} + rank)) AS rrf_score
FROM (
{union}
) u
GROUP BY poi_id
ORDER BY rrf_score DESC, poi_id
LIMIT {k}"""


def lakebase_search_sql(
    k=K,
    radius_m=RADIUS_M,
    table="serve.poi_serve",
    bm25_index="serve.poi_serve_bm25",
    keyword_table=None,
    by_id=False,
):
    """Lakebase Search: PostGIS block, BM25 `<@>`, vector (`lakebase_ann`), `pg_trgm` similarity and RRF in one query.

    Not yet run against a project with Lakebase Search on (the setting is off where the series was built): the shape
    is tested against fakes, and the live checks that remain are that the BM25 index is accepted (`ensure_bm25`
    says which route it took), that the planner uses the base table's indexes for each ranking, and the recall.

    The BM25 index is on the expression `to_tsvector('poi_cfg', search_text)` of the synced table, or, when Lakebase
    refuses an index on an expression, on the `search_tsv` column of a derived table (`keyword_table`, see
    `ensure_bm25`). Run `LAKEBASE_SEARCH_SETTINGS` first so both indexes filter inside the index.
    """
    return hybrid_sql(k, radius_m, table, bm25_index=bm25_index, keyword_table=keyword_table, by_id=by_id)


def postgres_hybrid_sql(k=K, radius_m=RADIUS_M, table="serve.poi_serve", by_id=False):
    """The same query on the stock extensions: PostGIS, pgvector distance and `pg_trgm`, fused by RRF (no BM25)."""
    return hybrid_sql(k, radius_m, table, by_id=by_id)


def pgvector_sql(k=K, radius_m=RADIUS_M, table="serve.poi_serve", by_id=False):
    """pgvector alone: the `k` nearest by cosine distance among the rows that pass the block's filters.

    The filters sit in the same statement as the ordering, so the HNSW index serves the order and the filters cut
    its output. Run `PGVECTOR_SETTINGS` first: with `hnsw.iterative_scan` the index keeps scanning until `k` rows pass.
    """
    r = _refs(by_id)
    return f"""{_q_cte(table, by_id)}SELECT p.poi_id, 1 - (p.emb <=> {r['vec']}::vector) AS name_cos
FROM {table} p
WHERE p.category_family = {r['fam']} AND p.provider <> {r['prov']}
  AND ST_DWithin(ST_SetSRID(ST_MakePoint(p.lon, p.lat), 4326)::geography,
                 ST_SetSRID(ST_MakePoint({r['lon']}, {r['lat']}), 4326)::geography, {radius_m})
ORDER BY p.emb <=> {r['vec']}::vector
LIMIT {k}"""


def serve_indexes(table="serve.poi_serve", vector_index="hnsw", spatial=True):
    """DDL of the indexes a Postgres engine uses on the synced table.

    `vector_index` is `hnsw` (pgvector, m = 16, ef_construction = 64), `lakebase_ann` or None. `spatial` adds the
    family b-tree, PostGIS and trigram indexes; without it a branch holds the vector index alone.
    """
    ddl = []
    if spatial:
        ddl += [
            f"CREATE INDEX IF NOT EXISTS poi_family_btree ON {table} (category_family, provider)",
            f"CREATE INDEX IF NOT EXISTS poi_geog_gist ON {table} "
            f"USING gist ((ST_SetSRID(ST_MakePoint(lon, lat), 4326)::geography))",
            f"CREATE INDEX IF NOT EXISTS poi_trgm_gist ON {table} USING gist (name_norm gist_trgm_ops)",
        ]
    if vector_index == "hnsw":
        ddl.append(
            f"CREATE INDEX IF NOT EXISTS poi_emb_hnsw ON {table} USING hnsw (emb vector_cosine_ops) "
            f"WITH (m = 16, ef_construction = 64)"
        )
    elif vector_index == "lakebase_ann":
        ddl.append(f"CREATE INDEX IF NOT EXISTS poi_emb_ann ON {table} USING lakebase_ann (emb vector_cosine_ops)")
    return ddl


def lakebase_ann_drop_ddl(table="serve.poi_serve"):
    """DDL that removes the `lakebase_ann` index that `serve_indexes(vector_index="lakebase_ann")` makes.

    `postgres_hybrid` is measured on the stock extensions. Once Lakebase Search is on, its engine adds `lakebase_ann` to
    the production table, where the planner could use it for the vector ranking of `postgres_hybrid`; running this first
    keeps a later run of `postgres_hybrid` comparable with the first.
    """
    schema = table.split(".")[0] if "." in table else "public"
    return f"DROP INDEX IF EXISTS {schema}.poi_emb_ann"


def bm25_index_ddl(table="serve.poi_serve", name="poi_serve_bm25", tsv=None):
    """The BM25 index on an expression of the synced table (a synced table cannot gain a `tsvector` column)."""
    tsv = tsv or f"to_tsvector('{TEXT_CONFIG}', search_text)"
    return f"CREATE INDEX IF NOT EXISTS {name.split('.')[-1]} ON {table} USING lakebase_bm25 (({tsv})) WITH (b = 0.3)"


def bm25_derived_ddl(table="serve.poi_serve", search_table="serve.poi_search", name="poi_search_bm25"):
    """DDL of the derived table for a keyword index that Lakebase will not build on an expression.

    `search_table` holds, for each record of `table`, the `search_tsv` column and the columns of the block (family,
    provider, point), so the keyword ranking filters the block on it. It is a plain table, so it must be built again
    after a sync that changes `table`.
    """
    return [
        f"DROP TABLE IF EXISTS {search_table}",
        f"CREATE TABLE {search_table} AS SELECT poi_id, provider, category_family, lon, lat, "
        f"to_tsvector('{TEXT_CONFIG}', search_text) AS search_tsv FROM {table}",
        f"ALTER TABLE {search_table} ADD PRIMARY KEY (poi_id)",
        f"CREATE INDEX IF NOT EXISTS {name.split('.')[-1]}_family ON {search_table} (category_family, provider)",
        f"CREATE INDEX IF NOT EXISTS {name.split('.')[-1]}_geog ON {search_table} "
        f"USING gist ((ST_SetSRID(ST_MakePoint(lon, lat), 4326)::geography))",
        f"CREATE INDEX IF NOT EXISTS {name.split('.')[-1]} ON {search_table} USING lakebase_bm25 (search_tsv) "
        f"WITH (b = 0.3)",
    ]


def ensure_bm25(connect, table, search_table, schema, name="poi_serve_bm25", log=print):
    """Build the keyword index on the expression of `table`; if Lakebase refuses, on a derived table.

    `connect()` opens a connection (used as a context manager; one per attempt, so a failed statement leaves no
    aborted transaction behind). Returns `{"mode": "expression" | "derived", "table": None | the derived table,
    "index": the schema-qualified index}`, the arguments of `lakebase_search_sql`.
    """
    try:
        with connect() as conn:
            conn.execute(bm25_index_ddl(table, name))
        return {"mode": "expression", "table": None, "index": f"{schema}.{name}"}
    except Exception as exc:  # noqa: BLE001 - any refusal sends the index to the derived table
        first = str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__
        log(f"... the keyword index on the expression was refused ({first}); building it on a derived table")
    d_name = search_table.split(".")[-1] + "_bm25"
    try:
        with connect() as conn:
            for ddl in bm25_derived_ddl(table, search_table, d_name):
                conn.execute(ddl)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(
            f"the keyword index could not be built on the expression or on a derived table ({exc}). Fix: check that "
            "Lakebase Search is turned on for the project and that the extension lakebase_text is installed."
        ) from exc
    return {"mode": "derived", "table": search_table, "index": f"{schema}.{d_name}"}


# the text search configuration of the keyword ranking: abbreviations of street and place words and the brand
# abbreviation of the truck-stop chain, each replaced by one word (a source word has one replacement)
POI_SYNONYMS = (
    ("ctr", "center"),
    ("centre", "center"),
    ("trvl", "travel"),
    ("ta", "travelcenters"),
    ("pkwy", "parkway"),
    ("hwy", "highway"),
    ("blvd", "boulevard"),
    ("ave", "avenue"),
    ("st", "street"),
    ("rd", "road"),
    ("dr", "drive"),
)
POI_STOPWORDS = ("inc", "llc", "the")


def lakebase_search_setup(schema="tokenizer_ext", synonyms=POI_SYNONYMS, stopwords=POI_STOPWORDS):
    """Statements that make the extensions and the text search configuration `poi_cfg` of Lakebase Search.

    The configuration is the whole-word tokenizer of `lakebase_tokenizer` with lower-casing, accent stripping, the
    English stemmer, the stop words and the synonym set above. Every statement can run twice. `schema` is where the
    extension `lakebase_tokenizer` is (or will be) installed.
    """

    def rows(name, pairs):
        return ", ".join("(" + ", ".join(f"'{x}'" for x in (name, *p)) + ")" for p in pairs)

    syn = f"{schema}.lakebase_tokenizer_synonyms"
    stop = f"{schema}.lakebase_tokenizer_stopwords"
    return [
        "CREATE EXTENSION IF NOT EXISTS lakebase_vector CASCADE",
        "CREATE EXTENSION IF NOT EXISTS lakebase_text",
        f"CREATE SCHEMA IF NOT EXISTS {schema}",
        f"CREATE EXTENSION IF NOT EXISTS lakebase_tokenizer WITH SCHEMA {schema}",
        f"INSERT INTO {syn} (name, word, synonym) SELECT v.name, v.word, v.synonym FROM (VALUES "
        f"{rows('poi_synonyms', synonyms)}) AS v(name, word, synonym) "
        f"WHERE NOT EXISTS (SELECT 1 FROM {syn} t WHERE t.name = v.name AND t.word = v.word)",
        f"INSERT INTO {stop} (name, word) SELECT v.name, v.word "
        f"FROM (VALUES {rows('poi_stop', [(w,) for w in stopwords])}) "
        f"AS v(name, word) WHERE NOT EXISTS (SELECT 1 FROM {stop} t WHERE t.name = v.name AND t.word = v.word)",
        "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_ts_dict WHERE dictname = 'poi_dict') THEN "
        f"CREATE TEXT SEARCH DICTIONARY poi_dict (TEMPLATE = {schema}.tokenizer_wholeword, Lowercase = 'true', "
        "StripAccents = 'true', Stemmer = 'english', Stopwords = 'poi_stop', Synonyms = 'poi_synonyms'); "
        "END IF; END $$",
        f"DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_ts_config WHERE cfgname = '{TEXT_CONFIG}') THEN "
        f"CREATE TEXT SEARCH CONFIGURATION {TEXT_CONFIG} (COPY = pg_catalog.simple); "
        f"ALTER TEXT SEARCH CONFIGURATION {TEXT_CONFIG} ALTER MAPPING FOR asciiword, word, numword, hword_numpart, "
        "hword_part, hword_asciipart WITH poi_dict; END IF; END $$",
    ]


def query_params(row):
    """The named parameters of a Postgres query for one query record (a dict with the `poi_serve` columns)."""
    vec = row["emb"]
    return {
        "fam": row["category_family"],
        "prov": row["provider"],
        "lon": float(row["lon"]),
        "lat": float(row["lat"]),
        "vec": "[" + ",".join(f"{float(x):.6f}" for x in vec) + "]",
        "nm": row["name_norm"] or "",
        "txt": row["search_text"] or "",
    }


def run_queries(connect, sql, params, settings=(), threads=8):
    """Run `sql` once per parameter dict, on `threads` connections. Returns `[(rows, ms)]` in the order of `params`.

    `connect()` opens a connection (a psycopg one); each thread opens its own, applies `settings`, and times every
    query with a wall clock (milliseconds, the round trip the notebook sees). A failed query stops the run.
    """
    chunks = [list(range(i, len(params), threads)) for i in range(threads)]
    out = [None] * len(params)

    def work(idx):
        conn = connect()
        try:
            cur = conn.cursor()
            for s in settings:
                cur.execute(s)
            for i in idx:
                t0 = time.perf_counter()
                cur.execute(sql, params[i])
                rows = cur.fetchall()
                out[i] = (rows, (time.perf_counter() - t0) * 1000.0)
        finally:
            conn.close()

    with ThreadPoolExecutor(max_workers=threads) as ex:
        for f in [ex.submit(work, c) for c in chunks if c]:
            f.result()
    return out


def latency_stats(ms):
    """`{"p50": ..., "p95": ..., "n": ...}` of a list of latencies (nearest-rank percentiles)."""
    s = sorted(ms)
    if not s:
        return {"p50": float("nan"), "p95": float("nan"), "n": 0}

    def pct(p):
        return s[min(len(s) - 1, max(0, math.ceil(p / 100 * len(s)) - 1))]

    return {"p50": pct(50), "p95": pct(95), "n": len(s)}


# ---- recall ------------------------------------------------------------------------------------------------------


def recall_at_k(cands_pdf, oracle_pdf, k=K):
    """Recall at `k` of an engine's candidates against the exact top-`k`, one row per query that has an exact answer.

    Both frames have `query_id`, `cand_id` and `rank` (1 is best). A query's recall is the share of its `k` exact
    candidates (the oracle's ranks 1 to `k`) that are among the engine's first `k`. A query the oracle has no candidate
    for is not in the result. Returns `query_id`, `n_oracle`, `hits`, `recall`.
    """
    o = oracle_pdf[oracle_pdf["rank"] <= k][["query_id", "cand_id"]].drop_duplicates()
    c = cands_pdf[cands_pdf["rank"] <= k][["query_id", "cand_id"]].drop_duplicates().assign(hit=1)
    j = o.merge(c, on=["query_id", "cand_id"], how="left")
    out = j.groupby("query_id").agg(n_oracle=("cand_id", "size"), hits=("hit", "sum")).reset_index()
    out["hits"] = out["hits"].astype(int)
    out["recall"] = out["hits"] / out["n_oracle"]
    return out


# ---- AI Search ---------------------------------------------------------------

AI_SEARCH_COLUMNS = ["poi_key", "provider", "category_family", "h3_r8_str", "lon", "lat", "search_text"]
AI_SEARCH_RING_K = 5  # the resolution 8 cells around a query's own that cover the block: 3 km plus the size of two cells


def ai_search_source_sql(table="poi_serve"):
    """SELECT for the table the AI Search index syncs from: `table` with a STRING key and a STRING cell.

    The service returns a number as a double, which loses digits of a 64-bit id, so the key and the H3 cell of the
    index are strings. The cell is the resolution 8 parent of the record's cell (`h3_r8_str`): the block of 3 km is
    `ai_search_ring_sql` cells wide. The longitude and latitude (doubles, exact enough) let the notebook cut the hits
    to the radius. The embedding is the one every engine reads, so the index adds no embedding call of its own.
    """
    return (
        "SELECT CAST(poi_id AS STRING) AS poi_key, provider, category_family, "
        "h3_h3tostring(h3_toparent(h3_r9, 8)) AS h3_r8_str, lon, lat, search_text, emb "
        f"FROM {table}"
    )


def ai_search_ring_sql(cell_col="h3_r9"):
    """The expression for the filter of a query: its resolution 8 cell and the cells around it, as strings."""
    return f"transform(h3_kring(h3_toparent({cell_col}, 8), {AI_SEARCH_RING_K}), c -> h3_h3tostring(c))"


def haversine_m(lon1, lat1, lon2, lat2):
    """The distance in metres between two longitude/latitude points (the sphere of 6,371,008.8 m)."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371008.8 * math.asin(min(1.0, math.sqrt(a)))


def ai_search_query(index, text, vector, h3_ring, family=None, provider=None, k=K, rerank_columns=None, mode="hybrid"):
    """One query of an AI Search index: keyword text plus vector, filtered to the block.

    `index` is the index object from the SDK's `get_index`. `h3_ring` is a list of resolution 8 cell strings (the
    query's cell and the cells around it). `family` keeps one category family and `provider` leaves one provider out,
    as the block of every engine does. `mode="ann"` sends the vector alone (the service takes a text only in a hybrid
    query). With `rerank_columns` the reranker reorders the hits on those columns. Returns a list of dicts, the best
    first: `poi_id` (the record's id as an integer, read from the string key), the other columns and `score`.
    """
    kwargs = {}
    columns = ["poi_key", "provider", "category_family", "lon", "lat"]
    if rerank_columns:
        from databricks.ai_search.reranker import DatabricksReranker

        kwargs["reranker"] = DatabricksReranker(columns_to_rerank=list(rerank_columns))
        columns += [c for c in rerank_columns if c not in columns]  # the reranker reads these columns of the hits
    if mode == "hybrid":
        kwargs["query_text"] = text
    filters = {"h3_r8_str": [str(c) for c in h3_ring]}
    if family is not None:
        filters["category_family"] = family
    if provider is not None:
        filters["provider NOT"] = provider
    res = index.similarity_search(
        query_vector=[float(x) for x in vector],
        columns=columns,
        filters=filters,
        num_results=int(k),
        query_type=mode,
        disable_notice=True,
        **kwargs,
    )
    cols = [c["name"] for c in res["manifest"]["columns"]]
    rows = res.get("result", {}).get("data_array", [])
    out = [dict(zip(cols, r)) for r in rows]
    for h in out:
        h["poi_id"] = int(h["poi_key"])
    return out


def _missing(exc):
    """Whether an error of the vector search client says the endpoint or index does not exist.

    Read by the name of the error class (`NotFound`) and by the service's own codes, so a message that only contains
    the words "not found" is not taken for a missing resource."""
    text = str(exc)
    return type(exc).__name__ in ("NotFound", "ResourceDoesNotExist") or "RESOURCE_DOES_NOT_EXIST" in text or text.startswith("[NOT_FOUND]")


def ai_search_ensure(client, endpoint, index_name, source_table, dim=1024, resync=False, log=print, sleep=time.sleep, ready_wait_s=600, poll_s=10):
    """Make the AI Search endpoint and the Delta Sync index when they are missing; reuse them when they are there.

    `source_table` is the table of `ai_search_source_sql` with its change data feed on. The endpoint is STANDARD. The
    index is TRIGGERED (it syncs when asked, so a table that does not change costs nothing) and takes the embedding as
    it is (`emb`, `dim` dimensions). With `resync` a reused index syncs the table's changes and waits for them. A new
    index is online before it serves, so the last step asks it for one hit until it answers (for at most `ready_wait_s`).
    Returns the index and `{endpoint_created, index_created, endpoint_s, index_s}` (seconds waited for each).
    """
    if index_name == source_table:
        raise ValueError(f"the index and its source table have the same name, {index_name}. Fix: name the index differently (AI_SEARCH_INDEX).")
    out = {"endpoint_created": False, "index_created": False, "endpoint_s": 0.0, "index_s": 0.0}
    try:
        client.get_endpoint(endpoint)   # asked by name: a list of endpoints comes in pages, and a miss on the first would create a second
        log(f"... AI Search endpoint {endpoint}: reused")
    except Exception as exc:  # noqa: BLE001 - only "does not exist" means "make it"
        if not _missing(exc):
            raise
        t0 = time.time()
        log(f"... AI Search endpoint {endpoint}: creating (STANDARD)")
        client.create_endpoint_and_wait(name=endpoint, endpoint_type="STANDARD")
        out.update(endpoint_created=True, endpoint_s=time.time() - t0)
    try:
        index = client.get_index(endpoint_name=endpoint, index_name=index_name)
        index.describe()
        log(f"... AI Search index {index_name}: reused")
        if resync:
            index.sync()
            index.wait_until_ready(wait_for_updates=True)
    except Exception as exc:  # noqa: BLE001 - only "does not exist" means "make it"
        if not _missing(exc):
            raise
        t0 = time.time()
        log(f"... AI Search index {index_name}: creating (Delta Sync on {source_table}; the first index of an endpoint waits for its compute)")
        client.create_delta_sync_index_and_wait(
            endpoint_name=endpoint,
            index_name=index_name,
            primary_key="poi_key",
            source_table_name=source_table,
            pipeline_type="TRIGGERED",
            embedding_dimension=int(dim),
            embedding_vector_column="emb",
            columns_to_sync=list(AI_SEARCH_COLUMNS),
        )
        out.update(index_created=True, index_s=time.time() - t0)
        index = client.get_index(endpoint_name=endpoint, index_name=index_name)
    t0, waited = time.time(), 0
    while True:
        try:
            index.similarity_search(query_vector=[0.0] * int(dim), columns=["poi_key"], num_results=1, query_type="ann", disable_notice=True)
            break
        except Exception as exc:  # noqa: BLE001 - only "not ready" means "wait"
            if "not ready" not in str(exc).lower() or waited >= ready_wait_s:
                raise
            sleep(poll_s)
            waited += poll_s
    out["index_s"] += time.time() - t0 if out["index_created"] else 0.0
    return index, out


def ai_search_delete(client, endpoint, index_name, made, log=print, sleep=time.sleep, wait_s=600, poll_s=10):
    """Delete what this notebook made, and nothing else: `made` is the set of "index" and "endpoint" it recorded.

    The index goes first and the call waits until the service no longer finds it, because an endpoint that still holds
    an index cannot be deleted. The endpoint goes only when `made` holds it. Returns what was deleted, in order.
    """
    done = []
    if "index" in made:
        client.delete_index(endpoint_name=endpoint, index_name=index_name)
        waited = 0
        while True:
            try:
                client.get_index(endpoint_name=endpoint, index_name=index_name)
            except Exception as exc:  # noqa: BLE001 - "does not exist" means it is gone
                if not _missing(exc):
                    raise
                break
            if waited >= wait_s:
                raise RuntimeError(f"the index {index_name} is still there {waited} s after it was deleted. Fix: look at it in Catalog Explorer, then run this cell again.")
            sleep(poll_s)
            waited += poll_s
        log(f"... deleted the index {index_name}")
        done.append("index")
    if "endpoint" in made:
        client.delete_endpoint(endpoint)
        log(f"... deleted the endpoint {endpoint}")
        done.append("endpoint")
    return done


def ai_search_cleanup_text(endpoint, index_name):
    """The instruction that removes what the AI Search engine made: the index, then the endpoint it lived on."""
    return (
        "AI Search bills while its endpoint exists. To delete the index and the endpoint by hand, delete the index and then the endpoint:\n"
        "    from databricks.ai_search.client import VectorSearchClient\n"
        "    c = VectorSearchClient()\n"
        f"    c.delete_index(endpoint_name={endpoint!r}, index_name={index_name!r})   # delete_index\n"
        f"    c.delete_endpoint({endpoint!r})   # delete_endpoint\n"
        "or in Catalog Explorer delete the index, then the endpoint under Compute > AI Search."
    )


# ---- SQL only ----------------------------------------------------------------------------------------------------


def _lit(x):
    return "'" + str(x).replace("'", "''") + "'"


def approx_units_sql(table="poi_serve"):
    """The families and providers of `table`: one `APPROX NEAREST` call is made for each (the targets of the call)."""
    return f"SELECT DISTINCT category_family, provider FROM {table} ORDER BY category_family, provider"


def approx_nearest_sql(units, k=K, overfetch=2000, radius_m=RADIUS_M, table="poi_serve", queries="poi_query"):
    """`APPROX NEAREST ... BY SIMILARITY`: each query record's `overfetch` nearest by cosine, in the block's family.

    `units` is a list of `(family, provider)`: one join for each, whose targets are the records of that family from
    that provider and whose queries are the records of that family from every other provider. The join takes no
    other filter, so the targets are narrowed to the block's family and provider before the nearest are taken (a
    query record is never among its own targets, so it takes no slot of the overfetch), and the radius is applied
    after; the best `k` of what is left are the candidates (a query may get fewer). `queries` is a view with the
    `poi_serve` columns.
    """
    if not units:
        raise ValueError("units is empty. Fix: pass the (family, provider) pairs of poi_serve (`approx_units_sql`).")
    calls = [
        f"""  SELECT q.poi_id AS query_id, d.poi_id AS cand_id, vector_cosine_similarity(q.emb, d.emb) AS score,
         st_distancesphere(st_point(q.lon, q.lat, 4326), st_point(d.lon, d.lat, 4326)) AS d_m
  FROM (SELECT * FROM {queries} WHERE category_family = {_lit(f)} AND provider <> {_lit(p)}) q
  INNER JOIN (SELECT * FROM {table} WHERE category_family = {_lit(f)} AND provider = {_lit(p)}) d
       APPROX NEAREST {int(overfetch)} BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)"""
        for f, p in units
    ]
    union = "\n  UNION ALL\n".join(calls)
    return f"""SELECT query_id, cand_id, rank, score
FROM (SELECT query_id, cand_id, score, row_number() OVER (PARTITION BY query_id ORDER BY score DESC, cand_id) AS rank
      FROM (
{union}
      ) c
      WHERE d_m <= {radius_m})
WHERE rank <= {k}"""


def approx_nearest_global_sql(k=K, overfetch=100, radius_m=RADIUS_M, table="poi_serve", queries="poi_query"):
    """The join with no restriction: each query record's `overfetch` nearest in all of `table`, then the family, the
    other provider and the radius cut them to the block. Kept to measure what the restriction of `approx_nearest_sql`
    buys: the nearest of a whole table are mostly of other families and far away, so little is left after the cut."""
    return f"""WITH c AS (
  SELECT q.poi_id AS query_id, d.poi_id AS cand_id, vector_cosine_similarity(q.emb, d.emb) AS score,
         q.provider AS q_provider, d.provider AS c_provider,
         q.category_family AS q_family, d.category_family AS c_family,
         st_distancesphere(st_point(q.lon, q.lat, 4326), st_point(d.lon, d.lat, 4326)) AS d_m
  FROM {queries} q INNER JOIN {table} d
       APPROX NEAREST {int(overfetch)} BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)
)
SELECT query_id, cand_id, rank, score
FROM (SELECT query_id, cand_id, score, row_number() OVER (PARTITION BY query_id ORDER BY score DESC, cand_id) AS rank
      FROM c WHERE q_provider <> c_provider AND q_family = c_family AND d_m <= {radius_m})
WHERE rank <= {k}"""


def exact_cosine_sql(k=K, radius_m=RADIUS_M, table="poi_serve", queries="poi_query"):
    """The block's exact `k` nearest by cosine, no index: the best an ordering by cosine can do (the ceiling of any
    engine that ranks by the vector alone). `queries` is a view with the `poi_serve` columns."""
    return f"""SELECT query_id, cand_id, rank, score
FROM (SELECT query_id, cand_id, score, row_number() OVER (PARTITION BY query_id ORDER BY score DESC, cand_id) AS rank
      FROM (SELECT q.poi_id AS query_id, d.poi_id AS cand_id, vector_cosine_similarity(q.emb, d.emb) AS score,
                   st_distancesphere(st_point(q.lon, q.lat, 4326), st_point(d.lon, d.lat, 4326)) AS d_m
            FROM {queries} q JOIN {table} d
              ON d.category_family = q.category_family AND d.provider <> q.provider) c
      WHERE d_m <= {radius_m})
WHERE rank <= {k}"""


def ann_nearest_sql(n=100, table="poi_serve", queries="poi_query"):
    """What `APPROX NEAREST n` returns, with nothing filtered: the `n` nearest of all of `table` to each query record
    (the record itself included), as `qid`, `cid` and `s`, the cosine similarity. A bare join, so a vector index on
    `table` is read when there is one."""
    return f"""SELECT q.poi_id AS qid, d.poi_id AS cid, vector_cosine_similarity(q.emb, d.emb) AS s
FROM {queries} q INNER JOIN {table} d
     APPROX NEAREST {int(n)} BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)"""


def exact_nearest_sql(n=100, table="poi_serve", queries="poi_query"):
    """The exact `n` nearest of all of `table` to each query record by cosine (ties by id), as `qid`, `cid` and `s`."""
    return f"""SELECT qid, cid, s FROM (
  SELECT q.poi_id AS qid, d.poi_id AS cid, vector_cosine_similarity(q.emb, d.emb) AS s,
         row_number() OVER (PARTITION BY q.poi_id ORDER BY vector_cosine_similarity(q.emb, d.emb) DESC, d.poi_id) AS rn
  FROM {queries} q CROSS JOIN {table} d) WHERE rn <= {int(n)}"""


def ann_overlap(approx, exact, n=100, tol=1e-6):
    """How far an approximate top `n` is from the exact one (frames of `qid`, `cid`, `s`, one query's rows each):
    `overlap_ids` is the share of the exact `n` ids that the approximate rows include, `overlap_ties` the share of the
    `n` that score at least as high as the exact `n`-th (records with one embedding share a score, so their order at
    the cut is arbitrary and the ids differ without the search being wrong). Without a vector index the search is an
    exact scan, so `overlap_ties` is 1 and `overlap_ids` is below it by the ties alone; with the index the gap between
    the two shares is the index's error."""
    cut = exact.groupby("qid")["s"].min().rename("s_n")
    by_id = exact.merge(approx[["qid", "cid"]], on=["qid", "cid"]).groupby("qid").size()
    kept = approx.join(cut, on="qid")
    by_tie = kept[kept["s"] >= kept["s_n"] - tol].groupby("qid").size().clip(upper=n)
    nq = len(cut)
    return {
        "n_queries": nq,
        "overlap_ids": float(by_id.reindex(cut.index, fill_value=0).sum()) / (nq * n),
        "overlap_ties": float(by_tie.reindex(cut.index, fill_value=0).sum()) / (nq * n),
    }


def duplicate_embeddings_sql(table="poi_serve"):
    """The records that share an embedding with another record: `n_records` of them in `n_groups` groups."""
    return (
        f"SELECT coalesce(sum(n), 0) AS n_records, count(*) AS n_groups "
        f"FROM (SELECT count(*) AS n FROM {table} GROUP BY emb HAVING count(*) > 1)"
    )


# ---- the Delta vector index --------------------------------------------------------------------------------------
# `ALTER TABLE ... ENABLE VECTOR OPTIMIZATION` (a preview: SQL Vector Index Optimization) makes Predictive
# Optimization build and keep a vector index on a column; `APPROX NEAREST` uses it when the indexed table is the right
# side of the join and nothing filters that query block. No endpoint is made.

INDEX_JOIN_LIMIT = (
    1_000_000_000  # a LIMIT no query reaches: it closes the join's query block so the filters stay outside
)


def enable_vector_index_sql(table="poi_serve", column="emb", metric="vector_cosine_similarity"):
    """The statement that makes Predictive Optimization build a vector index on `table.column` (`ensure_vector_index`
    sends it only when the table has no index). `metric` is the function a query must also name, or the index is not used.
    """
    return f"ALTER TABLE {table} ALTER COLUMN {column} ENABLE VECTOR OPTIMIZATION USING {metric}"


def approx_nearest_indexed_sql(k=K, overfetch=2000, radius_m=RADIUS_M, table="poi_serve", queries="poi_query"):
    """`APPROX NEAREST` the way the vector index is used: one join of every query record with the whole indexed
    `table` (no filter on the right, so the index can be read), the `overfetch` nearest of the table for each record,
    then the block's filters (another provider, the same family, the radius) outside the join and the best `k` of what is
    left. A `LIMIT` closes the join's query block: without it the filters are pushed into the join and the plan falls
    back to a scan of the table. The nearest of a whole table are mostly of other families and far away, so a query
    may get fewer than `k` candidates and recall falls with the overfetch; `queries` is a view with the `poi_serve`
    columns."""
    return f"""SELECT query_id, cand_id, rank, score
FROM (SELECT query_id, cand_id, score, row_number() OVER (PARTITION BY query_id ORDER BY score DESC, cand_id) AS rank
      FROM (SELECT * FROM (
              SELECT q.poi_id AS query_id, d.poi_id AS cand_id, vector_cosine_similarity(q.emb, d.emb) AS score,
                     q.provider AS q_provider, d.provider AS c_provider,
                     q.category_family AS q_family, d.category_family AS c_family,
                     st_distancesphere(st_point(q.lon, q.lat, 4326), st_point(d.lon, d.lat, 4326)) AS d_m
              FROM {queries} q INNER JOIN {table} d
                   APPROX NEAREST {int(overfetch)} BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)
              LIMIT {INDEX_JOIN_LIMIT})
            WHERE q_provider <> c_provider AND q_family = c_family AND d_m <= {radius_m}))
WHERE rank <= {k}"""


def vector_index_name(rows, column="emb"):
    """`(name, qualified name)` of the vector index on `column` from the rows of `DESCRIBE EXTENDED <table>` (its
    `# Indexes` section), or None. `DESCRIBE INDEX` needs the qualified, quoted name: the generated one has hyphens."""
    in_section = False
    for r in rows or []:
        first = str(r[0] or "")
        if first.startswith("# "):
            in_section = first.strip() == "# Indexes"
            continue
        if in_section and first and str(r[2] or "").startswith("VECTOR") and f"[{column}]" in str(r[2]):
            return first, str(r[1])
    return None


def _absent(state="absent"):
    return {"state": state, "staleness_pct": None, "size": None, "version": None, "built_once": False, "name": None}


def index_state(rows):
    """The state of a vector index from the rows `(property, value)` of `DESCRIBE INDEX`: `absent` (no rows),
    `built` (staleness 0) or `stale` (the table has changed since, or the first build has not finished: staleness
    100 and version -1; `built_once` tells the two apart). `vector_index_state` adds `unreadable`: the table lists an
    index and `DESCRIBE INDEX` gives nothing. The rows carry no build time (`Last Refreshed` is the time of
    the table version indexed, not of the build): `index_build_seconds` times it."""
    if not rows:
        return _absent()
    props = {str(r[0]): str(r[1]) for r in rows}
    staleness = float(props.get("Staleness Percentage", "100"))
    version = int(props.get("Latest table version indexed", "-1"))
    return {
        "state": "built" if staleness == 0 else "stale",
        "staleness_pct": staleness,
        "size": props.get("Size"),
        "version": version,
        "built_once": version >= 0,
        "name": props.get("Name"),
    }


def vector_index_state(sql, table="poi_serve", column="emb"):
    """The state of the vector index on `table.column` (see `index_state`); `sql(text)` returns the rows of a statement."""
    found = vector_index_name(sql(f"DESCRIBE EXTENDED {table}"), column)
    if found is None:
        return _absent()
    try:
        state = index_state(sql(f"DESCRIBE INDEX {found[1]}"))
    except Exception:  # the table lists the index, but its description is not readable now
        state = _absent("unreadable")
    if state["state"] == "absent":  # no rows for an index the table lists
        state = _absent("unreadable")
    state["name"] = state["name"] or found[0]
    return state


def ensure_vector_index(sql, table="poi_serve", column="emb"):
    """The state of the vector index on `table.column`, enabling it first when the table has none: the state, with
    `enabled_now`. It enables only when the table lists no index: an index whose description cannot be read (state
    `unreadable`) is not enabled again."""
    state = vector_index_state(sql, table, column)
    if state["state"] != "absent":
        return {**state, "enabled_now": False}
    sql(enable_vector_index_sql(table, column))
    return {**vector_index_state(sql, table, column), "enabled_now": True}


def wait_for_vector_index(sql, table="poi_serve", max_wait_s=180, poll_s=15, column="emb", sleep=time.sleep):
    """The state of the index once it is built, or after `max_wait_s` seconds of polling every `poll_s`: it returns
    what it saw last, so a caller says when the index was not ready. An absent index is not waited for; a stale or
    unreadable one is."""
    state, waited = vector_index_state(sql, table, column), 0
    while state["state"] in ("stale", "unreadable") and waited < max_wait_s:
        sleep(poll_s)
        waited += poll_s
        state = vector_index_state(sql, table, column)
    return state


def index_summary(state):
    """One line for a printed log: the state, the staleness and the size of the index."""
    if state["state"] == "absent":
        return "none on the table"
    if state["state"] == "unreadable":
        return "its state could not be read"
    if state["state"] == "built":
        return f"built, {state['staleness_pct']:g}% stale, {state['size']}"
    return f"{'refreshing' if state['built_once'] else 'not built yet'}, {state['staleness_pct']:g}% stale, {state['size']}"


def index_build_seconds(
    sql, table="poi_serve", started=None, max_wait_s=3600, poll_s=15, column="emb", clock=time.time, sleep=time.sleep
):
    """Seconds from `started` (a `clock()` reading, the moment the index was enabled) to the first poll that finds it
    built, to within `poll_s`; None when it is not built within `max_wait_s` or the polls fail. It blocks, so a
    notebook runs it in a thread while the later sections run."""
    started = clock() if started is None else started
    try:
        while clock() - started < max_wait_s:
            if vector_index_state(sql, table, column)["state"] == "built":
                return clock() - started
            sleep(poll_s)
    except Exception:
        return None
    return None


def plan_uses_vector_index(plan_text):
    """True when a plan (`EXPLAIN FORMATTED` text) scans the internal table of a vector index."""
    return "__databricks_internal_index_table" in str(plan_text)


def index_use(state, plan_uses):
    """`(used, note)`: whether a run read the vector index, and how to say so. The plan decides, not the table: a
    built index that the join does not read is not an indexed run, and an index that is still building is not read."""
    if plan_uses:
        if state["state"] == "built":
            return True, "indexed"
        if state["staleness_pct"] is None:  # absent or unreadable: the plan read an index whose state is not known
            return True, "indexed (its state could not be read)"
        return True, f"indexed, stale ({state['staleness_pct']:g}%)"
    if state["state"] == "absent":
        why = "none on the table"
    elif state["state"] == "unreadable":
        why = "its state could not be read and the plan does not read it"
    elif not state["built_once"]:
        why = f"still building (staleness {state['staleness_pct']:g}%)"
    else:
        why = "the plan does not read it"
    return False, f"no index: {why}, so an exact scan"


# ---- the judge ---------------------------------------------------------------------------------------------------

JUDGE_SCHEMA = (
    '{"type": "json_schema", "json_schema": {"name": "verdict", "schema": {"type": "object", "properties": '
    '{"match": {"type": "boolean"}, "confidence": {"type": "number"}, "reason": {"type": "string"}}, '
    '"required": ["match", "confidence", "reason"]}, "strict": true}}'
)
JUDGE_VERSION = "v2"  # change it with the prompt or the schema: every cached verdict of another version is asked again
JUDGE_TEMPERATURE = 0.0
JUDGE_CACHE_SCHEMA = (
    "pair_key string, input_hash bigint, endpoint string, prompt_version string, match boolean, confidence double, "
    "reason string, error string, judged_at timestamp"
)
_JUDGE_PROMPT = (
    "'Do these two records describe the same physical place (the same stop, the same station)? "
    "Records of one chain at different addresses are different places. Record A: ', a_text, "
    "' Record B: ', b_text, ' Distance between their points in metres: ', CAST(round(d_m) AS STRING), "
    "' Name and embedding similarity score of the matcher (0 to 1): ', CAST(round(score, 2) AS STRING)"
)


def judge_version():
    """What a cached verdict was made with: the prompt version and the temperature (`v2-t0`)."""
    return f"{JUDGE_VERSION}-t{JUDGE_TEMPERATURE:g}"


def judge_inputs_sql(view="judge_pairs"):
    """`view` (`pair_key`, `a_text`, `b_text`, `d_m`, `score`: each record's name, brand and address) with `input_hash`,
    the hash of the prompt the pair gets. A verdict is the same verdict only for the same prompt."""
    return f"SELECT *, xxhash64(concat({_JUDGE_PROMPT})) AS input_hash FROM {view}"


def _judge_key(cache, endpoint):
    return (
        f"{cache}.pair_key = p.pair_key AND {cache}.input_hash = p.input_hash AND {cache}.endpoint = {_lit(endpoint)} "
        f"AND {cache}.prompt_version = {_lit(judge_version())}"
    )


def judge_todo_sql(inputs="judge_inputs", cache="verdict_cache", endpoint=""):
    """The pairs of `inputs` (`judge_inputs_sql`) that have no verdict in `cache` for this endpoint, prompt version and
    prompt. A call that failed has a cached row with an `error` and is asked again."""
    return f"""SELECT p.* FROM {inputs} p
LEFT ANTI JOIN {cache} c ON {_judge_key('c', endpoint)} AND c.error IS NULL"""


def judge_cached_sql(inputs="judge_inputs", cache="verdict_cache", endpoint=""):
    """The cached verdict of every pair of `inputs`: `pair_key` and the cache's columns, for this endpoint, prompt
    version and prompt (a pair with no verdict is absent)."""
    return f"""SELECT p.pair_key, c.input_hash, c.endpoint, c.prompt_version, c.match, c.confidence, c.reason, c.error
FROM {inputs} p JOIN {cache} c ON {_judge_key('c', endpoint)}"""


def judge_sql(endpoint, view="judge_inputs"):
    """SQL that asks a language model whether the two records of each pair of `view` are the same place.

    `view` is `judge_inputs_sql` of the pairs: `pair_key`, `input_hash`, `a_text`, `b_text` (each record's name, brand
    and address), `d_m` and `score`. The model samples at temperature 0 (`modelParameters`), so a pair gets the same
    answer when it is asked again, and the verdicts are kept by `pair_key` in a cache (`judge_todo_sql`). The answer is
    a JSON object `{match: boolean, confidence: number, reason: string}`; a call that fails comes back as `error` and
    not as an exception (`failOnError => false`).
    """
    return f"""SELECT pair_key, input_hash, r.errorMessage AS error,
       from_json(r.result, 'match boolean, confidence double, reason string') AS v
FROM (SELECT pair_key, input_hash,
             ai_query({_lit(endpoint)}, concat({_JUDGE_PROMPT}),
                      responseFormat => '{JUDGE_SCHEMA}',
                      modelParameters => named_struct('temperature', {JUDGE_TEMPERATURE}),
                      failOnError => false) AS r
      FROM {view})"""


# ---- what an engine's stored candidates were made from ------------------------------------------------------------


def serve_fingerprint_sql(table="poi_serve"):
    """SQL for what the engines read of `table`: the number of records and a checksum of what they carry."""
    return (
        "SELECT count(*) AS n, CAST(sum(CAST(xxhash64(poi_id, provider, category_family, lon, lat, name_norm, "
        f"search_text, emb) AS DECIMAL(38, 0))) AS STRING) AS h FROM {table}"
    )


def engine_fingerprint(serve_fp, sql):
    """A short hash of the records an engine ran over (`serve_fingerprint_sql`'s row) and the query it ran. Stored
    candidates are reused only when it is unchanged."""
    return hashlib.sha1(f"{tuple(serve_fp)}|{sql}".encode()).hexdigest()[:16]


# ---- sites -------------------------------------------------------------------------------------------------------


def site_point_sql(cat, sch):
    """SQL for each resolved site's point, from the table `site_lots` (`site_id`, `cen_lon`, `cen_lat`, `anchor_lon`,
    `anchor_lat`, `lot_wkb`): `site_id`, `site_lon`, `site_lat`, `point_rule`, `lot_wkb`.

    The rule, in order: with a lot polygon, the member centroid when `st_contains` says it is inside
    (`centroid_in_lot`); else the centre of the lot's interior resolution 13 cell nearest to the centroid
    (`h3_polyfillash3`, `h3_centeraswkb`, `st_distance`; `lot_interior_cell`). With no lot, or a lot too
    small to hold a cell centre, the anchor's point (`anchor_point`, and the lot is dropped, so the point is
    inside every lot that stays).
    """
    t = f"{cat}.{sch}.site_lots"
    return f"""
WITH base AS (
    SELECT *, st_point(cen_lon, cen_lat, 4326) AS cen,
           CASE WHEN lot_wkb IS NULL THEN CAST(NULL AS BOOLEAN)
                ELSE st_contains(st_geomfromwkb(lot_wkb, 4326), st_point(cen_lon, cen_lat, 4326)) END AS cen_in
    FROM {t}
),
cells AS (
    SELECT site_id, c AS cell FROM base LATERAL VIEW explode(h3_polyfillash3(lot_wkb, 13)) x AS c WHERE cen_in = false
),
nearest AS (
    SELECT site_id, cell FROM (
        SELECT cells.site_id, cells.cell,
               row_number() OVER (PARTITION BY cells.site_id ORDER BY
                   st_distance(st_geomfromwkb(h3_centeraswkb(cells.cell), 4326), b.cen), cells.cell) AS rn
        FROM cells JOIN base b ON b.site_id = cells.site_id) WHERE rn = 1
)
SELECT b.site_id,
       CASE WHEN b.cen_in THEN b.cen_lon WHEN n.cell IS NOT NULL THEN st_x(st_geomfromwkb(h3_centeraswkb(n.cell), 4326))
            ELSE b.anchor_lon END AS site_lon,
       CASE WHEN b.cen_in THEN b.cen_lat WHEN n.cell IS NOT NULL THEN st_y(st_geomfromwkb(h3_centeraswkb(n.cell), 4326))
            ELSE b.anchor_lat END AS site_lat,
       CASE WHEN b.cen_in THEN 'centroid_in_lot' WHEN n.cell IS NOT NULL THEN 'lot_interior_cell'
            ELSE 'anchor_point' END AS point_rule,
       CASE WHEN b.cen_in OR n.cell IS NOT NULL THEN b.lot_wkb END AS lot_wkb
FROM base b LEFT JOIN nearest n ON n.site_id = b.site_id"""


def utm_epsg(lon):
    """The UTM zone (northern hemisphere, EPSG 326xx) of a longitude: `32600 + floor((lon + 180) / 6) + 1`."""
    return 32600 + int(math.floor((lon + 180.0) / 6.0)) + 1


def site_class(family, has_dc_ports):
    """The site class (schema addendum 1.2) from the members' family and whether an AFDC member has DC fast ports."""
    return {
        "truck_stop": "truck_stop",
        "truck_parking": "public_parking",
        "rest_area": "public_parking",
        "car_parking": "car_lot",
        "fuel": "fuel",
        "warehouse": "warehouse",
    }.get(family) or ("ev_dc" if has_dc_ports else "ev_l2")


def site_class_sql(family="family", has_dc="has_dc"):
    """The SQL form of `site_class` over a family column and a boolean column."""
    return (
        f"CASE {family} WHEN 'truck_stop' THEN 'truck_stop' WHEN 'truck_parking' THEN 'public_parking' "
        f"WHEN 'rest_area' THEN 'public_parking' WHEN 'car_parking' THEN 'car_lot' WHEN 'fuel' THEN 'fuel' "
        f"WHEN 'warehouse' THEN 'warehouse' "
        f"WHEN 'ev_charging' THEN CASE WHEN {has_dc} THEN 'ev_dc' ELSE 'ev_l2' END END"
    )


# the stall class a site's footprint prior counts, by site class (EV sites state their ports; warehouses have none)
PRIOR_CLASS = {"truck_stop": "truck", "public_parking": "truck", "car_lot": "car", "fuel": "car"}
# the order in which a site's members can be its anchor (schema addendum 2.1)
ANCHOR_ORDER = ("afdc", "ntad", "tpims", "overture", "osm", "atp", "chicago_licences")
# the stated-capacity sources of a truck or car stall class, best first (schema addendum 1.4 and 2.2)
CAPACITY_PRECEDENCE = ("tpims:capacity", "ntad:number_of_spots", "osm:capacity:hgv", "osm:capacity")


def anchor_rank_sql(provider="provider"):
    """A SQL expression ordering providers by `ANCHOR_ORDER` (smaller is the better anchor)."""
    whens = " ".join(f"WHEN '{p}' THEN {i}" for i, p in enumerate(ANCHOR_ORDER))
    return f"CASE {provider} {whens} ELSE {len(ANCHOR_ORDER)} END"


def prior_value_sql(area="lot_area_m2", cls="class"):
    """The footprint prior: `floor(lot area / stall area)` for the stall class."""
    whens = " ".join(f"WHEN '{c}' THEN {a}" for c, a in STALL_AREA_M2.items())
    return f"CAST(floor({area} / CASE {cls} {whens} END) AS BIGINT)"


def utm_area_sql(geom, lon, zones):
    """SQL for the area in square metres of `geom` (EPSG 4326) in the UTM zone of `lon`, for the zones in `zones`.

    Each zone is its own `st_transform` to a literal EPSG code, so only the branch of a site's own zone runs. A
    longitude outside `zones` gives NULL.
    """
    whens = " ".join(f"WHEN {z} THEN st_area(st_transform({geom}, {32600 + z}))" for z in sorted(zones))
    return f"CASE CAST(floor(({lon} + 180) / 6) + 1 AS INT) {whens} END"


def to_frame(rows, columns):
    """A DataFrame from query rows (a helper so notebooks and tests build candidate frames the same way)."""
    return pd.DataFrame(rows, columns=columns)


# ---- the fixed sample, the judge's decisions and what they changed ---------------------------------------------------


def fixed_sample(ids, held_ids, mod):
    """The query records every engine is compared on, as a sorted list of ids.

    Every record whose id is a multiple of `mod` (a systematic sample, about one record in `mod`, from every provider
    and family), plus every record of a held-out pair of Part 2 that is in `ids`, so each such pair can be retrieved.
    """
    known = {int(i) for i in ids}
    return sorted({i for i in known if i % mod == 0} | ({int(i) for i in held_ids} & known))


def judge_decisions(verdicts, min_conf):
    """The pair keys the judge lifts and the pair keys it drops, as two sets.

    `verdicts` has `pair_key`, `purpose`, `match`, `confidence` and `error`. A pair that was below the threshold
    (`grey` or `band`) is lifted by a "same place" verdict that is at least `min_conf` sure; a pair that was above it
    (`above`) is dropped by a "different places" verdict that is at least that sure. A failed call (`error` set)
    decides nothing, and neither does a held-out pair judged only to measure the judge (`heldout`).
    """
    ok = verdicts[verdicts["error"].isna() & verdicts["match"].notna() & (verdicts["confidence"] >= min_conf)]
    match = ok["match"].astype(bool)
    lifted = ok[match & ok["purpose"].isin(["grey", "band"])]["pair_key"]
    dropped = ok[~match & (ok["purpose"] == "above")]["pair_key"]
    return set(lifted), set(dropped)


def lift_report(before, after, by_judge, rejected, held, reach):
    """What the judge's verdicts changed in the links, and how much of that touches the held-out pairs.

    `before` and `after` are the sets of linked pair keys without and with the judge, `by_judge` the links the judge
    decided (lifted to the threshold), `rejected` the pairs it dropped, `held` the held-out pair keys and `reach` the
    candidate pair keys the judge was asked about as part of the rule's own decision (not the held-out extras).
    """
    lifted, dropped = after - before, before - after
    held, reach = set(held), set(reach)
    return {
        "lifted": len(lifted),
        "dropped": len(dropped),
        "by_judge": len(by_judge),
        "rejected_links": len(before & set(rejected)),
        "promoted": len(lifted) - len(by_judge),  # pairs that won the mutual-best test once a rival was dropped
        "held_in_reach": len(held & reach),
        "held_lifted": len(lifted & held),
        "held_dropped": len(dropped & held),
    }


def judge_cost_s(seconds_per_call, n_pairs):
    """What asking `n_pairs` pairs costs, at the rate measured when the verdicts were asked (a cached run asks none)."""
    return float(seconds_per_call) * int(n_pairs)


_PLAN_NOISE = (
    (re.compile(r'"?__db_tmp_[\w-]+"?'), "the primary key index"),
    (
        re.compile(r"\b[a-z_]*partition_\d+_"),
        "",
    ),  # the name of an index made on a partition: keep what it is an index of
    (re.compile(r"\b[a-z_]*partition_\d+\b"), "the table"),
)


def plan_scan_nodes(plan_lines):
    """The scan nodes of an `EXPLAIN` plan on one line, without the generated names of a synced table.

    CTE and subquery scans are dropped (they only repeat a query's own structure); the generated name of the key index
    and the name of a partition of the synced table are replaced by words.
    """
    nodes = [
        line.strip().lstrip("->").strip().split("  (")[0]
        for line in plan_lines
        if "Scan" in line and "CTE Scan" not in line and "Subquery Scan" not in line
    ]
    out = " | ".join(nodes)
    for rx, repl in _PLAN_NOISE:
        out = rx.sub(repl, out)
    return out
