"""The search engines of the series, as SQL builders and small helpers.

Every engine answers one question for a query record: which records of another provider, in the same family, within
`RADIUS_M`, are the ten most likely to be the same place? The engines retrieve and rank; the rule of the brute-force
notebook (`chicago.resolve`) decides. The same inputs go to each engine: the `poi_serve` table (one row per record with
its name key, search text and 1,024-dimension embedding), the same family and provider filter, the same radius and k.

* `lakebase_search_sql`: Lakebase Search, one Postgres query: a PostGIS block, BM25 keyword rank, vector rank
  (`lakebase_ann`), trigram similarity and reciprocal rank fusion.
* `postgres_hybrid_sql`: the same query on the stock extensions: PostGIS, pgvector and `pg_trgm` (no BM25).
* `pgvector_sql`: pgvector alone, with an HNSW index, on a Lakebase branch.
* `approx_nearest_sql`: SQL only, `APPROX NEAREST ... BY SIMILARITY` over the whole table, cut to the block after.
* `ai_search_query`, `vector_search_sql`: AI Search through the SDK and through the `vector_search()` SQL function.
* `judge_sql`: the language-model judge for the grey zone.
* `site_point_sql`, `site_capacity_sql`: the resolved site's point, and its stated capacity and footprint prior.
"""

import math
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
    return f"q AS (SELECT * FROM {table} WHERE poi_id = %(id)s),\n" if by_id else ""


def _block(table, radius_m, r):
    """The block CTE: the records of the family from another provider within the radius, by the PostGIS index."""
    return f"""blk AS (
  SELECT p.poi_id, p.name_norm, p.emb
  FROM {table} p
  WHERE p.category_family = {r['fam']} AND p.provider <> {r['prov']}
    AND ST_DWithin(ST_SetSRID(ST_MakePoint(p.lon, p.lat), 4326)::geography,
                   ST_SetSRID(ST_MakePoint({r['lon']}, {r['lat']}), 4326)::geography, {radius_m})
)"""


def hybrid_sql(
    k=K,
    radius_m=RADIUS_M,
    table="serve.poi_serve",
    bm25_index=None,
    tsv="to_tsvector('simple', search_text)",
    by_id=False,
):
    """One query for a record: the block, a vector ranking, a trigram ranking, optionally a BM25 ranking, and RRF.

    Each ranking keeps its best `POOL` records and its rank; the fused score of a record is the sum over the rankings
    of 1 / (`RRF_K` + rank). The query returns `poi_id`, the raw scores (`name_cos`, `name_trgm`, `bm25` with a BM25
    index) and `rrf_score`, the best `k` first. With `bm25_index` (the name of a `lakebase_bm25` index on the
    expression `tsv`) the keyword ranking joins the fusion.
    """
    r = _refs(by_id)
    kw = ""
    terms = [f"COALESCE(1.0 / ({RRF_K} + v.rank), 0)", f"COALESCE(1.0 / ({RRF_K} + t.rank), 0)"]
    cols = ["1 - v.cos_dist AS name_cos", "t.trgm AS name_trgm"]
    joins = ["LEFT JOIN vector_ranked v ON v.poi_id = b.poi_id", "LEFT JOIN trigram_ranked t ON t.poi_id = b.poi_id"]
    where = ["v.poi_id IS NOT NULL", "t.poi_id IS NOT NULL"]
    if bm25_index:
        kw = f""",
keyword_ranked AS (
  SELECT poi_id, bm25, RANK() OVER (ORDER BY bm25) AS rank
  FROM (SELECT s.poi_id,
               {tsv.replace('search_text', 's.search_text')}
                 <@> to_bm25query(to_tsvector('simple', {r['txt']}), '{bm25_index}') AS bm25
        FROM {table} s WHERE s.poi_id IN (SELECT poi_id FROM blk)
        ORDER BY bm25 LIMIT {POOL}) k
)"""
        terms.append(f"COALESCE(1.0 / ({RRF_K} + k.rank), 0)")
        cols.append("k.bm25 AS bm25")
        joins.append("LEFT JOIN keyword_ranked k ON k.poi_id = b.poi_id")
        where.append("k.poi_id IS NOT NULL")
    return f"""WITH {_q_cte(table, by_id)}{_block(table, radius_m, r)},
vector_ranked AS (
  SELECT poi_id, cos_dist, RANK() OVER (ORDER BY cos_dist) AS rank
  FROM (SELECT poi_id, emb <=> {r['vec']}::vector AS cos_dist FROM blk ORDER BY cos_dist LIMIT {POOL}) v
),
trigram_ranked AS (
  SELECT poi_id, trgm, RANK() OVER (ORDER BY trgm DESC) AS rank
  FROM (SELECT poi_id, similarity(name_norm, {r['nm']}) AS trgm FROM blk ORDER BY trgm DESC LIMIT {POOL}) t
){kw}
SELECT b.poi_id, {', '.join(cols)},
       {' + '.join(terms)} AS rrf_score
FROM blk b
{chr(10).join(joins)}
WHERE {' OR '.join(where)}
ORDER BY rrf_score DESC, b.poi_id
LIMIT {k}"""


def lakebase_search_sql(
    k=K, radius_m=RADIUS_M, table="serve.poi_serve", bm25_index="serve.poi_serve_bm25", by_id=False
):
    """Lakebase Search: PostGIS block, BM25 `<@>`, vector (`lakebase_ann`), `pg_trgm` similarity and RRF in one query.

    The BM25 index is on the expression `to_tsvector('simple', search_text)` of the synced table (or on a derived
    table, see `chicago.lakebase`). Run `LAKEBASE_SEARCH_SETTINGS` first so both indexes filter inside the index.
    """
    return hybrid_sql(k, radius_m, table, bm25_index=bm25_index, by_id=by_id)


def postgres_hybrid_sql(k=K, radius_m=RADIUS_M, table="serve.poi_serve", by_id=False):
    """The same query on the stock extensions: PostGIS, pgvector distance and `pg_trgm`, fused by RRF (no BM25)."""
    return hybrid_sql(k, radius_m, table, by_id=by_id)


def pgvector_sql(k=K, radius_m=RADIUS_M, table="serve.poi_serve", by_id=False):
    """pgvector alone: the `k` nearest by cosine distance among the rows that pass the block's filters.

    The filters sit in the same statement as the ordering, so the HNSW index serves the order and the filters cut
    its output. Run `PGVECTOR_SETTINGS` first: with `hnsw.iterative_scan` the index keeps scanning until `k` rows pass.
    """
    r = _refs(by_id)
    head = f"WITH q AS (SELECT * FROM {table} WHERE poi_id = %(id)s)\n" if by_id else ""
    return f"""{head}SELECT p.poi_id, 1 - (p.emb <=> {r['vec']}::vector) AS name_cos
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


def bm25_index_ddl(table="serve.poi_serve", name="poi_serve_bm25", tsv="to_tsvector('simple', search_text)"):
    """The BM25 index on an expression of the synced table (a synced table cannot gain a `tsvector` column)."""
    return f"CREATE INDEX IF NOT EXISTS {name.split('.')[-1]} ON {table} USING lakebase_bm25 (({tsv})) WITH (b = 0.3)"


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


# ---- AI Search and the vector_search() SQL function ---------------------------------------------------------------


def ai_search_query(index, text, vector, h3_ring, k=K, rerank_columns=None):
    """One hybrid query of an AI Search index: keyword text plus vector, filtered to the H3 resolution 9 cells.

    `index` is the index object from the SDK's `get_index`. `h3_ring` is a list of BIGINT cells (the query's cell and
    its neighbours). With `rerank_columns` the reranker reorders the hits on those columns. Returns a list of dicts,
    the best first: the requested columns and `score`.
    """
    kwargs = {}
    if rerank_columns:
        from databricks.ai_search.reranker import DatabricksReranker

        kwargs["reranker"] = DatabricksReranker(columns_to_rerank=list(rerank_columns))
    res = index.similarity_search(
        query_text=text,
        query_vector=[float(x) for x in vector],
        columns=["poi_id", "provider", "category_family", "h3_r9"],
        filters={"h3_r9": [int(c) for c in h3_ring]},
        num_results=int(k),
        query_type="hybrid",
        **kwargs,
    )
    cols = [c["name"] for c in res["manifest"]["columns"]]
    rows = res.get("result", {}).get("data_array", [])
    return [dict(zip(cols, r)) for r in rows]


def vector_search_sql(index, k=100):
    """The `vector_search()` SQL function over a table of query records: overfetch `k`, keep the block after.

    The function takes no filter, so each query record gets its `k` nearest of the whole index and the H3 ring cuts
    them afterwards. `poi_query` has `poi_id`, `search_text`, `emb`, `h3_r9`, `provider`.
    """
    return f"""SELECT q.poi_id AS query_id, s.poi_id AS cand_id,
       row_number() OVER (PARTITION BY q.poi_id ORDER BY s.score DESC) AS rank, s.score
FROM poi_query q,
LATERAL (SELECT * FROM vector_search(index => '{index}', query_text => q.search_text, query_vector => q.emb,
                                     query_type => 'HYBRID', num_results => {int(k)})) AS s
WHERE array_contains(h3_kring(q.h3_r9, 1), s.h3_r9) AND s.provider <> q.provider AND s.poi_id <> q.poi_id"""


# ---- SQL only ----------------------------------------------------------------------------------------------------


def approx_nearest_sql(k=K, overfetch=100, radius_m=RADIUS_M, table="poi_serve", queries="poi_query"):
    """`APPROX NEAREST ... BY SIMILARITY`: each query record's `overfetch` nearest by cosine over the whole table.

    The join takes no filter, so the family, the other provider and the radius are applied after, and the best `k` of
    what is left are the candidates (a query may get fewer). `queries` is a view with the `poi_serve` columns.
    """
    return f"""WITH c AS (
  SELECT q.poi_id AS query_id, d.poi_id AS cand_id, vector_cosine_similarity(q.emb, d.emb) AS score,
         q.provider AS q_provider, d.provider AS c_provider,
         q.category_family AS q_family, d.category_family AS c_family,
         st_distancesphere(st_point(q.lon, q.lat, 4326), st_point(d.lon, d.lat, 4326)) AS d_m
  FROM {queries} q INNER JOIN {table} d
       APPROX NEAREST {int(overfetch)} BY SIMILARITY vector_cosine_similarity(q.emb, d.emb)
),
f AS (SELECT * FROM c WHERE q_provider <> c_provider AND q_family = c_family AND d_m <= {radius_m})
SELECT query_id, cand_id, rank, score
FROM (SELECT query_id, cand_id, score, row_number() OVER (PARTITION BY query_id ORDER BY score DESC, cand_id) AS rank
      FROM f)
WHERE rank <= {k}"""


# ---- the judge ---------------------------------------------------------------------------------------------------

JUDGE_SCHEMA = (
    '{"type": "json_schema", "json_schema": {"name": "verdict", "schema": {"type": "object", "properties": '
    '{"match": {"type": "boolean"}, "confidence": {"type": "number"}, "reason": {"type": "string"}}, '
    '"required": ["match", "confidence", "reason"]}, "strict": true}}'
)


def judge_sql(endpoint, view="judge_pairs"):
    """SQL that asks a language model whether the two records of each pair of `view` are the same place.

    `view` has `pair_key`, `a_text`, `b_text` (each record's name, brand and address), `d_m` and `score`. The answer is
    a JSON object `{match: boolean, confidence: number, reason: string}`; a call that fails comes back as
    `error` and not as an exception (`failOnError => false`).
    """
    prompt = (
        "'Do these two records describe the same physical place (the same stop, the same station)? "
        "Records of one chain at different addresses are different places. Record A: ', a_text, "
        "' Record B: ', b_text, ' Distance between their points in metres: ', CAST(round(d_m) AS STRING), "
        "' Name and embedding similarity score of the matcher (0 to 1): ', CAST(round(score, 2) AS STRING)"
    )
    return f"""SELECT pair_key, r.errorMessage AS error,
       from_json(r.result, 'match boolean, confidence double, reason string') AS v
FROM (SELECT pair_key,
             ai_query('{endpoint}', concat({prompt}),
                      responseFormat => '{JUDGE_SCHEMA}', failOnError => false) AS r
      FROM {view})"""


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
