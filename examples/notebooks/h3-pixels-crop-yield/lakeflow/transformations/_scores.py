"""The on-the-fly field scores: the SQL builders of `07_score_on_the_fly` (cells 5, 7, 11, 13 and 18) and `config_nb` (cell 11) as
pure functions, and the assembly of one score flow.

Each builder keeps the name and the arguments of the notebook function it ports; what the notebook reads from a global
(`SETBACK_M`, `EDGE_WEIGHT_D_M`, `FIELD_H3_RES`, `FANOUT`, `GRID_COVERAGE`) is a keyword argument here, defaulting to the
notebook's value. `tests/test_fields_scores_parity.py` runs the notebook's own cells and compares the SQL.

What differs by design: a pipeline score flow is a run-once batch append of ONE scored pair, `(dataset, attribute, season)`. The
notebook persists the helpers every score reads, once for a season, as tables (`h3_field_scores_otf_geom`, `_band_cells`,
`_band_links_raw`, `_band_links`), and so does the pipeline: a streaming table for each, with one run-once flow per built season
(and, for the links, per dataset resolution), built from the same SQL builders (`geom_helper_sql` and the others). Each season
computes them once, and a pair flow reads them for its season: it is the notebook's `final_sql` of that pair over them and the layer's
rows of the pair, with no temp view. Without them, each of a season's pair flows built the season's geometry, band cells and links
again, about 6 minutes a flow on full Iowa. The links carry a `season` column: the notebook skips the cells another season linked
by reading its own table, which a once-flow cannot do.
The pair's resolution is the one land fitted and recorded in the marker of its part (`pair_resolution`): a flow body runs no action,
because a run-once flow that acts on a table of its own pipeline sees it empty on the first update and never runs again.

NDVI is two pairs, one for each HLS sensor, and the mean of their August scenes (`ndvi_aug_mean`) is the notebook's `final_sql` over
both: it has a flow of its own, `mean_rows="only"`, and the sensor flows leave those rows out (`mean_rows="exclude"`).
`mean_rows="all"` is the notebook's result.
"""
from _layer import ATTRIBUTES, FANOUT, GRID_COVERAGE, HLS_DATASETS

# config_nb cell 3 settings the scores read; a run's own values arrive as keyword arguments.
SETBACK_M = 10
EDGE_WEIGHT_D_M = 30
FIELD_H3_RES = 13
LINK_K = 1  # k-ring of candidate dataset cells for a field cell that straddles (k = 1 holds every one)
# NB07 cell 18: the band is filled by cell centres, so a season's band total may differ by this much, or by four standard errors.
BAND_TOTAL_REL = 1e-4

SCORES_TABLE = "h3_field_scores_otf"
# NB07 cell 3: the helper tables the notebook persists, once for a season, and every score reads (`<scores table>_geom`, ...).
GEOM_TABLE, BANDS_TABLE = f"{SCORES_TABLE}_geom", f"{SCORES_TABLE}_band_cells"
RAW_LINKS_TABLE, LINKS_TABLE = f"{SCORES_TABLE}_band_links_raw", f"{SCORES_TABLE}_band_links"
# NB07 cells 5 and 7: how the notebook clusters them.
HELPER_CLUSTER = {GEOM_TABLE: ["field_id"], BANDS_TABLE: ["field_id", "field_h3_cellid"],
                  RAW_LINKS_TABLE: ["attr_h3_res", "field_h3_cellid"], LINKS_TABLE: ["attr_h3_res", "field_h3_cellid"]}
LINK_COLUMNS = "field_h3_cellid, field_h3_res, attr_h3_res, attr_h3_cellid, field_attr_perc, is_straddle"
FIELDS_TABLE = "field_polys"
MEASURES_TABLE = "h3_dataset_measures"
NDVI_ATTR = "ndvi"  # what the layer writes for an HLS dataset (`hls_measures`)
ANOMALY_ATTR = "precip_anom_mm"  # what the layer writes for the precipitation anomaly (`precip_anomaly`)
NDVI_MEAN_ATTR = "ndvi_aug_mean"  # NB07 `final_sql`: the mean of a field's August scenes
NDVI_MEAN_DATASET = "hls"


# ---- NB07 cell 5: the inset of each field polygon ------------------------------------------------------------------------

def polygons(x):
    """SQL for the polygon parts of the geometry column x (a collection loses its points and lines)."""
    return (f"CASE WHEN st_isempty({x}) OR st_geometrytype({x}) <> 'ST_GeometryCollection' THEN {x} "
            f"ELSE st_collect(filter(st_dump({x}), g -> st_dimension(g) = 2)) END")


def in_seasons(seasons, lead=" AND", alias=""):
    """The SQL `<lead> <alias>season IN (...)` for a list of seasons, or nothing for None (every season)."""
    if seasons is None:
        return ""
    ids = ", ".join(str(int(s)) for s in seasons)
    return f"{lead} {alias}season IN ({ids})" if ids else f"{lead} false"


def geom_sql(fields, seasons=None, *, setback_m=SETBACK_M, edge_weight_d_m=EDGE_WEIGHT_D_M, field_h3_res=FIELD_H3_RES, fanout=FANOUT):
    """One row per field and season of `seasons` (default every one).
    The columns are the polygon (EPSG:5070), a13, the setback area, and the interior and band as valid lon/lat WKB."""
    return f"""
  WITH s AS (SELECT /*+ REPARTITION({fanout}, field_id) */ field_id, season, st_transform(st_makevalid(field_poly), 5070) AS p
             FROM {fields} WHERE field_poly IS NOT NULL{in_seasons(seasons)}),
  b AS (SELECT field_id, season, p, st_buffer(p, -{setback_m}) AS setback0, st_buffer(p, -{edge_weight_d_m}) AS interior0,
               st_transform(st_centroid(p), 4326) AS c FROM s),
  d AS (SELECT field_id, season, p, c, {polygons('setback0')} AS setback, {polygons('interior0')} AS interior FROM b),
  e AS (SELECT *, st_difference(setback, interior) AS band0 FROM d),
  f AS (SELECT *, {polygons('band0')} AS band FROM e),
  -- The transform can make a valid inset cross itself, so repair it in lon/lat and keep the polygon parts.
  g AS (SELECT *, st_makevalid(st_transform(interior, 4326)) AS interior_ll0, st_makevalid(st_transform(band, 4326)) AS band_ll0 FROM f),
  h AS (SELECT *, {polygons('interior_ll0')} AS interior_ll, {polygons('band_ll0')} AS band_ll FROM g)
  SELECT field_id, season, p,
         st_area(st_transform(st_setsrid(st_geomfromwkb(h3_boundaryaswkb(h3_longlatash3(st_x(c), st_y(c), {field_h3_res}))), 4326), 5070)) AS a13,
         st_area(setback) AS setback_m2, st_isempty(setback) AS setback_empty, st_isempty(interior) AS interior_empty,
         st_numgeometries(interior) AS interior_parts,
         st_asbinary(interior_ll) AS interior_4326, st_asbinary(band_ll) AS band_4326
  FROM h"""


# ---- NB07 cell 7: the band's res-13 cells ----------------------------------------------------------------------------------

def band_cells_sql(geom_table, seasons=None, *, edge_weight_d_m=EDGE_WEIGHT_D_M, field_h3_res=FIELD_H3_RES, fanout=FANOUT):
    """The band's res-13 cells with their edge weight (one row per field, season and cell), for `seasons` (default every one)."""
    return f"""
  SELECT g.field_id, g.season, {field_h3_res} AS field_h3_res, c.cell AS field_h3_cellid,
         least(1.0D, st_distance(st_transform(st_setsrid(st_geomfromwkb(h3_centeraswkb(c.cell)), 4326), 5070),
                                 st_boundary(g.p)) / {float(edge_weight_d_m)}) AS w
  FROM (SELECT /*+ REPARTITION({fanout}, field_id) */ * FROM {geom_table} WHERE NOT setback_empty{in_seasons(seasons)}) g
  LATERAL VIEW OUTER explode(h3_polyfillash3(g.band_4326, {field_h3_res})) c AS cell
  WHERE c.cell IS NOT NULL"""


def band_cells_for_links(bands, resolutions="SELECT DISTINCT attr_h3_res FROM dataset_resolutions", seasons=None):
    """The distinct band cells of `seasons` (default every one), once per dataset resolution: the input of links_sql and linked_cells."""
    return f"""SELECT fc.*, r.attr_h3_res FROM (SELECT DISTINCT field_h3_cellid, field_h3_res FROM {bands}{in_seasons(seasons, " WHERE")}) fc
               CROSS JOIN ({resolutions}) r"""


# ---- config_nb cell 11: the links of a field cell to the dataset cells that hold it --------------------------------------

def links_sql(cells_sql, k):
    """Links of the field cells in cells_sql (field_h3_cellid, field_h3_res, attr_h3_res): one 100% link where the
    logical parent holds the cell, else an exact overlap with each cell of the parent's k-ring."""
    return f"""
  WITH p AS (SELECT c.*, h3_toparent(c.field_h3_cellid, c.attr_h3_res) AS parent,
                    st_setsrid(st_geomfromwkb(h3_boundaryaswkb(c.field_h3_cellid)), 4326) AS hc
             FROM ({cells_sql}) c),
  s AS (SELECT p.*, st_contains(st_setsrid(st_geomfromwkb(h3_boundaryaswkb(parent)), 4326), hc) AS simple FROM p),
  x AS (SELECT s.field_h3_cellid, s.field_h3_res, s.attr_h3_res, k AS attr_h3_cellid, st_transform(s.hc, 5070) AS hc_m,
               st_transform(st_setsrid(st_geomfromwkb(h3_boundaryaswkb(k)), 4326), 5070) AS hs_m
        FROM s LATERAL VIEW explode(h3_kring(s.parent, {k})) e AS k WHERE NOT s.simple),
  -- The overlap is cut in EPSG:5070, so the pieces of a field cell tile it there and their areas sum to its area.
  -- An OUTER generator output is computed once per pair (a WHERE on the expression, or the filter Spark infers for
  -- a plain generator, would compute it again).
  o AS (SELECT x.field_h3_cellid, x.field_h3_res, x.attr_h3_res, x.attr_h3_cellid, perc
        FROM x LATERAL VIEW OUTER explode(array(100.0D * st_area(st_intersection(hs_m, hc_m)) / st_area(hc_m))) v AS perc
        WHERE st_intersects(hs_m, hc_m))
  SELECT field_h3_cellid, field_h3_res, attr_h3_res, parent AS attr_h3_cellid, 100.0D AS field_attr_perc,
         false AS is_straddle FROM s WHERE simple
  UNION ALL
  SELECT field_h3_cellid, field_h3_res, attr_h3_res, attr_h3_cellid, perc AS field_attr_perc, true AS is_straddle
  FROM o WHERE perc > 0"""


def linked_sql(cells_sql, k, links=links_sql, raw=None):
    """The SQL of config_nb `linked_cells`, as one lazy query. `linked_cells` runs its steps eagerly (it collects the cells that miss
    100 and the cells that a wider ring repairs) and prints its checks; a flow cannot run an action when it is built, so the same steps
    are CTEs: the k-ring cut (`k`), the field cells whose shares do not sum to 100, those cut again against the ring one step wider,
    the true misses (a share gained there) replaced by the wider rows, and each straddler's shares rescaled to 100.
    `raw` is an already computed k-ring cut (a query with the columns of `links`), as `linked_cells(raw_df=...)` takes it: the cut is
    the costly step, so it is stored once and the repair starts from it; only the wider ring of the cells that miss is cut again."""
    base = "field_h3_cellid, field_h3_res, attr_h3_res, attr_h3_cellid, field_attr_perc, is_straddle"
    return f"""
  WITH lk_raw AS ({links(cells_sql, k) if raw is None else raw}),
  lk_raw_sum AS (SELECT field_h3_cellid, attr_h3_res, sum(field_attr_perc) AS raw_sum FROM lk_raw GROUP BY 1, 2),
  -- Field cells whose shares do not sum to 100 (or that got no link), cut again against the ring one step wider: a
  -- share gained there is a true miss, and the wider rows replace that cell's rows.
  lk_off AS (SELECT c.field_h3_cellid, c.field_h3_res, c.attr_h3_res, coalesce(l.raw_sum, 0.0D) AS raw_sum FROM ({cells_sql}) c
             LEFT JOIN lk_raw_sum l ON l.field_h3_cellid = c.field_h3_cellid AND l.attr_h3_res = c.attr_h3_res
             WHERE abs(coalesce(l.raw_sum, 0.0D) - 100) > 1e-6),
  lk_wide AS ({links("SELECT field_h3_cellid, field_h3_res, attr_h3_res FROM lk_off", k + 1)}),
  lk_wide_sum AS (SELECT field_h3_cellid, attr_h3_res, sum(field_attr_perc) AS wide_sum FROM lk_wide GROUP BY 1, 2),
  lk_miss AS (SELECT o.field_h3_cellid, o.attr_h3_res FROM lk_off o
              LEFT JOIN lk_wide_sum w ON w.field_h3_cellid = o.field_h3_cellid AND w.attr_h3_res = o.attr_h3_res
              WHERE coalesce(w.wide_sum, 0.0D) - o.raw_sum > 1e-9),
  lk_fixed AS (
    SELECT {base} FROM lk_raw LEFT ANTI JOIN lk_miss USING (field_h3_cellid, attr_h3_res)
    UNION ALL
    SELECT {base} FROM lk_wide LEFT SEMI JOIN lk_miss USING (field_h3_cellid, attr_h3_res))
  -- The remaining gap is H3's: rescale each straddler's shares to sum to 100.
  SELECT field_h3_cellid, field_h3_res, attr_h3_res, attr_h3_cellid,
         CASE WHEN is_straddle
              THEN field_attr_perc * 100.0D / sum(field_attr_perc) OVER (PARTITION BY field_h3_cellid, attr_h3_res)
              ELSE field_attr_perc END AS field_attr_perc,
         is_straddle
  FROM lk_fixed"""


# ---- NB07 cell 11: the score of each dataset resolution ------------------------------------------------------------------

def interior_sql(geom_table, r, planar=False, seasons=None, *, fanout=FANOUT):
    """The interior's chips at resolution r: one row per field, season and dataset cell, with area weight a and w = 1.
    With planar=True each row also has a_deg, the chip's area in lon/lat degrees (the checks use it). `seasons` limits it
    to those seasons (default every one)."""
    a_deg = ", st_area(st_geomfromwkb(CASE WHEN t.core THEN h3_boundaryaswkb(t.cellid) ELSE t.chip END)) AS a_deg" if planar else ""
    return f"""
  SELECT g.field_id, g.season, t.cellid AS attr_h3_cellid,
         CASE WHEN t.core THEN st_area(st_transform(st_setsrid(st_geomfromwkb(h3_boundaryaswkb(t.cellid)), 4326), 5070))
              ELSE st_area(st_transform(st_setsrid(st_geomfromwkb(t.chip), 4326), 5070)) END / g.a13 AS a,
         1.0D AS w{a_deg}
  FROM (SELECT /*+ REPARTITION({fanout}, field_id) */ * FROM {geom_table} WHERE NOT interior_empty{in_seasons(seasons)}) g
  LATERAL VIEW OUTER inline(h3_tessellateaswkb(g.interior_4326, {r})) t
  WHERE t.cellid IS NOT NULL"""


def score_res_sql(r, geom_table, bands_table, links_table, measures, universe_view, sparse=None, seasons=None, *, fanout=FANOUT,
                  grid_coverage=None):
    """The scores of every dataset at resolution r, per field, season, dataset, attribute and date. A sparse dataset
    (GRID_COVERAGE, as HLS) keeps no row for a field and date with no value, as NB05. `seasons` limits it to those seasons."""
    coverage = GRID_COVERAGE if grid_coverage is None else grid_coverage
    sparse = [d for d, c in coverage.items() if c == "sparse"] if sparse is None else list(sparse)
    sparse_sql = ", ".join(f"'{d}'" for d in sparse) or "''"
    return f"""
  WITH u AS (SELECT dataset, attr_name, collect_date FROM {universe_view} WHERE attr_h3_res = {r}),
  ji AS (SELECT /*+ BROADCAST(u) */ i.field_id, i.season, u.dataset, u.attr_name, u.collect_date, 'interior' AS part, i.a, i.w,
                m.attr_measure AS v, m.attr_h3_cellid IS NOT NULL AS has_m
         FROM ({interior_sql(geom_table, r, seasons=seasons, fanout=fanout)}) i JOIN u ON year(u.collect_date) = i.season
         LEFT JOIN {measures} m ON m.attr_h3_res = {r} AND m.attr_h3_cellid = i.attr_h3_cellid AND m.dataset = u.dataset
                               AND m.attr_name = u.attr_name AND m.collect_date = u.collect_date),
  jb AS (SELECT b.field_id, b.season, m.dataset, m.attr_name, m.collect_date, 'band' AS part, 1.0D AS a, b.w,
                try_divide(sum(l.field_attr_perc * m.attr_measure), sum(l.field_attr_perc)) AS v, true AS has_m
         FROM {bands_table} b
         JOIN {links_table} l ON l.field_h3_cellid = b.field_h3_cellid AND l.attr_h3_res = {r}
         JOIN {measures} m ON m.attr_h3_res = {r} AND m.attr_h3_cellid = l.attr_h3_cellid AND year(m.collect_date) = b.season
         WHERE m.attr_measure IS NOT NULL{in_seasons(seasons, alias='b.')}
         GROUP BY b.field_id, b.season, b.field_h3_cellid, b.w, m.dataset, m.attr_name, m.collect_date),
  n AS (SELECT field_id, season, count(*) AS n_band FROM {bands_table}{in_seasons(seasons, ' WHERE')} GROUP BY 1, 2),
  j AS (SELECT * FROM ji UNION ALL SELECT * FROM jb)
  SELECT j.field_id, j.season, j.dataset, j.collect_date, j.attr_name,
         try_divide(sum(CASE WHEN v IS NOT NULL THEN a * v END), sum(CASE WHEN v IS NOT NULL THEN a END)) AS score_unweighted,
         try_divide(sum(CASE WHEN v IS NOT NULL THEN w * a * v END), sum(CASE WHEN v IS NOT NULL THEN w * a END)) AS score_edge_weighted,
         coalesce(CAST(round(sum(CASE WHEN v IS NOT NULL THEN a END)) AS BIGINT), 0) AS n_cells,
         coalesce(sum(CASE WHEN v IS NOT NULL THEN a END), 0.0D)
           / (coalesce(sum(CASE WHEN part = 'interior' THEN a END), 0.0D) + coalesce(max(n.n_band), 0)) AS valid_cell_frac,
         coalesce(CAST(round(sum(CASE WHEN v IS NOT NULL AND part = 'interior' THEN a END)) AS BIGINT), 0) AS n_interior_cells,
         coalesce(CAST(round(sum(CASE WHEN v IS NOT NULL AND part = 'band' THEN a END)) AS BIGINT), 0) AS n_band_cells
  FROM j LEFT JOIN n ON n.field_id = j.field_id AND n.season = j.season
  GROUP BY j.field_id, j.season, j.dataset, j.collect_date, j.attr_name
  HAVING count(v) > 0 OR (j.dataset NOT IN ({sparse_sql}) AND max(CAST(has_m AS INT)) = 1)"""


# ---- NB07 cell 13: the blended columns ----------------------------------------------------------------------------------

def final_sql(parts, geom_table, bands_table, universe_view, seasons=None):
    """NB05's blended columns: the staged scores, the NDVI August mean, and NULL rows for fields with nothing left.
    `seasons` limits the NULL rows to those seasons; the staged scores hold only the seasons they were built for."""
    stacked = " UNION ALL ".join(f"SELECT * FROM {p}" for p in parts)
    return f"""
  WITH s AS ({stacked}),
  ndvi AS (
    SELECT field_id, season, 'hls' AS dataset, make_date(season, 8, 1) AS collect_date, 'ndvi_aug_mean' AS attr_name,
           avg(score_unweighted) AS score_unweighted, avg(score_edge_weighted) AS score_edge_weighted,
           count(score_unweighted) AS n_cells,
           avg(CASE WHEN score_unweighted IS NOT NULL THEN valid_cell_frac END) AS valid_cell_frac,
           CAST(round(avg(n_interior_cells)) AS BIGINT) AS n_interior_cells, CAST(round(avg(n_band_cells)) AS BIGINT) AS n_band_cells
    FROM s WHERE attr_name = 'ndvi' GROUP BY field_id, season),
  gone AS (SELECT g.field_id, g.season FROM {geom_table} g
           LEFT ANTI JOIN (SELECT DISTINCT field_id, season FROM {bands_table}) b ON b.field_id = g.field_id AND b.season = g.season
           WHERE g.interior_empty{in_seasons(seasons, alias='g.')}),
  u AS (SELECT DISTINCT dataset, attr_name, collect_date FROM {universe_view}),
  empty AS (
    SELECT gone.field_id, gone.season, u.dataset, u.collect_date, u.attr_name FROM gone JOIN u ON year(u.collect_date) = gone.season
    UNION ALL
    SELECT DISTINCT gone.field_id, gone.season, 'hls', make_date(gone.season, 8, 1), 'ndvi_aug_mean'
    FROM gone JOIN u ON year(u.collect_date) = gone.season WHERE u.attr_name = 'ndvi'),
  nulls AS (SELECT field_id, season, dataset, collect_date, attr_name, CAST(NULL AS DOUBLE) AS score_unweighted,
                   CAST(NULL AS DOUBLE) AS score_edge_weighted, CAST(0 AS BIGINT) AS n_cells, 0.0D AS valid_cell_frac,
                   CAST(0 AS BIGINT) AS n_interior_cells, CAST(0 AS BIGINT) AS n_band_cells FROM empty)
  SELECT *, 'otf' AS method FROM (SELECT * FROM s UNION ALL SELECT * FROM ndvi UNION ALL SELECT * FROM nulls)"""


# ---- NB07 cell 18: the band total of a season --------------------------------------------------------------------------

def area_5070(wkb_sql):
    return f"st_area(st_transform(st_setsrid(st_geomfromwkb({wkb_sql}), 4326), 5070))"


def band_totals_sql(geom_table, bands_table, seasons):
    """Per field of `seasons`: the band cells it has (`total`) and `area(band) / a13` (`expected`), for the fields that have a band. The notebook's per-field gap bound (`BAND_K`, the band's perimeter over its cell
    width) is a report there and is not ported; the season check is the total's tolerance."""
    return f"""
  SELECT g.field_id, g.season, coalesce(b.nb, 0) AS total, {area_5070('g.band_4326')} / g.a13 AS expected
  FROM {geom_table} g LEFT JOIN (SELECT field_id, season, count(*) AS nb FROM {bands_table}{in_seasons(seasons, " WHERE")} GROUP BY 1, 2) b
    ON b.field_id = g.field_id AND b.season = g.season
  WHERE NOT g.setback_empty AND g.band_4326 IS NOT NULL{in_seasons(seasons, alias="g.")}"""


def band_check_sql(totals_sql, floor=BAND_TOTAL_REL):
    """One row per season of `totals_sql` (`season`, `total`, `expected`): the band cells total against area(band) / a13, and
    `ok` when they agree within `floor` or within four standard errors of the season's field count, whichever is larger (the
    notebook's `tol = max(BAND_TOTAL_REL, 4 * sd / sqrt(n) / mean)`; a season of one field has no sd and takes the floor)."""
    return f"""
  WITH t AS ({totals_sql}),
  a AS (SELECT season, count(*) AS n_fields, abs(try_divide(sum(total), sum(expected)) - 1) AS off,
               greatest({float(floor)}D, try_divide(try_divide(4 * stddev_samp(total - expected), sqrt(count(*))), avg(expected))) AS tol
        FROM t GROUP BY season)
  SELECT season, n_fields, off, tol, off <= tol AS ok FROM a"""


# ---- the scored pairs and one flow -----------------------------------------------------------------------------------------

def part_attributes(part):
    """The `(dataset, attribute)` pairs a part of the layer holds, as `h3_dataset_measures` names them: the layer's `ATTRIBUTES` for
    a part with tiles of its own, the anomaly and NDVI for the two parts the layer builds from other rows or from HLS scenes."""
    if part == "precip_anomaly":
        return [(part, ANOMALY_ATTR)]
    if part in HLS_DATASETS:
        return [(part, NDVI_ATTR)]
    return list(dict.fromkeys((ds, attr) for _, ds, attr, *_ in ATTRIBUTES if ds == part))


def parts_by_season(parts):
    """`{season: [dataset, ...]}` of the marked parts `<dataset>@<season>` (sorted); a marker that is not a part of the layer is left out."""
    from _fields import season_of_part

    out = {}
    for part in sorted(parts):
        season = season_of_part(part)
        if season is not None:
            out.setdefault(season, []).append(part.rpartition("@")[0])
    return out


def scored_pairs(parts):
    """The `(dataset, attribute, season)` triples the marked parts hold, sorted: the unit of a score flow (NB07's
    `gbx.scored_pairs`)."""
    return sorted((ds, attr, season) for season, datasets in parts_by_season(parts).items() for part in datasets
                  for ds, attr in part_attributes(part))


def mean_pairs(parts):
    """`{season: [(hls dataset, 'ndvi'), ...]}` for each season with an HLS part: what the August mean of that season averages."""
    return {season: [(d, NDVI_ATTR) for d in datasets if d in HLS_DATASETS]
            for season, datasets in parts_by_season(parts).items() if any(d in HLS_DATASETS for d in datasets)}


def score_tag(dataset, attr, season):
    """The stem of one pair: its flow is `score_<tag>`."""
    return f"{dataset}_{attr}_{season}"


def pairs_filter(pairs):
    return " OR ".join(f"(dataset = '{d}' AND attr_name = '{a}')" for d, a in pairs)


def pair_resolution(info, datasets, season):
    """The one H3 resolution the layer holds for `datasets` in `season`, read from the markers of their parts (`staged_part_info`),
    where land recorded the resolution it fitted. Nothing is read from the layer's table: a run-once flow that acts on a table
    the pipeline itself produces sees it empty on its first update. Parts that feed one flow must agree (land checks it)."""
    res = {}
    for dataset in datasets:
        part = f"{dataset}@{int(season)}"
        if "h3_res" not in info.get(part, {}):
            raise ValueError(f"{part}: its marker holds no fitted resolution, so its pair cannot be scored. Fix: run the land task again")
        res[part] = int(info[part]["h3_res"])
    if len(set(res.values())) > 1:
        files = ", ".join(f"_staged/{p}.json" for p in sorted(res))
        raise ValueError(f"the parts of one score flow fit different H3 resolutions {res}, and one score cannot cover them. "
                         f"Fix: check the staged files of these parts ({files} in the raw dir). Removing a marker makes land "
                         "measure that part again, but the pipeline does not rebuild a part it has already gridded: to change a "
                         "held part, use a fresh schema and raw_dir, or drop the bundle's pipeline tables first")
    return next(iter(res.values()))


def season_resolutions(info):
    """`{season: [res, ...]}`: the H3 resolutions of the marked parts of each season, sorted. The links of a season are cut once for
    each (config_nb `dataset_resolutions`)."""
    from _fields import season_of_part

    out = {}
    for part in sorted(info):
        season = season_of_part(part)
        if season is not None and "h3_res" in info[part]:
            out.setdefault(season, set()).add(int(info[part]["h3_res"]))
    return {s: sorted(r) for s, r in out.items()}


# ---- the helpers: one query for each flow that writes a season of a helper table (NB07 cells 5 and 7) -----------------------

def _band_kw(c):
    return {"edge_weight_d_m": c["edge_weight_d_m"], "field_h3_res": c["field_h3_res"], "fanout": FANOUT}


def geom_helper_sql(c, season):
    """The rows of `h3_field_scores_otf_geom` for a season: NB07's `geom_sql` over the fields of the season."""
    return geom_sql(FIELDS_TABLE, [int(season)], setback_m=c["setback_m"], edge_weight_d_m=c["edge_weight_d_m"],
                    field_h3_res=c["field_h3_res"], fanout=FANOUT)


def band_cells_helper_sql(c, season):
    """The rows of `h3_field_scores_otf_band_cells` for a season: NB07's `band_cells_sql` over the season's geometry."""
    return band_cells_sql(GEOM_TABLE, [int(season)], **_band_kw(c))


def _link_cells(season, res):
    return band_cells_for_links(BANDS_TABLE, f"SELECT {int(res)} AS attr_h3_res", seasons=[int(season)])


def raw_links_helper_sql(season, res):
    """The rows of `h3_field_scores_otf_band_links_raw` for a season and one dataset resolution: the k-ring cut of the season's band
    cells (NB07 cell 7: spread the cells over the cluster, then `links_sql`), with the season in a column of its own."""
    spread = f"SELECT /*+ REPARTITION({FANOUT}, field_h3_cellid) */ * FROM ({_link_cells(season, res)})"
    return (f"SELECT /*+ REPARTITION({FANOUT}, attr_h3_res, field_h3_cellid) */ l.*, {int(season)} AS season "
            f"FROM ({links_sql(spread, LINK_K)}) l")


def links_helper_sql(season, res):
    """The rows of `h3_field_scores_otf_band_links` for a season and one dataset resolution: `linked_cells` over the stored raw cut
    of that season and resolution. The season is a column, since a once-flow cannot read its own table to skip the cells that another
    season linked (the notebook does), so each season carries its own links."""
    raw = f"SELECT {LINK_COLUMNS} FROM {RAW_LINKS_TABLE} WHERE season = {int(season)} AND attr_h3_res = {int(res)}"
    return (f"SELECT /*+ REPARTITION({FANOUT}, attr_h3_res, field_h3_cellid) */ l.*, {int(season)} AS season "
            f"FROM ({linked_sql(_link_cells(season, res), LINK_K, raw=raw)}) l")


def season_scores(spark, pairs, season, resolution, mean_rows="all"):
    """The score rows of `pairs` (a list of `(dataset, attribute)`) in `season`, in the columns of `h3_field_scores_otf`.
    `resolution` is the pair's H3 resolution (`pair_resolution`). The
    body builds one plan and runs no action: it reads the helper tables of the season (geometry, band cells, links), persisted once
    for the season, and the layer's rows of the pair, with NB07's `score_res_sql` and `final_sql`. `mean_rows` keeps the
    `ndvi_aug_mean` rows of `final_sql` ('all'), leaves them out ('exclude') or keeps only them ('only')."""
    ids, res = [int(season)], int(resolution)
    measures = f"(SELECT * FROM {MEASURES_TABLE} WHERE ({pairs_filter(pairs)}) AND year(collect_date) = {ids[0]})"
    universe = f"(SELECT DISTINCT dataset, attr_name, collect_date, attr_h3_res FROM {measures})"
    links = f"(SELECT {LINK_COLUMNS} FROM {LINKS_TABLE} WHERE season = {ids[0]} AND attr_h3_res = {res})"
    scores = (f"(SELECT /*+ REPARTITION({FANOUT}, field_id) */ * FROM "
              f"({score_res_sql(res, GEOM_TABLE, BANDS_TABLE, links, measures, universe, seasons=ids, fanout=FANOUT)}))")
    final = final_sql([scores], GEOM_TABLE, BANDS_TABLE, universe, ids)
    if mean_rows != "all":
        op = "=" if mean_rows == "only" else "<>"
        final = f"SELECT * FROM ({final}) WHERE attr_name {op} '{NDVI_MEAN_ATTR}'"
    return spark.sql(final).repartition(FANOUT, "field_id")


def band_check_df(spark, c, seasons):
    """The `scores_band_check` frame: the band total of each of `seasons`, against `area(band) / a13`, over the persisted geometry and
    band cells of the season (nothing is gridded again)."""
    from _fields import or_placeholder

    ids, empty = or_placeholder(seasons)
    out = spark.sql(band_check_sql(band_totals_sql(GEOM_TABLE, BANDS_TABLE, ids)))
    return out.limit(0) if empty else out
