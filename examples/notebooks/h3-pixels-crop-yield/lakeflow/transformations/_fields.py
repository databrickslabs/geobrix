"""The corn field polys of a season: the builders of `04_field_polys` (cells 3 and 4) as pure functions.

Each builder keeps the name and the arguments of the notebook function it ports; what the notebook reads from a global
(`csb_iowa`, `FULL_AOI`, the demo counties) is an argument here. `tests/test_fields_scores_parity.py` runs the notebook's own
cells and compares. The res-13 fill of `04_field_polys` (`h3_field_cells`) is not ported: the scores are made on the fly from
the polys alone (`_scores`).

A season past the CSB's last year takes the polys of `proxy_season(season)`, the latest CSB season of its rotation parity, and keeps
its own label: the rows of 2026 are the corn polys of 2024, labelled 2026, with the same `field_id`.

`built_seasons` is the one rule for which seasons the pipeline builds fields, scores and features for: the seasons that have any
part of the dataset layer staged (`<raw dir>/_staged/<dataset>@<season>.json`), the rule the layer's flows follow.
"""
from _config import LAST_CSB_SEASON, proxy_season, staged_parts
from _layer import part_names

CSB_FIRST_SEASON = 2018  # the CSB crop codes run 2018-2025

# config_nb cell 3: the demo area (Story and Boone counties) keeps the corn polys nearest the Story County centre.
DEMO_COUNTIES = ("19169", "19015")  # Story, Boone
DEMO_FIELDS = 3500
STORY_CENTROID = (-93.466093, 42.037538)  # the Census 2023 internal point of Story County (lon, lat)


def cdl_year(season):
    """The season whose CDL column gives the corn polys of `season`: itself while CSB holds it, else `proxy_season` of it."""
    assert season >= CSB_FIRST_SEASON, f"{season}: CSB holds no crop before {CSB_FIRST_SEASON}"
    return proxy_season(season)


def cdl_case(seasons):
    """The SQL that reads each season's corn code from the CDL column that `cdl_year` names."""
    return "CASE s.season " + " ".join(f"WHEN {int(y)} THEN CAST(c.CDL{cdl_year(int(y))} AS INT)" for y in sorted(seasons)) + " END"


def polys_sql(seasons, source="csb_fields_raw", full_aoi=True, demo_counties=DEMO_COUNTIES, demo_fields=DEMO_FIELDS,
              story_centroid=STORY_CENTROID):
    """The SQL of the corn polys of `seasons`, one row per field and season (NB04 `polys`). `source` is the table of CSB polys
    (the notebook's `csb_iowa` temp view; here the pipeline's `csb_fields_raw`)."""
    counties = ", ".join(f"'{c}'" for c in demo_counties)
    limit = "" if full_aoi else f"WHERE rn <= {demo_fields}"
    county_filter = "" if full_aoi else f"AND concat(c.STATEFIPS, c.CNTYFIPS) IN ({counties})"
    lon0, lat0 = story_centroid
    ids = ", ".join(str(int(s)) for s in seasons)
    cdl = cdl_case(seasons)
    return f"""
  WITH seasons AS (SELECT explode(array({ids})) AS season),
  corn AS (
    SELECT CAST(c.CSBID AS STRING) AS field_id, concat(c.STATEFIPS, c.CNTYFIPS) AS county_fips, s.season,
           {cdl} AS cdl_code, st_setsrid(st_geomfromwkb(c.geom), 5070) AS poly_5070
    FROM {source} c CROSS JOIN seasons s WHERE {cdl} = 1 {county_filter}),
  ranked AS (
    SELECT *, st_centroid(poly_5070) AS c_5070,
           row_number() OVER (PARTITION BY season ORDER BY
             st_distance(st_centroid(poly_5070), st_transform(st_geomfromwkt('POINT ({lon0} {lat0})', 4326), 5070)),
             field_id) AS rn
    FROM corn)
  SELECT field_id, county_fips, season, cdl_code, st_area(poly_5070) AS area_m2,
         st_transform(poly_5070, 4326) AS field_poly, st_transform(c_5070, 4326) AS field_centroid,
         st_contains(poly_5070, c_5070) AS centroid_in_poly
  FROM ranked {limit}"""


def season_of_part(part):
    """The season of a part `<dataset>@<season>` of the dataset layer, or None where the marker is not one of the layer's parts."""
    dataset, _, season = part.rpartition("@")
    return int(season) if dataset in part_names() and season.isdigit() else None


def built_seasons(raw):
    """The seasons with any staged part of the dataset layer under `raw`, sorted: the seasons the pipeline builds."""
    return sorted({s for s in map(season_of_part, staged_parts(raw)) if s is not None})


def or_placeholder(seasons):
    """`(seasons for the SQL, is_empty)`: a builder cannot filter on no season, so an empty list builds for one placeholder
    season and the view returns no rows of it."""
    return (list(seasons), False) if seasons else ([LAST_CSB_SEASON], True)


def field_polys_df(spark, c, seasons):
    """The `field_polys` frame for `seasons` (the built seasons), over the CSB polys of `csb_fields_raw`."""
    ids, empty = or_placeholder(seasons)
    df = spark.sql(polys_sql(ids, full_aoi=c["full_aoi"]))
    return df.limit(0) if empty else df
