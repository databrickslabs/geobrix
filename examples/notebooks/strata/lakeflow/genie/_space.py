"""The Genie space of Strata: its tables, functions, instructions and example SQL.

Everything here is text and lists (no workspace call), so a test can read it. `genie_task.py` builds the space from it with
`databricks.labs.gbx.genie.build_serialized_space` and `apply_space`, and asks it the agent question for each lease and the basin.
"""

import re

# the preset areas, as the app and the screening functions know them (land/sources.py holds the same two polygons)
HERO_AOI_WKT = "POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))"
ESCARPMENT_AOI_WKT = "POLYGON((-103.86 31.88, -103.82 31.88, -103.82 31.92, -103.86 31.92, -103.86 31.88))"

# the question of the agent act, as the app asks it: for each of the two leases, and for the whole basin
QUESTIONS = {
    "hero": "New pads on Lease A: basin floor since 2012 with no well within 100 m, and how far is each from the nearest pipeline?",
    "escarpment": "New pads on Lease B: Pecos breaks since 2012 with no well within 100 m, and how far is each from the nearest pipeline?",
    "basin": "Which watersheds have wells on slopes over 10% and gauges that are falling?",
}
# Genie takes at most this many instructions: each attached function, each example and the text block count
INSTRUCTION_LIMIT = 100

# the tables of the space (all in the Strata schema) and its functions (the gold ones, in the Strata schema)
TABLES = ["assets", "wells", "silver_federal_land", "silver_public_land", "silver_pipelines", "silver_roads", "silver_watersheds", "gauges_latest", "rasters", "aoi_raster_stats_preset", "change_polygons", "change_summary"]
FUNCTIONS = ["screen_aoi", "wells_on_slope", "steep_wells_by_watershed", "assets_near", "latest_readings", "aoi_raster_stats"]
# At a scale tier (the pipeline built the silver_scale_* tables, the scale job screened them), the space also reads the statewide layers and the
# screening of the seven-county footprint. `genie_task.py` adds them when the tables are there, so a hero workspace keeps the space above.
SCALE_TABLES = ["silver_scale_wells", "silver_scale_pipelines", "silver_scale_leases", "scale_screening", "scale_screening_aoi"]
SCALE_FUNCTIONS = ["scale_screened"]
SCALE_QUESTION = "Which lease-sized cells of Loving and Ward hit the most asset classes?"


def title(schema):
    """The title of the space: it names the schema, so a bundle in another schema never replaces this one."""
    return f"Strata screening - {schema}"


def scale_instructions(s):
    """The text the space adds at a scale tier: the statewide layers and the footprint screening."""
    return f"""

Scale tier: the statewide layers of the pipeline and the screening of the seven-county footprint (Loving, Ward, Reeves, Culberson and Pecos in Texas, Eddy and Lea in New Mexico).
- {s}.scale_screened(aoi, n): the top n lease-sized cells (0.04 degrees, about 3.8 by 4.4 km) of an area, best first (most asset classes hit, then most active wells, then most pipeline km). aoi is 'aoi_s' (Loving and Ward, also written AOI-S), 'footprint' (the seven counties) or a county name.
- {s}.scale_screening (one row per cell: county, wells by status, buildings, storage tanks, pipeline, road and power line km, leases and their acres, classes_hit) and {s}.scale_screening_aoi (the same summed for aoi_s, the footprint and each county).
- {s}.silver_scale_wells (every well of Texas and New Mexico, about 1.5 million, the columns of wells plus x and y), {s}.silver_scale_pipelines (the Texas RRC and EIA pipelines) and {s}.silver_scale_leases (federal BLM and Texas GLO leases). Questions about the basin's two leases, slopes, watersheds or gauges use the tables and functions above, not these."""


def instructions(s, scale=False):
    """The instruction text of the space. `s` is `catalog.schema` of the Strata tables; `scale` adds the scale tier's text."""
    return _hero_instructions(s) + (scale_instructions(s) if scale else "")


def _hero_instructions(s):
    return f"""You answer questions about energy assets in the Permian and Pecos basin of Texas and New Mexico. Write every table and function with its full name, `{s}.<name>`.

Leases: the two preset areas have names.
- Lease A, also written "Lease A: basin floor", "the hero" or "the hero AOI": preset name 'hero', polygon {HERO_AOI_WKT}. It is flat.
- Lease B, also written "Lease B: Pecos breaks", "the Pecos breaks" or "the escarpment AOI": preset name 'escarpment', polygon {ESCARPMENT_AOI_WKT}. It is on the breaks of the Pecos River, mostly in Loving County, and has relief.
A question that names a lease (Lease A, Lease A: basin floor, Lease B, Lease B: Pecos breaks, hero or escarpment) must use that lease and no other: pass its polygon, and its preset name where a function takes one. "This AOI" or "the AOI" with no lease named means Lease A, the app's default lease. A question that names no lease and no area ("which watersheds ...", "how many wells ...") is about the whole basin: do not restrict it to a lease. For any other area the user gives, use the WKT polygon they give, in EPSG:4326 with longitude first.

Use the functions before the tables. They do the spatial work and return plain columns:
- {s}.wells_on_slope(aoi_wkt, min_slope_pct): the wells inside an area whose ground slope is at least min_slope_pct percent, with slope_pct, the HUC-12 watershed (huc12, watershed) and gauges_falling, the number of falling stream gauges in that watershed. For "wells on slopes over 10% inside watersheds whose gauges are falling" call it with 10 and filter gauges_falling > 0. Slope is a percent grade: rise over run times 100.
- {s}.steep_wells_by_watershed(min_slope_pct): the whole basin, no area: one row for each HUC-12 watershed that has a falling gauge, with gauges_falling, wells_total, wells_steep (wells on a slope of at least min_slope_pct percent) and max_slope_pct. For "which watersheds have wells on slopes over 10% and gauges that are falling" call it with 10 and filter wells_steep > 0.
- {s}.screen_aoi(aoi_wkt, aoi_name): one row for each metric of an area (wells by state and status, pipeline_km, federal_land_pct (the share on federal land), public_land_pct (the share on federal land and on state and university trust surface, split by owner in its detail, with the share on State mineral estate under private surface noted apart), roads_km, watersheds_hu12, gauges_in_watersheds, gauges_falling, slope and elevation). Pass aoi_name 'hero' for Lease A and 'escarpment' for Lease B, NULL for any other area.
- {s}.assets_near(lon, lat, radius_m): the wells within a distance of a point, nearest first.
- {s}.latest_readings(aoi_wkt): the newest reading of each stream gauge in an area; NULL for all gauges.
- {s}.aoi_raster_stats(aoi_wkt): slope, disturbance and elevation metrics of an area. It takes 10 to 50 seconds; for Lease A or Lease B read {s}.aoi_raster_stats_preset instead (columns aoi_name, metric, value, unit).

Tables: wells (Texas and New Mexico, one row each, status in a common vocabulary: Active, Permitted, Shut-in, Plugged, Dry Hole, Cancelled, Unknown), assets (the registry: one row for each source layer, with its format, CRS and vertex counts), silver_federal_land (federal land only), silver_public_land (public and trust land: federal, New Mexico State Trust, Texas Permanent School Fund and University Lands, with owner_class, owner_name, state and acres; owner_class 'TX PSF minerals (surface sold)' is mineral estate under private surface, not surface ownership; Texas has little federal land, so for Texas use this table), silver_pipelines, silver_roads, silver_watersheds (huc_level 4, 8 or 12), gauges_latest (one row for each stream gauge, with trend rising, falling or flat), change_polygons (the ground that is new since the oldest 4-band NAIP flight, 2012, in the newest, 2024: one row for each patch, with geometry, acres, first_year, last_year, is_pad for a cleared pad, has_well_100m, nearest_well_m and window_name; a pad is on a lease when the centroid of its geometry is inside the lease polygon: st_contains(<lease polygon>, st_centroid(geometry))), change_summary (one row for each lease: disturbed_acres_new, new_pads, pads_without_well_100m) and rasters (one row for each raster file: kind naip, dem, slope or nlcd, with its footprint; never select the file column).

Rules: geometry columns are GEOMETRY(4326). Use st_intersects, st_distancesphere (it takes points only) or the functions; for the distance of a patch or a well to a line, a pipeline or a road, use st_distance on geometry transformed to EPSG:5070 (metres), and never compare geometry with =. A trend is falling only when gauges_latest.trend = 'falling'. Round areas and lengths to two decimals. When a function returns no rows, say that nothing matched; do not invent numbers. Return the rows the query gives and nothing else: never add a row of your own (no UNION ALL of a message row such as 'nothing matched'), so an empty answer is an empty table."""


def examples(s, scale=False):
    """`[(question, sql)]`: the agent question for each lease and for the whole basin, three more, and one of the scale tier with `scale`."""
    extra = [(SCALE_QUESTION, f"SELECT cell_id, county, classes_hit, wells_active, buildings, storage_tanks, round(pipeline_km, 1) AS pipeline_km FROM {s}.scale_screened('aoi_s', 10)")]
    return _hero_examples(s) + (extra if scale else [])


def _new_pads_sql(s, wkt):
    """The new pads of a lease with no well within 100 m, and the distance of each to the nearest pipeline, nearest first."""
    return (
        f"WITH pads AS (SELECT id, acres, first_year, last_year, nearest_well_m, st_transform(st_centroid(geometry), 5070) AS c "
        f"FROM {s}.change_polygons WHERE is_pad AND NOT has_well_100m AND st_contains(st_geomfromtext('{wkt}', 4326), st_centroid(geometry))) "
        f"SELECT p.id, round(p.acres, 2) AS acres, p.first_year, p.last_year, round(p.nearest_well_m) AS nearest_well_m, "
        f"round(min(st_distance(p.c, st_transform(l.geom, 5070)))) AS nearest_pipeline_m "
        f"FROM pads p CROSS JOIN {s}.silver_pipelines l GROUP BY p.id, p.acres, p.first_year, p.last_year, p.nearest_well_m ORDER BY nearest_pipeline_m"
    )


def _hero_examples(s):
    return [
        (QUESTIONS["hero"], _new_pads_sql(s, HERO_AOI_WKT)),
        (QUESTIONS["escarpment"], _new_pads_sql(s, ESCARPMENT_AOI_WKT)),
        (
            QUESTIONS["basin"],
            f"SELECT huc12, watershed, gauges_falling, wells_total, wells_steep, round(max_slope_pct, 1) AS max_slope_pct "
            f"FROM {s}.steep_wells_by_watershed(10) WHERE wells_steep > 0 ORDER BY wells_steep DESC",
        ),
        (
            "Screen Lease B: Pecos breaks, with wells, pipelines, federal and public land, roads, watersheds, falling gauges and slope.",
            f"SELECT metric, value, unit, detail FROM {s}.screen_aoi('{ESCARPMENT_AOI_WKT}', 'escarpment')",
        ),
        (
            "Which wells are within 500 metres of longitude -103.65, latitude 31.98?",
            f"SELECT asset_id, state, operator, status, round(distance_m) AS distance_m FROM {s}.assets_near(-103.65, 31.98, 500)",
        ),
        (
            "Which stream gauges are falling, and which HUC-12 watersheds are they in?",
            f"SELECT g.gauge_id, round(g.value, 2) AS value, w.huc, w.name AS watershed FROM {s}.gauges_latest g "
            f"JOIN {s}.silver_watersheds w ON st_intersects(w.geom, g.geom) AND w.huc_level = 12 WHERE g.trend = 'falling' ORDER BY g.gauge_id",
        ),
    ]


def names(catalog, schema, scale=False):
    """`(tables, functions)` with their full names; `scale` adds the scale tier's."""
    s = f"{catalog}.{schema}"
    tables, functions = TABLES + (SCALE_TABLES if scale else []), FUNCTIONS + (SCALE_FUNCTIONS if scale else [])
    return [f"{s}.{t}" for t in tables], [f"{s}.{f}" for f in functions]


def instruction_count(s="c.s", scale=False):
    """How many of Genie's instructions the space uses: each attached function, each example, and the text block."""
    return len(names("c", "s", scale)[1]) + len(examples(s, scale)) + 1


def full_names_in(sql):
    """The `catalog.schema.name` words in a SQL text (a test checks that each is a table or a function of the space)."""
    return sorted(set(re.findall(r"\b[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+\b", sql)))
