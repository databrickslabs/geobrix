"""The Genie space of Strata: its tables, functions, instructions and example SQL.

Everything here is text and lists (no workspace call), so a test can read it. `genie_task.py` builds the space from it with
`databricks.labs.gbx.genie.build_serialized_space` and `apply_space`, and asks it the agent question for each lease and the basin.
"""

import re

# the preset areas, as the app and the screening functions know them (land/sources.py holds the same two polygons)
HERO_AOI_WKT = "POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))"
ESCARPMENT_AOI_WKT = "POLYGON((-104.62 31.58, -104.58 31.58, -104.58 31.615, -104.62 31.615, -104.62 31.58))"

# the question of the agent act, as the app asks it: for each of the two leases, and for the whole basin
QUESTIONS = {
    "hero": "Wells in Lease A: basin floor on slopes over 10% inside watersheds whose gauges are falling.",
    "escarpment": "Wells in Lease B: escarpment on slopes over 10% inside watersheds whose gauges are falling.",
    "basin": "Which watersheds have wells on slopes over 10% and gauges that are falling?",
}
# Genie takes at most this many instructions: each attached function, each example and the text block count
INSTRUCTION_LIMIT = 100

# the tables of the space (all in the Strata schema) and its functions (the gold ones, in the Strata schema)
TABLES = ["assets", "wells", "silver_federal_land", "silver_pipelines", "silver_roads", "silver_watersheds", "gauges_latest", "rasters", "aoi_raster_stats_preset"]
FUNCTIONS = ["screen_aoi", "wells_on_slope", "steep_wells_by_watershed", "assets_near", "latest_readings", "aoi_raster_stats"]


def title(schema):
    """The title of the space: it names the schema, so a bundle in another schema never replaces this one."""
    return f"Strata screening - {schema}"


def instructions(s):
    """The instruction text of the space. `s` is `catalog.schema` of the Strata tables."""
    return f"""You answer questions about energy assets in the Permian and Pecos basin of Texas and New Mexico. Write every table and function with its full name, `{s}.<name>`.

Leases: the two preset areas have names.
- Lease A, also written "Lease A: basin floor", "the hero" or "the hero AOI": preset name 'hero', polygon {HERO_AOI_WKT}. It is flat.
- Lease B, also written "Lease B: escarpment", "the escarpment" or "the escarpment AOI": preset name 'escarpment', polygon {ESCARPMENT_AOI_WKT}. It is at the foot of the Delaware Mountains and has relief.
A question that names a lease (Lease A, Lease A: basin floor, Lease B, Lease B: escarpment, hero or escarpment) must use that lease and no other: pass its polygon, and its preset name where a function takes one. "This AOI" or "the AOI" with no lease named means Lease A, the app's default lease. A question that names no lease and no area ("which watersheds ...", "how many wells ...") is about the whole basin: do not restrict it to a lease. For any other area the user gives, use the WKT polygon they give, in EPSG:4326 with longitude first.

Use the functions before the tables. They do the spatial work and return plain columns:
- {s}.wells_on_slope(aoi_wkt, min_slope_pct): the wells inside an area whose ground slope is at least min_slope_pct percent, with slope_pct, the HUC-12 watershed (huc12, watershed) and gauges_falling, the number of falling stream gauges in that watershed. For "wells on slopes over 10% inside watersheds whose gauges are falling" call it with 10 and filter gauges_falling > 0. Slope is a percent grade: rise over run times 100.
- {s}.steep_wells_by_watershed(min_slope_pct): the whole basin, no area: one row for each HUC-12 watershed that has a falling gauge, with gauges_falling, wells_total, wells_steep (wells on a slope of at least min_slope_pct percent) and max_slope_pct. For "which watersheds have wells on slopes over 10% and gauges that are falling" call it with 10 and filter wells_steep > 0.
- {s}.screen_aoi(aoi_wkt, aoi_name): one row for each metric of an area (wells by state and status, pipeline_km, federal_land_pct, roads_km, watersheds_hu12, gauges_in_watersheds, gauges_falling, slope and elevation). Pass aoi_name 'hero' for Lease A and 'escarpment' for Lease B, NULL for any other area.
- {s}.assets_near(lon, lat, radius_m): the wells within a distance of a point, nearest first.
- {s}.latest_readings(aoi_wkt): the newest reading of each stream gauge in an area; NULL for all gauges.
- {s}.aoi_raster_stats(aoi_wkt): slope, disturbance and elevation metrics of an area. It takes 10 to 50 seconds; for Lease A or Lease B read {s}.aoi_raster_stats_preset instead (columns aoi_name, metric, value, unit).

Tables: wells (Texas and New Mexico, one row each, status in a common vocabulary: Active, Permitted, Shut-in, Plugged, Dry Hole, Cancelled, Unknown), assets (the registry: one row for each source layer, with its format, CRS and vertex counts), silver_federal_land, silver_pipelines, silver_roads, silver_watersheds (huc_level 4, 8 or 12), gauges_latest (one row for each stream gauge, with trend rising, falling or flat) and rasters (one row for each raster file: kind naip, dem, slope or nlcd, with its footprint; never select the file column).

Rules: geometry columns are GEOMETRY(4326). Use st_intersects, st_distancesphere or the functions, and never compare geometry with =. A trend is falling only when gauges_latest.trend = 'falling'. Round areas and lengths to two decimals. When a function returns no rows, say that nothing matched; do not invent numbers. Return the rows the query gives and nothing else: never add a row of your own (no UNION ALL of a message row such as 'nothing matched'), so an empty answer is an empty table."""


def examples(s):
    """`[(question, sql)]`: the agent question for each lease and for the whole basin, and three more."""
    return [
        (
            QUESTIONS["hero"],
            f"SELECT well_id, state, operator, status, round(slope_pct, 1) AS slope_pct, huc12, watershed, gauges_falling "
            f"FROM {s}.wells_on_slope('{HERO_AOI_WKT}', 10) WHERE gauges_falling > 0 ORDER BY slope_pct DESC",
        ),
        (
            QUESTIONS["escarpment"],
            f"SELECT well_id, state, operator, status, round(slope_pct, 1) AS slope_pct, huc12, watershed, gauges_falling "
            f"FROM {s}.wells_on_slope('{ESCARPMENT_AOI_WKT}', 10) WHERE gauges_falling > 0 ORDER BY slope_pct DESC",
        ),
        (
            QUESTIONS["basin"],
            f"SELECT huc12, watershed, gauges_falling, wells_total, wells_steep, round(max_slope_pct, 1) AS max_slope_pct "
            f"FROM {s}.steep_wells_by_watershed(10) WHERE wells_steep > 0 ORDER BY wells_steep DESC",
        ),
        (
            "Screen Lease B: escarpment, with wells, pipelines, federal land, roads, watersheds, falling gauges and slope.",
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


def names(catalog, schema):
    """`(tables, functions)` with their full names."""
    s = f"{catalog}.{schema}"
    return [f"{s}.{t}" for t in TABLES], [f"{s}.{f}" for f in FUNCTIONS]


def instruction_count(s="c.s"):
    """How many of Genie's instructions the space uses: each attached function, each example, and the text block."""
    return len(FUNCTIONS) + len(examples(s)) + 1


def full_names_in(sql):
    """The `catalog.schema.name` words in a SQL text (a test checks that each is a table or a function of the space)."""
    return sorted(set(re.findall(r"\b[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+\b", sql)))
