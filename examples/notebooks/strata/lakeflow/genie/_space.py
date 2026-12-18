"""The Genie space of Strata: its tables, functions, instructions and example SQL.

Everything here is text and lists (no workspace call), so a test can read it. `genie_task.py` builds the space from it with
`databricks.labs.gbx.genie.build_serialized_space` and `apply_space`, and asks it the agent question for each lease and the basin.
"""

import re

# the preset areas, as the app and the screening functions know them (land/sources.py holds the same two polygons)
HERO_AOI_WKT = "POLYGON((-103.86 31.98, -103.82 31.98, -103.82 32.02, -103.86 32.02, -103.86 31.98))"
ESCARPMENT_AOI_WKT = "POLYGON((-103.86 31.88, -103.82 31.88, -103.82 31.92, -103.86 31.92, -103.86 31.88))"

# the question of the agent act, as the app asks it: for each of the two leases, and for the whole basin. The basin question is the one the app's
# Agent dock starts with (Q3): it reads only the change tables, so a workspace that has not run the telemetry replay still gets rows
STEEP_QUESTION = "Which watersheds have wells on slopes over 10% and gauges that are falling?"
QUESTIONS = {
    "hero": "New pads on Lease A: basin floor since 2012 with no well within 100 m, and how far is each from the nearest pipeline?",
    "escarpment": "New pads on Lease B: Pecos breaks since 2012 with no well within 100 m, and how far is each from the nearest pipeline?",
    "basin": "Where has new ground been cleared since 2012 with no well on it yet? Rank the patches by distance to the nearest pipeline.",
}
# Genie takes at most this many instructions: each attached function, each example and the text block count
INSTRUCTION_LIMIT = 100

# the tables of the space (all in the Strata schema) and its functions (the gold ones, in the Strata schema)
TABLES = ["assets", "wells", "wells_proximity", "pipeline_corridor_1km", "wells_public_land", "silver_federal_land", "silver_public_land", "silver_pipelines", "silver_roads", "silver_watersheds", "gauges_latest", "rasters", "aoi_raster_stats_preset", "change_polygons", "change_summary"]
FUNCTIONS = ["screen_aoi", "wells_on_slope", "steep_wells_by_watershed", "assets_near", "latest_readings", "aoi_raster_stats", "raster_values_at_points"]
# What reads a raster through `gbx_rst_fromfile`, which has no Unity Catalog function in 0.6.1 (the same names as `raster.FROMFILE_FUNCTIONS`, and the preset
# table that `aoi_raster_stats` fills): where one is not in the schema, the space is built without it (`skip` of `names`, `instructions` and `examples`).
RASTER_FUNCTIONS = ("screen_aoi", "wells_on_slope", "aoi_raster_stats", "raster_values_at_points")
RASTER_TABLES = ("aoi_raster_stats_preset",)
# The GeoBrix Unity Catalog functions `raster_values_at_points` (serving/sql/raster_values_at_points.sql) calls (`gbx_rst_fromfile` too, which has no Unity Catalog function in 0.6.1 and is not listed), in the GeoBrix schema of the
# deployment (`<catalog>.<schema>_gbx`, or the bundle's gbx_uc_schema). They are NOT attached to the space: Genie's chat mode cannot plan with a
# function that has a FILE or a GEOMETRY parameter, and with one attached it writes no SQL at all (only suggested questions). So the space
# attaches the Strata-owned wrapper, whose parameters are plain types, and the identities that ask it still need EXECUTE on these, which the
# wrapper runs (serving/_serving.py `GENIE_GBX_FUNCTIONS` grants it).
GBX_FUNCTIONS = ["gbx_rst_samplepoints"]
# At a scale tier the space also reads two parts, each added only where its objects are (`genie_task.py` checks them), so a workspace that has one keeps
# it and a hero workspace keeps the space above:
# - the screening of the seven-county footprint, made by the scale job's screening task (the two tables and the function come from it together). The
#   scale question needs only this part.
# - the statewide layers (the pipeline's silver_scale_* tables), which the screening is computed from but the question does not read.
# At any tier the space also reads the ground around each stream gauge, precomputed (the serving task's `gauge_stats` step makes the table where there
# are gauge readings; `genie_task.py` checks it): a question about the 2 km around a gauge is a join of two plain tables, with no raster read
# and no Unity Catalog function that reads a FILE.
GAUGE_TABLES = ["gauge_ground_stats"]
GAUGE_QUESTION = "Draw a 2 km circle around the falling stream gauge with the lowest latest reading, and tell me how steep, how high and how disturbed the ground around it is."
SCREENING_TABLES = ["scale_screening", "scale_screening_aoi"]
SCREENING_FUNCTIONS = ["scale_screened"]
STATEWIDE_TABLES = ["silver_scale_wells", "silver_scale_pipelines", "silver_scale_leases"]
SCALE_TABLES = STATEWIDE_TABLES + SCREENING_TABLES
SCALE_FUNCTIONS = SCREENING_FUNCTIONS
SCALE_QUESTION = "Which lease-sized cells of Loving and Ward hit the most asset classes?"


def title(schema):
    """The title of the space: it names the schema, so a bundle in another schema never replaces this one."""
    return f"Strata screening - {schema}"


def scale_instructions(s, screening=True, statewide=True):
    """The text the space adds at a scale tier: the footprint screening (`screening`) and the statewide layers (`statewide`); a line that names an object is there only with its part."""
    footprint = "Loving, Ward, Reeves, Culberson and Pecos in Texas, Eddy and Lea in New Mexico"
    if screening and statewide:
        head = f"Scale tier: the statewide layers of the pipeline and the screening of the seven-county footprint ({footprint})."
    elif screening:
        head = f"Scale tier: the screening of the seven-county footprint ({footprint})."
    else:
        head = "Scale tier: the statewide layers of the pipeline."
    lines = []
    if screening:
        lines += [
            f"- {s}.scale_screened(aoi, n): the top n lease-sized cells (0.04 degrees, about 3.8 by 4.4 km) of an area, best first (most asset classes hit, then most active wells, then most pipeline km). aoi is 'aoi_s' (Loving and Ward, also written AOI-S), 'footprint' (the seven counties) or a county name.",
            f"- {s}.scale_screening (one row per cell: county, wells by status, buildings, storage tanks, pipeline, road and power line km, leases and their acres, classes_hit) and {s}.scale_screening_aoi (the same summed for aoi_s, the footprint and each county).",
        ]
    if statewide:
        lines.append(
            f"- {s}.silver_scale_wells (every well of Texas and New Mexico, about 1.5 million, the columns of wells plus x and y), {s}.silver_scale_pipelines (the Texas RRC and EIA pipelines) and {s}.silver_scale_leases (federal BLM and Texas GLO leases)."
        )
    lines[-1] += " Questions about the basin's two leases, slopes, watersheds or gauges use the tables and functions above, not these."
    return "\n\n" + head + "\n" + "\n".join(lines)


def gbx_schema_of(catalog, schema, gbx_schema=None):
    """The `catalog.schema` of the GeoBrix functions: the bundle's gbx_uc_schema, else `<catalog>.<schema>_gbx` (as the serving task finds it)."""
    return gbx_schema or f"{catalog}.{schema}_gbx"


def gauge_instructions(s):
    """The text the space adds where `gauge_ground_stats` is: the ground around a gauge is read from it, never from a raster function."""
    return (
        f"\n\nGround around a stream gauge (precomputed): {s}.gauge_ground_stats has one row for each gauge and metric (gauge_id, metric, value, unit): "
        "slope_gt_10pct_acres, disturbed_acres, mean_slope_pct, min_elevation_m, max_elevation_m, mean_elevation_m over the 2 km circle around that gauge. "
        "For any question about the slope, height or disturbance within 2 km of a gauge, join gauge_ground_stats to gauges_latest on gauge_id and do NOT call "
        "aoi_raster_stats. Return gauge_id, ts, the latest reading as latest_value, circle_wkt (the 2 km circle of the gauge as WKT, which the map draws: "
        "st_astext(st_transform(st_buffer(st_transform(geom, 5070), 2000), 4326))), metric, value and unit."
    )


def instructions(s, screening=False, statewide=False, gauges=False, skip=()):
    """The instruction text of the space. `s` is `catalog.schema` of the Strata tables; `screening` and `statewide` add the text of that part of the scale tier,
    `gauges` the precomputed ground around each gauge. `skip` names functions that are not there: their lines are left out."""
    hero = _without(_hero_instructions(s), s, skip) if skip else _hero_instructions(s)
    return hero + (scale_instructions(s, screening, statewide) if screening or statewide else "") + (gauge_instructions(s) if gauges else "")


def _without(text, s, skip):
    """`text` without the line that describes each function of `skip`, and without the rules of `raster_values_at_points` when it is one of them."""
    heads = tuple(f"- {s}.{f}(" for f in skip if f in FUNCTIONS)
    out, rules = [], False
    for line in text.split("\n"):
        if "raster_values_at_points" in skip and line.startswith("Raster values at points ("):
            rules = True  # the paragraph and the bullets under it, up to the blank line after them
            continue
        if rules:
            if line.startswith("- ") or line == "":
                if line == "":
                    rules = False
                continue
            rules = False
        if line.startswith(heads):
            continue
        out.append(line)
    return "\n".join(out)


def _hero_instructions(s):
    return f"""You answer questions about energy assets in the Permian and Pecos basin of Texas and New Mexico. Write every table and function with its full name, `{s}.<name>`.

Leases: the two preset areas have names.
- Lease A, also written "Lease A: basin floor", "the hero" or "the hero AOI": preset name 'hero', polygon {HERO_AOI_WKT}. It is flat.
- Lease B, also written "Lease B: Pecos breaks", "the Pecos breaks" or "the escarpment AOI": preset name 'escarpment', polygon {ESCARPMENT_AOI_WKT}. It is on the breaks of the Pecos River, mostly in Loving County, and has relief.
A question that names a lease (Lease A, Lease A: basin floor, Lease B, Lease B: Pecos breaks, hero or escarpment) must use that lease and no other: pass its polygon, and its preset name where a function takes one. "This AOI" or "the AOI" with no lease named means Lease A, the app's default lease. A question that names no lease and no area ("which watersheds ...", "how many wells ...") is about the whole basin: do not restrict it to a lease. For any other area the user gives, use the WKT polygon they give, in EPSG:4326 with longitude first.

Use the functions before the tables. They do the spatial work and return plain columns:
- {s}.wells_on_slope(aoi_wkt, min_slope_pct): the wells inside an area whose ground slope is at least min_slope_pct percent, with slope_pct, the HUC-12 watershed (huc12, watershed) and gauges_falling, the number of falling stream gauges in that watershed. For "wells on slopes over 10% inside watersheds whose gauges are falling" call it with 10 and filter gauges_falling > 0. Slope is a percent grade: rise over run times 100.
- {s}.steep_wells_by_watershed(min_slope_pct): the whole basin, no area: one row for each HUC-12 watershed that has a falling gauge and at least one well on a slope of at least min_slope_pct percent, with gauges_falling, wells_total, wells_steep (the wells on that slope, at least 1 in every row) and max_slope_pct. For "which watersheds have wells on slopes over 10% and gauges that are falling" call it with 10 and return its rows as they are: it already leaves out the watersheds with no steep well.
- {s}.screen_aoi(aoi_wkt, aoi_name): one row for each metric of an area (wells by state and status, pipeline_km, federal_land_pct (the share on federal land), public_land_pct (the share on federal land and on state and university trust surface, split by owner in its detail, with the share on State mineral estate under private surface noted apart), roads_km, watersheds_hu12, gauges_in_watersheds, gauges_falling, slope and elevation). Pass aoi_name 'hero' for Lease A and 'escarpment' for Lease B, NULL for any other area.
- {s}.assets_near(lon, lat, radius_m): the wells within a distance of a point, nearest first.
- {s}.latest_readings(aoi_wkt): the newest reading of each stream gauge in an area; NULL for all gauges.
- {s}.aoi_raster_stats(aoi_wkt): slope, disturbance and elevation metrics of an area. It takes 10 to 50 seconds; for Lease A or Lease B read {s}.aoi_raster_stats_preset instead (columns aoi_name, metric, value, unit). Call it once for each area the question asks about (a polygon, a circle or a box): never for each row of a table, each well, each cell or in a loop.
- {s}.raster_values_at_points(raster_kind, points, exact): the value of a raster at each of a set of points, one row for each point (id, value, read_pixel_m). points is one JSON string of all the points (see the rules below). raster_kind is 'dem' (elevation in m), 'slope' (percent grade) or 'nlcd' (land cover class). It is for a raster value at points, as the rules below say.

Tables: wells (Texas and New Mexico, one row each, status in a common vocabulary: Active, Permitted, Shut-in, Plugged, Dry Hole, Cancelled, Unknown), assets (the registry: one row for each source layer, with its format, CRS and vertex counts), silver_federal_land (federal land only), silver_public_land (public and trust land: federal, New Mexico State Trust, Texas Permanent School Fund and University Lands, with owner_class, owner_name, state and acres; owner_class 'TX PSF minerals (surface sold)' is mineral estate under private surface, not surface ownership; Texas has little federal land, so for Texas use this table), silver_pipelines, silver_roads, silver_watersheds (huc_level 4, 8 or 12), gauges_latest (one row for each stream gauge, with trend rising, falling or flat), change_polygons (the ground that is new since the oldest 4-band NAIP flight, 2012, in the newest, 2024: one row for each patch, any new ground, with geometry, acres, first_year, last_year, is_pad (a patch of 1 to 5 acres, a cleared pad), has_well_100m (a well record within 100 m of the patch), nearest_well_m, nearest_pipeline_m and window_name; "new ground" or "cleared ground" is every patch, "no well on it yet" is has_well_100m = false, and only a question that says pads uses is_pad; a pad is on a lease when the centroid of its geometry is inside the lease polygon: st_contains(<lease polygon>, st_centroid(geometry))), change_summary (one row for each lease: disturbed_acres_new, new_pads, pads_without_well_100m) and rasters (one row for each raster file of every kind: naip, the aerial imagery, in many files, one for each flight tile and year; dem, the 10 m elevation; slope, the 10 m percent grade; nlcd, the 30 m land cover; with its footprint, crs and res_m; never select the file column. A question about which rasters we hold, how many, or what they cover counts and lists every row of every kind, grouped by kind: never only the naip rows).

Rules: geometry columns are GEOMETRY(4326). Use st_intersects, st_distancesphere (it takes points only) or the functions; for the distance of a patch or a well to a line, a pipeline or a road, use st_distance on geometry transformed to EPSG:5070 (metres), and never compare geometry with =. The distance of a patch or a pad to a pipeline or a road is always measured from the centroid of the patch, in metres: st_distance(st_transform(st_centroid(geometry), 5070), st_transform(<line geom>, 5070)); never from its edge (for a pipeline, change_polygons.nearest_pipeline_m is that distance already). Build every buffer, circle or box around a feature or a point in EPSG:5070 metres (st_buffer on st_transform(geom, 5070); a box is st_envelope of that buffer), never in degrees, then st_transform it back to 4326 and pass its WKT to a function that takes a polygon. When a list or a ranking needs an attribute from another table (the watershed, the landowner, the county of each well), rank or list first and add the attribute with a LEFT JOIN: never INNER JOIN the lookup, or filter on its columns, before the ranking, because that drops every row the lookup has no match for (the highest well lay in no watershed) and the answer is then wrong; a blank attribute is the answer for such a row. To compare areas or leases, return one row for each area (GROUP BY the area name, or one UNION branch for each): never build a column for each area with MAX(CASE ...) unless every one of those expressions also tests the area, because a column for one lease that does not test the lease takes the largest value of all the leases. A trend is falling only when gauges_latest.trend = 'falling'. Round areas and lengths to two decimals. When a function returns no rows, say that nothing matched; do not invent numbers. Return the rows the query gives and nothing else: never add a row of your own (no UNION ALL of a message row such as 'nothing matched'), so an empty answer is an empty table.

Precomputed distances, corridors and land: prefer them to computing st_distance, a buffer or a spatial join of the wells at query time. {s}.wells_proximity has one row for each well (well_id, status, state, nearest_pipeline_m, nearest_road_m): the metres to the nearest pipeline and to the nearest road, measured once in EPSG:5070 (roads of subtype 'road' only). Any question that asks how near or how far wells are from pipelines or roads is a filter on it ("within 500 m of a pipeline" is nearest_pipeline_m <= 500; "more than 3 km from any road" is nearest_road_m > 3000; "near a pipeline but far from a road" is both), joined to {s}.wells by well_id only when the operator, the geometry or another column of the well is needed. {s}.pipeline_corridor_1km holds the ground within 1 km of any pipeline as a few polygons that do not overlap (corridor_id, geom, area_km2): anything "within 1 km of a pipeline" (public land, wells, patches, watersheds) is st_intersects(<feature>.geom, c.geom) against it, and an area inside the corridor is the sum over its rows of st_area(st_transform(st_intersection(<feature>.geom, c.geom), 5070)); never buffer or union the pipelines yourself for 1 km. {s}.wells_public_land has one row for each well on public land with the owner of that land (well_id, status, state, feature_id, owner_class, owner_name): "wells on BLM land", "wells on University Lands or State Trust land" and "wells on that owner's land" are a filter and COUNT(DISTINCT well_id) on it, never a spatial join of wells to {s}.silver_public_land (a well on two overlapping features has two rows). {s}.change_polygons carries its distances too: nearest_pipeline_m (metres from the centroid of the patch to the nearest pipeline, EPSG:5070) and nearest_well_m. Ranking the patches by their distance to the nearest pipeline is ORDER BY nearest_pipeline_m on that table, with no join to {s}.silver_pipelines and no st_distance; the patches with no well on them are has_well_100m = false. The distance joins below are for what these do not cover: another distance, another layer, or a distance from something that is not a well or a patch.

Distance joins: to find the features of one table within a distance of another, or farther than a distance from any of it, first prefilter the pairs with st_intersects(b.geom, st_buffer(a.geom, <margin in degrees>)) (1 km is 0.0125 degree east-west at this latitude, so use at least 0.0125 degrees for each kilometre of the distance, a margin of 0.04 for 3 km; a smaller margin misses features and returns too many far ones), then compute st_distance on EPSG:5070 geometry for the pairs that pass and apply the distance test; st_dwithin(a, b, metres) on EPSG:5070 geometry is also available. Never put st_distance alone in a join predicate, and never cross join two large tables (wells, pipelines, roads, land). A feature with no pair after the prefilter is farther than the margin: keep it with a LEFT JOIN when the question asks for "farther than" or "no ... within". The prefilter only runs as a fast spatial join when both geometries are plain columns of their own tables: never carry a geometry through a GROUP BY or an aggregate (any_value, first) and join on it afterwards, and never use a geometry column of the outer query inside a subquery (a correlated scalar subquery, EXISTS or IN: the warehouse rejects it, and a distance there is slow): to say which watershed, land or county each well is in, LEFT JOIN that table on st_intersects. Never GROUP BY, SELECT DISTINCT or PARTITION BY a geometry column (the warehouse rejects it): group on an id (well_id, feature_id, huc) and join the geometry back from the table afterwards. Group on ids, then join the ids back to the table for its geometry before the next distance join (for "near A but far from B": the ids near A, join them back to the table, then the distance to B for those wells only). For roads use subtype = 'road'.

Raster values at points (the elevation, slope or land cover at wells, gauges or other points; {s}.aoi_raster_stats gives area totals, not point values): call {s}.raster_values_at_points once with all the points in one JSON string. It picks the raster file and reads it itself.
- Build the string in one scalar subquery and pass it as the second argument: (SELECT to_json(collect_list(struct(<key column> AS id, st_x(geom) AS lon, st_y(geom) AS lat))) FROM <table> WHERE ...). Join the rows it returns back to the table by id. Never write the points out as a literal, and never build them as separate arrays.
- Without exact (or exact false) it is one fast read over the box of the points: at the raster's own pixel size, or a coarser one when the points cover a large area (read_pixel_m says which). Say the pixel size when it is coarser than res_m in {s}.rasters.
- A ranking by a raster value (the highest, the lowest, the top N at points): the first call, without exact, only shortlists. Keep a shortlist of at most 3 times the number asked for (30 for a top 10), build a new string from only the shortlisted points, and call it again with exact true, which reads the raster at its own pixel size around those points. Rank and report the values of that second call, and say that the shortlist came from a coarse read. Use exact true for 30 points or fewer, never for the full set.
- Never call it once for each row of the full set of points (one call, one string), and never call {s}.aoi_raster_stats for a value at a point. A point with a NULL value, or with no row in the result, is outside the raster: count those points (the points sent less the rows with a value) and say how many; rank or filter only the points that have a value.

Answer text: every count, total, number or place name you write in the answer must come from a query result in this conversation; never estimate, recount or add up numbers in prose, and when a figure is not in a result, run a query for it or leave it out. Write a longitude west of Greenwich as a negative number or with W (never E).

When no attached table or function answers a question, say what is missing and stop: do not look for a workaround with repeated or per-row calls. A breakdown the tables do not carry (wells have a state, not a county) is answered by the column that exists, and say so; do not rebuild it from the cells of another table."""


def gauge_example(s):
    """The example of the gauge question: the lowest falling gauge joined to its precomputed ground, with the columns the app draws the answer from
    (`gauge_id` for the gauge, `circle_wkt` for the 2 km circle)."""
    return (
        GAUGE_QUESTION,
        f"WITH low AS (SELECT gauge_id, ts, value AS latest_value, st_astext(st_transform(st_buffer(st_transform(geom, 5070), 2000), 4326)) AS circle_wkt FROM {s}.gauges_latest "
        f"WHERE trend = 'falling' AND value IS NOT NULL ORDER BY value ASC, gauge_id LIMIT 1) "
        f"SELECT l.gauge_id, l.ts, l.latest_value, l.circle_wkt, s.metric, round(s.value, 2) AS value, s.unit FROM low l LEFT JOIN {s}.gauge_ground_stats s ON s.gauge_id = l.gauge_id ORDER BY s.metric",
    )


def examples(s, screening=False, gauges=False, skip=()):
    """`[(question, sql)]`: the agent question for each lease and for the whole basin, four more, the scale question with `screening` (it reads the screening only)
    and the gauge question with `gauges`. An example whose SQL calls a function of `skip` is left out."""
    extra = [(SCALE_QUESTION, f"SELECT cell_id, county, classes_hit, wells_active, buildings, storage_tanks, round(pipeline_km, 1) AS pipeline_km FROM {s}.scale_screened('aoi_s', 10)")]
    out = _hero_examples(s) + (extra if screening else []) + ([gauge_example(s)] if gauges else [])
    return [(q, sql) for q, sql in out if not any(f"{s}.{f}(" in sql for f in skip)]


def _new_pads_sql(s, wkt):
    """The new pads of a lease with no well within 100 m, and the distance of each to the nearest pipeline (a column of the table), nearest first."""
    return (
        f"SELECT id, round(acres, 2) AS acres, first_year, last_year, round(nearest_well_m) AS nearest_well_m, round(nearest_pipeline_m) AS nearest_pipeline_m "
        f"FROM {s}.change_polygons WHERE is_pad AND NOT has_well_100m AND st_contains(st_geomfromtext('{wkt}', 4326), st_centroid(geometry)) "
        f"ORDER BY nearest_pipeline_m"
    )


def _hero_examples(s):
    return [
        (QUESTIONS["hero"], _new_pads_sql(s, HERO_AOI_WKT)),
        (QUESTIONS["escarpment"], _new_pads_sql(s, ESCARPMENT_AOI_WKT)),
        (
            QUESTIONS["basin"],
            f"SELECT id, window_name, round(acres, 2) AS acres, first_year, last_year, round(nearest_well_m) AS nearest_well_m, "
            f"round(nearest_pipeline_m) AS nearest_pipeline_m FROM {s}.change_polygons WHERE NOT has_well_100m ORDER BY nearest_pipeline_m",
        ),
        (
            STEEP_QUESTION,
            f"SELECT huc12, watershed, gauges_falling, wells_total, wells_steep, round(max_slope_pct, 1) AS max_slope_pct "
            f"FROM {s}.steep_wells_by_watershed(10) ORDER BY wells_steep DESC",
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


def names(catalog, schema, screening=False, statewide=False, gauges=False, skip=()):
    """`(tables, functions)` with their full names, all in the Strata schema; `statewide` and `screening` add that part of the scale tier, `gauges` the gauge table.
    A table or function named in `skip` is not there, and is left out."""
    s = f"{catalog}.{schema}"
    tables = TABLES + (STATEWIDE_TABLES if statewide else []) + (SCREENING_TABLES if screening else []) + (GAUGE_TABLES if gauges else [])
    functions = FUNCTIONS + (SCREENING_FUNCTIONS if screening else [])
    tables, functions = [t for t in tables if t not in skip], [f for f in functions if f not in skip]
    return [f"{s}.{t}" for t in tables], [f"{s}.{f}" for f in functions]


def instruction_count(s="c.s", screening=False, statewide=False, gauges=False):
    """How many of Genie's instructions the space uses: each attached function, each example, and the text block."""
    return len(names("c", "s", screening, statewide)[1]) + len(examples(s, screening, gauges)) + 1


def full_names_in(sql):
    """The `catalog.schema.name` words in a SQL text (a test checks that each is a table or a function of the space)."""
    return sorted(set(re.findall(r"\b[a-z0-9_]+\.[a-z0-9_]+\.[a-z0-9_]+\b", sql)))
