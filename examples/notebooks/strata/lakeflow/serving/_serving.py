"""The pure parts of the serving task: names, SQL text, comments, tags, grants and the Lakebase statements.

Nothing here talks to a workspace, so the tests run it as it is. `serving_task.py` runs the statements.

What the three engines serve:

- DBSQL runs `screen_aoi` and `wells_on_slope` (joins, tessellation, a raster read) and the registry.
- Lakehouse//RT runs the lookups: `assets_near`, `latest_readings`, `tile` and the `tiles` view by key.
- Lakebase holds WKB copies of the wells, the federal land and the HUC-12 watersheds (a synced table cannot carry GEOMETRY), a view and an
  expression index that rebuild the PostGIS geometry, and two native tables: `saved_aoi` and `annotation`.
"""

import re

# --- names ---------------------------------------------------------------------------------------------------------------

# the Delta tables behind the Lakebase synced tables: the same rows as the silver tables, with the geometry as WKB
LAKEBASE_SOURCES = {
    "wells_sync": {
        "source": "wells_wkb",
        "key": "well_id",
        "ddl": (
            "SELECT well_id, api, state, operator, status, well_type, spud_date, st_asbinary(geom) AS wkb "
            "FROM {schema}.wells WHERE geom IS NOT NULL"
        ),
        "comment": "The wells of Texas and New Mexico with the position as WKB (EPSG:4326): the source of the Lakebase synced table wells_sync, which cannot carry GEOMETRY",
    },
    "federal_land_sync": {
        "source": "federal_land_wkb",
        "key": "feature_id",
        "ddl": (
            "SELECT feature_id, own_type, own_name, mang_type, mang_name, unit_name, des_type, gap_status, gis_acres, state, "
            "st_asbinary(geom) AS wkb FROM {schema}.silver_federal_land WHERE geom IS NOT NULL"
        ),
        "comment": "Federal land features with the outline as WKB (EPSG:4326): the source of the Lakebase synced table federal_land_sync",
    },
    "aoi_watersheds_sync": {
        "source": "aoi_watersheds_wkb",
        "key": "feature_id",
        "ddl": (
            "SELECT feature_id, huc_level, huc, name, states, area_sqkm, st_asbinary(geom) AS wkb "
            "FROM {schema}.silver_watersheds WHERE geom IS NOT NULL AND huc_level = 12"
        ),
        "comment": "The HUC-12 watersheds with the outline as WKB (EPSG:4326): the source of the Lakebase synced table aoi_watersheds_sync",
    },
}
WELLS_H3 = "wells_h3"
WELLS_SLOPE = "wells_slope"
WELLS_H3_RES = 9
# the precomputed proximity of the gold layer: the distance of each well to the nearest pipeline and road, and the ground within 1 km of a pipeline
WELLS_PROXIMITY = "wells_proximity"
PIPELINE_CORRIDOR = "pipeline_corridor_1km"
WELLS_PUBLIC_LAND = "wells_public_land"
CORRIDOR_M = 1000
# The distance search widens in steps. Each step measures the pairs a buffer of `margin` degrees finds (a spatial join the warehouse prunes by) and
# keeps a well's result only when it is within the metres the margin is sure to hold (a degree of longitude is 88 km or more up to 37 N, the north
# edge of the data, so the buffer holds every line within margin * 88000 m: a farther result may have missed a nearer line the buffer did not reach).
# The wells that are left try the next margin, and the last step measures what remains against every line. The result is the exact nearest line.
PROXIMITY_MARGINS = (0.02, 0.1, 0.6)
LON_M_PER_DEG = 88000

# the tables and views the app's service principal reads, and the functions it calls
READ_TABLES = [
    "assets", "wells", "wells_h3", "wells_slope", "wells_proximity", "pipeline_corridor_1km", "wells_public_land", "silver_federal_land", "silver_public_land", "silver_pipelines", "silver_roads", "silver_watersheds", "complex_chips",
    "lod_public_land", "lod_pipelines", "lod_roads", "lod_watersheds", "rasters", "aoi_raster_stats_preset", "tiles", "tiles_mvt", "tiles_png",
    "tiles_webp", "gauges_latest", "telemetry", "telemetry_raw",
    # the raster act's tables (terrain_tiles and change make them, before serving)
    "aoi_products", "change_polygons", "change_summary", "viewshed_summary",
]
# the tables the app reads that exist only where their step ran (the EMIT methane step, which needs an Earthdata token): granted when they are
# there, skipped with a printed reason when not. Every `config/queries/*.sql` that reads one has a line `-- optional-table: <table>` for it.
OPTIONAL_TABLES = ["emit_plumes", "emit_plume_assets"]
FUNCTIONS = ["screen_aoi", "wells_on_slope", "steep_wells_by_watershed", "assets_near", "latest_readings", "tile", "aoi_raster_stats", "raster_values_at_points"]
# the table `aoi_raster_stats` fills (the raster_tiles task); where that function was skipped (`raster.FROMFILE_FUNCTIONS`) it may not be there
FROMFILE_TABLES = ("aoi_raster_stats_preset",)
# `screen_aoi` calls `aoi_raster_stats`, which calls these: the caller needs `EXECUTE` on them too
# (`gbx_rst_fromfile` is in the schema only where the raster task ran on a warehouse pinned to Databricks SQL 2026.48: a grant or a check leaves it out
# with the functions that call it, see `raster.FROMFILE_FUNCTIONS` and `gbx_names`)
GBX_FUNCTIONS = ["gbx_rst_fromfile", "gbx_rst_stats_partial", "gbx_rst_histogram", "gbx_rst_pixelwidth", "gbx_rst_pixelheight", "gbx_rst_sample", "gbx_rst_samplepoints"]
# the GeoBrix functions `raster_values_at_points` (a function of the Genie space) calls (genie/_space.py GBX_FUNCTIONS): whoever asks the space needs EXECUTE on them, and on the schema's helpers (gbx__*)
GENIE_GBX_FUNCTIONS = ["gbx_rst_fromfile", "gbx_rst_samplepoints"]


def gbx_names(names, skip=()):
    """`names` of the GeoBrix schema without `gbx_rst_fromfile` when `skip` (the functions of the Strata schema that read a raster and cannot run) is not empty:
    the GeoBrix function is not there, or the warehouse refuses it, and nothing is granted or checked on it."""
    return [f for f in names if not (skip and f == "gbx_rst_fromfile")]
# what Lakehouse//RT reads: no FILE column, no Python function with a Volume dependency

def function_dependencies(description):
    """The `dependencies=[...]` list of a Python function's `Environment Settings:` in the text of `DESCRIBE FUNCTION EXTENDED`, or None."""
    import json

    for line in str(description).splitlines():
        line = line.strip()
        if line.startswith("Environment Settings:") and "dependencies=" in line:
            text = line.split("dependencies=", 1)[1]
            end = text.rfind("]")
            try:
                return json.loads(text[: end + 1])
            except ValueError:
                return None
    return None


def stale_environments(dependencies, wheel, deps):
    """The names of the functions whose recorded environment is not the one `wheel` and `deps` ("volume" or "shared") would install.

    `dependencies` is `{function: its dependencies list or None}`. A function installed from another wheel path, or in the other mode
    (`--no-index` with the folder's wheels, or the packages from PyPI), is stale: the SQL warehouse sandbox may not reach PyPI, and an
    old wheel is not the one deployed. A function with no Python environment (a SQL wrapper) is never stale on its own.
    """
    want = f"geobrix @ file://{wheel}"
    out = []
    for name, got in dependencies.items():
        if not got:
            continue
        if want not in got or ("--no-index" in got) != (deps == "volume"):
            out.append(name)
    return sorted(out)


RT_TABLES = ["tiles", "tiles_mvt", "tiles_png", "tiles_webp", "assets", "wells", "wells_h3", "gauges_latest", "aoi_raster_stats_preset"]
RT_FUNCTIONS = ["assets_near", "latest_readings", "tile"]

# the tag of every table: vector, raster, telemetry or semi_structured. The key has no dot (Unity Catalog refuses a dot in a tag key).
TAG_KEY = "strata_asset_class"
TAGS = {
    **{t: "vector" for t in (
        "assets", "wells", "wells_h3", "wells_slope", "wells_proximity", "pipeline_corridor_1km", "wells_public_land", "wells_wkb", "federal_land_wkb", "aoi_watersheds_wkb", "silver_federal_land", "silver_public_land", "silver_pipelines",
        "silver_roads", "silver_watersheds", "complex_chips", "complex_parts", "lod_public_land", "lod_pipelines", "lod_roads",
        "lod_watersheds", "tiles_mvt")},
    **{t: "raster" for t in ("rasters", "aoi_raster_stats_preset", "tiles_png", "tiles_webp")},
    **{t: "telemetry" for t in ("telemetry", "gauges_latest", "telemetry_rejects")},
    "telemetry_raw": "semi_structured",
}

# (table comment or None, {column: comment}) for the tables that were made without them. A comment that is there is not touched.
COMMENTS = {
    "wells": (None, {
        "well_id": "Stable id: TX-<RRC unique id> or NM-<OCD global id>",
        "api": "API well number as 42-CCC-NNNNN for Texas (null when the source has a short one), the OCD API for New Mexico",
        "state": "TX or NM",
        "operator": "Operator name; for Texas the operator of the wellbore by API number (RRC wellbore, drilling permit and P-5 files), null where the well has no API number",
        "status": "Common status: Active, Permitted, Shut-in, Plugged, Dry Hole, Cancelled or Unknown",
        "status_raw": "The regulator's own status words",
        "well_type": "The regulator's own well type words",
        "spud_date": "Date drilling began; null for Texas and for placeholder dates",
        "source": "Which regulator layer the row came from",
        "geom": "Well position, GEOMETRY(4326)",
    }),
    "wells_slope": ("The ground slope at each well, as a percent grade (rise over run times 100), sampled from the 10 m slope raster at its own resolution with GeoBrix gbx_rst_samplepoints, one call for the wells of each 0.1 degree cell. A well outside the raster, or on no-data, has a null slope. The slope of the terrain does not change, so this is made once. wells_on_slope reads the raster itself: over a small area (a lease) it reads the same 10 m pixels, over a wide one a coarser overview, so its slopes can differ from these there.", {
        "well_id": "Stable id, as in wells", "slope_pct": "Percent grade of the ground at the well; null outside the slope raster",
    }),
    "wells_proximity": ("PRECOMPUTED DISTANCES: one row for each well with a position (same well_id as wells), with the metres from the well to the nearest pipeline (nearest_pipeline_m, from silver_pipelines) and to the nearest road (nearest_road_m, from silver_roads, subtype road only), measured once in EPSG:5070 when the table was built. Use it, and not st_distance at query time, for every question about how near or far wells are from pipelines or roads: wells within 500 m of a pipeline is nearest_pipeline_m <= 500, farther than 3 km from any road is nearest_road_m > 3000, near a pipeline but far from a road is both filters at once. Join to wells by well_id when a question needs the operator or the geometry; status and state are here already. For a distance from something that is not a well (a pad, a patch, a point) or to another layer, use the distance-join rules instead.", {
        "well_id": "Stable id, as in wells (the join key)", "status": "Common status, as in wells: Active, Permitted, Shut-in, Plugged, Dry Hole, Cancelled or Unknown",
        "state": "TX or NM",
        "nearest_pipeline_m": "Metres from the well to the nearest pipeline of silver_pipelines, EPSG:5070 ground distance; never NULL for a well in this table. Filter it directly: within 500 m is <= 500",
        "nearest_road_m": "Metres from the well to the nearest road (silver_roads, subtype road; not rail or water), EPSG:5070 ground distance; never NULL for a well in this table. Filter it directly: more than 3 km from any road is > 3000",
    }),
    "pipeline_corridor_1km": ("PRECOMPUTED CORRIDOR: the ground within 1 km of any pipeline (silver_pipelines), dissolved into one shape and cut along the whole degrees of longitude and latitude into a few polygons (one row each) that do not overlap. Use it for any question about land, wells, patches or other features within 1 km of a pipeline: st_intersects(feature.geom, c.geom) against this table is a fast spatial join over a handful of polygons, where buffering every pipeline at query time is slow. For an area (acres of public land within 1 km of a pipeline) sum st_area(st_transform(st_intersection(feature.geom, c.geom), 5070)) over the rows, which is safe because no row overlaps another; do not union the rows again. For a distance of a well to a pipeline use wells_proximity; for a corridor of another width, buffer in EPSG:5070 metres.", {
        "corridor_id": "The whole-degree cell the polygon was cut at, x<longitude>_y<latitude> of its south-west corner (x-104_y32 is the cell from 104 W, 32 N)",
        "geom": "The ground within 1 km of any pipeline inside the cell, GEOMETRY(4326), a polygon or a multipolygon",
        "area_km2": "Area of the polygon in square kilometres, measured in EPSG:5070; the rows add up to the area of the whole corridor",
    }),
    "wells_public_land": ("PRECOMPUTED WELLS ON PUBLIC LAND: one row for each well that lies on a feature of silver_public_land, with that feature's owner (owner_class, owner_name, feature_id), found once when the table was built. Use it for any question about the wells on federal, state trust or university land, or on a named landowner's land (BLM, NM State Trust, University Lands, TX PSF): filter owner_class or owner_name and count DISTINCT well_id, with no spatial join to silver_public_land. A well on two overlapping land features has a row for each, so always count DISTINCT well_id; an owner_class of 'TX PSF minerals (surface sold)' is mineral estate under private surface, not surface ownership. A well on no public land has no row. The status and state of the well are here already; join to wells by well_id for the rest.", {
        "well_id": "Stable id, as in wells (the join key)", "status": "Common status, as in wells: Active, Permitted, Shut-in, Plugged, Dry Hole, Cancelled or Unknown",
        "state": "TX or NM", "feature_id": "Id of the public land feature the well is on, as in silver_public_land",
        "owner_class": "Who holds the land, as in silver_public_land: BLM, Other federal, NM State Trust, TX PSF (GLO), TX PSF minerals (surface sold) or University Lands",
        "owner_name": "The holder by name, as in silver_public_land",
    }),
    "wells_h3": ("Wells with their H3 cell at resolution 9, clustered by cell: assets_near reads the cells around a point, then measures the distance. Same rows as wells.", {
        "well_id": "Stable id, as in wells", "state": "TX or NM", "operator": "Operator name; null for a Texas well with no API number",
        "status": "Common status, as in wells", "well_type": "The regulator's own well type words",
        "h3": "H3 cell id at resolution 9 (edge about 174 m) of the well", "geom": "Well position, GEOMETRY(4326)",
    }),
    "silver_federal_land": (None, {
        "asset_id": "Registry id of the source, strata.federal_land", "feature_id": "Id of the feature in the source; the BLM surface of New Mexico is one dissolved feature, blm_surface_nm",
        "own_type": "Owner type", "own_name": "Owner name", "mang_type": "Manager type", "mang_name": "Managing agency, for example BLM",
        "unit_name": "Name of the unit", "des_type": "Designation type", "gap_status": "GAP status code of protection",
        "gis_acres": "Area in acres from the source", "state": "State", "geom": "Outline, GEOMETRY(4326)",
    }),
    "silver_public_land": (None, {
        "asset_id": "Registry id of the source: strata.federal_land, strata.padus_tx, strata.nm_trust, strata.tx_psf, strata.tx_psf_minerals or strata.ul_sections",
        "feature_id": "Id of the feature in the source; the BLM surface of New Mexico is one dissolved feature, blm_surface_nm",
        "owner_class": "Who holds the surface: BLM, Other federal, NM State Trust, TX PSF (GLO) or University Lands. TX PSF minerals (surface sold) is not surface: the State holds the minerals under private surface",
        "owner_name": "The holder by name: the managing agency for federal land (BLM, NPS, USFS and so on), the beneficiary of the trust for New Mexico State Trust land, Permanent School Fund (minerals for the surface-sold tracts) for the Texas General Land Office tracts, the University of Texas System for University Lands",
        "name": "Name of the unit, tract or section", "state": "TX or NM",
        "source": "The publisher and layer the row came from",
        "acres": "Area in acres: from the source for federal land and New Mexico State Trust land, measured on the ground (EPSG:5070) for Texas land",
        "geom": "Outline, GEOMETRY(4326)",
    }),
    "silver_pipelines": (None, {
        "asset_id": "Registry id of the source, strata.pipelines", "feature_id": "Id of the feature in the source", "pipeline_type": "Type of pipeline",
        "operator": "Operator name", "status": "Status in the source", "geom": "Line, GEOMETRY(4326)",
    }),
    "silver_roads": (None, {
        "asset_id": "Registry id of the source, strata.roads", "feature_id": "Id of the feature in the source", "subtype": "road, rail or water",
        "road_class": "Road class: motorway, primary, secondary, tertiary, residential, track and so on", "subclass": "Finer class",
        "name": "Name, when there is one", "geom": "Line, GEOMETRY(4326)",
    }),
    "silver_watersheds": (None, {
        "asset_id": "Registry id of the source, strata.watersheds", "feature_id": "Id of the feature in the source",
        "huc_level": "Hydrologic unit level: 4, 8 or 12 digits of the code", "huc": "Hydrologic unit code", "name": "Name of the watershed",
        "states": "States the watershed touches", "area_sqkm": "Area in square kilometres from the source", "geom": "Outline, GEOMETRY(4326)",
    }),
    "complex_chips": (None, {
        "asset_id": "Registry id of the source", "feature_id": "The feature that was cut", "cell": "H3 cell id at resolution 8",
        "core": "True when the cell lies wholly inside the feature (chip is then the whole cell)", "chip": "The part of the feature inside the cell, GEOMETRY(4326)",
    }),
    "complex_parts": (None, {
        "asset_id": "Registry id of the source", "feature_id": "The feature that was split", "part": "Number of the part", "geom": "The part, at most 256 vertices, GEOMETRY(4326)",
    }),
    **{f"lod_{layer}": (None, {
        "asset_id": "Registry id of the source", "feature_id": "Id of the feature in the source",
        "band": "Level of detail, 0 (coarsest, zoom 5 to 7) to 3 (the original, zoom 14 and up)", "geom": "The feature simplified for the band, GEOMETRY(4326)",
    }) for layer in ("public_land", "pipelines", "roads", "watersheds")},
    "gauges_latest": (None, {
        "value": "The newest value, in the unit of the gauge's parameter", "trend": "rising, falling or flat over the 24 hours before the newest reading; null with fewer than two readings",
        "geom": "Gauge position, GEOMETRY(4326)",
    }),
    "telemetry": (None, {
        "gauge_id": "The gauge: a USGS monitoring location id", "ts": "When the producer sent the reading", "source_ts": "The gauge's own time of the reading",
        "value": "The value", "unit": "Unit of the value", "parameter": "What is measured, for example discharge or gage height",
        "site_name": "Name of the site", "geom": "Gauge position, GEOMETRY(4326)", "payload": "The reading as sent, VARIANT", "ingested_at": "When the reading landed",
    }),
    "telemetry_rejects": (None, {
        "gauge_id": "The gauge", "ts": "When the producer sent the reading", "payload": "The reading as sent, VARIANT",
        "ingested_at": "When the reading landed", "reason": "The payload fields that were wrong, comma-joined",
    }),
    "tiles": ("Every web tile of Strata in one view: the vector tiles (tiles_mvt), the PNG and WebP raster tiles (tiles_png, tiles_webp), the terrain tiles (tiles_terrain) and the scale tier's tables (scale_tiles_*; the timelapse is one tileset for each year). Look a tile up by tile_id and tileset.", {
        "tileset": "the tileset name, the same as its archive's: vector_basin, contours, naip, hillshade, slope, terrain, viewshed, the change, relief and band tilesets, and the scale tier's change_aoi_s, terrain_aoi_s, naip_aoi_s and naip_lease_a_<year>", "tile_id": "PMTiles tile id: zooms in order, a Hilbert curve inside each zoom (gbx_tile_id of z, x, y)",
        "z": "Zoom level", "x": "Tile column from the west", "y": "Tile row from the north", "tile": "The tile bytes: gzip MVT, PNG or WebP", "tile_type": "mvt, png or webp",
        "encoding": "terrain-rgb for the terrain tiles (heights packed in the colour bytes, the mapbox encoding); NULL for every other tile",
    }),
    "tiles_mvt": (None, {
        "tileset": "vector_basin or contours", "tile_id": "PMTiles tile id", "z": "Zoom level", "x": "Tile column from the west", "y": "Tile row from the north", "tile": "Gzip-compressed Mapbox vector tile",
    }),
    "tiles_png": (None, {
        "tileset": "slope or viewshed", "tile_id": "PMTiles tile id", "z": "Zoom level", "x": "Tile column from the west", "y": "Tile row from the north", "tile": "PNG image",
    }),
    "tiles_webp": (None, {
        "tileset": "naip or hillshade", "tile_id": "PMTiles tile id", "z": "Zoom level", "x": "Tile column from the west", "y": "Tile row from the north", "tile": "WebP image",
    }),
}
# the WKB sources carry the columns of the table they copy, with the geometry as `wkb`
_ORIGIN = {"wells_sync": "wells", "federal_land_sync": "silver_federal_land", "aoi_watersheds_sync": "silver_watersheds"}
for _name, _meta in LAKEBASE_SOURCES.items():
    _cols = {k: v for k, v in COMMENTS[_ORIGIN[_name]][1].items() if k not in ("geom", "asset_id")}
    _cols["wkb"] = "Geometry as WKB in EPSG:4326: ST_SetSRID(ST_GeomFromWKB(wkb), 4326) in PostGIS, st_geomfromwkb(wkb, 4326) in SQL"
    COMMENTS[_meta["source"]] = (_meta["comment"], _cols)


# --- identifiers and statements ------------------------------------------------------------------------------------------


def q(text):
    """A SQL string literal."""
    return "'" + str(text).replace("\\", "\\\\").replace("'", "\\'") + "'"


def schema_fq(c):
    return f"{c['catalog']}.{c['schema']}"


def _nearest_ctes(key, lines, margins=PROXIMITY_MARGINS):
    """The CTEs that give each well in `w` the distance (EPSG:5070 metres) to the nearest line of the CTE `lines`.

    `<key>1` .. `<key>N` hold the wells each margin of `margins` settles (a result within the metres the margin is sure of), `<key>_r<i>` the wells it
    leaves, and `<key>N+1` measures the wells that are left after the last margin against every line, which are few. The distance of a well is the
    `coalesce` of its row in each, and it is the exact nearest line.
    """
    out, src = [], "w"
    for i, m in enumerate(margins, 1):
        out.append(
            f"{key}{i} AS (SELECT well_id, d FROM (SELECT s.well_id, min(st_distance(s.g, l.g)) AS d FROM {src} s JOIN {lines} l "
            f"ON st_intersects(l.geom, st_buffer(s.geom, {m})) GROUP BY s.well_id) WHERE d <= {round(m * LON_M_PER_DEG)})"
        )
        out.append(f"{key}_r{i} AS (SELECT s.well_id, s.geom, s.g FROM {src} s LEFT ANTI JOIN {key}{i} ON {key}{i}.well_id = s.well_id)")
        src = f"{key}_r{i}"
    out.append(f"{key}{len(margins) + 1} AS (SELECT s.well_id, min(st_distance(s.g, l.g)) AS d FROM {src} s CROSS JOIN {lines} l GROUP BY s.well_id)")
    return ",\n".join(out)


def proximity_sql(s, margins=PROXIMITY_MARGINS):
    """The statement of `wells_proximity`: for each well with a position, the metres to the nearest pipeline and the nearest road (subtype road).

    Every distance is measured in EPSG:5070 between the well and the line, once, here: a question of "within 500 m of a pipeline" or "more than
    3 km from any road" is then a filter, not a distance join over the wells, the pipelines and the roads at query time.
    """
    tiers = [f"{k}{i}" for k in "pr" for i in range(1, len(margins) + 2)]
    near = lambda k: "coalesce(" + ", ".join(f"{k}{i}.d" for i in range(1, len(margins) + 2)) + ")"  # noqa: E731
    joins = " ".join(f"LEFT JOIN {t} ON {t}.well_id = w.well_id" for t in tiers)
    return (
        f"CREATE OR REPLACE TABLE {s}.{WELLS_PROXIMITY} AS\n"
        f"WITH w AS (SELECT well_id, state, status, geom, st_transform(geom, 5070) AS g FROM {s}.wells WHERE geom IS NOT NULL),\n"
        f"pl AS (SELECT geom, st_transform(geom, 5070) AS g FROM {s}.silver_pipelines),\n"
        f"rd AS (SELECT geom, st_transform(geom, 5070) AS g FROM {s}.silver_roads WHERE subtype = 'road'),\n"
        f"{_nearest_ctes('p', 'pl', margins)},\n"
        f"{_nearest_ctes('r', 'rd', margins)}\n"
        f"SELECT w.well_id, w.status, w.state, CAST(round({near('p')}, 1) AS DOUBLE) AS nearest_pipeline_m, "
        f"CAST(round({near('r')}, 1) AS DOUBLE) AS nearest_road_m\nFROM w {joins}"
    )


def corridor_sql(s, metres=CORRIDOR_M):
    """The statement of `pipeline_corridor_1km`: the ground within `metres` of any pipeline, dissolved, then cut along the whole degrees of
    longitude and latitude into polygons that do not overlap (one row each, so the rows add up and a feature meets only a few of them)."""
    return (
        f"CREATE OR REPLACE TABLE {s}.{PIPELINE_CORRIDOR} AS\n"
        f"WITH u AS (SELECT st_transform(st_union_agg(st_buffer(st_transform(geom, 5070), {metres})), 4326) AS g FROM {s}.silver_pipelines),\n"
        f"b AS (SELECT CAST(floor(st_xmin(g)) AS INT) AS x0, CAST(floor(st_xmax(g)) AS INT) AS x1, CAST(floor(st_ymin(g)) AS INT) AS y0, CAST(floor(st_ymax(g)) AS INT) AS y1 FROM u),\n"
        f"cells AS (SELECT x, y, st_geomfromtext(concat('POLYGON((', x, ' ', y, ',', x + 1, ' ', y, ',', x + 1, ' ', y + 1, ',', x, ' ', y + 1, ',', x, ' ', y, '))'), 4326) AS box\n"
        f"  FROM b LATERAL VIEW explode(sequence(x0, x1)) ex AS x LATERAL VIEW explode(sequence(y0, y1)) ey AS y),\n"
        f"c AS (SELECT concat('x', cells.x, '_y', cells.y) AS corridor_id, st_intersection(u.g, cells.box) AS geom FROM u JOIN cells ON st_intersects(u.g, cells.box))\n"
        f"SELECT corridor_id, geom, CAST(st_area(st_transform(geom, 5070)) / 1e6 AS DOUBLE) AS area_km2 FROM c WHERE st_area(st_transform(geom, 5070)) > 1"
    )


def public_land_sql(s):
    """The statement of `wells_public_land`: each well with a position that lies on a feature of `silver_public_land`, with the feature's owner.

    The wells and the land are joined once, here, as a spatial join of plain geometry columns: a question about the wells on a landowner's land
    is then a filter and a count, and does not join every well to the large outlines of the public land at query time. A well on two overlapping
    features (a federal tract inside a trust section) has a row for each.
    """
    return (
        f"CREATE OR REPLACE TABLE {s}.{WELLS_PUBLIC_LAND} AS\n"
        f"SELECT w.well_id, w.status, w.state, p.feature_id, p.owner_class, p.owner_name\n"
        f"FROM {s}.wells w JOIN {s}.silver_public_land p ON st_intersects(p.geom, w.geom) WHERE w.geom IS NOT NULL"
    )


def table_ddl(c):
    """`[(table, statement)]`: the clustered wells table of `assets_near`, the precomputed proximity (`wells_proximity`, `pipeline_corridor_1km`)
    and the WKB sources of the Lakebase synced tables."""
    s = schema_fq(c)
    out = [
        (
            WELLS_H3,
            f"CREATE OR REPLACE TABLE {s}.{WELLS_H3} CLUSTER BY (h3) AS SELECT well_id, state, operator, status, well_type, "
            f"h3_longlatash3(st_x(geom), st_y(geom), {WELLS_H3_RES}) AS h3, geom FROM {s}.wells WHERE geom IS NOT NULL",
        ),
        (WELLS_PROXIMITY, proximity_sql(s)),
        (PIPELINE_CORRIDOR, corridor_sql(s)),
        (WELLS_PUBLIC_LAND, public_land_sql(s)),
    ]
    for meta in LAKEBASE_SOURCES.values():
        out.append((meta["source"], f"CREATE OR REPLACE TABLE {s}.{meta['source']} AS " + meta["ddl"].format(schema=s)))
    return out


def comment_statements(c, tables, columns):
    """The `COMMENT ON` statements for what has none yet.

    `tables` is `{name: comment or None}` and `columns` is `{table: {column: comment or None}}`, as the catalog reports them. A table or
    column that is not there is left out (a pipeline may not have made it yet); one with a comment keeps it.
    """
    s = schema_fq(c)
    out = []
    for table, (text, cols) in COMMENTS.items():
        if table not in tables:
            continue
        if text and not tables[table]:
            out.append(f"COMMENT ON TABLE {s}.{table} IS {q(text)}")
        for col, ctext in cols.items():
            if col in columns.get(table, {}) and not columns[table][col]:
                out.append(f"COMMENT ON COLUMN {s}.{table}.`{col}` IS {q(ctext)}")
    return out


def tag_statements(c, kinds):
    """`ALTER ... SET TAGS` for each table that exists. `kinds` is `{name: TABLE|VIEW|MATERIALIZED_VIEW|STREAMING_TABLE|MANAGED...}`."""
    s = schema_fq(c)
    out = []
    for table, value in TAGS.items():
        kind = kinds.get(table)
        if kind is None:
            continue
        noun = {"VIEW": "VIEW", "MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE"}.get(kind, "TABLE")
        out.append(f"ALTER {noun} {s}.{table} SET TAGS ('{TAG_KEY}' = '{value}')")
    return out


APPLICATION_ID = re.compile(r"^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$")


def principal(application_id):
    """The quoted principal of a service principal's application id, which must be a UUID."""
    if not APPLICATION_ID.match(application_id or ""):
        raise ValueError(f"not an application id (a UUID): {application_id!r}")
    return f"`{application_id}`"


def grant_statements(c, application_id, gbx_schema, skip=()):
    """`[(securable description, statement)]`: what the app's service principal needs in Unity Catalog.

    Read on the tables and views, `EXECUTE` on the functions, `EXECUTE` on the GeoBrix schema `gbx_schema` (a `catalog.schema`) for
    the functions they call and those functions' helpers, and the `USE` privileges on both schemas, first. `skip` names functions of the
    Strata schema (or `FROMFILE_TABLES`) that are not there (the `gbx_rst_fromfile` limitation): nothing is granted on them.
    """
    to = principal(application_id)
    s = schema_fq(c)
    out = [
        (f"catalog {c['catalog']}", f"GRANT USE CATALOG ON CATALOG {c['catalog']} TO {to}"),
        (f"schema {s}", f"GRANT USE SCHEMA ON SCHEMA {s} TO {to}"),
        (f"schema {gbx_schema}", f"GRANT USE SCHEMA ON SCHEMA {gbx_schema} TO {to}"),
    ]
    for t in READ_TABLES:
        if t not in skip:
            out.append((f"table {s}.{t}", f"GRANT SELECT ON TABLE {s}.{t} TO {to}"))
    for f in FUNCTIONS:
        if f not in skip:
            out.append((f"function {s}.{f}", f"GRANT EXECUTE ON FUNCTION {s}.{f} TO {to}"))
    # the GeoBrix schema holds the functions and their private helpers (gbx__*): EXECUTE on the schema covers all of them
    out.append((f"schema-execute {gbx_schema}", f"GRANT EXECUTE ON SCHEMA {gbx_schema} TO {to}"))
    # the ones the Genie space's wrapper calls, named, so the grant survives a schema whose EXECUTE is revoked and a check can read it
    for f in gbx_names(GENIE_GBX_FUNCTIONS, skip):
        out.append((f"function {gbx_schema}.{f}", f"GRANT EXECUTE ON FUNCTION {gbx_schema}.{f} TO {to}"))
    return out


SPACE_USER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.@+-]*( [A-Za-z0-9_.@+-]+)*")


def space_user_statements(gbx_schema, users, skip=()):
    """`[(securable description, statement)]`: what the people who ask the Genie space (emails, or a group such as `account users`) need to run its
    GeoBrix functions: `USE SCHEMA` on the GeoBrix schema, `EXECUTE` on the functions the space attaches and on the schema's helpers. Their reads of
    the Strata tables are the catalog's own grants; only the GeoBrix schema is the Strata bundle's to open. A name with a backtick or a quote is refused."""
    out = []
    for u in users:
        if not SPACE_USER.fullmatch(u or ""):
            raise ValueError(f"not a user or group name: {u!r}")
        to = f"`{u}`"
        out.append((f"schema {gbx_schema} for {u}", f"GRANT USE SCHEMA ON SCHEMA {gbx_schema} TO {to}"))
        out.append((f"schema-execute {gbx_schema} for {u}", f"GRANT EXECUTE ON SCHEMA {gbx_schema} TO {to}"))
        out += [(f"function {gbx_schema}.{f} for {u}", f"GRANT EXECUTE ON FUNCTION {gbx_schema}.{f} TO {to}") for f in gbx_names(GENIE_GBX_FUNCTIONS, skip)]
    return out


def securables(c, gbx_schema, skip=()):
    """`{kind: [full names]}` that must exist before a grant: the tables and the functions the grants name."""
    s = schema_fq(c)
    return {
        "table": [f"{s}.{t}" for t in READ_TABLES if t not in skip],
        "function": [f"{s}.{f}" for f in FUNCTIONS if f not in skip] + [f"{gbx_schema}.{f}" for f in gbx_names(GBX_FUNCTIONS, skip)],
    }


# --- Lakebase (Postgres) -------------------------------------------------------------------------------------------------

# The Postgres schema of the synced tables and the native tables. A Lakebase catalog keeps them in `public`; with the bundle variable
# lakebase_schema the synced tables are made in that schema of a standard catalog, and every Postgres object goes there too.
PG_SCHEMA = "public"
_PLAIN = re.compile(r"[a-z_][a-z0-9_]*")


def pg_schema_of(lakebase_schema=""):
    """The Postgres (and Unity Catalog) schema of the Lakebase objects: `lakebase_schema`, else `public` (a Lakebase catalog)."""
    if lakebase_schema and not _PLAIN.fullmatch(lakebase_schema):
        raise ValueError(f"lakebase_schema {lakebase_schema!r} is not a plain name")
    return lakebase_schema or PG_SCHEMA


def pg_geometry_sql(table, columns, schema=PG_SCHEMA):
    """The view that rebuilds the PostGIS geometry over a synced WKB table, and the expression index the view's filters use.

    A synced table is swapped on every sync, which drops a generated column, so the geometry is a view and not a column. An index
    on the expression can be dropped by a sync as well: the serving task makes the views and indexes again on every run, and its
    check fails when one is missing.
    """
    expr = "ST_SetSRID(ST_GeomFromWKB(wkb), 4326)"
    cols = ", ".join(columns)
    return [
        f"CREATE INDEX IF NOT EXISTS {table}_geom_gix ON {schema}.{table} USING gist (({expr}))",
        f"CREATE OR REPLACE VIEW {schema}.{table.removesuffix('_sync')}_geo AS SELECT {cols}, {expr} AS geom FROM {schema}.{table}",
    ]


def pg_statements(schema=PG_SCHEMA):
    """The Postgres DDL, in order: PostGIS, the geometry views and indexes of the synced tables, `saved_aoi` and `annotation`."""
    out = ["CREATE EXTENSION IF NOT EXISTS postgis"]
    if schema != PG_SCHEMA:
        # the sync pipeline makes the schema with its first table; made here too, so the native tables never wait on it
        out.append(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    out += pg_geometry_sql("wells_sync", ["well_id", "api", "state", "operator", "status", "well_type", "wkb"], schema)
    out += pg_geometry_sql("federal_land_sync", ["feature_id", "own_type", "own_name", "mang_type", "mang_name", "unit_name", "des_type", "gap_status", "gis_acres", "state", "wkb"], schema)
    out += pg_geometry_sql("aoi_watersheds_sync", ["feature_id", "huc_level", "huc", "name", "states", "area_sqkm", "wkb"], schema)
    out += [
        # a polygon or a multipolygon (a drawn area is either): the column type is Geometry, which holds both
        f"CREATE TABLE IF NOT EXISTS {schema}.saved_aoi ("
        "id serial PRIMARY KEY, name text NOT NULL, note text, "
        "geom geometry(Geometry, 4326) NOT NULL, "
        "created_at timestamptz NOT NULL DEFAULT now())",
        f"CREATE INDEX IF NOT EXISTS saved_aoi_geom_gix ON {schema}.saved_aoi USING gist (geom)",
        f"CREATE TABLE IF NOT EXISTS {schema}.annotation ("
        f"id serial PRIMARY KEY, aoi_id int REFERENCES {schema}.saved_aoi (id) ON DELETE CASCADE, text text NOT NULL, "
        "geom geometry(Geometry, 4326), created_at timestamptz NOT NULL DEFAULT now())",
        f"CREATE INDEX IF NOT EXISTS annotation_aoi_idx ON {schema}.annotation (aoi_id)",
    ]
    return out


PG_READ = ["wells_sync", "federal_land_sync", "aoi_watersheds_sync", "wells_geo", "federal_land_geo", "aoi_watersheds_geo"]
PG_WRITE = ["saved_aoi", "annotation"]
PG_SEQUENCES = ["saved_aoi_id_seq", "annotation_id_seq"]
# synced tables of the scale tier, granted when they are there (the strata_lf_scale job makes them)
# The tile tables, synced to Lakebase byte for byte so the app reads a tile there by key as it does on DBSQL and Lakehouse//RT (config/tile_catalog.json lists the
# tables; a test keeps this equal to it). Synced name -> (the Delta table, its primary key). A table the workspace does not have is not synced.
LAKEBASE_TILE_KEYS = ("tileset", "tile_id")
LAKEBASE_TILE_SOURCES = {
    f"{t}_sync": {"source": t, "keys": ["tileset", "vintage", "tile_id"] if t == "scale_tiles_timelapse" else list(LAKEBASE_TILE_KEYS)}
    for t in ("tiles_mvt", "tiles_png", "tiles_webp", "tiles_terrain", "scale_tiles_mvt", "scale_tiles_png", "scale_tiles_terrain", "scale_tiles_naip", "scale_tiles_timelapse")
}
PG_READ_IF_PRESENT = ["scale_screening_sync", *LAKEBASE_TILE_SOURCES]


def pg_grants(role, schema=PG_SCHEMA):
    """`[statement]` for the app's Postgres role: read the synced tables and the views, read and write the two native tables."""
    if not APPLICATION_ID.match(role or ""):
        raise ValueError(f"not an application id (a UUID): {role!r}")
    r = f'"{role}"'
    out = [f"GRANT USAGE ON SCHEMA {schema} TO {r}"]
    out += [f"GRANT SELECT ON {schema}.{t} TO {r}" for t in PG_READ]
    out += [f"GRANT SELECT, INSERT, UPDATE, DELETE ON {schema}.{t} TO {r}" for t in PG_WRITE]
    out += [f"GRANT USAGE, SELECT ON SEQUENCE {schema}.{t} TO {r}" for t in PG_SEQUENCES]
    return out


def pg_objects():
    """Every table and view the Postgres grants name: the check that they exist comes before the grants."""
    return PG_READ + PG_WRITE


def lakebase_catalog_name(c, configured=""):
    """The Unity Catalog catalog of the Lakebase database: the variable, else `<schema>_lb`."""
    return configured or f"{c['schema']}_lb"


def branch_name(project, configured=""):
    """The branch resource name: the variable, else the project's `production` branch."""
    return configured or f"projects/{project}/branches/production"
