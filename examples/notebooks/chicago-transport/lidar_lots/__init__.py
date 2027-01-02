"""LiDAR at the sites (Part 4): the flight of each site, its lot and canopies, and a crop of each site the app can show.

`lidar_sites` picks the 3DEP flight of a site and turns its GPS times into UTC; `segment` finds the lot, the canopies and
the parked vehicles on a 0.5 m height grid; `crop` writes the per-site files. This package sits beside `chicago/` and not in
it, so the code digest that keys the simulation calibration (Part 9a) does not change when this code does.
"""

# The tables Part 4 writes, with their columns. The notebook creates or checks each one before any download, so a
# metastore with no room for a new table stops the run in its first cells. `tables.persist` adds the STRING twin
# `site_h3_15_str` of `site_h3_15`, so it is listed here too.
TABLES = {
    "site_flights": ("site_id BIGINT, roles ARRAY<STRING>, site_class STRING, name STRING, site_lon DOUBLE, site_lat DOUBLE, "
                     "state STRING, workunit STRING, project STRING, ept STRING, ept_url STRING, ql STRING, p_method STRING, "
                     "collect_start DATE, collect_end DATE, utm_epsg INT, half_m DOUBLE, xmin DOUBLE, ymin DOUBLE, xmax DOUBLE, "
                     "ymax DOUBLE, lot_clipped BOOLEAN"),
    "site_points": ("site_id BIGINT, pass_id INT, x DOUBLE, y DOUBLE, z DOUBLE, classification INT, intensity INT, gps_time DOUBLE, "
                    "utc_ts TIMESTAMP, utm_epsg INT"),
    "site_passes": ("site_id BIGINT, pass_id INT, start_utc TIMESTAMP, end_utc TIMESTAMP, start_local STRING, duration_s DOUBLE, "
                    "n_points BIGINT, lot_points BIGINT"),
    "site_rasters": None,   # site_id BIGINT, layer STRING, tile <the GeoBrix tile type>: the notebook reads the tile type from the session
    "site_lot": ("site_id BIGINT, lot_area_m2 DOUBLE, usable_area_m2 DOUBLE, building_m2 DOUBLE, canopy_m2 DOUBLE, "
                 "landscaping_m2 DOUBLE, prior_source STRING, prior_area_m2 DOUBLE, layout DOUBLE, lot_wkb BINARY"),
    "site_canopy": "site_id BIGINT, canopy_id INT, wkb BINARY, area_m2 DOUBLE, height_m DOUBLE, class6_share DOUBLE, kind STRING",
    "site_capacity_l1": "site_id BIGINT, class STRING, pred DOUBLE, lo90 DOUBLE, hi90 DOUBLE, model_version STRING",
    "site_crop": ("site_id BIGINT, laz_path STRING, dsm_path STRING, dtm_path STRING, ndsm_path STRING, hillshade_path STRING, "
                  "naip_cog_path STRING, naip_jpg_path STRING, meta_path STRING, site_h3_15 BIGINT, built_at TIMESTAMP, "
                  "site_h3_15_str STRING"),
}


def site_rasters_ddl(tile_type):
    """The columns of `site_rasters`, with `tile_type` the SQL type of a GeoBrix tile (the notebook reads it from the session)."""
    return f"site_id BIGINT, layer STRING, tile {tile_type}"


def write_once(persist, spark, df, name):
    """Write `df` as `name` through the series' `persist` when the table is empty (as the set-up cell left it), else keep it.

    `persist` skips a table that exists with the same columns, which an empty table made up front also is; this writes it the
    first time and leaves a filled one alone, unless FORCE_REBUILD is set (then `persist` rewrites it).
    """
    empty = spark.table(name).limit(1).count() == 0 if spark.catalog.tableExists(name) else True
    return persist(df, name, rewrite=empty)


def ensure_tables(spark, ensure, tile_type):
    """Create or check every table of `TABLES` through `ensure` (the series' `ensure_table`); returns name to what was done.

    `ensure` compares columns by splitting the column list at commas, which a nested tile type breaks, so `site_rasters` is
    checked here by its column names when it is there, and made through `ensure` only when it is missing.
    """
    made = {}
    for name, ddl in TABLES.items():
        if ddl is None and spark.catalog.tableExists(name):
            have = list(spark.table(name).columns)
            assert have == ["site_id", "layer", "tile"], (
                f"The table {name} has the columns {have}, not ['site_id', 'layer', 'tile']. Fix: drop it, or set another schema in config_nb.")
            made[name] = "checked"
        else:
            made[name] = ensure(spark, name, site_rasters_ddl(tile_type) if ddl is None else ddl)
    return made
