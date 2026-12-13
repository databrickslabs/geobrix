-- What the proposed pad can be seen from: one row for the pad, with its height, the height of what is looked at, the radius and the area it can be seen from.
-- Made by the terrain task; plain columns, so Lakehouse//RT can read it too. The pad's point is read as two numbers (the geometry is not carried).
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT pad_id, aoi_name, st_x(pad_geom) AS pad_lon, st_y(pad_geom) AS pad_lat, elevation_m, observer_height_m, target_height_m, radius_km, visible_acres, visible_km2, visible_pixels, pixel_m2
FROM IDENTIFIER(:strata_schema || '.viewshed_summary')
