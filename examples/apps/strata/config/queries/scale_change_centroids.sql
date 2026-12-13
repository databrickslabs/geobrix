-- The place and size of every change polygon of AOI-S, to about 100 m and a whole acre: a dot for each, where the map is zoomed out past the first zoom of
-- the change tiles.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT round(st_x(st_centroid(geometry)), 3) AS lon, round(st_y(st_centroid(geometry)), 3) AS lat, CAST(round(acres) AS INT) AS acres
FROM IDENTIFIER(:strata_schema || '.scale_change_polygons')
ORDER BY id
