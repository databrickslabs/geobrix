-- The outlines of the two counties of AOI-S (Loving and Ward), simplified to about 300 m, as GeoJSON text: drawn under the change when the map is zoomed
-- out past the first zoom of the change tiles.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT name, st_asgeojson(st_simplify(geom, 0.003)) AS geojson
FROM IDENTIFIER(:strata_schema || '.scale_aoi')
WHERE in_aoi_s AND kind = 'county'
ORDER BY name
