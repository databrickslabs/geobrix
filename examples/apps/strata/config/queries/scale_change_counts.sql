-- How many change polygons the table holds, and how many of them lie in the two counties of AOI-S: the summary counts the polygons that touch the counties, and
-- the tiles and the dots show all of the table, whose shards run a little past the county lines. Pads are counted by their centre, as the summary does.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
WITH a AS (
  SELECT st_union_agg(geom) AS g FROM IDENTIFIER(:strata_schema || '.scale_aoi') WHERE in_aoi_s
)
SELECT count(*) AS total,
       count_if(st_intersects(p.geometry, a.g)) AS in_counties,
       count_if(NOT st_intersects(p.geometry, a.g)) AS outside,
       count_if(p.is_pad) AS pads_total,
       count_if(p.is_pad AND st_contains(a.g, st_centroid(p.geometry))) AS pads_in_counties
FROM IDENTIFIER(:strata_schema || '.scale_change_polygons') p CROSS JOIN a
