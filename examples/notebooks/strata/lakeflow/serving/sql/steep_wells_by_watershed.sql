-- steep_wells_by_watershed(min_slope_pct): the basin-wide form of the agent question. One row for each HUC-12 watershed that has a
-- falling gauge and at least one well on a slope of at least a grade, with how many wells in it are (a watershed with a falling gauge and no
-- steep well is not an answer to the question, and a caller that has to filter it out forgets to: the Genie space did). A Unity Catalog SQL table function. The slope of the
-- ground at each well is in `wells_slope` (read once from the slope raster by the serving task), so this reads tables only and needs no
-- raster read: reading one slope window for each watershed does not fit the memory of a small warehouse.
CREATE OR REPLACE FUNCTION {{function}}(
  min_slope_pct DOUBLE DEFAULT 10.0 COMMENT 'The least slope, as a percent grade (rise over run times 100). Default 10.'
)
RETURNS TABLE (huc12 STRING, watershed STRING, gauges_falling INT, wells_total INT, wells_steep INT, max_slope_pct DOUBLE)
COMMENT 'The HUC-12 watersheds that have at least one falling stream gauge and at least one well on a slope of min_slope_pct percent or more (default 10): the answer to which watersheds have wells on steep slopes and gauges that are falling. Every row has wells_steep of 1 or more, so the result needs no filter; a falling-gauge watershed with no steep well is not listed. Columns: gauges_falling, the wells in the watershed (wells_total), how many of them are on a slope of min_slope_pct or more (wells_steep) and the steepest slope among those wells (max_slope_pct). The basin-wide answer: it takes no area. The slope of each well is read from the table wells_slope, so it answers in a few seconds. Example: SELECT * FROM steep_wells_by_watershed(10)'
RETURN
WITH falling AS (
  SELECT s.huc, count(DISTINCT g.gauge_id) AS n
  FROM {{watersheds}} s JOIN {{gauges}} g ON {{st_intersects}}(s.geom, g.geom) AND g.trend = 'falling'
  WHERE s.huc_level = 12
  GROUP BY s.huc
),
targets AS (
  SELECT s.huc, s.name, s.geom, f.n
  FROM {{watersheds}} s JOIN falling f ON f.huc = s.huc
  WHERE s.huc_level = 12
),
wells_in AS (
  SELECT t.huc, w.well_id
  FROM targets t CROSS JOIN {{wells}} w
  WHERE {{st_intersects}}(w.geom, t.geom)
),
-- the floor is applied in a projection: an aggregate may not read a function parameter
sampled AS (
  SELECT wi.huc, wi.well_id, ws.slope_pct, ws.slope_pct >= steep_wells_by_watershed.min_slope_pct AS steep
  FROM wells_in wi LEFT JOIN {{wells_slope}} ws ON ws.well_id = wi.well_id
),
per_huc AS (
  SELECT huc, count(*) AS wells_total, count_if(steep) AS wells_steep, max(CASE WHEN steep THEN slope_pct END) AS max_slope_pct
  FROM sampled
  GROUP BY huc
)
SELECT t.huc AS huc12, t.name AS watershed, CAST(t.n AS INT) AS gauges_falling,
       CAST(p.wells_total AS INT) AS wells_total, CAST(p.wells_steep AS INT) AS wells_steep,
       CAST(p.max_slope_pct AS DOUBLE) AS max_slope_pct
FROM targets t JOIN per_huc p ON p.huc = t.huc
WHERE p.wells_steep > 0
ORDER BY wells_steep DESC, t.huc
