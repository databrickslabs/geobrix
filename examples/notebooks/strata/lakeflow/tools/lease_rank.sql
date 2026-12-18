-- lease_rank: the lease-sized boxes of a search window, ranked for Lease B: steep ground and an active field in one box.
--
-- Lease B must have real relief and many active wells. A box (0.04 degrees, about 3.8 km x 4.4 km, as the hero lease is) is a 2 x 2
-- block of 0.02 degree bins that start at (:west, :south), so boxes step by 0.02 degrees. `lease_rank.py` runs this file against a SQL
-- warehouse. The named parameters are the search window (:west :south :east :north, degrees; AOI-S is -104.06 31.26 -102.68 32.08)
-- and the relief floor (:min_steep_acres, acres on a 10% grade or more, 50). `{{gbx}}` is the schema of the GeoBrix Unity Catalog
-- functions (catalog.schema), which `lease_rank.py` fills in.
--
-- Steep acres are the 10 m slope (`cogs/slope_pct_10m.cog` through the `rasters` table), read at its own pixel size for each bin by the
-- same `gbx_rst_fromfile` and histogram path `aoi_raster_stats` uses. The 1 m slope reads steeper (it sees the cut banks and the pad
-- berms the 10 m smooths), so a box that clears the floor at 10 m clears it at 1 m. Re-measure the chosen box on the 1 m DEM.
-- Rank: boxes inside AOI-S first (the two counties of the 1 m terrain and the scale tier), then the asset classes a box hits (active
-- wells, permitted wells, storage tanks, a pipeline, a road), then steep acres x active wells, so a box must be both to rise.
-- The change product exists only over the landed windows, so a candidate has no pad count yet: storage tanks and wells stand in.
WITH
bins AS (
  SELECT i, j, round(:west + i * 0.02, 4) AS lon0, round(:south + j * 0.02, 4) AS lat0
  FROM (SELECT explode(sequence(0, CAST(floor((:east - :west) / 0.02 + 1e-9) AS INT) - 1)) AS i)
  CROSS JOIN (SELECT explode(sequence(0, CAST(floor((:north - :south) / 0.02 + 1e-9) AS INT) - 1)) AS j)
),
wells_bin AS (
  SELECT CAST(floor((st_x(geom) - :west) / 0.02) AS INT) AS i, CAST(floor((st_y(geom) - :south) / 0.02) AS INT) AS j,
         count(*) AS wells, count_if(status = 'Active') AS active, count_if(status = 'Permitted') AS permitted
  FROM wells
  WHERE st_x(geom) >= :west AND st_x(geom) < :east AND st_y(geom) >= :south AND st_y(geom) < :north
  GROUP BY 1, 2
),
tanks_bin AS (
  SELECT CAST(floor((x - :west) / 0.02) AS INT) AS i, CAST(floor((y - :south) / 0.02) AS INT) AS j, count(*) AS tanks
  FROM scale_infrastructure
  WHERE class = 'storage_tank' AND x >= :west AND x < :east AND y >= :south AND y < :north
  GROUP BY 1, 2
),
bin_geom AS (
  SELECT i, j, lon0, lat0,
         st_geomfromtext(concat('POLYGON((', lon0, ' ', lat0, ', ', lon0 + 0.02, ' ', lat0, ', ', lon0 + 0.02, ' ', lat0 + 0.02, ', ',
                                lon0, ' ', lat0 + 0.02, ', ', lon0, ' ', lat0, '))'), 4326) AS g
  FROM bins
),
slope_tile AS (
  SELECT b.i, b.j, {{gbx}}gbx_rst_fromfile(r.file, 'GTiff', b.g, 'EPSG:4326', r.res_m) AS t
  FROM bin_geom b JOIN rasters r ON r.kind = 'slope' AND st_intersects(r.footprint, b.g)
),
slope_bin AS (
  SELECT i, j,
         (try_element_at({{gbx}}gbx_rst_stats_partial(t), 1).count
            - aggregate(slice({{gbx}}gbx_rst_histogram(t, 1000, 0.0, 1000.0, false)['band_1'], 1, 10), CAST(0 AS DOUBLE), (a, x) -> a + x))
         * abs({{gbx}}gbx_rst_pixelwidth(t) * {{gbx}}gbx_rst_pixelheight(t)) / 4046.8564224 AS steep_acres
  FROM slope_tile
),
cells AS (
  SELECT b.i, b.j, b.lon0, b.lat0, coalesce(w.wells, 0) AS wells, coalesce(w.active, 0) AS active, coalesce(w.permitted, 0) AS permitted,
         coalesce(k.tanks, 0) AS tanks, coalesce(s.steep_acres, 0.0) AS steep_acres
  FROM bins b LEFT JOIN wells_bin w USING (i, j) LEFT JOIN tanks_bin k USING (i, j) LEFT JOIN slope_bin s USING (i, j)
),
boxes AS (
  SELECT a.lon0 AS west, a.lat0 AS south, round(a.lon0 + 0.04, 4) AS east, round(a.lat0 + 0.04, 4) AS north,
         sum(c.wells) AS wells, sum(c.active) AS wells_active, sum(c.permitted) AS wells_permitted, sum(c.tanks) AS tanks,
         round(sum(c.steep_acres), 1) AS steep_acres_10m, round(max(c.steep_acres), 1) AS steepest_bin_acres,
         count_if(c.active > 0) AS bins_with_active
  FROM cells a JOIN cells c ON c.i BETWEEN a.i AND a.i + 1 AND c.j BETWEEN a.j AND a.j + 1
  GROUP BY a.lon0, a.lat0
  HAVING count(*) = 4
),
shortlist AS (
  SELECT *, st_geomfromtext(concat('POLYGON((', west, ' ', south, ', ', east, ' ', south, ', ', east, ' ', north, ', ',
                                   west, ' ', north, ', ', west, ' ', south, '))'), 4326) AS g
  FROM boxes WHERE steep_acres_10m >= :min_steep_acres AND wells_active >= 10
),
aoi_hit AS (
  -- AOI-S is the two counties the 1 m terrain and the scale tier cover (Loving and Ward): the box centre must be in one of them
  SELECT s.west, s.south, count(a.name) > 0 AS in_aoi_s
  FROM shortlist s LEFT JOIN scale_aoi a ON a.in_aoi_s AND st_contains(a.geom, st_centroid(s.g))
  GROUP BY s.west, s.south
),
road_km AS (
  SELECT s.west, s.south, coalesce(sum(st_length(st_transform(st_intersection(r.geom, s.g), 5070))), 0.0) / 1000.0 AS roads_km
  FROM shortlist s LEFT JOIN silver_roads r ON st_intersects(r.geom, s.g) GROUP BY s.west, s.south
),
pipe_km AS (
  SELECT s.west, s.south, count(p.geom) AS pipelines,
         coalesce(sum(st_length(st_transform(st_intersection(p.geom, s.g), 5070))), 0.0) / 1000.0 AS pipeline_km
  FROM shortlist s LEFT JOIN silver_pipelines p ON st_intersects(p.geom, s.g) GROUP BY s.west, s.south
)
SELECT s.west, s.south, s.east, s.north, h.in_aoi_s, s.steep_acres_10m, s.steepest_bin_acres, s.wells_active, s.wells_permitted, s.wells,
       s.tanks, p.pipelines, round(p.pipeline_km, 2) AS pipeline_km, round(r.roads_km, 2) AS roads_km,
       CAST(s.wells_active > 0 AS INT) + CAST(s.wells_permitted > 0 AS INT) + CAST(s.tanks > 0 AS INT) + CAST(p.pipelines > 0 AS INT)
         + CAST(r.roads_km > 0 AS INT) AS classes_hit
FROM shortlist s JOIN road_km r USING (west, south) JOIN pipe_km p USING (west, south) JOIN aoi_hit h USING (west, south)
ORDER BY h.in_aoi_s DESC, classes_hit DESC, s.steep_acres_10m * s.wells_active DESC
LIMIT 200
