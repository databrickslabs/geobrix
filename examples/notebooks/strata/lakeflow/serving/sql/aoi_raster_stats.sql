-- aoi_raster_stats(aoi_wkt): slope, disturbance and elevation over an area of interest, from the `rasters` table.
-- A Unity Catalog SQL table function. `transformations/raster.py` fills the double-brace names (`aoi_function_ddl` for Unity
-- Catalog, `aoi_raster_stats` for a host test) and the raster_tiles task creates it. Slope is a percent grade.
-- Each raster is read as a window of the AOI through gbx_rst_fromfile, at its own pixel size, or at the next overview (twice, four
-- times, ... the pixel size) when the window would hold more than 8 million pixels: a read over 64 MiB is refused, and a request
-- for a size between two overviews is served from the finer one, so the size is rounded up to a power of two of the native one. The area of a pixel comes from the tile that was read.
CREATE OR REPLACE FUNCTION {{function}}(
  aoi_wkt STRING COMMENT 'The area of interest as WKT in EPSG:4326, longitude first'
)
RETURNS TABLE (metric STRING, value DOUBLE, unit STRING)
COMMENT 'Slope, ground disturbance and elevation over an area of interest. slope_gt_10pct_acres is the area whose slope is a 10 percent grade or more (grid area in the UTM zone of the slope raster), disturbed_acres the area of NLCD developed classes 21 to 24 plus barren class 31 (a proxy for a cleared pad), mean_slope_pct the mean grade, and min, max and mean elevation in metres. Every metric is 0 for an area the rasters do not cover. aoi_wkt is a WKT polygon in EPSG:4326. Example: SELECT * FROM aoi_raster_stats(''POLYGON((-103.665 31.965, -103.625 31.965, -103.625 32.0, -103.665 32.0, -103.665 31.965))'')'
RETURN
WITH aoi AS (
  SELECT {{aoi_geom}} AS g, {{aoi_area_m2}} AS area_m2
),
slope_tile AS (
  SELECT {{gbx}}gbx_rst_fromfile(r.file, 'GTiff', aoi.g, 'EPSG:4326', r.res_m * power(2.0, ceil(log2(greatest(1.0, sqrt(aoi.area_m2 / {{window_pixels}}) / r.res_m))))) AS t
  FROM {{rasters}} r CROSS JOIN aoi
  WHERE r.kind = 'slope' AND {{footprint_hit}}
),
slope AS (
  SELECT try_element_at({{gbx}}gbx_rst_stats_partial(t), 1) AS p,
         {{gbx}}gbx_rst_histogram(t, 1000, 0.0, 1000.0, false)['band_1'] AS h,
         abs({{gbx}}gbx_rst_pixelwidth(t) * {{gbx}}gbx_rst_pixelheight(t)) AS px_m2
  FROM slope_tile
),
cover_tile AS (
  SELECT {{gbx}}gbx_rst_fromfile(r.file, 'GTiff', aoi.g, 'EPSG:4326', r.res_m * power(2.0, ceil(log2(greatest(1.0, sqrt(aoi.area_m2 / {{window_pixels}}) / r.res_m))))) AS t
  FROM {{rasters}} r CROSS JOIN aoi
  WHERE r.kind = 'nlcd' AND {{footprint_hit}}
),
cover AS (
  SELECT {{gbx}}gbx_rst_histogram(t, 256, 0.0, 256.0, false)['band_1'] AS h,
         abs({{gbx}}gbx_rst_pixelwidth(t) * {{gbx}}gbx_rst_pixelheight(t)) AS px_m2
  FROM cover_tile
),
elev_tile AS (
  SELECT {{gbx}}gbx_rst_fromfile(r.file, 'GTiff', aoi.g, 'EPSG:4326', r.res_m * power(2.0, ceil(log2(greatest(1.0, sqrt(aoi.area_m2 / {{window_pixels}}) / r.res_m))))) AS t
  FROM {{rasters}} r CROSS JOIN aoi
  WHERE r.kind = 'dem' AND {{footprint_hit}}
),
elev AS (
  SELECT try_element_at({{gbx}}gbx_rst_stats_partial(t), 1) AS p
  FROM elev_tile
),
summary AS (
  SELECT
    -- buckets are one percent wide: bucket n holds grades from n to n + 1, so the first ten hold a grade under 10. The pixels
    -- of a grade of 10 or more are the valid ones less those, so a grade past the last bucket (1000 or more) counts too.
    (SELECT coalesce(sum((p.count - aggregate(slice(h, 1, 10), CAST(0 AS DOUBLE), (a, x) -> a + x)) * px_m2), 0.0) / 4046.8564224 FROM slope) AS slope_gt_10pct_acres,
    -- NLCD classes are bucket indexes: 21, 22, 23, 24 and 31 are the 22nd, 23rd, 24th, 25th and 32nd elements
    (SELECT coalesce(sum((coalesce(try_element_at(h, 22), 0) + coalesce(try_element_at(h, 23), 0) + coalesce(try_element_at(h, 24), 0)
                          + coalesce(try_element_at(h, 25), 0) + coalesce(try_element_at(h, 32), 0)) * px_m2), 0.0) / 4046.8564224 FROM cover) AS disturbed_acres,
    (SELECT coalesce(try_divide(sum(p.sum), sum(p.count)), 0.0) FROM slope) AS mean_slope_pct,
    (SELECT coalesce(min(p.min), 0.0) FROM elev) AS min_elevation_m,
    (SELECT coalesce(max(p.max), 0.0) FROM elev) AS max_elevation_m,
    (SELECT coalesce(try_divide(sum(p.sum), sum(p.count)), 0.0) FROM elev) AS mean_elevation_m
)
SELECT 'slope_gt_10pct_acres' AS metric, CAST(slope_gt_10pct_acres AS DOUBLE) AS value, 'acre' AS unit FROM summary
UNION ALL SELECT 'disturbed_acres', CAST(disturbed_acres AS DOUBLE), 'acre' FROM summary
UNION ALL SELECT 'mean_slope_pct', CAST(mean_slope_pct AS DOUBLE), 'pct' FROM summary
UNION ALL SELECT 'min_elevation_m', CAST(min_elevation_m AS DOUBLE), 'm' FROM summary
UNION ALL SELECT 'max_elevation_m', CAST(max_elevation_m AS DOUBLE), 'm' FROM summary
UNION ALL SELECT 'mean_elevation_m', CAST(mean_elevation_m AS DOUBLE), 'm' FROM summary
