"""The burn severity chain as a Unity Catalog table function, and the saved answer built from it.

`burn_severity_sql` is the `CREATE FUNCTION` text of notebook 06's `burn_severity(fire_aoi, resolution)`: the notebook 01
chain (per-tile pre and post NBR, the per-tile unburned-ring offset, `gbx_rst_merge`, `gbx_rst_align_to` over a LATERAL VIEW
explode, `gbx_rst_combineavg` for the mean where tiles overlap, the five USGS classes at 0.1, 0.27, 0.44 and 0.66, acres per
class). The genie task of the bundle creates the function and saves its answer as `burn_severity_summary`, the table the
precomputed Genie Agent reads, because only notebook 01 writes that table otherwise. A host test pins this text to notebook 06's
cell, so the two cannot drift. No Spark here.
"""

import math
import re

RING_INNER_M, RING_OUTER_M = 1000, 5000  # the unburned reference ring: 1 km to 5 km outside the perimeter
MIN_RING_PX = 1000  # a tile whose ring has fewer valid pixels gets offset 0
MAX_TILES = 6  # gbx_rst_combineavg takes at most six tiles in one call (gbx_rst_merge eight)
CLASSIFY = "A < 0.1 ? 1 : (A < 0.27 ? 2 : (A < 0.44 ? 3 : (A < 0.66 ? 4 : 5)))"  # dNBR to the five USGS classes
FROMFILE_CAP_BYTES = 64 * 1024**2
LEVELS_M = [10.0 * f for f in (1, 2, 4, 8, 16)]  # pixel sizes of a master COG and its overviews
N_BANDS = 7  # B02 B03 B04 B08 B11 B12 SCL

SUMMARY_COMMENT = (
    "Burn severity of the Smokehouse Creek fire: one row per dNBR severity class with its pixels, square kilometres, "
    "acres and share of the valid pixels inside the perimeter. Where MGRS tiles overlap, a pixel takes the mean dNBR of the tiles."
)
SUMMARY_COLUMNS = {
    "class_id": "Burn severity class number: 1 Unburned, 2 Low, 3 Moderate-low, 4 Moderate-high, 5 High",
    "severity": "Burn severity class name (USGS dNBR classes, Key and Benson 2006)",
    "pixels": "Number of pixels of the class inside the Smokehouse Creek fire perimeter, at the resolution read",
    "km2": "Area of the class in square kilometres",
    "acres": "Area of the class in acres",
    "pct_of_valid_pixels": "Share of the valid pixels in the perimeter that fall in the class, in percent",
    "overlap_rule": "How tiles that overlap were combined: mean takes the mean dNBR of the tiles that hold data at each pixel",
}

# The same chain as notebook 01 (mean where tiles overlap, per-tile ring offset); fire_aoi and resolution are the parameters.
# Shaped like the genie_surface functions: collect_list sits in its own step before merge and combineavg, and the
# histogram is computed in a step of its own before posexplode, because Unity Catalog refuses a function inside either.
BURN_BODY = """
WITH perimeter AS (
  SELECT geom FROM {T}aois WHERE aoi_id = fire_aoi
),
ring AS (
  SELECT st_transform(st_difference(st_buffer(st_transform(geom, 5070), __RING_OUTER__),
                                    st_buffer(st_transform(geom, 5070), __RING_INNER__)), 4326) AS rg
  FROM perimeter
),
meta AS (
  SELECT DISTINCT mgrs_tile, to_date(substr(date, 1, 10)) AS d, regexp_extract(item_id, '_R([0-9]+)_', 1) AS orbit
  FROM {T}s2_scene_assets
),
scenes AS (
  SELECT r.asset_id, m.mgrs_tile, m.orbit, r.acquired_date, r.bands, r.file, r.footprint
  FROM {T}rasters r
  JOIN meta m ON r.asset_id = concat('s2_', m.mgrs_tile, '_', date_format(m.d, 'yyyyMMdd'))
  WHERE r.product = 's2_l2a' AND r.aoi_id = fire_aoi
),
pairs AS (
  SELECT pre.mgrs_tile, pre.bands, pre.file AS pre_file, post.file AS post_file,
         pre.footprint AS fp, post.footprint AS fp_post, p.geom
  FROM scenes pre
  JOIN scenes post ON post.mgrs_tile = pre.mgrs_tile
  CROSS JOIN perimeter p
  WHERE pre.acquired_date  BETWEEN DATE'__PRE_FROM__'  AND DATE'__PRE_TO__'
    AND post.acquired_date BETWEEN DATE'__POST_FROM__' AND DATE'__POST_TO__'
    AND st_intersects(pre.footprint, p.geom)
    AND st_intersects(post.footprint, p.geom)
),
reads AS (
  SELECT mgrs_tile,
         CAST(array_position(bands, 'B08') AS INT) AS nir,
         CAST(array_position(bands, 'B12') AS INT) AS swir,
         gbx_rst_fromfile(pre_file,  'GTiff', geom, 'EPSG:4326', resolution) AS pre_tile,
         gbx_rst_fromfile(post_file, 'GTiff', geom, 'EPSG:4326', resolution) AS post_tile
  FROM pairs
),
parts AS (
  SELECT mgrs_tile,
         gbx_rst_nbr(pre_tile,  nir, swir) AS pre_nbr,
         gbx_rst_nbr(post_tile, nir, swir) AS post_nbr
  FROM reads
  WHERE pre_tile IS NOT NULL AND post_tile IS NOT NULL
),
dnbr_raw AS (
  SELECT mgrs_tile, gbx_rst_mapalgebra(array(pre_nbr, post_nbr), 'A - B') AS raw_tile
  FROM parts
),
ring_pairs AS (
  SELECT p.mgrs_tile, p.pre_file, p.post_file,
         CAST(array_position(p.bands, 'B08') AS INT) AS nir, CAST(array_position(p.bands, 'B12') AS INT) AS swir,
         st_intersection(st_intersection(r.rg, p.fp), p.fp_post) AS rtg
  FROM pairs p CROSS JOIN ring r
),
ring_reads AS (
  SELECT mgrs_tile, nir, swir,
         gbx_rst_fromfile(pre_file,  'GTiff', rtg, 'EPSG:4326', resolution) AS pre_r,
         gbx_rst_fromfile(post_file, 'GTiff', rtg, 'EPSG:4326', resolution) AS post_r
  FROM ring_pairs
  WHERE NOT st_isempty(rtg)
),
ring_dnbr AS (
  SELECT mgrs_tile,
         gbx_rst_mapalgebra(array(gbx_rst_nbr(pre_r, nir, swir), gbx_rst_nbr(post_r, nir, swir)), 'A - B') AS rtile
  FROM ring_reads
  WHERE pre_r IS NOT NULL AND post_r IS NOT NULL
),
offsets AS (
  SELECT mgrs_tile,
         CASE WHEN gbx_rst_pixelcount(rtile)[0] >= __MIN_RING_PX__ THEN gbx_rst_avg(rtile)[0] ELSE 0.0 END AS dnbr_offset
  FROM ring_dnbr
),
dnbr AS (
  SELECT d.mgrs_tile,
         gbx_rst_mapalgebra(array(d.raw_tile), concat('A - (', printf('%.6f', coalesce(o.dnbr_offset, 0.0)), ')')) AS tile
  FROM dnbr_raw d LEFT JOIN offsets o ON o.mgrs_tile = d.mgrs_tile
),
dnbr_all AS (
  SELECT collect_list(tile) AS ts, count(*) AS n FROM dnbr
),
dnbr_union AS (
  SELECT ts, gbx_rst_merge(CASE WHEN n > __MAX_TILES__
           THEN raise_error(concat('The perimeter meets ', CAST(n AS STRING), ' tiles, and the mean takes at most __MAX_TILES__. Fix: split the fire area, or read a coarser resolution and merge in groups.'))
           ELSE ts END) AS u
  FROM dnbr_all
),
dnbr_aligned AS (
  SELECT gbx_rst_align_to(x, g.u) AS a
  FROM dnbr_union g LATERAL VIEW explode(g.ts) e AS x
),
dnbr_agg AS (
  SELECT collect_list(a) AS als FROM dnbr_aligned
),
dnbr_mean AS (
  SELECT gbx_rst_combineavg(als) AS m FROM dnbr_agg
),
severity AS (
  SELECT gbx_rst_mapalgebra(array(m), '__CLASSIFY__') AS tile
  FROM dnbr_mean
),
px AS (
  SELECT gbx_rst_pixelwidth(tile) * gbx_rst_pixelheight(tile) AS px_area,
         try_element_at(gbx_rst_histogram(tile, 5, 0.5, 5.5, false), 'band_1') AS counts
  FROM severity
)
SELECT CAST(pos + 1 AS INT) AS class_id,
       CASE pos + 1 WHEN 1 THEN 'Unburned' WHEN 2 THEN 'Low' WHEN 3 THEN 'Moderate-low'
                    WHEN 4 THEN 'Moderate-high' ELSE 'High' END AS severity,
       CAST(n AS BIGINT) AS pixels,
       CAST(round(n * abs(px_area) / 1e6, 1) AS DOUBLE) AS km2,
       CAST(round(n * abs(px_area) / 4046.8564224, 0) AS DOUBLE) AS acres,
       CAST(round(100.0 * n / sum(n) OVER (), 1) AS DOUBLE) AS pct_of_valid_pixels
FROM px LATERAL VIEW posexplode(px.counts) h AS pos, n
ORDER BY class_id
"""


def quote_str(text):
    """A SQL string literal (what `gbx.uc.ddl.quote_str` gives)."""
    from databricks.labs.gbx.uc import ddl

    return ddl.quote_str(text)


def burn_severity_sql(catalog, schema, uc_schema, pre_window, post_window):
    """`CREATE OR REPLACE FUNCTION <catalog>.<schema>.burn_severity(fire_aoi, resolution)`: tables of `catalog.schema`, GeoBrix
    functions of `catalog.uc_schema` (full names), the scene windows as `from/to` ISO dates."""
    t, g = f"{catalog}.{schema}.", f"{catalog}.{uc_schema}."
    body = BURN_BODY
    for token, value in {
        "{T}": t,
        "__RING_OUTER__": str(RING_OUTER_M),
        "__RING_INNER__": str(RING_INNER_M),
        "__MIN_RING_PX__": str(MIN_RING_PX),
        "__MAX_TILES__": str(MAX_TILES),
        "__CLASSIFY__": CLASSIFY,
        "__PRE_FROM__": pre_window.split("/")[0],
        "__PRE_TO__": pre_window.split("/")[1],
        "__POST_FROM__": post_window.split("/")[0],
        "__POST_TO__": post_window.split("/")[1],
    }.items():
        body = body.replace(token, value)
    body = re.sub(r"\bgbx_rst_(\w+)\(", lambda m: f"{g}gbx_rst_{m.group(1)}(", body)  # the full Unity Catalog name
    return f"""CREATE OR REPLACE FUNCTION {t}burn_severity(
  fire_aoi STRING COMMENT {quote_str("aoi_id of the fire perimeter in the aois table, such as smokehouse_creek")},
  resolution DOUBLE COMMENT {quote_str("pixel size in metres: the read takes the coarsest overview at least that fine, and a read over 64 MiB is refused, so use a coarser size for a large fire")}
)
RETURNS TABLE (class_id INT, severity STRING, pixels BIGINT, km2 DOUBLE, acres DOUBLE, pct_of_valid_pixels DOUBLE)
COMMENT {quote_str("Burn severity of a fire: one row per dNBR severity class (1 Unburned, 2 Low, 3 Moderate-low, 4 Moderate-high, 5 High) with its pixels, square kilometres, acres and share of the valid pixels inside the perimeter. It reads the pre and post Sentinel-2 scenes of every tile that meets the perimeter, offsets each tile by its unburned ring, and takes the mean where tiles overlap. At most six tiles: more raise an error. Example: SELECT * FROM " + t + "burn_severity('smokehouse_creek', 40.0)")}
RETURN {body}"""


def read_resolution(scene_crs, perimeter_wkt, wanted_m):
    """The pixel size to read: the coarsest overview at least `wanted_m` fine, stepped up until the window of the perimeter (in the
    scene CRS) and the ring around it fit the 64 MiB a Unity Catalog function returns."""
    from pyproj import Transformer
    from shapely import wkt

    minx, miny, maxx, maxy = wkt.loads(perimeter_wkt).bounds
    to_scene = Transformer.from_crs("EPSG:4326", scene_crs, always_xy=True)
    xy = [to_scene.transform(x, y) for x in (minx, maxx) for y in (miny, maxy)]
    # the unburned ring is read too: it reaches RING_OUTER_M beyond the perimeter on every side
    extent_x = max(p[0] for p in xy) - min(p[0] for p in xy) + 2 * RING_OUTER_M
    extent_y = max(p[1] for p in xy) - min(p[1] for p in xy) + 2 * RING_OUTER_M

    def window_bytes(res_m):
        return math.ceil(extent_x / res_m) * math.ceil(extent_y / res_m) * N_BANDS * 2

    res_m = max([m for m in LEVELS_M if m <= wanted_m] or [LEVELS_M[0]])
    while window_bytes(res_m) > FROMFILE_CAP_BYTES:
        coarser = [m for m in LEVELS_M if m > res_m]
        if not coarser:
            raise RuntimeError(
                "The perimeter window is over 64 MiB at every overview. Fix: query a smaller part of the perimeter."
            )
        res_m = coarser[0]
    return res_m


def summary_table_sql(table, catalog, schema, fire_aoi, resolution):
    """`CREATE OR REPLACE TABLE <table> AS` the function's answer, with the `overlap_rule` column notebook 01 writes."""
    return (
        f"CREATE OR REPLACE TABLE {table} AS "
        "SELECT class_id, severity, pixels, km2, acres, pct_of_valid_pixels, 'mean' AS overlap_rule "
        f"FROM {catalog}.{schema}.burn_severity('{fire_aoi}', {resolution})"
    )
