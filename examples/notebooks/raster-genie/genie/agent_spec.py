"""The raster-genie slice Genie Agent: its tables, GeoBrix functions, instructions and example SQL.

`spec(catalog, schema, uc_schema)` builds both spaces for the catalog and schemas a deployment uses; the module
constants (`TABLES`, `FUNCTIONS`, `TEXT`, `EXAMPLES`, ...) are `spec()` with the defaults.
`build_serialized_space(TABLES, FUNCTIONS, TEXT, EXAMPLES)` (databricks.labs.gbx.genie.space) turns them into
the live space; `seed_agent.py` applies it. The diagram of the series reads `FUNCTIONS`.

There are two spaces over the same data and the same attached functions. The **live** space computes every
answer from the COGs with the GeoBrix functions. The **precomputed** space also holds the table
`burn_severity_summary` (the saved answer of the severity chain), prefers it for severity, and uses the
functions for anything the table does not hold. Constants of the second space end in `_PRECOMPUTED`.

Counts against the Genie limit of 100 instructions: each attached function, each example and the one text
block. Tables do not count.

Every function and table is written with its full name: the warehouse that runs a Genie query resolves a bare
`gbx_rst_*` or a bare table name against its own default schema, not this one.
"""

import re
from types import SimpleNamespace

CATALOG = "geospatial_catalog"
DATA_SCHEMA = "raster_genie"  # the tables
UC_SCHEMA = "geobrix_uc"  # the GeoBrix Unity Catalog functions

# The texts and the SQL below are templates: `{T}` is `<catalog>.<schema>.` of the tables and `{G}` is
# `<catalog>.<uc_schema>.` of the GeoBrix functions. `spec()` fills them.

#: The tables and view the agent may read (short names).
_TABLE_NAMES = (
    "rasters",
    "aois",
    "s2_scene_assets",
    "coverage",
    "wells",
    "population_bg",
    "index_summary",
)
#: The table only the precomputed space holds: the saved severity answer.
_TABLE_NAMES_PRECOMPUTED = ("burn_severity_summary",)

#: The GeoBrix functions attached to the space (short names). Genie grants EXECUTE on an attached function
#: only, so every function the text or an example uses is listed.
_FUNCTION_NAMES = [
    name
    for name in (
        "fromfile",
        "clip",
        "merge",
        "width",
        "height",
        "pixelwidth",
        "pixelheight",
        "srid",
        "boundingbox",
        "numbands",
        "metadata",
        "avg",
        "min",
        "max",
        "median",
        "summary",
        "pixelcount",
        "histogram",
        "stats_partial",
        "ndvi",
        "nbr",
        "savi",
        "index",
        "mapalgebra",
        "slope",
        "aspect",
        "tpi",
        "tri",
        "hillshade",
        "land_cover",
        "ndwi",
        "align_to",
        "combineavg",
    )
]

#: The generated surface (`gbx.uc.genie_surface`): table functions over `rasters`, created in the data schema.
_SURFACE_NAMES = (
    "raster_metadata",
    "raster_stats",
    "raster_index_stats",
    "raster_terrain_stats",
    "raster_histogram",
    "raster_change",
    "raster_zonal",
)

_TEXT_DATA = """- rasters: one row per master COG. product is s2_l2a (Sentinel-2 L2A imagery, 10 m Enhanced and 20 m Standard, 7 bands in this order: B02, B03, B04, B08, B11, B12, SCL; reflectance times 10000), dem (elevation in metres, band elevation), land_cover (ESA WorldCover 2021, 10 m, band map) or population (WorldPop 2020, people per pixel). tier is standard (all of Texas: the clearest scene of each tile in each quarter, raw bands with no cloud mask, 30 m elevation, land cover) or enhanced (the focus areas and the fire: monthly least-cloud scenes of 2023 and 2024, cloud-masked, and 10 m elevation). aoi_id is the area an asset was landed for; for an Enhanced asset it is the focus area. footprint is a GEOMETRY. file is a FILE column. bands lists the band names; a band number is its 1-based position, so use CAST(array_position(bands, 'B08') AS INT), never a guessed number. resolution_m is the native pixel size.
- aois: named areas with a GEOMETRY geom. kind is fire, focus, county or state. The focus areas are permian (Permian Basin, Midland and Odessa), high_plains (Texas High Plains, Lubbock and the cropland around it) and hill_country (Texas Hill Country, to the Austin edge). Every Texas county is a row with kind = 'county': match it by name.
- coverage: what we hold per product, tier and area (best_resolution_m, first_date, last_date, assets, mean_valid_pct). Use it for what data exists, at what resolution and how recent. It holds imagery, elevation, land cover and population; it holds no wells.
- s2_scene_assets: the Sentinel-2 scenes behind the fire imagery: tile, date, relative orbit, cloud cover. The relative orbit is the digits after _R in item_id.
- wells: oil and gas well surface locations (a point geom) from the University Lands (University of Texas System) WellSHL layer: api, operator, status, type, spud_date, county. It holds 28,835 wells, not every well in Texas: only those on University Lands acreage in West Texas, and the only focus area with wells in it is permian. Say so when you count wells.
- population_bg: the 2020 census population of each block group (geoid, population, geom) for the counties that meet a focus area. A focus area with no block groups held shows no people figure: that means not held, not zero.
- index_summary: per Enhanced scene and focus area, the mean, p10 and p90 of ndvi, savi and nbr over the whole focus area (index, mean, p10, p90, valid_pct, focus_cover_pct, date). Use it for the trend of a whole focus area. A scene covers only part of a focus area (focus_cover_pct): weight a mean by it when you combine scenes. Read the rasters for any smaller area."""

_TEXT_DATA_PRECOMPUTED = """- burn_severity_summary: the saved result of the burn severity query for the Smokehouse Creek fire (dNBR classes at 80 m, relative to each tile's unburned ring), one row per class (1 Unburned, 2 Low, 3 Moderate-low, 4 Moderate-high, 5 High) with pixels, km2 and acres. Burned area is low severity or worse (class_id >= 2)."""

_TEXT_READ = """HOW TO READ RASTERS
1. Pick rasters rows first: join aois with st_intersects(rasters.footprint, aois.geom) and filter on product, tier, aoi_id and acquired_date.
2. Read with {G}gbx_rst_fromfile(file, 'GTiff', <geom>, <clip_crs>, <resolution>). Pass the rasters.file column and the aois.geom column directly. NEVER wrap them in CAST(... AS FILE), and never convert it to WKB or WKT. The read fetches only the COG blocks the geometry needs. Never pass the string 'NULL'; use NULL.
3. resolution is the pixel size in the raster's units; the read takes the coarsest overview at least that fine (a 10 m COG has 20, 40, 80 and 160 m overviews). Sentinel-2 is in metres: use 80 or coarser for the whole fire perimeter or one MGRS tile, 40 or coarser for a county and 160 or coarser for a whole focus area. Elevation and land cover are in degrees: 0.0003 is about 30 m and 0.0001 about 10 m. A read larger than 64 MiB is refused with an error that carries a Fix, so follow the Fix. For population, omit the resolution.
4. The Enhanced Sentinel-2 reflectance is already cloud-masked when the COG is written. Do not read or use the SCL band to mask. Nodata is 0 and the statistics skip it. Standard scenes are not masked: use Enhanced for vegetation and change, and say so when you answer from Standard.
5. Then apply an index ({G}gbx_rst_ndvi, gbx_rst_nbr, gbx_rst_ndwi or gbx_rst_savi) or {G}gbx_rst_mapalgebra, then a statistic ({G}gbx_rst_avg, gbx_rst_pixelcount, gbx_rst_histogram). NDVI, NBR and NDWI need no scaling. The COGs hold reflectance times 10000, so a SAVI in a raw chain is {G}gbx_rst_savi(tile, red, nir, 5000.0) and its statistic is multiplied by 1.5 / 5001. People inside an area = the population pixel mean times its valid pixel count.
6. Where several assets meet an area, take the mean where they overlap. Make the grid u = {G}gbx_rst_merge(collect_list(tile)). Put each tile on it with {G}gbx_rst_align_to(tile, u), one tile per row (LATERAL VIEW explode of the collected tiles, never inside transform). Then take {G}gbx_rst_combineavg(collect_list(aligned)). Never use gbx_rst_merge alone to combine tiles that overlap: it keeps the value of one tile. One call takes at most 8 tiles in gbx_rst_merge and 6 in gbx_rst_combineavg: take the least cloudy scene of each MGRS tile, or work one year or one month at a time, and say how many tiles entered each call.
7. Read each raster once for the whole area, then cut that tile for each well or block group with {G}gbx_rst_clip(tile, geom, false). Never call gbx_rst_fromfile once for each row of wells or population_bg.
8. Return geometry as ST_ASGEOJSON(...) when the answer is a map."""

_TEXT_SURFACE = """SURFACE FUNCTIONS
- For a single statistic, call a surface function first: {T}raster_metadata, {T}raster_stats, {T}raster_index_stats, {T}raster_terrain_stats, {T}raster_histogram, {T}raster_change and {T}raster_zonal. They read the rasters table for you. Use a raw chain for anything else: a land cover mask, wells, people or a mix of layers.
- Every one takes asset_filter, area_wkt, date_from, date_to, product, tier, then its own arguments, then resolution. Pass 'all' for a filter you do not need, never NULL. stat takes a comma list of avg, min, max, median, count and stddev.
- Own arguments: raster_stats (band, stat); raster_index_stats (index, stat); raster_terrain_stats (operation, stat; operation is none, slope, aspect, tpi, tri or hillshade); raster_histogram (band, n_buckets, min_val, max_val); raster_change (date_from_b, date_to_b, index, stat: it returns the rows a, b and change); raster_zonal (index, stat). raster_zonal takes the mean where assets overlap and allows at most 6 assets. Their SAVI is exact: do not scale it.
- area_wkt is a WKT string in EPSG:4326. Pass a literal, a scalar subquery such as (SELECT st_astext(geom) FROM {T}aois WHERE kind = 'county' AND name = 'Lubbock'), or, for several areas, a CTE a with st_astext(geom) AS wkt and FROM a, LATERAL {T}raster_index_stats(..., a.wkt, ...). Never use LATERAL over a GEOMETRY column."""

_TEXT_TERRAIN = """TERRAIN AND LAND COVER
- Read elevation (product dem) with a resolution in degrees, then use {G}gbx_rst_slope(tile, 'degrees'), {G}gbx_rst_aspect, {G}gbx_rst_tpi (negative is a valley, positive a ridge), {G}gbx_rst_tri (ruggedness) or {G}gbx_rst_hillshade. Read a margin around the area so its edges are valid, then cut back with {G}gbx_rst_clip(tile, geom, false). To pair terrain with imagery, put it on the imagery grid with {G}gbx_rst_align_to.
- Land cover (product land_cover) holds a class in band 1: 10 tree, 20 shrub, 30 grass, 40 cropland, 50 built-up, 60 bare or sparse, 70 snow and ice, 80 water, 90 wetland, 95 mangrove, 100 moss. To keep one class, put the land cover on the grid of the other tile with {G}gbx_rst_align_to(land_cover_tile, other_tile), then {G}gbx_rst_mapalgebra(array(other_tile, land_cover_tile), 'B == 40 ? A : -9999'). It is one year (2021): it shows no change, and you say so. {G}gbx_rst_land_cover classifies an image on its own: use it only when WorldCover does not answer.
- Cut an area into pieces when a read is too large, and combine pieces with a pixel-weighted mean: the sum of mean times pixel count over the sum of pixel counts.
- Wells near a place: st_contains(area geom, well geom) for wells in an area, and a 100 m buffer as st_transform(st_buffer(st_transform(geom, 5070), 100), 4326). Imagery cannot tell a built surface from bare soil: call it bare or built, and say so."""

_TEXT_EXAMPLES = """COMMON QUESTIONS
- Vegetation on one land class through a season, against the year before ("How did vegetation health on cropland in Lubbock County ..."): Enhanced scenes of May to September, NDVI masked by WorldCover class 40. Answer with the season mean of each year (the mean of that year's scene means) and the change between them, as the example does; add a month-by-month table only when asked. It takes about 2 to 4 minutes. For all land, use {T}raster_change.
- Wells near new bare ground on steep ground ("Which wells in the Permian focus area ..."): the example reads each MGRS tile of 2023 and 2024 once at 80 m, flags new bare ground, then cuts the flag and the slope to a 100 m buffer of each well. At 80 m a buffer holds a few pixels. It keeps the 200 most recently spudded wells of the area and lists the 50 with the most new bare ground: say so, and for other wells filter by county or operator instead. It takes about 3 to 5 minutes.
- Land turned to a built surface and the people near it ("Where on the Austin edge ..."): the least cloudy summer scene of each MGRS tile and year (at most 4 tiles), the mean where tiles overlap, then the 100 most populated block groups of the county: say so. Harvested or fallow cropland looks like bare ground: say so. It takes about 1 to 2 minutes.
- Low-lying populated terrain ("Where in the Hill Country do people live in low-lying terrain?"): low-lying means a cell sits at least 2 m below its neighbourhood (TPI below -2 m), a relative measure read at about 80 m; a valley mask of the elevation is made once per file, then the share of each of the 200 most populated block groups of the Hill Country that lies in a valley, listing the 20 with the largest share: say so. It takes about 1 to 2 minutes.
- A ranking of the focus areas ("Rank the focus areas ..."): index_summary, wells, population_bg and the coverage view. Rank on the unrounded change. A change near zero means the season's vegetation was about the same in both years. Adapt the example to the area and years asked about."""

_TEXT_SEVERITY_LIVE = """BURN SEVERITY
- Compute it live from the COGs; no table holds a ready answer. "Burn severity" and "how badly it burned" mean dNBR: the NBR of a pre-fire scene minus the NBR of a post-fire scene (gbx_rst_nbr with the B08 and B12 band numbers), for each MGRS tile that meets the area. Scenes of one tile come from the same relative orbit where possible. Pre-fire scenes are 2024-01-15 to 2024-02-25, post-fire scenes 2024-03-05 to 2024-03-31.
- Each tile's dNBR is taken relative to that tile's own unburned ring: read the same pre and post scenes over the ring (1 to 5 km outside the Smokehouse Creek perimeter, kind = 'fire' in aois, intersected with both footprints), take the mean ring dNBR as the tile's offset (0 when the ring holds fewer than 1000 valid pixels) and subtract it from the tile's dNBR with gbx_rst_mapalgebra. The offset removes the difference between scenes; the mean of the offset dNBR is the "average burn severity". Compute the offsets in the same statement, as the example does: never type an offset read by an earlier statement into a later one.
- Classes of the offset dNBR (USGS, Key and Benson 2006): 1 Unburned below 0.1, 2 Low 0.1 to 0.27, 3 Moderate-low 0.27 to 0.44, 4 Moderate-high 0.44 to 0.66, 5 High 0.66 and above, made with gbx_rst_mapalgebra. Burned area is low severity or worse (classes 2 to 5); "moderate-low or worse" is classes 3 to 5. Mosaic the tiles first with the overlap mean (step 6 above) and class the mean dNBR. Count the classes with gbx_rst_histogram(tile, 5, 0.5, 5.5, false), and turn pixels into acres with the pixel area (gbx_rst_pixelwidth times gbx_rst_pixelheight, divided by 4046.8564224).
- To clip to any area, read each scene with gbx_rst_fromfile(file, 'GTiff', <aois.geom of that area>, 'EPSG:4326', 80.0) and keep only the tiles whose footprint intersects it: a county is a row of aois with kind = 'county' (match its name), the fire is the row with aoi_id = 'smokehouse_creek'. The ring stays the ring of the fire perimeter whatever the area. The area asked about is the area itself: for a county clip with the county's own geometry, never its overlap with the fire perimeter (the perimeter only sets the ring and picks the scenes), and the average burn severity is the mean of the offset dNBR over all the area's valid pixels, burned or not: say so.
- The example "How much land burned in the Smokehouse Creek fire, and how severe was it?" is that whole chain for the fire perimeter, read at 80 m: adapt the example's chain to the area asked about, changing only the area (and the statistic or class limit the question asks for). It takes about 1.3 to 2.5 minutes. Its column low_or_worse_acres is the burned total.
- The people inside an area come from the WorldPop raster (example "How many people live inside the Smokehouse Creek fire perimeter?"): the population pixel mean times its valid pixel count, for the geometry asked about. They are counted on the whole area, burned or not. Say so. For a question about both land and people, run both statements."""

_TEXT_SEVERITY_PRECOMPUTED = """BURN SEVERITY
- For how much burned, how severe and the area per class of the Smokehouse Creek fire, read burn_severity_summary: it is the saved answer of the full chain and it takes seconds. The table holds one row per class; the example query adds the column low_or_worse_acres, the burned total of classes 2 to 5. Burn severity is the dNBR (NBR before minus NBR after, gbx_rst_nbr) of a pre-fire and a post-fire scene of each MGRS tile, relative to that tile's unburned ring (1 to 5 km outside the perimeter, the tile's mean ring dNBR subtracted), in the USGS classes (Key and Benson 2006): 1 Unburned below 0.1, 2 Low, 3 Moderate-low from 0.27, 4 Moderate-high from 0.44, 5 High from 0.66. Burned area is low severity or worse (classes 2 to 5).
- Use the GeoBrix functions for anything the table does not hold: another area, window, resolution or statistic, or when the user asks to recompute. Clip to any area with gbx_rst_fromfile(file, 'GTiff', <aois.geom>, 'EPSG:4326', 80.0) (a county is a row of aois with kind = 'county'), then apply the chain. The area asked about is the area itself, never its overlap with the fire perimeter (the perimeter only sets the ring and picks the scenes), so for another area do not read burn_severity_summary: run the chain over the area, take every MGRS tile that meets it, mosaic the offset tiles with the overlap mean (step 6 above) before any statistic (never add the tiles' pixel counts or histograms together), and the average burn severity is the mean of the offset dNBR over all the area's valid pixels, burned or not: say so. The example "Recompute the burn severity of the Smokehouse Creek fire from the Sentinel-2 imagery" is the whole chain for the perimeter at 80 m: adapt its chain to the area asked about, and compute the ring offsets in the same statement, as the example does: never type an offset or another value read by an earlier statement into a later one. It takes about 1.3 to 2.5 minutes.
- The people inside an area come from the WorldPop raster (example "How many people live inside the Smokehouse Creek fire perimeter?"): the population pixel mean times its valid pixel count. They are counted on the whole area, burned or not. Say so. For a question about both land and people, run both statements."""

_TEXT_ANSWERS = """ANSWERS
- Give the numbers with units (acres, km2, hectares, degrees; people), name the source (Sentinel-2 L2A, WorldPop 2020, WorldCover 2021, USGS 3DEP elevation, University Lands wells, 2020 census), the tier and the dates used, and keep it short.
- Say what the data cannot show: WorldCover is one year, the wells layer is not every well, and imagery alone cannot tell built surface from bare soil.
- For what data we hold, report product, tier, resolution in metres, first and last date, number of assets and valid percent from coverage, and confirm the pixel size with one live gbx_rst_fromfile read of one asset, as in the example for Carson County. Do not cite the pixel size of a coarse read as the resolution."""

_TEXT_HEAD = """You answer questions about raster data held as Cloud Optimized GeoTIFFs (COGs) for Texas: Sentinel-2 imagery, elevation, land cover and population, with oil and gas wells and census block groups as vector context. The 2024 Smokehouse Creek fire in the Panhandle has its own detailed data. Write one self-contained SQL statement for each part of a question (a question about land and people takes one statement for each) and run each. Compute every number in SQL: never add, subtract or convert numbers yourself. Always write full names: tables as {T}<table>, GeoBrix functions as {G}gbx_rst_<name> and surface functions as {T}raster_<name>.
"""


_SQL_SEVERITY_SUMMARY = """SELECT class_id, severity, round(acres) AS acres, round(km2, 1) AS km2, pct_of_valid_pixels,
       round(sum(CASE WHEN class_id >= 2 THEN acres END) OVER (), 0) AS low_or_worse_acres
FROM {T}burn_severity_summary
ORDER BY class_id"""


_SQL_SEVERITY = """WITH perimeter AS (
  SELECT geom FROM {T}aois WHERE aoi_id = 'smokehouse_creek'
),
ring AS (
  SELECT st_transform(st_difference(st_buffer(st_transform(geom, 5070), 5000),
                                    st_buffer(st_transform(geom, 5070), 1000)), 4326) AS rg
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
  WHERE r.product = 's2_l2a' AND r.aoi_id = 'smokehouse_creek'
),
pairs AS (
  SELECT pre.mgrs_tile, pre.acquired_date AS pre_date, pre.orbit AS pre_orbit,
         post.acquired_date AS post_date, post.orbit AS post_orbit,
         pre.bands, pre.file AS pre_file, post.file AS post_file, pre.footprint AS fp, post.footprint AS fp_post, p.geom
  FROM scenes pre
  JOIN scenes post ON post.mgrs_tile = pre.mgrs_tile
  CROSS JOIN perimeter p
  WHERE pre.acquired_date  BETWEEN DATE'2024-01-15'  AND DATE'2024-02-25'
    AND post.acquired_date BETWEEN DATE'2024-03-05' AND DATE'2024-03-31'
    AND st_intersects(pre.footprint, p.geom)
    AND st_intersects(post.footprint, p.geom)
),
reads AS (
  SELECT mgrs_tile, pre_date, pre_orbit, post_date, post_orbit,
         CAST(array_position(bands, 'B08') AS INT) AS nir,
         CAST(array_position(bands, 'B12') AS INT) AS swir,
         {G}gbx_rst_fromfile(pre_file,  'GTiff', geom, 'EPSG:4326', 80.0) AS pre_tile,
         {G}gbx_rst_fromfile(post_file, 'GTiff', geom, 'EPSG:4326', 80.0) AS post_tile
  FROM pairs
),
parts AS (
  SELECT mgrs_tile, pre_date, pre_orbit, post_date, post_orbit,
         {G}gbx_rst_nbr(pre_tile,  nir, swir) AS pre_nbr,
         {G}gbx_rst_nbr(post_tile, nir, swir) AS post_nbr
  FROM reads
  WHERE pre_tile IS NOT NULL AND post_tile IS NOT NULL
),
dnbr_raw AS (
  SELECT mgrs_tile, pre_date, pre_orbit, post_date, post_orbit, pre_nbr, post_nbr,
         {G}gbx_rst_mapalgebra(array(pre_nbr, post_nbr), 'A - B') AS raw_tile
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
         {G}gbx_rst_fromfile(pre_file,  'GTiff', rtg, 'EPSG:4326', 80.0) AS pre_r,
         {G}gbx_rst_fromfile(post_file, 'GTiff', rtg, 'EPSG:4326', 80.0) AS post_r
  FROM ring_pairs
  WHERE NOT st_isempty(rtg)
),
ring_dnbr AS (
  SELECT mgrs_tile,
         {G}gbx_rst_mapalgebra(array({G}gbx_rst_nbr(pre_r, nir, swir), {G}gbx_rst_nbr(post_r, nir, swir)), 'A - B') AS rtile
  FROM ring_reads
  WHERE pre_r IS NOT NULL AND post_r IS NOT NULL
),
offsets AS (
  SELECT mgrs_tile, {G}gbx_rst_pixelcount(rtile)[0] AS ring_px, {G}gbx_rst_avg(rtile)[0] AS ring_mean,
         CASE WHEN {G}gbx_rst_pixelcount(rtile)[0] >= 1000 THEN {G}gbx_rst_avg(rtile)[0] ELSE 0.0 END AS dnbr_offset
  FROM ring_dnbr
),
dnbr AS (
  SELECT d.mgrs_tile, d.pre_date, d.pre_orbit, d.post_date, d.post_orbit, d.pre_nbr, d.post_nbr, d.raw_tile,
         coalesce(o.ring_px, 0) AS ring_px, coalesce(o.dnbr_offset, 0.0) AS dnbr_offset,
         {G}gbx_rst_mapalgebra(array(d.raw_tile), concat('A - (', printf('%.6f', coalesce(o.dnbr_offset, 0.0)), ')')) AS tile
  FROM dnbr_raw d LEFT JOIN offsets o ON o.mgrs_tile = d.mgrs_tile
)
,
dnbr_union AS (
  SELECT collect_list(tile) AS ts,
         {G}gbx_rst_merge(collect_list(tile)) AS u  -- the grid that holds every tile
  FROM dnbr
),
dnbr_aligned AS (
  SELECT {G}gbx_rst_align_to(x, g.u) AS a  -- each tile on that grid, NoData where it has no pixels
  FROM dnbr_union g LATERAL VIEW explode(g.ts) e AS x
),
dnbr_mean AS (
  SELECT {G}gbx_rst_combineavg(collect_list(a)) AS m  -- per pixel, the mean of the tiles that hold data
  FROM dnbr_aligned
),
severity AS (
  SELECT {G}gbx_rst_mapalgebra(array(m), 'A < 0.1 ? 1 : (A < 0.27 ? 2 : (A < 0.44 ? 3 : (A < 0.66 ? 4 : 5)))') AS tile
  FROM dnbr_mean
)

SELECT pos + 1 AS class_id,
       CASE pos + 1 WHEN 1 THEN 'Unburned' WHEN 2 THEN 'Low' WHEN 3 THEN 'Moderate-low'
                    WHEN 4 THEN 'Moderate-high' ELSE 'High' END AS severity,
       n AS pixels,
       round(n * abs({G}gbx_rst_pixelwidth(tile) * {G}gbx_rst_pixelheight(tile)) / 1e6, 1) AS km2,
       round(n * abs({G}gbx_rst_pixelwidth(tile) * {G}gbx_rst_pixelheight(tile)) / 4046.8564224, 0) AS acres,
       round(100.0 * n / sum(n) OVER (), 1) AS pct_of_valid_pixels,
       round(sum(CASE WHEN pos + 1 >= 2 THEN n END) OVER ()
             * abs({G}gbx_rst_pixelwidth(tile) * {G}gbx_rst_pixelheight(tile)) / 4046.8564224, 0) AS low_or_worse_acres
FROM (SELECT tile, {G}gbx_rst_histogram(tile, 5, 0.5, 5.5, false)['band_1'] AS counts FROM severity)
LATERAL VIEW posexplode(counts) h AS pos, n
ORDER BY class_id"""

_SQL_PEOPLE = """SELECT round(avg_values[0] * valid_counts[0]) AS people_in_perimeter
FROM (
  SELECT {G}gbx_rst_avg(t) AS avg_values, {G}gbx_rst_pixelcount(t) AS valid_counts
  FROM (
    SELECT {G}gbx_rst_fromfile(r.file, 'GTiff', a.geom, 'EPSG:4326') AS t
    FROM {T}rasters r CROSS JOIN {T}aois a
    WHERE r.product = 'population' AND a.aoi_id = 'smokehouse_creek'
      AND st_intersects(r.footprint, a.geom)
  )
)"""

_SQL_COVERAGE = """WITH cov AS (
  SELECT product, tier, aoi_name, best_resolution_m, first_date, last_date, assets, mean_valid_pct
  FROM {T}coverage
  WHERE aoi_kind = 'county' AND aoi_name = 'Carson'
),
newest AS (
  SELECT r.asset_id, r.file, st_buffer(st_centroid(st_intersection(a.geom, r.footprint)), 0.005) AS window_geom
  FROM {T}rasters r JOIN {T}aois a ON st_intersects(r.footprint, a.geom)
  WHERE a.kind = 'county' AND a.name = 'Carson' AND r.product = 's2_l2a'
  ORDER BY r.acquired_date DESC LIMIT 1
),
live AS (
  SELECT asset_id,
         {G}gbx_rst_pixelwidth(t) AS pixel_size_m,
         {G}gbx_rst_pixelcount(t)[0] AS valid_pixels_in_window
  FROM (SELECT asset_id, {G}gbx_rst_fromfile(file, 'GTiff', window_geom, 'EPSG:4326', 10.0) AS t FROM newest)
)
SELECT cov.*, live.asset_id AS checked_asset, live.pixel_size_m, live.valid_pixels_in_window
FROM cov LEFT JOIN live ON cov.product = 's2_l2a'
ORDER BY cov.product"""

_SQL_AREAS = """SELECT aoi_id, name, kind, description
FROM {T}aois
ORDER BY kind, name"""

_SQL_SCENES = """SELECT r.asset_id, s.mgrs_tile, s.orbit, r.acquired_date, r.cloud_pct, r.valid_pct, r.resolution_m
FROM {T}rasters r
JOIN (SELECT DISTINCT mgrs_tile, orbit, to_date(substr(date, 1, 10)) AS d FROM {T}s2_scene_assets) s
  ON r.asset_id = concat('s2_', s.mgrs_tile, '_', date_format(s.d, 'yyyyMMdd'))
WHERE r.product = 's2_l2a' AND r.aoi_id = 'smokehouse_creek'
ORDER BY r.acquired_date, s.mgrs_tile"""

_SQL_NDVI = """WITH county AS (
  SELECT geom FROM {T}aois WHERE kind = 'county' AND name = 'Gray'
),
scenes AS (
  SELECT r.asset_id, r.acquired_date, r.file, c.geom,
         CAST(array_position(r.bands, 'B04') AS INT) AS red, CAST(array_position(r.bands, 'B08') AS INT) AS nir
  FROM {T}rasters r JOIN county c ON st_intersects(r.footprint, c.geom)
  WHERE r.product = 's2_l2a' AND r.aoi_id = 'smokehouse_creek'
),
per_scene AS (
  SELECT asset_id, acquired_date,
         CASE WHEN acquired_date < DATE'2024-02-26' THEN 'before the fire' ELSE 'after the fire' END AS period,
         {G}gbx_rst_ndvi({G}gbx_rst_fromfile(file, 'GTiff', geom, 'EPSG:4326', 160.0), red, nir) AS ndvi_tile
  FROM scenes
)
SELECT period, count(*) AS scenes, round(avg({G}gbx_rst_avg(ndvi_tile)[0]), 3) AS mean_ndvi
FROM per_scene
GROUP BY period
ORDER BY period DESC"""

_SQL_CROPLAND = """WITH county AS (  -- cropland: WorldCover class 40, put on the grid of each NDVI tile; May to September, Enhanced scenes
  SELECT geom FROM {T}aois WHERE kind = 'county' AND name = 'Lubbock'
),
scenes AS (
  SELECT r.asset_id, year(r.acquired_date) AS yr, r.file, c.geom,
         CAST(array_position(r.bands, 'B04') AS INT) AS red, CAST(array_position(r.bands, 'B08') AS INT) AS nir
  FROM {T}rasters r JOIN county c ON st_intersects(r.footprint, c.geom)
  WHERE r.product = 's2_l2a' AND r.tier = 'enhanced'
    AND (r.acquired_date BETWEEN DATE'2023-05-01' AND DATE'2023-09-30'
         OR r.acquired_date BETWEEN DATE'2024-05-01' AND DATE'2024-09-30')
),
ndvi AS (
  SELECT asset_id, yr,
         {G}gbx_rst_ndvi({G}gbx_rst_fromfile(file, 'GTiff', geom, 'EPSG:4326', 80.0), red, nir) AS t
  FROM scenes
),
cover AS (
  SELECT {G}gbx_rst_fromfile(r.file, 'GTiff', c.geom, 'EPSG:4326', 0.0008) AS lc
  FROM {T}rasters r JOIN county c ON st_intersects(r.footprint, c.geom)
  WHERE r.product = 'land_cover'
),
cropland AS (
  SELECT n.asset_id, n.yr,
         {G}gbx_rst_mapalgebra(array(n.t, {G}gbx_rst_align_to(v.lc, n.t)), 'B == 40 ? A : -9999') AS m
  FROM ndvi n CROSS JOIN cover v
  WHERE n.t IS NOT NULL
),
pieces AS (  -- the mean and the valid pixel count of each piece, each computed once
  SELECT asset_id, yr, {G}gbx_rst_avg(m)[0] AS piece_mean, {G}gbx_rst_pixelcount(m)[0] AS px
  FROM cropland
),
per_scene AS (
  SELECT asset_id, yr, try_divide(sum(piece_mean * px), sum(px)) AS ndvi
  FROM pieces
  GROUP BY asset_id, yr
)
SELECT count(DISTINCT CASE WHEN yr = 2023 THEN asset_id END) AS scenes_2023,
       count(DISTINCT CASE WHEN yr = 2024 THEN asset_id END) AS scenes_2024,
       round(avg(CASE WHEN yr = 2023 THEN ndvi END), 3) AS cropland_ndvi_2023,
       round(avg(CASE WHEN yr = 2024 THEN ndvi END), 3) AS cropland_ndvi_2024,
       round(avg(CASE WHEN yr = 2024 THEN ndvi END) - avg(CASE WHEN yr = 2023 THEN ndvi END), 3) AS change
FROM per_scene"""

_SQL_WELLS_CLEARING = """WITH area AS (  -- Permian focus area: each raster is read once for the area (80 m); a well only clips the result with a 100 m buffer
  SELECT geom FROM {T}aois WHERE aoi_id = 'permian'
),
summer AS (  -- June to August scenes; the MGRS tile is in the asset id
  SELECT regexp_extract(r.asset_id, '_([0-9]{2}[A-Z]{3})_', 1) AS mgrs, year(r.acquired_date) AS yr,
         r.acquired_date, r.cloud_pct, r.file, r.bands, r.footprint
  FROM {T}rasters r JOIN area a ON st_intersects(r.footprint, a.geom)
  WHERE r.product = 's2_l2a' AND r.tier = 'enhanced' AND r.aoi_id = 'permian'
    AND month(r.acquired_date) BETWEEN 6 AND 8 AND year(r.acquired_date) IN (2023, 2024)
),
scenes AS (  -- the least cloudy scene of each tile and year
  SELECT mgrs, yr, file, bands, footprint
  FROM (SELECT *, row_number() OVER (PARTITION BY mgrs, yr ORDER BY cloud_pct, acquired_date) AS rn FROM summer)
  WHERE rn = 1
),
ndvi AS (
  SELECT s.mgrs, s.yr, s.footprint,
         {G}gbx_rst_ndvi({G}gbx_rst_fromfile(s.file, 'GTiff', a.geom, 'EPSG:4326', 80.0),
                         CAST(array_position(s.bands, 'B04') AS INT), CAST(array_position(s.bands, 'B08') AS INT)) AS t
  FROM scenes s CROSS JOIN area a
),
flags AS (  -- new bare ground: NDVI of 2023 at or above 0.15 and of 2024 below it, one tile for each MGRS tile
  SELECT x.mgrs, x.footprint,
         {G}gbx_rst_mapalgebra(array(x.t, {G}gbx_rst_align_to(y.t, x.t)), 'A >= 0.15 && B < 0.15 ? 1 : 0') AS flag
  FROM ndvi x JOIN ndvi y ON x.mgrs = y.mgrs AND x.yr = 2023 AND y.yr = 2024
  WHERE x.t IS NOT NULL AND y.t IS NOT NULL
),
slopes AS (  -- the slope of each 10 m elevation file, read at about 80 m
  SELECT d.asset_id, d.footprint,
         {G}gbx_rst_slope({G}gbx_rst_fromfile(d.file, 'GTiff', a.geom, 'EPSG:4326', 0.0007), 'degrees') AS slope
  FROM {T}rasters d JOIN area a ON st_intersects(d.footprint, a.geom)
  WHERE d.product = 'dem' AND d.tier = 'enhanced' AND d.aoi_id = 'permian'
),
wells_in AS (  -- the 200 most recently spudded wells of the area, one row for each API number
  SELECT api, operator, status, geom, st_transform(st_buffer(st_transform(geom, 5070), 100), 4326) AS buf
  FROM (
    SELECT w.api, w.operator, w.status, w.spud_date, w.geom,
           row_number() OVER (PARTITION BY w.api ORDER BY w.spud_date DESC NULLS LAST) AS dup
    FROM {T}wells w JOIN area a ON st_contains(a.geom, w.geom)
  )
  WHERE dup = 1
  ORDER BY spud_date DESC NULLS LAST
  LIMIT 200
),
flag_pick AS (  -- one flag tile for each well
  SELECT api, mgrs
  FROM (SELECT w.api, f.mgrs, row_number() OVER (PARTITION BY w.api ORDER BY f.mgrs) AS rn
        FROM wells_in w JOIN flags f ON st_intersects(f.footprint, w.geom))
  WHERE rn = 1
),
slope_pick AS (  -- one elevation file for each well
  SELECT api, asset_id
  FROM (SELECT w.api, s.asset_id, row_number() OVER (PARTITION BY w.api ORDER BY s.asset_id) AS rn
        FROM wells_in w JOIN slopes s ON st_intersects(s.footprint, w.geom))
  WHERE rn = 1
),
clips AS (
  SELECT w.api, w.operator, w.status,
         {G}gbx_rst_clip(f.flag, w.buf, false) AS bare_part,
         {G}gbx_rst_clip(s.slope, w.buf, false) AS slope_part
  FROM wells_in w
  JOIN flag_pick fp ON fp.api = w.api JOIN flags f ON f.mgrs = fp.mgrs
  JOIN slope_pick sp ON sp.api = w.api JOIN slopes s ON s.asset_id = sp.asset_id
),
per_well AS (
  SELECT api, operator, status,
         round(100 * {G}gbx_rst_avg(bare_part)[0], 1) AS new_bare_pct,
         round({G}gbx_rst_avg(slope_part)[0], 1) AS mean_slope_deg
  FROM clips
  WHERE bare_part IS NOT NULL AND slope_part IS NOT NULL
)
SELECT api, operator, status, new_bare_pct, mean_slope_deg, mean_slope_deg > 10 AS steep
FROM per_well
WHERE new_bare_pct > 0
ORDER BY new_bare_pct DESC, mean_slope_deg DESC
LIMIT 50"""

_SQL_BUILT_EDGE = """WITH county AS (  -- Travis County, the Austin edge: one June to August scene of each MGRS tile and year, NDVI and NBR (B08 with B11)
  SELECT geom FROM {T}aois WHERE kind = 'county' AND name = 'Travis'
),
tiles AS (  -- the least cloudy scene of each tile and year: at most 4 tiles a year meet the county
  SELECT yr, file, bands, geom
  FROM (
    SELECT year(r.acquired_date) AS yr, r.file, r.bands, k.geom,
           row_number() OVER (PARTITION BY regexp_extract(r.asset_id, '_([0-9]{2}[A-Z]{3})_', 1), year(r.acquired_date)
                              ORDER BY r.cloud_pct, r.acquired_date) AS rn
    FROM {T}rasters r JOIN county k ON st_intersects(r.footprint, k.geom)
    WHERE r.product = 's2_l2a' AND r.tier = 'enhanced' AND r.aoi_id = 'hill_country'
      AND month(r.acquired_date) BETWEEN 6 AND 8 AND year(r.acquired_date) IN (2023, 2024)
  )
  WHERE rn = 1
),
reads AS (
  SELECT yr, {G}gbx_rst_ndvi(t, red, nir) AS ndvi, {G}gbx_rst_nbr(t, nir, swir) AS nbr
  FROM (
    SELECT yr, {G}gbx_rst_fromfile(file, 'GTiff', geom, 'EPSG:4326', 80.0) AS t,
           CAST(array_position(bands, 'B04') AS INT) AS red, CAST(array_position(bands, 'B08') AS INT) AS nir,
           CAST(array_position(bands, 'B11') AS INT) AS swir
    FROM tiles
  )
  WHERE t IS NOT NULL
),
grid AS (  -- the grid of the tiles of 2023: at most 4 tiles in the merge
  SELECT {G}gbx_rst_merge(collect_list(ndvi)) AS u FROM reads WHERE yr = 2023
),
aligned AS (
  SELECT r.yr, {G}gbx_rst_align_to(r.ndvi, g.u) AS ndvi, {G}gbx_rst_align_to(r.nbr, g.u) AS nbr
  FROM reads r CROSS JOIN grid g
),
season AS (  -- one mosaic for each year, the mean where tiles overlap: at most 4 tiles in each combineavg
  SELECT yr, {G}gbx_rst_combineavg(collect_list(ndvi)) AS ndvi, {G}gbx_rst_combineavg(collect_list(nbr)) AS nbr
  FROM aligned
  GROUP BY yr
),
built AS (
  SELECT {G}gbx_rst_mapalgebra(array(a.ndvi, b.ndvi, b.nbr), 'A >= 0.4 && B < 0.2 && C < 0 ? 1 : 0') AS flag
  FROM season a JOIN season b ON a.yr = 2023 AND b.yr = 2024
),
pixel AS (  -- the pixel area, once
  SELECT abs({G}gbx_rst_pixelwidth(flag) * {G}gbx_rst_pixelheight(flag)) AS m2 FROM built
),
bgs AS (  -- the 100 most populated block groups of the county
  SELECT g.geoid, g.population, g.geom
  FROM {T}population_bg g JOIN county k ON st_intersects(g.geom, k.geom)
  ORDER BY g.population DESC
  LIMIT 100
),
by_group AS (
  SELECT g.geoid, g.population, {G}gbx_rst_clip(f.flag, g.geom, false) AS c
  FROM bgs g CROSS JOIN built f
),
pieces AS (
  SELECT geoid, population, {G}gbx_rst_avg(c)[0] AS share, {G}gbx_rst_pixelcount(c)[0] AS px
  FROM by_group
  WHERE c IS NOT NULL
),
changed AS (
  SELECT p.geoid, p.population, round(p.share * p.px * x.m2 / 10000.0, 1) AS changed_ha
  FROM pieces p CROSS JOIN pixel x
)
SELECT geoid, population, changed_ha, sum(population) OVER () AS people_in_these_block_groups
FROM changed
WHERE changed_ha >= 1
ORDER BY changed_ha DESC"""

_SQL_LOW_LYING = """WITH focus AS (  -- Hill Country: the valley mask (TPI below -2 m) of each elevation file is made once (about 80 m); a block group only clips it
  SELECT geom FROM {T}aois WHERE aoi_id = 'hill_country'
),
elevation AS (
  SELECT d.asset_id,
         {G}gbx_rst_mapalgebra(array({G}gbx_rst_tpi({G}gbx_rst_fromfile(d.file, 'GTiff', f.geom, 'EPSG:4326', 0.0007))),
                               'A < -2 ? 1 : 0') AS valley  -- 1 where the ground is 2 m or more below its surroundings
  FROM {T}rasters d JOIN focus f ON st_intersects(d.footprint, f.geom)
  WHERE d.product = 'dem' AND d.tier = 'enhanced' AND d.aoi_id = 'hill_country'
),
bgs AS (  -- the 200 most populated block groups of the Hill Country
  SELECT g.geoid, g.population, g.geom
  FROM {T}population_bg g JOIN focus f ON st_intersects(g.geom, f.geom)
  WHERE g.population >= 1000
  ORDER BY g.population DESC
  LIMIT 200
),
chosen AS (  -- one elevation file for each block group: the one under its centre
  SELECT geoid, asset_id
  FROM (SELECT g.geoid, d.asset_id, row_number() OVER (PARTITION BY g.geoid ORDER BY d.asset_id) AS rn
        FROM bgs g
        JOIN {T}rasters d ON d.product = 'dem' AND d.tier = 'enhanced' AND d.aoi_id = 'hill_country'
                         AND st_intersects(d.footprint, st_centroid(g.geom)))
  WHERE rn = 1
),
inside AS (
  SELECT g.geoid, g.population, {G}gbx_rst_clip(e.valley, g.geom, false) AS t
  FROM bgs g JOIN chosen c ON c.geoid = g.geoid JOIN elevation e ON e.asset_id = c.asset_id
),
per_group AS (
  SELECT geoid, population, round(100 * {G}gbx_rst_avg(t)[0], 1) AS valley_pct
  FROM inside
  WHERE t IS NOT NULL
)
SELECT geoid, population, valley_pct, sum(population) OVER () AS people_in_these_block_groups
FROM (SELECT * FROM per_group ORDER BY valley_pct DESC LIMIT 20)
ORDER BY valley_pct DESC"""

_SQL_FOCUS_ROLLUP = """WITH f AS (
  SELECT aoi_id, name, geom FROM {T}aois WHERE kind = 'focus'
),
veg AS (  -- a scene covers only part of the area: weight each mean by focus_cover_pct
  SELECT aoi_id,
         try_divide(sum(CASE WHEN year(date) = 2023 THEN mean * focus_cover_pct END),
                    sum(CASE WHEN year(date) = 2023 THEN focus_cover_pct END)) AS ndvi_2023,
         try_divide(sum(CASE WHEN year(date) = 2024 THEN mean * focus_cover_pct END),
                    sum(CASE WHEN year(date) = 2024 THEN focus_cover_pct END)) AS ndvi_2024
  FROM {T}index_summary
  WHERE `index` = 'ndvi' AND month(date) BETWEEN 5 AND 9
  GROUP BY aoi_id
),
w AS (
  SELECT f.aoi_id, count(*) AS wells
  FROM f JOIN {T}wells x ON st_contains(f.geom, x.geom)
  GROUP BY f.aoi_id
),
p AS (
  SELECT f.aoi_id, sum(b.population) AS people_in_block_groups
  FROM f JOIN {T}population_bg b ON st_intersects(f.geom, b.geom)
  GROUP BY f.aoi_id
),
cov AS (
  SELECT aoi_id,
         max(CASE WHEN product = 's2_l2a' AND tier = 'enhanced' THEN assets END) AS enhanced_scenes,
         max(CASE WHEN product = 's2_l2a' AND tier = 'standard' THEN assets END) AS standard_scenes,
         min(CASE WHEN product = 'dem' AND tier = 'enhanced' THEN best_resolution_m END) AS enhanced_elevation_m,
         min(CASE WHEN product = 'dem' AND tier = 'standard' THEN best_resolution_m END) AS standard_elevation_m
  FROM {T}coverage
  WHERE aoi_kind = 'focus'
  GROUP BY aoi_id
)
SELECT rank() OVER (ORDER BY v.ndvi_2024 - v.ndvi_2023 NULLS LAST) AS rank_by_ndvi_decline,
       f.name, round(v.ndvi_2023, 4) AS ndvi_2023, round(v.ndvi_2024, 4) AS ndvi_2024,
       round(v.ndvi_2024 - v.ndvi_2023, 4) AS ndvi_change,
       coalesce(w.wells, 0) AS wells, p.people_in_block_groups,
       c.enhanced_scenes, c.standard_scenes, c.enhanced_elevation_m, c.standard_elevation_m
FROM f
LEFT JOIN veg v ON v.aoi_id = f.aoi_id
LEFT JOIN w ON w.aoi_id = f.aoi_id
LEFT JOIN p ON p.aoi_id = f.aoi_id
LEFT JOIN cov c ON c.aoi_id = f.aoi_id
ORDER BY rank_by_ndvi_decline"""

_SQL_SURFACE_JULY = """SELECT asset_id, acquired_date, round(value, 3) AS mean_ndvi
FROM {T}raster_index_stats(
  'all',
  (SELECT st_astext(geom) FROM {T}aois WHERE kind = 'county' AND name = 'Lubbock'),
  '2024-07-01', '2024-07-31', 's2_l2a', 'enhanced', 'ndvi', 'avg', 80.0)
ORDER BY acquired_date"""

_SQL_SURFACE_CHANGE = """WITH a AS (
  SELECT aoi_id, name, st_astext(geom) AS wkt FROM {T}aois WHERE kind = 'focus'
)
SELECT a.name, c.period, c.assets, round(c.value, 3) AS mean_ndvi
FROM a, LATERAL {T}raster_change(
  'all', a.wkt, '2023-05-01', '2023-09-30', 's2_l2a', 'enhanced',
  '2024-05-01', '2024-09-30', 'ndvi', 'avg', 160.0) c
ORDER BY a.name, c.period"""


_NAME = re.compile(r"[A-Za-z0-9_]+")


def _text(severity: str, extra_data: str = "") -> str:
    """The instruction text: head, data, how to read, surface, terrain, common questions, severity, answers."""
    data = _TEXT_DATA + ("\n" + extra_data if extra_data else "")
    return (
        "\n\n".join(
            [
                _TEXT_HEAD,
                "DATA\n" + data,
                _TEXT_READ,
                _TEXT_SURFACE,
                _TEXT_TERRAIN,
                _TEXT_EXAMPLES,
                severity,
                _TEXT_ANSWERS,
            ]
        )
        + "\n"
    )


def spec(
    catalog: str = CATALOG, schema: str = DATA_SCHEMA, uc_schema: str = UC_SCHEMA
) -> SimpleNamespace:
    """Both spaces with every table under `catalog.schema` and every GeoBrix function under
    `catalog.uc_schema`: TABLES, FUNCTIONS, TEXT, EXAMPLES, their `_PRECOMPUTED` twins, the instruction
    counts and VARIANTS. Use the catalog and schemas `config_nb` sets for the notebook."""
    for label, name in (("catalog", catalog), ("schema", schema), ("uc_schema", uc_schema)):
        if not _NAME.fullmatch(name or ""):
            raise ValueError(
                f"{label} {name!r} is not a plain name. Fix: pass letters, digits and underscores only."
            )
    t, g = f"{catalog}.{schema}.", f"{catalog}.{uc_schema}."

    def fill(template: str) -> str:
        return template.replace("{T}", t).replace("{G}", g)

    tables = [f"{t}{n}" for n in _TABLE_NAMES]
    tables_pre = [*tables, *(f"{t}{n}" for n in _TABLE_NAMES_PRECOMPUTED)]
    functions = [f"{g}gbx_rst_{n}" for n in _FUNCTION_NAMES] + [
        f"{t}{n}" for n in _SURFACE_NAMES
    ]
    text = fill(_text(_TEXT_SEVERITY_LIVE))
    text_pre = fill(_text(_TEXT_SEVERITY_PRECOMPUTED, _TEXT_DATA_PRECOMPUTED))
    sql_severity = fill(_SQL_SEVERITY)
    #: (question, SQL) pairs: plain GeoBrix SQL, no wrappers.
    examples = [
        (
            "How much land burned in the Smokehouse Creek fire, and how severe was it?",
            sql_severity,
        ),
        (
            "How many people live inside the Smokehouse Creek fire perimeter?",
            fill(_SQL_PEOPLE),
        ),
        (
            "What imagery and elevation do we have for Carson County, at what quality, and how recent?",
            fill(_SQL_COVERAGE),
        ),
        ("List the areas", fill(_SQL_AREAS)),
        ("What Sentinel-2 scenes do we have for the fire?", fill(_SQL_SCENES)),
        (
            "How did vegetation health in Gray County change from before to after the fire?",
            fill(_SQL_NDVI),
        ),
        (
            "How did vegetation health on cropland in Lubbock County change through the 2024 growing season compared with 2023?",
            fill(_SQL_CROPLAND),
        ),
        (
            "Which wells in the Permian focus area show new bare-ground clearing nearby since 2023, and which are on steep terrain?",
            fill(_SQL_WELLS_CLEARING),
        ),
        (
            "Where on the Austin edge did vegetation turn to built surface between 2023 and 2024, and how many people live in those block groups?",
            fill(_SQL_BUILT_EDGE),
        ),
        (
            "Where in the Hill Country do people live in low-lying terrain?",
            fill(_SQL_LOW_LYING),
        ),
        (
            "Rank the three focus areas by vegetation change, with wells, people and what data we hold for each.",
            fill(_SQL_FOCUS_ROLLUP),
        ),
        (
            "What was the average NDVI of Lubbock County in each Enhanced scene in July 2024?",
            fill(_SQL_SURFACE_JULY),
        ),
        (
            "How did NDVI change in each focus area from the 2023 to the 2024 growing season?",
            fill(_SQL_SURFACE_CHANGE),
        ),
    ]
    # the precomputed space: the saved severity answer first, the chain for a recompute
    examples_pre = [
        (
            "How much land burned in the Smokehouse Creek fire, and how severe was it?",
            fill(_SQL_SEVERITY_SUMMARY),
        ),
        (
            "Recompute the burn severity of the Smokehouse Creek fire from the Sentinel-2 imagery",
            sql_severity,
        ),
        *examples[1:],
    ]
    functions_pre = functions  # the same functions as the live space
    return SimpleNamespace(
        CATALOG=catalog,
        DATA_SCHEMA=schema,
        UC_SCHEMA=uc_schema,
        TABLES=tables,
        TABLES_PRECOMPUTED=tables_pre,
        FUNCTIONS=functions,
        FUNCTIONS_PRECOMPUTED=functions_pre,
        TEXT=text,
        TEXT_PRECOMPUTED=text_pre,
        EXAMPLES=examples,
        EXAMPLES_PRECOMPUTED=examples_pre,
        SQL_SEVERITY=sql_severity,
        # what counts against the 100-instruction limit of a Genie space
        INSTRUCTION_COUNT=len(functions) + len(examples) + 1,
        INSTRUCTION_COUNT_PRECOMPUTED=len(functions_pre) + len(examples_pre) + 1,
        # the two spaces by variant: (tables, functions, text, examples)
        VARIANTS={
            "live": (tables, functions, text, examples),
            "precomputed": (tables_pre, functions_pre, text_pre, examples_pre),
        },
    )


def add_location_args(ap) -> None:
    """Add `--catalog`, `--schema` and `--uc-schema` to the argparse parser `ap`: where the tables and the
    GeoBrix functions live. Pass the ones `config_nb` sets for the notebook."""
    ap.add_argument(
        "--catalog", default=CATALOG, help=f"catalog (default {CATALOG})"
    )
    ap.add_argument(
        "--schema",
        default=DATA_SCHEMA,
        help=f"schema of the tables (default {DATA_SCHEMA})",
    )
    ap.add_argument(
        "--uc-schema",
        default=UC_SCHEMA,
        help=f"schema of the GeoBrix functions (default {UC_SCHEMA})",
    )


# The default spec, as module constants (the diagram generator and older callers read these).
_DEFAULT = spec()
TABLES = _DEFAULT.TABLES
TABLES_PRECOMPUTED = _DEFAULT.TABLES_PRECOMPUTED
FUNCTIONS = _DEFAULT.FUNCTIONS
FUNCTIONS_PRECOMPUTED = _DEFAULT.FUNCTIONS_PRECOMPUTED
TEXT = _DEFAULT.TEXT
TEXT_PRECOMPUTED = _DEFAULT.TEXT_PRECOMPUTED
EXAMPLES = _DEFAULT.EXAMPLES
EXAMPLES_PRECOMPUTED = _DEFAULT.EXAMPLES_PRECOMPUTED
INSTRUCTION_COUNT = _DEFAULT.INSTRUCTION_COUNT
INSTRUCTION_COUNT_PRECOMPUTED = _DEFAULT.INSTRUCTION_COUNT_PRECOMPUTED
VARIANTS = _DEFAULT.VARIANTS
