-- The serving layer of geospatial_docs.strata, written by scripts/schema_from_dev.py from the workspace's own catalog. Do not edit.

-- strata:snippet [table-tiles]
CREATE VIEW strata.tiles (
  tileset COMMENT 'vector_basin',
  tile_id COMMENT 'PMTiles tile id',
  z COMMENT 'Zoom level',
  x COMMENT 'Tile column from the west',
  y COMMENT 'Tile row from the north',
  tile COMMENT 'Gzip-compressed Mapbox vector tile',
  tile_type COMMENT 'mvt, png or webp',
  encoding COMMENT 'terrain-rgb for the terrain tiles (heights packed in the colour bytes, the mapbox encoding); NULL for every other tile')
COMMENT 'Every web tile of Strata in one view: the vector tiles (tiles_mvt), and the PNG and WebP raster tiles. Look a tile up by tile_id and tileset.'
WITH SCHEMA COMPENSATION
AS SELECT tileset, tile_id, z, x, y, tile, 'mvt' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `geospatial_docs`.`strata`.tiles_mvt
UNION ALL
SELECT tileset, tile_id, z, x, y, tile, 'png' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `geospatial_docs`.`strata`.tiles_png
UNION ALL
SELECT tileset, tile_id, z, x, y, tile, 'webp' AS tile_type, CAST(NULL AS STRING) AS encoding FROM `geospatial_docs`.`strata`.tiles_webp
UNION ALL
SELECT tileset, tile_id, z, x, y, tile, 'png' AS tile_type, 'terrain-rgb' AS encoding FROM `geospatial_docs`.`strata`.tiles_terrain;
-- strata:end

-- strata:snippet [table-tiles_mvt]
CREATE TABLE geospatial_docs.strata.tiles_mvt (
  tileset STRING NOT NULL,
  tile_id BIGINT NOT NULL,
  z INT NOT NULL,
  x INT NOT NULL,
  y INT NOT NULL,
  tile BINARY NOT NULL
);
-- looked up by tileset, tile_id
-- strata:end

-- strata:snippet [table-tiles_png]
CREATE TABLE geospatial_docs.strata.tiles_png (
  tileset STRING NOT NULL,
  tile_id BIGINT NOT NULL,
  z INT NOT NULL,
  x INT NOT NULL,
  y INT NOT NULL,
  tile BINARY NOT NULL
);
-- looked up by tileset, tile_id
-- strata:end

-- strata:snippet [table-tiles_webp]
CREATE TABLE geospatial_docs.strata.tiles_webp (
  tileset STRING NOT NULL,
  tile_id BIGINT NOT NULL,
  z INT NOT NULL,
  x INT NOT NULL,
  y INT NOT NULL,
  tile BINARY NOT NULL
);
-- looked up by tileset, tile_id
-- strata:end

-- strata:snippet [table-tiles_terrain]
CREATE TABLE geospatial_docs.strata.tiles_terrain (
  tileset STRING NOT NULL,
  tile_id BIGINT NOT NULL,
  z INT NOT NULL,
  x INT NOT NULL,
  y INT NOT NULL,
  tile BINARY NOT NULL
);
-- looked up by tileset, tile_id
-- strata:end

-- strata:snippet [table-assets]
CREATE TABLE geospatial_docs.strata.assets (
  asset_id STRING,
  layer STRING,
  format STRING,
  source_crs STRING,
  source_srid INT,
  rows BIGINT,
  vertices_p50 BIGINT,
  vertices_p95 BIGINT,
  vertices_max BIGINT,
  parts_max INT,
  invalid_rows BIGINT,
  fixes STRING,
  bbox_wkt STRING,
  version BIGINT,
  source_path STRING,
  refreshed_at TIMESTAMP
);
-- looked up by asset_id
-- strata:end

-- strata:snippet [table-wells]
CREATE TABLE geospatial_docs.strata.wells (
  well_id STRING,
  api STRING,
  state STRING,
  operator STRING,
  status STRING,
  status_raw STRING,
  well_type STRING,
  spud_date DATE,
  source STRING,
  geom GEOMETRY(4326)
);
-- looked up by well_id
-- strata:end

-- strata:snippet [table-wells_h3]
CREATE TABLE geospatial_docs.strata.wells_h3 (
  well_id STRING,
  state STRING,
  operator STRING,
  status STRING,
  well_type STRING,
  h3 BIGINT,
  geom GEOMETRY(4326)
);
-- looked up by h3
-- strata:end

-- strata:snippet [table-gauges_latest]
CREATE TABLE geospatial_docs.strata.gauges_latest (
  gauge_id STRING,
  ts TIMESTAMP,
  value DOUBLE,
  trend STRING,
  geom GEOMETRY(4326)
);
-- looked up by gauge_id
-- strata:end

-- strata:snippet [table-aoi_raster_stats_preset]
CREATE TABLE geospatial_docs.strata.aoi_raster_stats_preset (
  aoi_name STRING,
  metric STRING,
  value DOUBLE,
  unit STRING
);
-- looked up by aoi_name, metric
-- strata:end

-- strata:snippet [table-wells_slope]
CREATE TABLE geospatial_docs.strata.wells_slope (
  well_id STRING,
  slope_pct DOUBLE
);
-- strata:end

-- strata:snippet [table-wells_wkb]
CREATE TABLE geospatial_docs.strata.wells_wkb (
  well_id STRING,
  api STRING,
  state STRING,
  operator STRING,
  status STRING,
  well_type STRING,
  spud_date DATE,
  wkb BINARY
);
-- strata:end

-- strata:snippet [table-federal_land_wkb]
CREATE TABLE geospatial_docs.strata.federal_land_wkb (
  feature_id STRING,
  own_type STRING,
  own_name STRING,
  mang_type STRING,
  mang_name STRING,
  unit_name STRING,
  des_type STRING,
  gap_status STRING,
  gis_acres DOUBLE,
  state STRING,
  wkb BINARY
);
-- strata:end

-- strata:snippet [table-aoi_watersheds_wkb]
CREATE TABLE geospatial_docs.strata.aoi_watersheds_wkb (
  feature_id STRING,
  huc_level INT,
  huc STRING,
  name STRING,
  states STRING,
  area_sqkm DOUBLE,
  wkb BINARY
);
-- strata:end

-- strata:snippet [table-scale_aoi]
CREATE TABLE geospatial_docs.strata.scale_aoi (
  name STRING,
  state STRING,
  kind STRING,
  in_aoi_s BOOLEAN,
  xmin DOUBLE,
  ymin DOUBLE,
  xmax DOUBLE,
  ymax DOUBLE,
  wkt STRING,
  geom GEOMETRY(4326)
);
-- strata:end

-- strata:snippet [table-scale_screening]
CREATE TABLE geospatial_docs.strata.scale_screening (
  cell_id STRING,
  i INT,
  j INT,
  west DOUBLE,
  south DOUBLE,
  east DOUBLE,
  north DOUBLE,
  county STRING,
  state STRING,
  in_aoi_s BOOLEAN,
  area_km2 DOUBLE,
  wells BIGINT,
  wells_active BIGINT,
  wells_permitted BIGINT,
  wells_plugged BIGINT,
  wells_tx BIGINT,
  wells_nm BIGINT,
  buildings BIGINT,
  storage_tanks BIGINT,
  places BIGINT,
  pipelines BIGINT,
  pipeline_km DOUBLE,
  roads_km DOUBLE,
  powerline_km DOUBLE,
  blm_leases BIGINT,
  glo_leases BIGINT,
  survey_abstracts BIGINT,
  blm_lease_acres DOUBLE,
  glo_lease_acres DOUBLE,
  classes_hit INT,
  rank_footprint INT,
  rank_aoi_s INT,
  cell_wkt STRING
);
-- strata:end

-- strata:snippet [table-scale_screening_run]
CREATE TABLE geospatial_docs.strata.scale_screening_run (
  areas BIGINT,
  areas_aoi_s BIGINT,
  cell_deg DOUBLE,
  input_tables STRING,
  input_bytes BIGINT,
  input_rows BIGINT,
  seconds DOUBLE,
  warehouse_id STRING,
  statement_id STRING,
  read_bytes BIGINT,
  screened_at TIMESTAMP
);
-- strata:end

-- strata:snippet [table-scale_change_polygons]
CREATE TABLE geospatial_docs.strata.scale_change_polygons (
  id STRING,
  geometry GEOMETRY(4326),
  acres DOUBLE,
  first_year INT,
  last_year INT,
  nearest_well_m DOUBLE,
  has_well_100m BOOLEAN,
  is_pad BOOLEAN,
  wkt_utm STRING
);
-- strata:end

-- strata:snippet [table-scale_stats]
CREATE TABLE geospatial_docs.strata.scale_stats (
  act STRING,
  asset_class STRING,
  object STRING,
  kind STRING,
  bytes BIGINT,
  rows BIGINT,
  files BIGINT,
  pixels BIGINT,
  tiles BIGINT,
  source STRING,
  note STRING,
  measured_at TIMESTAMP
);
-- strata:end

-- strata:snippet [function-tile]
CREATE FUNCTION geospatial_docs.strata.tile(tileset STRING, z INT, x INT, y INT)
RETURNS BINARY;
-- strata:end

-- strata:snippet [function-assets_near]
CREATE FUNCTION geospatial_docs.strata.assets_near(lon DOUBLE, lat DOUBLE, radius_m DOUBLE)
RETURNS TABLE (asset_class STRING, asset_id STRING, state STRING, operator STRING, status STRING, well_type STRING, lon DOUBLE, lat DOUBLE, distance_m DOUBLE);
-- strata:end

-- strata:snippet [function-latest_readings]
CREATE FUNCTION geospatial_docs.strata.latest_readings(aoi_wkt STRING)
RETURNS TABLE (gauge_id STRING, ts TIMESTAMP, value DOUBLE, trend STRING, lon DOUBLE, lat DOUBLE);
-- strata:end

-- strata:snippet [function-screen_aoi]
CREATE FUNCTION geospatial_docs.strata.screen_aoi(aoi_wkt STRING, aoi_name STRING)
RETURNS TABLE (metric STRING, value DOUBLE, unit STRING, detail STRING);
-- strata:end

-- strata:snippet [function-wells_on_slope]
CREATE FUNCTION geospatial_docs.strata.wells_on_slope(aoi_wkt STRING, min_slope_pct DOUBLE)
RETURNS TABLE (well_id STRING, state STRING, operator STRING, status STRING, lon DOUBLE, lat DOUBLE, slope_pct DOUBLE, huc12 STRING, watershed STRING, gauges_falling INT);
-- strata:end

-- strata:snippet [function-steep_wells_by_watershed]
CREATE FUNCTION geospatial_docs.strata.steep_wells_by_watershed(min_slope_pct DOUBLE)
RETURNS TABLE (huc12 STRING, watershed STRING, gauges_falling INT, wells_total INT, wells_steep INT, max_slope_pct DOUBLE);
-- strata:end

-- strata:snippet [function-aoi_raster_stats]
CREATE FUNCTION geospatial_docs.strata.aoi_raster_stats(aoi_wkt STRING)
RETURNS TABLE (metric STRING, value DOUBLE, unit STRING);
-- strata:end

-- strata:snippet [function-scale_screened]
CREATE FUNCTION geospatial_docs.strata.scale_screened(aoi STRING, n INT)
RETURNS TABLE (cell_id STRING, county STRING, state STRING, west DOUBLE, south DOUBLE, east DOUBLE, north DOUBLE, classes_hit INT, wells BIGINT, wells_active BIGINT, wells_permitted BIGINT, buildings BIGINT, storage_tanks BIGINT, pipeline_km DOUBLE, roads_km DOUBLE, powerline_km DOUBLE, blm_leases BIGINT, glo_leases BIGINT, blm_lease_acres DOUBLE, rank INT, cell_wkt STRING);
-- strata:end

-- strata:snippet [lakebase-wells_sync]
-- synced from geospatial_docs.strata.wells_wkb, key well_id
CREATE INDEX IF NOT EXISTS wells_sync_geom_gix ON public.wells_sync USING gist ((ST_SetSRID(ST_GeomFromWKB(wkb), 4326)));
CREATE OR REPLACE VIEW public.wells_geo AS SELECT well_id, api, state, operator, status, well_type, wkb, ST_SetSRID(ST_GeomFromWKB(wkb), 4326) AS geom FROM public.wells_sync;
-- strata:end

-- strata:snippet [lakebase-federal_land_sync]
-- synced from geospatial_docs.strata.federal_land_wkb, key feature_id
CREATE INDEX IF NOT EXISTS federal_land_sync_geom_gix ON public.federal_land_sync USING gist ((ST_SetSRID(ST_GeomFromWKB(wkb), 4326)));
CREATE OR REPLACE VIEW public.federal_land_geo AS SELECT feature_id, own_type, own_name, mang_type, mang_name, unit_name, des_type, gap_status, gis_acres, state, wkb, ST_SetSRID(ST_GeomFromWKB(wkb), 4326) AS geom FROM public.federal_land_sync;
-- strata:end

-- strata:snippet [lakebase-aoi_watersheds_sync]
-- synced from geospatial_docs.strata.aoi_watersheds_wkb, key feature_id
CREATE INDEX IF NOT EXISTS aoi_watersheds_sync_geom_gix ON public.aoi_watersheds_sync USING gist ((ST_SetSRID(ST_GeomFromWKB(wkb), 4326)));
CREATE OR REPLACE VIEW public.aoi_watersheds_geo AS SELECT feature_id, huc_level, huc, name, states, area_sqkm, wkb, ST_SetSRID(ST_GeomFromWKB(wkb), 4326) AS geom FROM public.aoi_watersheds_sync;
-- strata:end

-- strata:snippet [lakebase-saved_aoi]
CREATE TABLE IF NOT EXISTS public.saved_aoi (id serial PRIMARY KEY, name text NOT NULL, note text, geom geometry(Geometry, 4326) NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
-- strata:end

-- strata:snippet [lakebase-annotation]
CREATE TABLE IF NOT EXISTS public.annotation (id serial PRIMARY KEY, aoi_id int REFERENCES public.saved_aoi (id) ON DELETE CASCADE, text text NOT NULL, geom geometry(Geometry, 4326), created_at timestamptz NOT NULL DEFAULT now());
-- strata:end

-- strata:snippet [archives]
-- /Volumes/geospatial_docs/strata/data/tiles
--   change.pmtiles  850,038 bytes
--   change_aoi_s.pmtiles  20,569,482 bytes
--   contours.pmtiles  11,593,459 bytes
--   hillshade.pmtiles  21,326,652 bytes
--   naip.pmtiles  26,120,446 bytes
--   naip_2012.pmtiles  28,053,970 bytes
--   slope.pmtiles  146,113,567 bytes
--   terrain.pmtiles  30,768,236 bytes
--   vector_basin.pmtiles  118,795,096 bytes
--   viewshed.pmtiles  166,492 bytes
-- strata:end
