-- tile(tileset, z, x, y): one web tile by its XYZ address, from the `tiles` view. A Unity Catalog SQL scalar function.
-- The tile id (PMTiles Hilbert order, as gbx_tile_id) is worked out here in plain SQL, so the function needs no Python and
-- Lakehouse//RT runs it. A zoom outside 0 to 31 or a column or row outside the zoom gives NULL.
-- The tile id is the zoom's first id, (4^z - 1) / 3, plus the position on the Hilbert curve of its 2^z by 2^z square.
CREATE OR REPLACE FUNCTION {{function}}(
  tileset STRING COMMENT 'The tileset, by the name of its archive: any tileset of the tiles view (vector_basin, naip, hillshade, slope, terrain, viewshed, contours, the change, relief and band tilesets, change_aoi_s, naip_lease_a_<year>)',
  z INT COMMENT 'Zoom level, 0 to 31',
  x INT COMMENT 'Tile column from the west, 0 to 2^z - 1',
  y INT COMMENT 'Tile row from the north, 0 to 2^z - 1'
)
RETURNS BINARY
COMMENT 'The bytes of one web tile: a gzip-compressed Mapbox vector tile for vector_basin and contours, a PNG for slope, viewshed and terrain (terrain tiles hold heights in their colour bytes), a WebP for naip and hillshade. NULL when the tile does not exist or the address is outside the zoom. Looks the tile up by its PMTiles tile id, the key of the tiles view. Runs on Lakehouse//RT. Example: SELECT tile(''vector_basin'', 13, 1717, 3263)'
RETURN
-- the view's columns are renamed so that none is called `tile`, the name of this function, which qualifies its parameters
SELECT t.bytes
FROM (SELECT tileset AS set_name, tile_id AS id, tile AS bytes FROM {{tiles}}) t
WHERE tile.z BETWEEN 0 AND 31 AND tile.x >= 0 AND tile.y >= 0
  AND tile.x < shiftleft(CAST(1 AS BIGINT), tile.z) AND tile.y < shiftleft(CAST(1 AS BIGINT), tile.z)
  AND t.set_name = tile.tileset
  AND t.id = (shiftleft(CAST(1 AS BIGINT), 2 * tile.z) - 1) DIV 3 + aggregate(
    if(tile.z BETWEEN 1 AND 31, sequence(tile.z - 1, 0, -1), CAST(array() AS ARRAY<INT>)),
    named_struct('x', CAST(tile.x AS BIGINT), 'y', CAST(tile.y AS BIGINT), 'd', CAST(0 AS BIGINT)),
    (a, i) -> named_struct(
      'x', CASE WHEN (shiftright(a.y, i) & 1) = 0 THEN (CASE WHEN (shiftright(a.x, i) & 1) = 1 THEN shiftleft(CAST(1 AS BIGINT), i) - 1 - a.y ELSE a.y END) ELSE a.x END,
      'y', CASE WHEN (shiftright(a.y, i) & 1) = 0 THEN (CASE WHEN (shiftright(a.x, i) & 1) = 1 THEN shiftleft(CAST(1 AS BIGINT), i) - 1 - a.x ELSE a.x END) ELSE a.y END,
      'd', a.d + shiftleft(CAST(1 AS BIGINT), 2 * i) * ((3 * (shiftright(a.x, i) & 1)) ^ (shiftright(a.y, i) & 1))),
    a -> a.d)
LIMIT 1
