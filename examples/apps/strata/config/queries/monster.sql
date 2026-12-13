-- The hero polygon: its registry row and its vertex count in each level-of-detail band.
-- The hero is the public-land feature with the most vertices in the original band (band 3): the BLM surface of New Mexico, blm_surface_nm.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
WITH hero AS (
  SELECT asset_id, feature_id
  FROM IDENTIFIER(:strata_schema || '.lod_public_land')
  WHERE band = 3
  ORDER BY st_npoints(geom) DESC
  LIMIT 1
)
SELECT
  a.asset_id,
  hero.feature_id,
  a.layer,
  a.format,
  a.source_crs,
  a.vertices_max,
  l.band,
  SUM(st_npoints(l.geom)) AS vertices
FROM hero
JOIN IDENTIFIER(:strata_schema || '.lod_public_land') l
  ON l.asset_id = hero.asset_id AND l.feature_id = hero.feature_id
JOIN IDENTIFIER(:strata_schema || '.assets') a
  ON a.asset_id = hero.asset_id
GROUP BY a.asset_id, hero.feature_id, a.layer, a.format, a.source_crs, a.vertices_max, l.band
ORDER BY l.band
