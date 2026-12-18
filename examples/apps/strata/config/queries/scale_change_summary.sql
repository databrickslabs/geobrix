-- The change over Loving and Ward (AOI-S) since the older NAIP flight: acres, polygons, new pads, the pads with no well record within 100 m, the bytes of
-- imagery read and the minutes the parts took. One row. Written by the scale change task; plain columns.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT *
FROM IDENTIFIER(:strata_schema || '.scale_change_summary')
WHERE aoi_name = 'aoi_s'
