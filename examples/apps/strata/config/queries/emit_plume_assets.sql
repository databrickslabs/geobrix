-- The wells and pads within 1 km of the strongest plume: where each is and how far from the plume. No name of any asset or operator is selected.
-- optional-table: emit_plumes
-- optional-table: emit_plume_assets
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT a.emit_id, a.asset_kind, a.asset_id, a.asset_status, a.distance_m, a.lon, a.lat
FROM IDENTIFIER(:strata_schema || '.emit_plume_assets') a
WHERE a.emit_id = (SELECT emit_id FROM IDENTIFIER(:strata_schema || '.emit_plumes') ORDER BY max_conc_ppmm DESC LIMIT 1)
ORDER BY a.distance_m, a.asset_id
