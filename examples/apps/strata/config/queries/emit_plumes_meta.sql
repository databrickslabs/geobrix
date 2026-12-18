-- What the EMIT plume tiles do not carry: the peak, the wells and pads within reach, the distance to the nearest well and the wind. One row for each plume.
-- No operator name is selected: a plume beside a named company reads as a charge, and a plume is a lead, not an attribution.
-- optional-table: emit_plumes
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT emit_id, max_conc_ppmm, wells_near, active_wells_near, pads_near, nearest_well_m, wind_speed_ms
FROM IDENTIFIER(:strata_schema || '.emit_plumes')
