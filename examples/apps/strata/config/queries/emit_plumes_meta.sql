-- What the EMIT plume tiles do not carry: the distance of each plume to the nearest well, the active wells within reach and the wind. One row for each plume.
-- No operator name is selected: a plume beside a named company reads as a charge, and a plume is a lead, not an attribution.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT emit_id, nearest_well_m, active_wells_near, wind_speed_ms
FROM {{strata_schema}}.emit_plumes
