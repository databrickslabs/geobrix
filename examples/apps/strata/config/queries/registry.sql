-- The asset registry: one row per vector source, with the Lakehouse table it was generated into, its source format, CRS and
-- vertex statistics. `table_name` is the silver table the pipeline writes the source to: the wells of both states are the one
-- `wells` table, and the five public and trust land sources are the rows of `silver_public_land`.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT * EXCEPT (table_vertices_max)
FROM (
  SELECT *, max(vertices_max) OVER (PARTITION BY table_name) AS table_vertices_max
  FROM (
    SELECT
      asset_id,
      layer,
      CASE layer
        WHEN 'watersheds' THEN 'silver_watersheds'
        WHEN 'federal_land' THEN 'silver_federal_land'
        WHEN 'pipelines' THEN 'silver_pipelines'
        WHEN 'roads' THEN 'silver_roads'
        WHEN 'emit_plumes' THEN 'silver_emit_plumes'
        WHEN 'wells_tx' THEN 'wells'
        WHEN 'wells_nm' THEN 'wells'
        WHEN 'nm_trust' THEN 'silver_public_land'
        WHEN 'tx_psf' THEN 'silver_public_land'
        WHEN 'tx_psf_minerals' THEN 'silver_public_land'
        WHEN 'ul_sections' THEN 'silver_public_land'
        WHEN 'padus_tx' THEN 'silver_public_land'
      END AS table_name,
      format,
      source_crs,
      source_srid,
      `rows`,
      vertices_p50,
      vertices_p95,
      vertices_max,
      parts_max,
      invalid_rows,
      fixes,
      version,
      refreshed_at
    FROM IDENTIFIER(:strata_schema || '.assets')
  )
)
-- the sources of one table are together, the table with the biggest polygon first
ORDER BY table_vertices_max DESC, table_name, vertices_max DESC
