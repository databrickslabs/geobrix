-- The products of each preset lease (its elevation and its aerial photo, as COGs on the products Volume): what each is, how big, and how it was made.
-- The path of a file is not carried: the download route finds the file in this table itself and the client never names a path.
-- Parameters:
--   strata_schema  STRING  the catalog.schema that holds the Strata tables (added by the app)
SELECT aoi_name, kind, bytes, crs, pixel_size_m, width, height, vintage, note
FROM IDENTIFIER(:strata_schema || '.aoi_products')
ORDER BY aoi_name, kind
