# GeoBrix Unity Catalog SQL examples

Ready-made queries for the GeoBrix [Unity Catalog functions](https://databrickslabs.github.io/geobrix/docs/api/uc-functions). Each file covers one category. Each query uses small inputs and returns rows.

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Rasters onto grids: H3, BNG, Quadbin and custom grid cells](https://databrickslabs.github.io/geobrix/docs/api/grid-raster-tessellation): 44 functions.
- [Quadbin, custom grids and H3 helpers beside the built-in H3](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions): 35 functions.
- [Process rasters in SQL and Python: clip, resample, reproject, filter and combine](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 34 functions.
- [Raster tiles, large rasters, virtual tiles and raster I/O helpers](https://databrickslabs.github.io/geobrix/docs/api/tile-structure): 32 functions.
- [British National Grid (BNG): cells, k-rings, polyfill and tessellation](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions): 24 functions.
- [Spectral indices and terrain analysis from rasters (NDVI, slope, hillshade, viewshed)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 16 functions.
- [Raster statistics, sampling and zonal statistics](https://databrickslabs.github.io/geobrix/docs/api/raster-sampling): 11 functions.
- [Geometry validity, cleaning and coverage checks](https://databrickslabs.github.io/geobrix/docs/api/geometry-validity): 9 functions.
- [Convert rasters to vectors and vectors to rasters (rasterize, polygonize, contour)](https://databrickslabs.github.io/geobrix/docs/api/raster-functions): 9 functions.
- [GeoBrix on SQL warehouses and Genie: Unity Catalog functions and raster in Genie](https://databrickslabs.github.io/geobrix/docs/api/uc-functions): 8 procedures.
- [Surfaces, subdividing large geometries and legacy geometry migration](https://databrickslabs.github.io/geobrix/docs/api/subdivide-geometries): 5 functions.
- [Coordinate reference systems, custom CRS and the antimeridian](https://databrickslabs.github.io/geobrix/docs/api/coordinate-reference-systems): 3 functions.
- [Raster web tiles and terrain tiles (Terrain-RGB and Terrarium)](https://databrickslabs.github.io/geobrix/docs/writers/terrain-tiles): 2 functions.
- [Vector tiles, PMTiles and tile tables](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions): 2 functions.

### Functions called

226 functions, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_bng_aswkb`, `gbx_bng_aswkt`, `gbx_bng_cellarea`, `gbx_bng_cellfill_array`, `gbx_bng_cellintersection`, `gbx_bng_cellintersection_array`, `gbx_bng_cellunion`, `gbx_bng_cellunion_array`, `gbx_bng_centroid`, `gbx_bng_distance`, `gbx_bng_eastnorthasbng`, `gbx_bng_euclideandistance`, `gbx_bng_geomkloop`, `gbx_bng_geomkloopexplode`, `gbx_bng_geomkring`, `gbx_bng_geomkringexplode`, `gbx_bng_kloop`, `gbx_bng_kloopexplode`, `gbx_bng_kring`, `gbx_bng_kringexplode`, `gbx_bng_pointascell`, `gbx_bng_polyfill`, `gbx_bng_tessellate`, `gbx_bng_tessellateexplode`, `gbx_custom_cellaswkb`, `gbx_custom_cellaswkt`, `gbx_custom_cellfill_array`, `gbx_custom_centroid`, `gbx_custom_distance`, `gbx_custom_geomkloop`, `gbx_custom_geomkloopexplode`, `gbx_custom_geomkring`, `gbx_custom_geomkringexplode`, `gbx_custom_grid`, `gbx_custom_kloop`, `gbx_custom_kring`, `gbx_custom_pointascell`, `gbx_custom_polyfill`, `gbx_h3_cell_bbox`, `gbx_h3_cellfill_array`, `gbx_h3_geomkloop`, `gbx_h3_geomkloopexplode`, `gbx_h3_geomkring`, `gbx_h3_geomkringexplode`, `gbx_quadbin_aswkb`, `gbx_quadbin_cellfill_array`, `gbx_quadbin_cellunion`, `gbx_quadbin_centroid`, `gbx_quadbin_distance`, `gbx_quadbin_geomkloop`, `gbx_quadbin_geomkloopexplode`, `gbx_quadbin_geomkring`, `gbx_quadbin_geomkringexplode`, `gbx_quadbin_kloop`, `gbx_quadbin_kring`, `gbx_quadbin_pointascell`, `gbx_quadbin_polyfill`, `gbx_quadbin_resolution`, `gbx_quadbin_tessellate`, `gbx_rst_align_to`, `gbx_rst_asformat`, `gbx_rst_aspect`, `gbx_rst_avg`, `gbx_rst_band`, `gbx_rst_bandmetadata`, `gbx_rst_binpoints`, `gbx_rst_binpoints_finalize`, `gbx_rst_binpoints_partial`, `gbx_rst_bng_rasterize`, `gbx_rst_bng_rastertogrid_partial`, `gbx_rst_bng_rastertogridavg`, `gbx_rst_bng_rastertogridcount`, `gbx_rst_bng_rastertogridmax`, `gbx_rst_bng_rastertogridmedian`, `gbx_rst_bng_rastertogridmin`, `gbx_rst_bng_rastertogridstddev`, `gbx_rst_bng_rastertogridsum`, `gbx_rst_bng_rastertogridvariance`, `gbx_rst_bng_tessellate`, `gbx_rst_boundingbox`, `gbx_rst_buildoverviews`, `gbx_rst_chm`, `gbx_rst_clip`, `gbx_rst_cog_convert`, `gbx_rst_color_relief`, `gbx_rst_combineavg`, `gbx_rst_combinecount`, `gbx_rst_combinemax`, `gbx_rst_combinemedian`, `gbx_rst_combinemin`, `gbx_rst_combinestddev`, `gbx_rst_combinesum`, `gbx_rst_contour`, `gbx_rst_convolve`, `gbx_rst_crs`, `gbx_rst_custom_rasterize`, `gbx_rst_custom_rastertogrid_partial`, `gbx_rst_custom_rastertogridavg`, `gbx_rst_custom_rastertogridcount`, `gbx_rst_custom_rastertogridmax`, `gbx_rst_custom_rastertogridmedian`, `gbx_rst_custom_rastertogridmin`, `gbx_rst_custom_rastertogridstddev`, `gbx_rst_custom_rastertogridsum`, `gbx_rst_custom_rastertogridvariance`, `gbx_rst_custom_tessellate`, `gbx_rst_dtmfromgeoms`, `gbx_rst_evi`, `gbx_rst_fillnodata`, `gbx_rst_filter`, `gbx_rst_format`, `gbx_rst_frombands`, `gbx_rst_fromcontent`, `gbx_rst_georeference`, `gbx_rst_getnodata`, `gbx_rst_gridfrompoints`, `gbx_rst_h3_rasterize`, `gbx_rst_h3_rastertogrid_partial`, `gbx_rst_h3_rastertogridavg`, `gbx_rst_h3_rastertogridcount`, `gbx_rst_h3_rastertogridmax`, `gbx_rst_h3_rastertogridmedian`, `gbx_rst_h3_rastertogridmin`, `gbx_rst_h3_rastertogridstddev`, `gbx_rst_h3_rastertogridsum`, `gbx_rst_h3_rastertogridvariance`, `gbx_rst_h3_tessellate`, `gbx_rst_height`, `gbx_rst_hillshade`, `gbx_rst_histogram`, `gbx_rst_index`, `gbx_rst_initnodata`, `gbx_rst_isempty`, `gbx_rst_isoband`, `gbx_rst_land_cover`, `gbx_rst_maketiles`, `gbx_rst_mapalgebra`, `gbx_rst_max`, `gbx_rst_median`, `gbx_rst_memsize`, `gbx_rst_merge`, `gbx_rst_metadata`, `gbx_rst_min`, `gbx_rst_nbr`, `gbx_rst_ndvi`, `gbx_rst_ndwi`, `gbx_rst_numbands`, `gbx_rst_percentile_stretch`, `gbx_rst_pixelcount`, `gbx_rst_pixelheight`, `gbx_rst_pixelwidth`, `gbx_rst_polygonize`, `gbx_rst_proximity`, `gbx_rst_quadbin_rasterize`, `gbx_rst_quadbin_rastertogrid_partial`, `gbx_rst_quadbin_rastertogridavg`, `gbx_rst_quadbin_rastertogridcount`, `gbx_rst_quadbin_rastertogridmax`, `gbx_rst_quadbin_rastertogridmedian`, `gbx_rst_quadbin_rastertogridmin`, `gbx_rst_quadbin_rastertogridstddev`, `gbx_rst_quadbin_rastertogridsum`, `gbx_rst_quadbin_rastertogridvariance`, `gbx_rst_quadbin_tessellate`, `gbx_rst_rasterize`, `gbx_rst_rastertoworldcoord`, `gbx_rst_rastertoworldcoordx`, `gbx_rst_rastertoworldcoordy`, `gbx_rst_resample`, `gbx_rst_resample_to_res`, `gbx_rst_resample_to_size`, `gbx_rst_retile`, `gbx_rst_rotation`, `gbx_rst_roughness`, `gbx_rst_sample`, `gbx_rst_savi`, `gbx_rst_scalex`, `gbx_rst_scaley`, `gbx_rst_separatebands`, `gbx_rst_setcrs`, `gbx_rst_setsrid`, `gbx_rst_skewx`, `gbx_rst_skewy`, `gbx_rst_slope`, `gbx_rst_srid`, `gbx_rst_stats_partial`, `gbx_rst_subdatasets`, `gbx_rst_summary`, `gbx_rst_threshold`, `gbx_rst_tilexyz`, `gbx_rst_to_webmercator`, `gbx_rst_tooverlappingtiles`, `gbx_rst_tpi`, `gbx_rst_transform`, `gbx_rst_transformcrs`, `gbx_rst_tri`, `gbx_rst_tryopen`, `gbx_rst_type`, `gbx_rst_updatetype`, `gbx_rst_upperleftx`, `gbx_rst_upperlefty`, `gbx_rst_viewshed`, `gbx_rst_width`, `gbx_rst_worldtorastercoord`, `gbx_rst_worldtorastercoordx`, `gbx_rst_worldtorastercoordy`, `gbx_rst_xyzpyramid`, `gbx_st_asmvt_array`, `gbx_st_asmvt_pyramid`, `gbx_st_coverageinvalidedges_array`, `gbx_st_coverageisvalid_array`, `gbx_st_explainvalidity`, `gbx_st_interpolateelevationbbox`, `gbx_st_interpolateelevationgeom`, `gbx_st_legacyaswkb`, `gbx_st_makevalid`, `gbx_st_node`, `gbx_st_reduceprecision`, `gbx_st_removerepeatedpoints`, `gbx_st_shiftlongitude`, `gbx_st_simplifypreservetopology`, `gbx_st_snap`, `gbx_st_split`, `gbx_st_subdivide`, `gbx_st_triangulate`, `gbx_st_wrapx`

Unity Catalog procedures: `gbx_clean_geometries`, `gbx_combine_by_key`, `gbx_features_to_mvt`, `gbx_migrate_mosaic_geometry`, `gbx_mosaic_by_key`, `gbx_points_to_h3_surface`, `gbx_polygons_to_bng`, `gbx_zonal_stats`.

### Formats

No GeoBrix format is read or written in the code of this example.

### Compute and products

- Compute: A SQL warehouse, with the GeoBrix Unity Catalog functions installed.
- Products: Unity Catalog, SQL warehouses

### How to run

1. Install the functions once with `gbx.uc.install`, from a Serverless environment 6 or DBR 19 notebook.
2. Import the files into your workspace.
3. Run `00_setup.sql` to build the sample tables.
4. Open any other file and run one statement at a time.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Install the functions

Run `gbx.uc.install` once from an env 6 notebook or job. Use Serverless environment 6 or DBR 19. Add `procedures=True` for the procedures in `11_procedures.sql`.

```python
import databricks.labs.gbx as gbx

gbx.uc.install("geospatial_docs", "geobrix_uc", "/Volumes/<catalog>/<schema>/<volume>/<folder>", procedures=True)
```

The folder holds one env 6 wheel of the same version as the running wheel. It may also hold the GeoBrix JAR. See the [install guide](https://databrickslabs.github.io/geobrix/docs/api/uc-functions#install).

## Use another catalog or schema

The files use the catalog `geospatial_docs` and the schema `geobrix_uc`. To use others, change both names:

- in the two `USE` lines at the top of each file;
- in the table names inside the `CALL` statements of `11_procedures.sql`;
- in the `gbx:examples:uc-sql` options `--catalog` and `--schema`.

## Run the examples

1. Import the files into your workspace, or run `gbx:examples:uc-sql --upload` (below).
2. Open `00_setup.sql` and run it. It builds the sample tables (`ex_*`) the other files read.
3. Open any other file and run one statement at a time.

A statement that calls a GeoBrix Python function takes about 10 seconds on a SQL warehouse. A SQL-kernel function is fast.

To run every file and check the results, use the command:

```bash
bash scripts/commands/gbx-examples-uc-sql.sh --profile <profile> --upload
```

It fails when a statement errors or a query returns no rows. With `--upload` it imports the files into `/Workspace/Users/<you>/geobrix/uc-function-examples/`, where they open in the SQL editor.

## The files

| File | Category |
|---|---|
| `00_setup.sql` | Sample tables: two small rasters, parcels, sensor points, roads and legacy geometries |
| `01_grids_bng.sql` | British National Grid cells, rings, polyfill, tessellation, chips and table functions |
| `02_grids_quadbin_custom.sql` | Quadbin cells and custom grids |
| `03_grids_h3.sql` | H3 rings of a geometry, cell bounding boxes and cell fill |
| `04_vector.sql` | Geometry cleaners, coverage checks, vector tiles, triangulation and legacy geometry migration |
| `05_raster_accessors.sql` | Raster size, CRS, geotransform, metadata, coordinates and statistics that add up across tiles |
| `06_raster_operations.sql` | Warp, resample, clip, filters, combine, overviews, contours, web tiles and web tile pyramids |
| `07_raster_indices_and_terrain.sql` | Spectral indices, terrain, canopy height and land cover |
| `08_raster_generators.sql` | Cut a tile into tiles, tessellate it into grid cells, and build tiles from points, polygons and cells |
| `09_raster_to_grid.sql` | Summarize pixels into H3, quadbin, BNG and custom cells |
| `10_aggregation_recipes.sql` | Array and partial forms that replace aggregates |
| `11_procedures.sql` | Whole ETL steps that run inside Unity Catalog |

## Functions not covered

The files call every Unity Catalog function except the ones below.

| Function | Why it is left out |
|---|---|
| `gbx_rst_getsubdataset` | It reads one subdataset of a NetCDF or HDF file. The sample tiles are GeoTIFFs, which have none. |
| `gbx_zarr_tag_version`, `gbx_zarr_untag_version`, `gbx_zarr_version_history` | They work on the manifest table of a Zarr store, which the Zarr writer makes. |

A function that has no Unity Catalog form is not in these files. The [availability matrix](https://databrickslabs.github.io/geobrix/docs/api/availability) lists the surfaces of each function.
