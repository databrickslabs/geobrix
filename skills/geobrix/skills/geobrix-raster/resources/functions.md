<!-- Generated; do not edit. -->

# Functions of `geobrix-raster`

GeoBrix 0.6.x. 166 SQL functions in 8 capability guides. Call a function from SQL by its `gbx_` name. The Python column is `<package>.functions.<name>`: import it as `from databricks.labs.gbx.<package> import functions`.

## Raster tiles, large rasters, virtual tiles and raster I/O helpers

Open rasters as tiles, read their metadata, convert to Cloud Optimized GeoTIFF and build overviews. Explains the tile structure, virtual tiles, VRT mosaics and materialized compression for rasters too big for memory.

Read more: [Tile Structure](https://databrickslabs.github.io/geobrix/docs/api/tile-structure), [Virtual Tiles](https://databrickslabs.github.io/geobrix/docs/api/virtual-tiles), [Large Rasters](https://databrickslabs.github.io/geobrix/docs/api/large-rasters), [VRT & Mosaics](https://databrickslabs.github.io/geobrix/docs/api/vrt-mosaic).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_bandmetadata` | Return the metadata of one band as a map. | `rasterx.functions.rst_bandmetadata` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bandmetadata) |
| `gbx_rst_boundingbox` | Return the raster's bounding box as a polygon. | `rasterx.functions.rst_boundingbox` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_boundingbox) |
| `gbx_rst_buildoverviews` | Build internal pyramid overviews at the given decimation levels. | `rasterx.functions.rst_buildoverviews` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_buildoverviews) |
| `gbx_rst_cog_convert` | Convert a tile to a Cloud Optimized GeoTIFF (COG). | `rasterx.functions.rst_cog_convert` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_cog_convert) |
| `gbx_rst_crs` | Return the canonical CRS of the raster. | `rasterx.functions.rst_crs` | 0.5.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_crs) |
| `gbx_rst_format` | Return the GDAL driver short name of the raster. | `rasterx.functions.rst_format` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_format) |
| `gbx_rst_fromcontent` | Build a tile from the bytes of a raster file. | `rasterx.functions.rst_fromcontent` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_fromcontent) |
| `gbx_rst_fromfile` | Read the raster file at a path into a tile. | `rasterx.functions.rst_fromfile` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_fromfile) |
| `gbx_rst_georeference` | Return the geotransform as a map. | `rasterx.functions.rst_georeference` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_georeference) |
| `gbx_rst_getnodata` | Return the NoData value of each band. | `rasterx.functions.rst_getnodata` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_getnodata) |
| `gbx_rst_height` | Return the height of the raster in pixels. | `rasterx.functions.rst_height` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_height) |
| `gbx_rst_memsize` | Return the in-memory size of a tile in bytes. | `rasterx.functions.rst_memsize` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_memsize) |
| `gbx_rst_metadata` | Return the raster's metadata as a map. | `rasterx.functions.rst_metadata` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_metadata) |
| `gbx_rst_numbands` | Return the number of bands of the raster. | `rasterx.functions.rst_numbands` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_numbands) |
| `gbx_rst_pixelheight` | Return the ground size of a pixel along y. | `rasterx.functions.rst_pixelheight` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_pixelheight) |
| `gbx_rst_pixelwidth` | Return the ground size of a pixel along x. | `rasterx.functions.rst_pixelwidth` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_pixelwidth) |
| `gbx_rst_rastertoworldcoord` | Convert a pixel to the world coordinate of its centre. | `rasterx.functions.rst_rastertoworldcoord` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_rastertoworldcoord) |
| `gbx_rst_rastertoworldcoordx` | Convert a pixel to the x of its centre. | `rasterx.functions.rst_rastertoworldcoordx` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_rastertoworldcoordx) |
| `gbx_rst_rastertoworldcoordy` | Convert a pixel to the y of its centre. | `rasterx.functions.rst_rastertoworldcoordy` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_rastertoworldcoordy) |
| `gbx_rst_rotation` | Return the rotation of the raster grid in radians. | `rasterx.functions.rst_rotation` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_rotation) |
| `gbx_rst_scalex` | Return the signed x scale of the geotransform. | `rasterx.functions.rst_scalex` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_scalex) |
| `gbx_rst_scaley` | Return the signed y scale of the geotransform. | `rasterx.functions.rst_scaley` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_scaley) |
| `gbx_rst_skewx` | Return the x skew of the geotransform. | `rasterx.functions.rst_skewx` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_skewx) |
| `gbx_rst_skewy` | Return the y skew of the geotransform. | `rasterx.functions.rst_skewy` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_skewy) |
| `gbx_rst_srid` | Return the integer SRID of the raster CRS. | `rasterx.functions.rst_srid` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_srid) |
| `gbx_rst_subdatasets` | Return the subdatasets of a container raster. | `rasterx.functions.rst_subdatasets` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_subdatasets) |
| `gbx_rst_type` | Return the GDAL data type of each band. | `rasterx.functions.rst_type` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_type) |
| `gbx_rst_upperleftx` | Return the x coordinate of the raster's upper-left corner. | `rasterx.functions.rst_upperleftx` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_upperleftx) |
| `gbx_rst_upperlefty` | Return the y coordinate of the raster's upper-left corner. | `rasterx.functions.rst_upperlefty` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_upperlefty) |
| `gbx_rst_width` | Return the width of the raster in pixels. | `rasterx.functions.rst_width` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_width) |
| `gbx_rst_worldtorastercoord` | Convert a world coordinate to the pixel that contains it. | `rasterx.functions.rst_worldtorastercoord` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_worldtorastercoord) |
| `gbx_rst_worldtorastercoordx` | Convert a world coordinate to a pixel column. | `rasterx.functions.rst_worldtorastercoordx` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_worldtorastercoordx) |
| `gbx_rst_worldtorastercoordy` | Convert a world coordinate to a pixel row. | `rasterx.functions.rst_worldtorastercoordy` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_worldtorastercoordy) |

Python packages: `databricks.labs.gbx.rasterx`.

## Process rasters in SQL and Python: clip, resample, reproject, filter and combine

Clip, resample, reproject, mosaic, filter, fill gaps and run map algebra on raster tiles. Also splits a raster into tiles and merges or combines many rasters into one.

Read more: [RasterX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/raster-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_align_to` | Warp a tile onto the grid of a reference tile, with nearest-neighbour resampling. | `rasterx.functions.rst_align_to` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_align_to) |
| `gbx_rst_asformat` | Re-encode the raster to another GDAL driver (for example PNG, GTiff or COG). | `rasterx.functions.rst_asformat` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_asformat) |
| `gbx_rst_band` | Extract one band as a new single-band tile. | `rasterx.functions.rst_band` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_band) |
| `gbx_rst_clip` | Clip the raster to a polygon. | `rasterx.functions.rst_clip` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_clip) |
| `gbx_rst_combineavg` | Per-pixel mean across an array of aligned tiles, NoData aware. | `rasterx.functions.rst_combineavg` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combineavg) |
| `gbx_rst_combineavg_agg` | Per-pixel mean across a group's aligned tiles, ignoring NoData. | `rasterx.functions.rst_combineavg_agg` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combineavg_agg) |
| `gbx_rst_combinecount` | Per-pixel count of valid values across an array of aligned tiles. | `rasterx.functions.rst_combinecount` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combinecount) |
| `gbx_rst_combinemax` | Per-pixel maximum across an array of aligned tiles, NoData aware. | `rasterx.functions.rst_combinemax` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combinemax) |
| `gbx_rst_combinemedian` | Per-pixel median across an array of aligned tiles, NoData aware. | `rasterx.functions.rst_combinemedian` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combinemedian) |
| `gbx_rst_combinemin` | Per-pixel minimum across an array of aligned tiles, NoData aware. | `rasterx.functions.rst_combinemin` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combinemin) |
| `gbx_rst_combinestddev` | Per-pixel population standard deviation across an array of aligned tiles, NoData aware. | `rasterx.functions.rst_combinestddev` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combinestddev) |
| `gbx_rst_combinesum` | Per-pixel sum across an array of aligned tiles, NoData aware. | `rasterx.functions.rst_combinesum` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_combinesum) |
| `gbx_rst_convolve` | Convolve each band with a 2-D kernel. | `rasterx.functions.rst_convolve` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_convolve) |
| `gbx_rst_derivedband` | Apply a Python pixel function to the bands of the raster. | `rasterx.functions.rst_derivedband` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_derivedband) |
| `gbx_rst_derivedband_agg` | Apply a GDAL VRT pixel function across a group's tiles. | `rasterx.functions.rst_derivedband_agg` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_derivedband_agg) |
| `gbx_rst_fillnodata` | Interpolate across NoData gaps in the raster. | `rasterx.functions.rst_fillnodata` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_fillnodata) |
| `gbx_rst_filter` | Apply a focal minimum, maximum, mean or median over a square window. | `rasterx.functions.rst_filter` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_filter) |
| `gbx_rst_frombands` | Stack an array of single-band tiles into one multi-band tile. | `rasterx.functions.rst_frombands` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_frombands) |
| `gbx_rst_frombands_agg` | Stack a group's single-band tiles into one multi-band tile. | `rasterx.functions.rst_frombands_agg` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_frombands_agg) |
| `gbx_rst_getsubdataset` | Extract the named subdataset of a container raster as a tile. | `rasterx.functions.rst_getsubdataset` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_getsubdataset) |
| `gbx_rst_initnodata` | Ensure a NoData value is set on the raster; an existing value is kept. | `rasterx.functions.rst_initnodata` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_initnodata) |
| `gbx_rst_maketiles` | Split a tile into tiles of about the given size in megabytes. | `rasterx.functions.rst_maketiles` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_maketiles) |
| `gbx_rst_mapalgebra` | Apply a map-algebra expression across an array of tiles. | `rasterx.functions.rst_mapalgebra` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_mapalgebra) |
| `gbx_rst_merge` | Mosaic an array of tiles into one tile that spans their union extent. | `rasterx.functions.rst_merge` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_merge) |
| `gbx_rst_merge_agg` | Merge a group's tile rasters into one mosaic tile. | `rasterx.functions.rst_merge_agg` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_merge_agg) |
| `gbx_rst_merge_tvf` | Merge each partition's tiles into one mosaic, as a table function over `TABLE(...) PARTITION BY`. | `rasterx.functions.rst_merge_tvf` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_merge_tvf) |
| `gbx_rst_percentile_stretch` | Stretch the contrast of each band between two percentiles, to 8 bits. | `rasterx.functions.rst_percentile_stretch` | 0.5.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_percentile_stretch) |
| `gbx_rst_proximity` | Compute a proximity raster: each pixel's distance to the nearest source pixel. | `rasterx.functions.rst_proximity` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_proximity) |
| `gbx_rst_resample` | Resample a raster tile by a multiplicative factor. | `rasterx.functions.rst_resample` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_resample) |
| `gbx_rst_resample_to_res` | Resample a raster tile to a target ground resolution. | `rasterx.functions.rst_resample_to_res` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_resample_to_res) |
| `gbx_rst_resample_to_size` | Resample a raster tile to exact pixel dimensions. | `rasterx.functions.rst_resample_to_size` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_resample_to_size) |
| `gbx_rst_retile` | Partition a tile into non-overlapping sub-tiles of the given pixel size. | `rasterx.functions.rst_retile` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_retile) |
| `gbx_rst_separatebands` | Split a multi-band tile into single-band tiles, one row per band. | `rasterx.functions.rst_separatebands` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_separatebands) |
| `gbx_rst_setcrs` | Stamp a CRS on the raster without reprojecting it, from a CRS string. | `rasterx.functions.rst_setcrs` | 0.5.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_setcrs) |
| `gbx_rst_setsrid` | Stamp the CRS of a raster from an integer SRID without reprojecting it. | `rasterx.functions.rst_setsrid` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_setsrid) |
| `gbx_rst_threshold` | Keep the pixels that satisfy the comparison and set the others to NoData. | `rasterx.functions.rst_threshold` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_threshold) |
| `gbx_rst_to_webmercator` | Reproject the tile to EPSG:3857 (web mercator). | `rasterx.functions.rst_to_webmercator` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_to_webmercator) |
| `gbx_rst_tooverlappingtiles` | Partition a tile into overlapping tiles of the given pixel size. | `rasterx.functions.rst_tooverlappingtiles` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_tooverlappingtiles) |
| `gbx_rst_transform` | Reproject the raster to the target SRID (an EPSG code). | `rasterx.functions.rst_transform` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_transform) |
| `gbx_rst_transformcrs` | Reproject the raster to a target CRS given as a string. | `rasterx.functions.rst_transformcrs` | 0.5.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_transformcrs) |
| `gbx_rst_updatetype` | Cast all bands of the raster to another data type. | `rasterx.functions.rst_updatetype` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_updatetype) |

## Spectral indices and terrain analysis from rasters (NDVI, slope, hillshade, viewshed)

Compute vegetation and water indices such as NDVI and NDWI from multispectral rasters. Derive slope, aspect, hillshade, roughness, canopy height and viewsheds from elevation models.

Read more: [RasterX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/raster-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_aspect` | Compute the direction of steepest descent from a single-band DEM tile (Horn's 3x3 method). | `rasterx.functions.rst_aspect` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_aspect) |
| `gbx_rst_chm` | Compute the canopy height model: the surface aligned to the terrain, minus the terrain, no lower than 0. | `rasterx.functions.rst_chm` | 0.5.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_chm) |
| `gbx_rst_color_relief` | Colour a DEM through a `gdaldem` colour table. | `rasterx.functions.rst_color_relief` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_color_relief) |
| `gbx_rst_evi` | Compute EVI = G * (NIR - Red) / (NIR + C1 * Red - C2 * Blue + L). | `rasterx.functions.rst_evi` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_evi) |
| `gbx_rst_hillshade` | Compute shaded relief from a single-band DEM tile (Horn's 3x3 method). | `rasterx.functions.rst_hillshade` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_hillshade) |
| `gbx_rst_index` | Compute a named spectral index from a map of band names to band numbers. | `rasterx.functions.rst_index` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_index) |
| `gbx_rst_land_cover` | Classify an RGB tile into land-cover class ids. | `rasterx.functions.rst_land_cover` | 0.5.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_land_cover) |
| `gbx_rst_nbr` | Compute NBR = (NIR - SWIR) / (NIR + SWIR). | `rasterx.functions.rst_nbr` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_nbr) |
| `gbx_rst_ndvi` | Compute NDVI = (NIR - Red) / (NIR + Red). | `rasterx.functions.rst_ndvi` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_ndvi) |
| `gbx_rst_ndwi` | Compute NDWI = (Green - NIR) / (Green + NIR). | `rasterx.functions.rst_ndwi` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_ndwi) |
| `gbx_rst_roughness` | Compute terrain roughness from a single-band DEM tile. | `rasterx.functions.rst_roughness` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_roughness) |
| `gbx_rst_savi` | Compute SAVI = (NIR - Red) / (NIR + Red + L) * (1 + L). | `rasterx.functions.rst_savi` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_savi) |
| `gbx_rst_slope` | Compute terrain slope from a single-band DEM tile (Horn's 3x3 method). | `rasterx.functions.rst_slope` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_slope) |
| `gbx_rst_tpi` | Compute the Topographic Position Index from a single-band DEM tile. | `rasterx.functions.rst_tpi` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_tpi) |
| `gbx_rst_tri` | Compute the Terrain Ruggedness Index (Riley) from a single-band DEM tile. | `rasterx.functions.rst_tri` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_tri) |
| `gbx_rst_viewshed` | Compute a binary viewshed from a DEM tile and an observer point. | `rasterx.functions.rst_viewshed` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_viewshed) |

## Raster statistics, sampling and zonal statistics

Get band statistics, histograms, pixel counts and medians from a raster, and sample values at points. Combine the per-tile results into zonal statistics across many tiles.

Read more: [Raster Sampling](https://databrickslabs.github.io/geobrix/docs/api/raster-sampling).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_avg` | Return the mean of the valid pixels of each band. | `rasterx.functions.rst_avg` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_avg) |
| `gbx_rst_histogram` | Return the histogram of each band. | `rasterx.functions.rst_histogram` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_histogram) |
| `gbx_rst_isempty` | Test whether a raster holds no valid pixel. | `rasterx.functions.rst_isempty` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_isempty) |
| `gbx_rst_max` | Return the maximum of the valid pixels of each band. | `rasterx.functions.rst_max` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_max) |
| `gbx_rst_median` | Return the median of the valid pixels of each band. | `rasterx.functions.rst_median` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_median) |
| `gbx_rst_min` | Return the minimum of the valid pixels of each band. | `rasterx.functions.rst_min` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_min) |
| `gbx_rst_pixelcount` | Return the number of valid pixels of each band. | `rasterx.functions.rst_pixelcount` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_pixelcount) |
| `gbx_rst_sample` | Return the pixel value of each band at a point. | `rasterx.functions.rst_sample` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_sample) |
| `gbx_rst_samplepoints` | Return the pixel value of each band at each point of an array, reading the tile once. | `rasterx.functions.rst_samplepoints` | 0.6.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_samplepoints) |
| `gbx_rst_stats_partial` | Give the mergeable state of each band of a tile, so a statistic over many tiles needs no pixel. | `rasterx.functions.rst_stats_partial` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_stats_partial) |
| `gbx_rst_summary` | Return a JSON summary of the raster with per-band statistics. | `rasterx.functions.rst_summary` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_summary) |
| `gbx_rst_tryopen` | Test whether tile bytes open as a raster. | `rasterx.functions.rst_tryopen` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_tryopen) |

## Convert rasters to vectors and vectors to rasters (rasterize, polygonize, contour)

Rasterize geometries and points to a raster, or build a surface raster from points and geometries. Polygonize a raster or trace contours and isobands from it.

Read more: [RasterX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/raster-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_binpoints` | Bin scattered points into a raster by a statistic of their values. | `rasterx.functions.rst_binpoints` | 0.5.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_binpoints) |
| `gbx_rst_binpoints_agg` | Bin a group's points into one single-band tile. | `rasterx.functions.rst_binpoints_agg` | 0.5.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_binpoints_agg) |
| `gbx_rst_binpoints_finalize` | Write the per-pixel values of a points group into one single-band tile. | `rasterx.functions.rst_binpoints_finalize` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_binpoints_finalize) |
| `gbx_rst_binpoints_partial` | Give the canvas pixel a point falls in, as the key to group points by. | `rasterx.functions.rst_binpoints_partial` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_binpoints_partial) |
| `gbx_rst_contour` | Trace contour lines of the first band at given values or at a regular interval. | `rasterx.functions.rst_contour` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_contour) |
| `gbx_rst_dtmfromgeoms` | Build a terrain model from Z-valued points by Delaunay triangulation. | `rasterx.functions.rst_dtmfromgeoms` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_dtmfromgeoms) |
| `gbx_rst_dtmfromgeoms_agg` | Build a digital terrain model from a group of Z points (Delaunay TIN). | `rasterx.functions.rst_dtmfromgeoms_agg` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_dtmfromgeoms_agg) |
| `gbx_rst_gridfrompoints` | Interpolate scattered point values to a grid by inverse-distance weighting. | `rasterx.functions.rst_gridfrompoints` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_gridfrompoints) |
| `gbx_rst_gridfrompoints_agg` | Interpolate a group's points to a grid by inverse-distance weighting. | `rasterx.functions.rst_gridfrompoints_agg` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_gridfrompoints_agg) |
| `gbx_rst_isoband` | Group the pixels of the first band into value bands and return one polygon per connected patch. | `rasterx.functions.rst_isoband` | 0.5.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_isoband) |
| `gbx_rst_polygonize` | Extract a polygon for each connected region of equal pixel values. | `rasterx.functions.rst_polygonize` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_polygonize) |
| `gbx_rst_rasterize` | Burn a geometry into a new raster tile. | `rasterx.functions.rst_rasterize` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_rasterize) |
| `gbx_rst_rasterize_agg` | Burn a group's `(geom, value)` features into one tile. | `rasterx.functions.rst_rasterize_agg` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_rasterize_agg) |

## Rasters onto grids: H3, BNG, Quadbin and custom grid cells

Turn a raster into per-cell statistics on an H3, BNG, Quadbin or custom grid, and tessellate rasters into grid tiles. Rasterize grid cell values back to a raster.

Read more: [Grid Raster Tessellation](https://databrickslabs.github.io/geobrix/docs/api/grid-raster-tessellation).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_bng_rasterize` | Rasterize an array of BNG cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_bng_rasterize` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rasterize) |
| `gbx_rst_bng_rasterize_agg` | Rasterize a group's BNG cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_bng_rasterize_agg` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rasterize_agg) |
| `gbx_rst_bng_rasterize_tvf` | Rasterize each partition's BNG cells onto an explicit EPSG:27700 canvas, as a table function over `TABLE(...) PARTITION BY`. | `rasterx.functions.rst_bng_rasterize_tvf` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rasterize_tvf) |
| `gbx_rst_bng_rastertogrid_partial` | Give the mergeable state of every BNG cell the raster covers, so one pass serves every statistic. | `rasterx.functions.rst_bng_rastertogrid_partial` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogrid_partial) |
| `gbx_rst_bng_rastertogridavg` | Mean of the pixel values in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridavg` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridavg) |
| `gbx_rst_bng_rastertogridcount` | Count the pixels in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridcount` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridcount) |
| `gbx_rst_bng_rastertogridmax` | Maximum of the pixel values in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridmax` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridmax) |
| `gbx_rst_bng_rastertogridmedian` | Median of the pixel values in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridmedian` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridmedian) |
| `gbx_rst_bng_rastertogridmin` | Minimum of the pixel values in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridmin` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridmin) |
| `gbx_rst_bng_rastertogridstddev` | Population standard deviation of the pixel values in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridstddev` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridstddev) |
| `gbx_rst_bng_rastertogridsum` | Sum of the pixel values in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridsum` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridsum) |
| `gbx_rst_bng_rastertogridvariance` | Population variance of the pixel values in each BNG cell, per band. | `rasterx.functions.rst_bng_rastertogridvariance` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_rastertogridvariance) |
| `gbx_rst_bng_tessellate` | Cut a tile in EPSG:27700 into BNG cells, one tile per cell. | `rasterx.functions.rst_bng_tessellate` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_bng_tessellate) |
| `gbx_rst_custom_rasterize` | Rasterize an array of custom cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_custom_rasterize` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rasterize) |
| `gbx_rst_custom_rasterize_agg` | Rasterize a group's custom-grid cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_custom_rasterize_agg` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rasterize_agg) |
| `gbx_rst_custom_rastertogrid_partial` | Give the mergeable state of every custom-grid cell the raster covers, so one pass serves every statistic. | `rasterx.functions.rst_custom_rastertogrid_partial` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogrid_partial) |
| `gbx_rst_custom_rastertogridavg` | Mean of the pixel values in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridavg` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridavg) |
| `gbx_rst_custom_rastertogridcount` | Count the pixels in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridcount` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridcount) |
| `gbx_rst_custom_rastertogridmax` | Maximum of the pixel values in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridmax` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridmax) |
| `gbx_rst_custom_rastertogridmedian` | Median of the pixel values in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridmedian` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridmedian) |
| `gbx_rst_custom_rastertogridmin` | Minimum of the pixel values in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridmin` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridmin) |
| `gbx_rst_custom_rastertogridstddev` | Population standard deviation of the pixel values in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridstddev` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridstddev) |
| `gbx_rst_custom_rastertogridsum` | Sum of the pixel values in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridsum` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridsum) |
| `gbx_rst_custom_rastertogridvariance` | Population variance of the pixel values in each custom-grid cell, per band. | `rasterx.functions.rst_custom_rastertogridvariance` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_rastertogridvariance) |
| `gbx_rst_custom_tessellate` | Cut a tile into custom-grid cells, one tile per cell. | `rasterx.functions.rst_custom_tessellate` | 0.5.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_custom_tessellate) |
| `gbx_rst_h3_fitresolution` | Return the H3 resolution that fits the raster's pixel size. | `rasterx.functions.rst_h3_fitresolution` | 0.6.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_fitresolution) |
| `gbx_rst_h3_rasterize` | Rasterize an array of H3 cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_h3_rasterize` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rasterize) |
| `gbx_rst_h3_rasterize_agg` | Rasterize a group's H3 cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_h3_rasterize_agg` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rasterize_agg) |
| `gbx_rst_h3_rastertogrid_partial` | Give the mergeable state of every H3 cell the raster covers, so one pass serves every statistic. | `rasterx.functions.rst_h3_rastertogrid_partial` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogrid_partial) |
| `gbx_rst_h3_rastertogridavg` | Mean of the pixel values in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridavg` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridavg) |
| `gbx_rst_h3_rastertogridcount` | Count the pixels in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridcount` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridcount) |
| `gbx_rst_h3_rastertogridmax` | Maximum of the pixel values in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridmax` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridmax) |
| `gbx_rst_h3_rastertogridmedian` | Median of the pixel values in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridmedian` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridmedian) |
| `gbx_rst_h3_rastertogridmin` | Minimum of the pixel values in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridmin` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridmin) |
| `gbx_rst_h3_rastertogridstddev` | Population standard deviation of the pixel values in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridstddev` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridstddev) |
| `gbx_rst_h3_rastertogridsum` | Sum of the pixel values in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridsum` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridsum) |
| `gbx_rst_h3_rastertogridvariance` | Population variance of the pixel values in each H3 cell, per band. | `rasterx.functions.rst_h3_rastertogridvariance` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_rastertogridvariance) |
| `gbx_rst_h3_tessellate` | Cut a tile into H3 cells, one tile per cell. | `rasterx.functions.rst_h3_tessellate` | 0.2.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_h3_tessellate) |
| `gbx_rst_quadbin_rasterize` | Rasterize an array of quadbin cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_quadbin_rasterize` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rasterize) |
| `gbx_rst_quadbin_rasterize_agg` | Rasterize a group's quadbin cells into one tile (pixel-centroid burn). | `rasterx.functions.rst_quadbin_rasterize_agg` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rasterize_agg) |
| `gbx_rst_quadbin_rastertogrid_partial` | Give the mergeable state of every quadbin cell the raster covers, so one pass serves every statistic. | `rasterx.functions.rst_quadbin_rastertogrid_partial` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogrid_partial) |
| `gbx_rst_quadbin_rastertogridavg` | Mean of the pixel values in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridavg` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridavg) |
| `gbx_rst_quadbin_rastertogridcount` | Count the pixels in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridcount` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridcount) |
| `gbx_rst_quadbin_rastertogridmax` | Maximum of the pixel values in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridmax` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridmax) |
| `gbx_rst_quadbin_rastertogridmedian` | Median of the pixel values in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridmedian` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridmedian) |
| `gbx_rst_quadbin_rastertogridmin` | Minimum of the pixel values in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridmin` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridmin) |
| `gbx_rst_quadbin_rastertogridstddev` | Population standard deviation of the pixel values in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridstddev` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridstddev) |
| `gbx_rst_quadbin_rastertogridsum` | Sum of the pixel values in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridsum` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridsum) |
| `gbx_rst_quadbin_rastertogridvariance` | Population variance of the pixel values in each quadbin cell, per band. | `rasterx.functions.rst_quadbin_rastertogridvariance` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_rastertogridvariance) |
| `gbx_rst_quadbin_tessellate` | Cut a tile into quadbin cells, one tile per cell. | `rasterx.functions.rst_quadbin_tessellate` | 0.4.3 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_quadbin_tessellate) |

## Geo AI on rasters: GeoSAM segmentation, model serving and orthomosaics

Segment imagery with GeoSAM and serve the model on Databricks. Build orthomosaics from drone photos with structure from motion on Serverless GPU.

Read more: [Geospatial Models](https://databrickslabs.github.io/geobrix/docs/models/overview), [GeoSAM Segmentation](https://databrickslabs.github.io/geobrix/docs/models/geosam), [Serving GeoSAM](https://databrickslabs.github.io/geobrix/docs/models/serving).

This guide has no SQL function.

Python packages: `databricks.labs.gbx.models`.

## Advanced raster work: run GDAL, rasterio and your own code on tiles

Run GDAL commands on raster tiles with gbx_rst_gdal and the GDAL command line. Use rasterio across the cluster, write custom UDFs and combine GeoBrix with other libraries.

Read more: [Advanced Usage Overview](https://databrickslabs.github.io/geobrix/docs/advanced/overview), [GDAL Command Line Integration](https://databrickslabs.github.io/geobrix/docs/advanced/gdal-cli), [Custom Spark UDFs with GeoBrix](https://databrickslabs.github.io/geobrix/docs/advanced/custom-udfs), [Third-Party Library Integration](https://databrickslabs.github.io/geobrix/docs/advanced/library-integration).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_gdal` | Run an allowlisted GDAL raster step or pipeline on a tile. | `rasterx.functions.rst_gdal` | 0.6.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_gdal) |
