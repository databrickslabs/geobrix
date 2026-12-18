<!-- Generated; do not edit. -->

# Functions of `geobrix-grids`

GeoBrix 0.6.x. 66 SQL functions in 2 capability guides. Call a function from SQL by its `gbx_` name. The Python column is `<package>.functions.<name>`: import it as `from databricks.labs.gbx.<package> import functions`.

## British National Grid (BNG): cells, k-rings, polyfill and tessellation

Convert eastings and northings or points to BNG cells, walk k-rings and k-loops, fill polygons and tessellate geometries. Union, intersect and fill gaps across BNG cells.

Read more: [GridX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_bng_aswkb` | Return a BNG cell's boundary polygon as WKB. | `gridx.bng.functions.bng_aswkb` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_aswkb) |
| `gbx_bng_aswkt` | Return a BNG cell's boundary polygon as WKT. | `gridx.bng.functions.bng_aswkt` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_aswkt) |
| `gbx_bng_cellarea` | Return the area of a BNG cell in square kilometres. | `gridx.bng.functions.bng_cellarea` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellarea) |
| `gbx_bng_cellfill` | Fill the NULL cells of a group of BNG cells from their valid neighbours. | `gridx.bng.functions.bng_cellfill` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellfill) |
| `gbx_bng_cellfill_array` | Fill the NULL cells of an array of BNG cells from their valid neighbours. | `gridx.bng.functions.bng_cellfill_array` | 0.6.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellfill_array) |
| `gbx_bng_cellintersection` | Intersect two chips of the same BNG cell. | `gridx.bng.functions.bng_cellintersection` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellintersection) |
| `gbx_bng_cellintersection_agg` | Take the intersection of a group's chips of one cell. | `gridx.bng.functions.bng_cellintersection_agg` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellintersection_agg) |
| `gbx_bng_cellintersection_array` | Take the intersection of an array of chips of one cell. | `gridx.bng.functions.bng_cellintersection_array` | 0.6.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellintersection_array) |
| `gbx_bng_cellunion` | Union two chips of the same BNG cell. | `gridx.bng.functions.bng_cellunion` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellunion) |
| `gbx_bng_cellunion_agg` | Take the union of a group's chips of one cell. | `gridx.bng.functions.bng_cellunion_agg` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellunion_agg) |
| `gbx_bng_cellunion_array` | Take the union of an array of chips of one cell. | `gridx.bng.functions.bng_cellunion_array` | 0.6.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_cellunion_array) |
| `gbx_bng_centroid` | Return the centre point of a BNG cell as WKB. | `gridx.bng.functions.bng_centroid` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_centroid) |
| `gbx_bng_distance` | Return the grid distance between two BNG cells (Manhattan, in cells). | `gridx.bng.functions.bng_distance` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_distance) |
| `gbx_bng_eastnorthasbng` | Convert an easting and northing to a BNG cell id. | `gridx.bng.functions.bng_eastnorthasbng` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_eastnorthasbng) |
| `gbx_bng_euclideandistance` | Return the grid distance between two BNG cells (the larger axis offset, in cells). | `gridx.bng.functions.bng_euclideandistance` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_euclideandistance) |
| `gbx_bng_geomkloop` | Return the BNG cells at exactly ring distance k from a geometry's cells. | `gridx.bng.functions.bng_geomkloop` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_geomkloop) |
| `gbx_bng_geomkloopexplode` | Return the BNG cells at exactly ring distance k from a geometry's cells, one row per cell. | `gridx.bng.functions.bng_geomkloopexplode` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_geomkloopexplode) |
| `gbx_bng_geomkring` | Return the BNG cells of a geometry dilated by k rings. | `gridx.bng.functions.bng_geomkring` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_geomkring) |
| `gbx_bng_geomkringexplode` | Return the BNG cells of a geometry dilated by k rings, one row per cell. | `gridx.bng.functions.bng_geomkringexplode` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_geomkringexplode) |
| `gbx_bng_kloop` | Return the cells at exactly ring distance k from a BNG cell. | `gridx.bng.functions.bng_kloop` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_kloop) |
| `gbx_bng_kloopexplode` | Return the cells at exactly ring distance k of a BNG cell, one row per cell. | `gridx.bng.functions.bng_kloopexplode` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_kloopexplode) |
| `gbx_bng_kring` | Return the cells within ring distance k of a BNG cell, the cell included. | `gridx.bng.functions.bng_kring` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_kring) |
| `gbx_bng_kringexplode` | Return the cells within ring distance k of a BNG cell, one row per cell. | `gridx.bng.functions.bng_kringexplode` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_kringexplode) |
| `gbx_bng_pointascell` | Return the BNG cell id of a geometry's centroid. | `gridx.bng.functions.bng_pointascell` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_pointascell) |
| `gbx_bng_polyfill` | Return the BNG cells whose centre lies inside a geometry. | `gridx.bng.functions.bng_polyfill` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_polyfill) |
| `gbx_bng_tessellate` | Tessellate a geometry into BNG cells, one chip per cell. | `gridx.bng.functions.bng_tessellate` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_tessellate) |
| `gbx_bng_tessellateexplode` | Tessellate a geometry into BNG cells, one row per cell. | `gridx.bng.functions.bng_tessellateexplode` | 0.2.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#bng_tessellateexplode) |

Python packages: `databricks.labs.gbx.gridx`.

## Quadbin, custom grids and H3 helpers beside the built-in H3

Index points and geometries on Quadbin cells or on a custom grid you define. Adds H3 helpers the built-in H3 functions lack, such as cell fill, geometry k-rings and cell bounding boxes.

Read more: [GridX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_custom_cellaswkb` | Return the footprint of a custom-grid cell as a WKB polygon. | `gridx.custom.functions.custom_cellaswkb` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_cellaswkb) |
| `gbx_custom_cellaswkt` | Return the footprint of a custom-grid cell as WKT. | `gridx.custom.functions.custom_cellaswkt` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_cellaswkt) |
| `gbx_custom_cellfill` | Fill the NULL cells of a group of custom-grid cells from their valid neighbours. | `gridx.custom.functions.custom_cellfill` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_cellfill) |
| `gbx_custom_cellfill_array` | Fill the NULL cells of an array of custom-grid cells from their valid neighbours. | `gridx.custom.functions.custom_cellfill_array` | 0.6.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_cellfill_array) |
| `gbx_custom_centroid` | Return the centre of a custom-grid cell as a WKB point. | `gridx.custom.functions.custom_centroid` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_centroid) |
| `gbx_custom_distance` | Return the distance in cells between two custom-grid cells of the same resolution. | `gridx.custom.functions.custom_distance` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_distance) |
| `gbx_custom_geomkloop` | Return the custom-grid cells at exactly k rings from a geometry. | `gridx.custom.functions.custom_geomkloop` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_geomkloop) |
| `gbx_custom_geomkloopexplode` | Return the custom-grid cells at exactly k rings from a geometry, one row per cell. | `gridx.custom.functions.custom_geomkloopexplode` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_geomkloopexplode) |
| `gbx_custom_geomkring` | Return the custom-grid cells of a geometry dilated by k rings. | `gridx.custom.functions.custom_geomkring` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_geomkring) |
| `gbx_custom_geomkringexplode` | Return the custom-grid cells of a geometry dilated by k rings, one row per cell. | `gridx.custom.functions.custom_geomkringexplode` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_geomkringexplode) |
| `gbx_custom_grid` | Define a custom grid and return the grid struct the other `gbx_custom_*` functions take. | `gridx.custom.functions.custom_grid` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_grid) |
| `gbx_custom_kloop` | Return the custom-grid cells at exactly ring distance k from a cell. | `gridx.custom.functions.custom_kloop` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_kloop) |
| `gbx_custom_kring` | Return the custom-grid cells within ring distance k of a cell, the cell included. | `gridx.custom.functions.custom_kring` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_kring) |
| `gbx_custom_pointascell` | Return the custom-grid cell that holds the first coordinate of a geometry. | `gridx.custom.functions.custom_pointascell` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_pointascell) |
| `gbx_custom_polyfill` | Return the custom-grid cells whose centre lies inside a geometry. | `gridx.custom.functions.custom_polyfill` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#custom_polyfill) |
| `gbx_h3_cell_bbox` | Return the bounding box of an H3 cell, or of the cells around it, in a chosen coordinate system. | `gridx.h3.functions.h3_cell_bbox` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#h3_cell_bbox) |
| `gbx_h3_cellfill` | Fill the NULL cells of a group of H3 cells from their valid neighbours. | `gridx.h3.functions.h3_cellfill` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#h3_cellfill) |
| `gbx_h3_cellfill_array` | Fill the NULL cells of an array of H3 cells from their valid neighbours. | `gridx.h3.functions.h3_cellfill_array` | 0.6.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#h3_cellfill_array) |
| `gbx_h3_geomkloop` | Return the H3 cells at exactly k rings from a geometry. | `gridx.h3.functions.h3_geomkloop` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#h3_geomkloop) |
| `gbx_h3_geomkloopexplode` | Return the H3 cells at exactly k rings from a geometry, one row per cell. | `gridx.h3.functions.h3_geomkloopexplode` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#h3_geomkloopexplode) |
| `gbx_h3_geomkring` | Return the H3 cells of a geometry dilated by k rings. | `gridx.h3.functions.h3_geomkring` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#h3_geomkring) |
| `gbx_h3_geomkringexplode` | Return the H3 cells of a geometry dilated by k rings, one row per cell. | `gridx.h3.functions.h3_geomkringexplode` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#h3_geomkringexplode) |
| `gbx_quadbin_aswkb` | Return the footprint of a quadbin cell as an EWKB polygon in EPSG:4326. | `gridx.quadbin.functions.quadbin_aswkb` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_aswkb) |
| `gbx_quadbin_cellfill` | Fill the NULL cells of a group of quadbin cells from their valid neighbours. | `gridx.quadbin.functions.quadbin_cellfill` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_cellfill) |
| `gbx_quadbin_cellfill_array` | Fill the NULL cells of an array of quadbin cells from their valid neighbours. | `gridx.quadbin.functions.quadbin_cellfill_array` | 0.6.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_cellfill_array) |
| `gbx_quadbin_cellunion` | Return the union of an array of quadbin cells as an EWKB polygon in EPSG:4326. | `gridx.quadbin.functions.quadbin_cellunion` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_cellunion) |
| `gbx_quadbin_cellunion_agg` | Union a group's quadbin cells into one geometry. | `gridx.quadbin.functions.quadbin_cellunion_agg` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_cellunion_agg) |
| `gbx_quadbin_centroid` | Return the centre of a quadbin cell as an EWKB point in EPSG:4326. | `gridx.quadbin.functions.quadbin_centroid` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_centroid) |
| `gbx_quadbin_distance` | Return the distance in cells between two quadbin cells of the same zoom level. | `gridx.quadbin.functions.quadbin_distance` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_distance) |
| `gbx_quadbin_geomkloop` | Return the quadbin cells at exactly k rings from a geometry. | `gridx.quadbin.functions.quadbin_geomkloop` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_geomkloop) |
| `gbx_quadbin_geomkloopexplode` | Return the quadbin cells at exactly k rings from a geometry, one row per cell. | `gridx.quadbin.functions.quadbin_geomkloopexplode` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_geomkloopexplode) |
| `gbx_quadbin_geomkring` | Return the quadbin cells of a geometry dilated by k rings. | `gridx.quadbin.functions.quadbin_geomkring` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_geomkring) |
| `gbx_quadbin_geomkringexplode` | Return the quadbin cells of a geometry dilated by k rings, one row per cell. | `gridx.quadbin.functions.quadbin_geomkringexplode` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_geomkringexplode) |
| `gbx_quadbin_kloop` | Return the quadbin cells at exactly ring distance k from a cell. | `gridx.quadbin.functions.quadbin_kloop` | 0.5.1 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_kloop) |
| `gbx_quadbin_kring` | Return the quadbin cells within ring distance k of a cell, the cell included. | `gridx.quadbin.functions.quadbin_kring` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_kring) |
| `gbx_quadbin_pointascell` | Return the quadbin cell that holds a longitude and latitude. | `gridx.quadbin.functions.quadbin_pointascell` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_pointascell) |
| `gbx_quadbin_polyfill` | Return the quadbin cells that cover the bounding box of a geometry. | `gridx.quadbin.functions.quadbin_polyfill` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_polyfill) |
| `gbx_quadbin_resolution` | Return the zoom level of a quadbin cell. | `gridx.quadbin.functions.quadbin_resolution` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_resolution) |
| `gbx_quadbin_tessellate` | Cut a geometry into quadbin cells, one chip per cell it touches. | `gridx.quadbin.functions.quadbin_tessellate` | 0.4.0 | [api/gridx-functions](https://databrickslabs.github.io/geobrix/docs/api/gridx-functions#quadbin_tessellate) |
