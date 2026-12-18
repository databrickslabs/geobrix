<!-- Generated; do not edit. -->

# Functions of `geobrix-vector`

GeoBrix 0.6.x. 22 SQL functions in 4 capability guides. Call a function from SQL by its `gbx_` name. The Python column is `<package>.functions.<name>`: import it as `from databricks.labs.gbx.<package> import functions`.

## Geometry validity, cleaning and coverage checks

Check why a geometry is invalid and repair it, snap, simplify, node and reduce precision. Test that a set of polygons forms a valid coverage with no gaps or overlaps.

Read more: [Geometry Validity](https://databrickslabs.github.io/geobrix/docs/api/geometry-validity), [Geometry Cleaning](https://databrickslabs.github.io/geobrix/docs/api/geometry-cleaning), [Coverage Validity](https://databrickslabs.github.io/geobrix/docs/api/coverage-validity), [VectorX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_st_coverageinvalidedges` | Give the invalid edges of a group of polygons that should form a coverage. | `vectorx.functions.st_coverageinvalidedges` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_coverageinvalidedges) |
| `gbx_st_coverageinvalidedges_array` | Give the invalid edges of an array of polygons that should form a coverage. | `vectorx.functions.st_coverageinvalidedges_array` | 0.6.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_coverageinvalidedges_array) |
| `gbx_st_coverageisvalid` | Say whether a group of polygons is a valid coverage. | `vectorx.functions.st_coverageisvalid` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_coverageisvalid) |
| `gbx_st_coverageisvalid_array` | Say whether an array of polygons is a valid coverage. | `vectorx.functions.st_coverageisvalid_array` | 0.6.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_coverageisvalid_array) |
| `gbx_st_explainvalidity` | Diagnose whether a geometry is valid under the OGC Simple Features rules. | `vectorx.functions.st_explainvalidity` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_explainvalidity) |
| `gbx_st_makevalid` | Repair a geometry to OGC-SFS validity. | `vectorx.functions.st_makevalid` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_makevalid) |
| `gbx_st_node` | Node a linework: split it at every point where its lines cross or touch. | `vectorx.functions.st_node` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_node) |
| `gbx_st_reduceprecision` | Snap a geometry's coordinates to a grid, keeping the result valid. | `vectorx.functions.st_reduceprecision` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_reduceprecision) |
| `gbx_st_removerepeatedpoints` | Remove consecutive repeated vertices, or near-repeats within a tolerance. | `vectorx.functions.st_removerepeatedpoints` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_removerepeatedpoints) |
| `gbx_st_simplifypreservetopology` | Simplify a geometry with Douglas-Peucker without splitting or collapsing it. | `vectorx.functions.st_simplifypreservetopology` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_simplifypreservetopology) |
| `gbx_st_snap` | Snap a geometry's vertices onto a reference geometry within a tolerance. | `vectorx.functions.st_snap` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_snap) |

Python packages: `databricks.labs.gbx.vectorx`.

## Coordinate reference systems, custom CRS and the antimeridian

Read, set and transform the CRS of geometries, including authority strings and custom definitions. Shift, wrap and split geometries that cross the antimeridian.

Read more: [Coordinate Reference Systems](https://databrickslabs.github.io/geobrix/docs/api/coordinate-reference-systems), [Antimeridian](https://databrickslabs.github.io/geobrix/docs/api/antimeridian), [VectorX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_st_crs` | Return the canonical CRS of the SRID a geometry carries. | `vectorx.functions.st_crs` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_crs) |
| `gbx_st_setcrs` | Stamp a CRS on a geometry without reprojecting it. | `vectorx.functions.st_setcrs` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_setcrs) |
| `gbx_st_shiftlongitude` | Shift longitudes from [-180, 180] into [0, 360]. | `vectorx.functions.st_shiftlongitude` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_shiftlongitude) |
| `gbx_st_split` | Split a geometry by a blade into the pieces on either side of it. | `vectorx.functions.st_split` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_split) |
| `gbx_st_transformcrs` | Reproject a geometry to a target CRS. | `vectorx.functions.st_transformcrs` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_transformcrs) |
| `gbx_st_wrapx` | Wrap x coordinates around an origin by a shift. | `vectorx.functions.st_wrapx` | 0.5.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_wrapx) |

## Surfaces, subdividing large geometries and legacy geometry migration

Build a triangulated surface (TIN) from points and interpolate elevations on it. Subdivide large polygons for joins and migrate legacy Mosaic geometry to WKB.

Read more: [Subdividing Geometries](https://databrickslabs.github.io/geobrix/docs/api/subdivide-geometries), [VectorX Function Reference](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_st_interpolateelevationbbox` | Interpolate the Z of a triangulated surface at the centres of a bounding-box grid, one row per cell. | `vectorx.functions.st_interpolateelevationbbox` | 0.4.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_interpolateelevationbbox) |
| `gbx_st_interpolateelevationgeom` | Interpolate the Z of a triangulated surface at the centres of a grid anchored at a point, one row per cell. | `vectorx.functions.st_interpolateelevationgeom` | 0.4.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_interpolateelevationgeom) |
| `gbx_st_legacyaswkb` | Decode a legacy Mosaic geometry struct to ISO WKB, with Z and holes kept. | `vectorx.functions.st_legacyaswkb` | 0.2.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_legacyaswkb) |
| `gbx_st_subdivide` | Split a geometry into parts of at most a vertex limit, one row per part, so a large polygon or line joins and indexes faster. | `vectorx.functions.st_subdivide` | 0.6.1 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_subdivide) |
| `gbx_st_triangulate` | Build a Delaunay triangulation of Z-valued points and break lines, constrained or conforming, one row per triangle. | `vectorx.functions.st_triangulate` | 0.4.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_triangulate) |

## Native spatial types: GEOMETRY and GEOGRAPHY in and out of GeoBrix

Register GeoBrix in native mode so every geometry function returns GEOMETRY. Three SQL kernels (gbx_st_crs, gbx_st_setcrs, gbx_st_makevalid) take a GEOMETRY alone, so convert WKB, WKT and GEOGRAPHY first; every other function takes every form, the 12 JVM forms included. The vector readers and writers use native columns. Use fix_srid to store a result in Delta or Parquet.

Read more: [Native spatial types](https://databrickslabs.github.io/geobrix/docs/api/native-spatial-types), [Databricks Spatial](https://databrickslabs.github.io/geobrix/docs/databricks-spatial).

This guide has no SQL function.
