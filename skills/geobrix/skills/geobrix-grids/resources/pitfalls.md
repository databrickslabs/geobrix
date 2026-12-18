# Pitfalls: geobrix-grids

- Passing longitude and latitude to `gbx_bng_pointascell`. It wants BNG eastings and northings (EPSG:27700).
- Treating a BNG resolution as metres. Use the integers 1 to 6 or a string such as `'1km'`.
- Reading `gbx_bng_cellarea` as square metres. It returns square kilometres.
- Testing BNG with sample data outside Great Britain. Cells exist only inside the grid.
- Using `gbx_quadbin_polyfill` for the shape of a geometry. It covers the bounding box: use `gbx_quadbin_tessellate`.
- Calling `*explode` in a select list. Use `FROM t, LATERAL gbx_bng_kringexplode(cellid, 1)`.
- Reaching for a GeoBrix H3 function when a built-in `h3_*` exists. Use `gbx_h3_*` only for fill, geometry k-rings and cell boxes.
- Mixing grids. A BNG cell id is a string; Quadbin, H3 and custom ids are numbers.
