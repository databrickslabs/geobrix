<!-- Generated; do not edit. -->

# Functions of `geobrix-tiles`

GeoBrix 0.6.x. 15 SQL functions in 2 capability guides. Call a function from SQL by its `gbx_` name. The Python column is `<package>.functions.<name>`: import it as `from databricks.labs.gbx.<package> import functions`.

## Vector tiles, PMTiles and tile tables

Encode geometries as Mapbox vector tiles, build a tile pyramid and write PMTiles archives or tile tables. Read PMTiles back and look up tile ids and tile coordinates.

Read more: [PMTiles Function Reference](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions), [Tiles Function Reference](https://databrickslabs.github.io/geobrix/docs/api/tiles-functions), [PMTiles Reader](https://databrickslabs.github.io/geobrix/docs/readers/pmtiles), [PMTiles Writer](https://databrickslabs.github.io/geobrix/docs/writers/pmtiles).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_pmtiles_agg` | Fold the tiles of a group into one PMTiles v3 archive. | `pmtiles.functions.pmtiles_agg` | 0.4.0 | [api/pmtiles-functions](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions#pmtiles_agg) |
| `gbx_st_asgeojson_pyramid` | Encode one feature as a GeoJSON FeatureCollection for every web-mercator tile it touches, across a range of zoom levels. | `vectorx.functions.st_asgeojson_pyramid` | 0.6.2 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_asgeojson_pyramid) |
| `gbx_st_asmvt` | Encode a group of features into one Mapbox Vector Tile layer. | `vectorx.functions.st_asmvt` | 0.4.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_asmvt) |
| `gbx_st_asmvt_array` | Encode an array of features into one Mapbox Vector Tile layer. | `vectorx.functions.st_asmvt_array` | 0.6.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_asmvt_array) |
| `gbx_st_asmvt_pyramid` | Encode one feature into a Mapbox Vector Tile for every web-mercator tile it touches, across a range of zoom levels. | `vectorx.functions.st_asmvt_pyramid` | 0.4.0 | [api/vectorx-functions](https://databrickslabs.github.io/geobrix/docs/api/vectorx-functions#st_asmvt_pyramid) |
| `gbx_tile_id` | Return the PMTiles tile id of an XYZ tile. | `tiles.functions.tile_id` | 0.6.1 | [api/tiles-functions](https://databrickslabs.github.io/geobrix/docs/api/tiles-functions#tile_id) |
| `gbx_tile_zxy` | Return the zoom, column and row of a PMTiles tile id. | `tiles.functions.tile_zxy` | 0.6.1 | [api/tiles-functions](https://databrickslabs.github.io/geobrix/docs/api/tiles-functions#tile_zxy) |
| `gbx_tiles_time_token` | Return the path token of a time step, as the tile series writers name its archive or folder. | `tiles.functions.tiles_time_token` | 0.6.2 | [api/tiles-functions](https://databrickslabs.github.io/geobrix/docs/api/tiles-functions#tiles_time_token) |

Readers and writers (`spark.read.format(name)`, `df.write.format(name)`):

| Format | Kind | Since | Docs |
|---|---|---|---|
| `pmtiles_gbx` | reader and writer | 0.4.0 | [readers/pmtiles](https://databrickslabs.github.io/geobrix/docs/readers/pmtiles) |
| `xyz_gbx` | writer | 0.6.2 | [writers/xyz-folder](https://databrickslabs.github.io/geobrix/docs/writers/xyz-folder) |

Python packages: `databricks.labs.gbx.pmtiles`, `databricks.labs.gbx.tiles`.

## Raster web tiles and terrain tiles (Terrain-RGB and Terrarium)

Cut a raster into XYZ web tiles and pyramids for web maps. Build each coarser zoom's parent tiles from their children. Encode elevation as Terrain-RGB or Terrarium tiles and decode them back.

Read more: [Terrain Tiles](https://databrickslabs.github.io/geobrix/docs/writers/terrain-tiles), [Tiles Function Reference](https://databrickslabs.github.io/geobrix/docs/api/tiles-functions).

| SQL name | Summary | Python | Since | Docs |
|---|---|---|---|---|
| `gbx_rst_terraindecode` | Decode a terrain image into a tile of heights on the grid of its web tile. | `rasterx.functions.rst_terraindecode` | 0.6.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_terraindecode) |
| `gbx_rst_terrainpyramid` | Render every web-mercator XYZ tile that a DEM touches, across a range of zoom levels, as terrain images. | `rasterx.functions.rst_terrainpyramid` | 0.6.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_terrainpyramid) |
| `gbx_rst_terrainxyz` | Render one web-mercator XYZ tile of a DEM as a terrain image: each pixel's height packed into its three colour bytes. | `rasterx.functions.rst_terrainxyz` | 0.6.1 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_terrainxyz) |
| `gbx_rst_tileparent` | Build the parent web tile of an array of up to four child tiles. | `rasterx.functions.rst_tileparent` | 0.6.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_tileparent) |
| `gbx_rst_tileparent_agg` | Build the parent web tile of a group of up to four child tiles. | `rasterx.functions.rst_tileparent_agg` | 0.6.2 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_tileparent_agg) |
| `gbx_rst_tilexyz` | Render one web-mercator XYZ slippy-map tile of the raster as image bytes. | `rasterx.functions.rst_tilexyz` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_tilexyz) |
| `gbx_rst_xyzpyramid` | Render every web-mercator XYZ tile that the raster touches, across a range of zoom levels. | `rasterx.functions.rst_xyzpyramid` | 0.4.0 | [api/raster-functions](https://databrickslabs.github.io/geobrix/docs/api/raster-functions#rst_xyzpyramid) |
