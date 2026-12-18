# Big data formats: from open GeoParquet to governed tables and fast spatial queries

A self-contained notebook that takes Overture Maps for the Washington, DC area from open GeoParquet to governed tables, fast spatial queries and map tiles.

This is a quick start. It uses one metro on purpose, so you can learn the formats in minutes. The same steps are built for big data: use more metros or the whole country with the same code.

The notebook discovers and evaluates the part files and loads three themes (buildings, places and neighbourhoods) as native `GEOMETRY`. It writes them as Delta tables and as a managed Iceberg table, with an optional layout on the bbox columns. It counts places per neighbourhood and buildings per area with Databricks' built-in `st_*` functions. It measures how many files the layout lets a SQL warehouse skip. It writes GeoParquet 1.1 and an ArcGIS-compatible variant and reads both back. It writes the buildings and places as a Delta tile table served from a SQL warehouse. Each step ends with a small map.

Overture Maps data is also in Databricks Marketplace, provided by CARTO: see the [Overture Maps listings](https://marketplace.databricks.com/?searchKey=overture&sortBy=popularity).
This example starts from the published GeoParquet files on purpose, to show the GeoParquet path.

![Big data formats: evaluate and load the files with GeoBrix, govern and query them with Databricks, write them out as GeoParquet and tiles with GeoBrix](../../../resources/images/diagrams/bigdata-formats/bigdata-formats.png)

> **No JAR needed.** Every GeoBrix function here runs from the env wheel alone: `geobrix[vizx]` from the env6 wheel on **Serverless environment 6**. The queries here use built-in `st_*` functions, and a query can use GeoBrix functions as well.
> See [Installation](https://databrickslabs.github.io/geobrix/docs/installation).

> **Data: Overture Maps.** The notebook downloads the rows of one area from Overture's public GeoParquet files with `OvertureClient`. The metro box is about 23 km by 22 km and holds
> 411,034 buildings, 119,772 places and 163 neighbourhoods. Set `AREA = "downtown"` for a few kilometres around the National Mall.

---

<!-- BEGIN GENERATED what-this-shows -->
## What this shows

### Capabilities

- [Maps in notebooks with VizX: rasters, vectors, grids, PMTiles and point clouds](https://databrickslabs.github.io/geobrix/docs/api/vizx): 4 Python helpers.
- [GeoParquet, Databricks spatial types and Delta, Iceberg and Parquet tables](https://databrickslabs.github.io/geobrix/docs/readers/geoparquet): 3 Python helpers.
- [Vector tiles, PMTiles and tile tables](https://databrickslabs.github.io/geobrix/docs/api/pmtiles-functions): 1 function, 1 Python helper.
- [Find and download imagery and open datasets: STAC, NASA Earthdata and the sample downloaders](https://databrickslabs.github.io/geobrix/docs/api/stac): 1 Python helper.

### Functions called

1 function, by SQL name. The Python API drops the `gbx_` prefix.

`gbx_st_asmvt_pyramid`

Python helpers: `geoparquet.gbx_geoparquet_evaluate`, `geoparquet.gbx_geoparquet_read`, `geoparquet.gbx_geoparquet_write`, `sample.OvertureClient`, `tiles.functions.gbx_tiles_write`, `vizx.choropleth_layer`, `vizx.plot_interactive`, `vizx.plot_static`, `vizx.vector_layer`.

### Compute and products

- Compute: Serverless environment 6, with no JAR, and a SQL warehouse for the timings.
- Products: Unity Catalog, SQL warehouses

### How to run

1. Import the notebook into a Databricks workspace.
2. Set the `catalog` and `schema` widgets to a schema you can write to.
3. Set the `warehouse_id` widget to a SQL warehouse, to time queries and tile lookups.
4. Run all cells from top to bottom.

Tested with GeoBrix 0.6.1.
<!-- END GENERATED what-this-shows -->

## Prepare the data for each kind of map

| Map need | What GeoBrix writes | In this example |
|---|---|---|
| Desktop GIS and other systems, such as ArcGIS | GeoParquet, with an ArcGIS-compatible variant | **Written and read back here** |
| App and engine serving: a SQL warehouse, Lakehouse//RT, Lakebase | Governed Delta tables, and a tile table of MVT tiles | **Written here, and served from a SQL warehouse**; the other two are linked |
| Static web maps from files | Tiles on a Volume: PMTiles, terrain tiles, XYZ folders | **Mentioned only**, with links |

Keep a feature table for queries and joins. Write a tile table for map tiles at fixed zooms.

---

## Notebook at a glance

### 01\_bigdata\_formats.ipynb

The whole walk-through, in six steps. The committed outputs are from a run on Serverless environment 6 over the metro box, with a SQL warehouse for the timings.

1. **Find and evaluate.** `OvertureClient.discover` lists 5 part files. Their footers show the buildings file has 256 row groups and 26 meet the box. `gbx_geoparquet_evaluate` returns the verdict `GEOBRIX` for each theme.
2. **Load native.** `register(spark, geometry="native")` and `gbx_geoparquet_read` load all three themes as `GEOMETRY(4326)`. Converting one column to `GEOGRAPHY` gives the footprints in square metres.
3. **Govern as tables.** Three Delta tables, optionally clustered by the bbox columns `xmin, ymin, xmax, ymax`, an unsorted copy of the buildings, a managed Iceberg table of the places, and a `VERSION AS OF` read after a delete.
4. **Fast spatial queries.** `st_contains` counts the places of each neighbourhood. `st_intersects`, `st_area`, `st_distance` and `st_buffer` measure the buildings that touch chosen areas. On a SQL warehouse, an area query reads 2 of 24 files of the clustered table and all 24 files of the unsorted copy.
5. **Exchange out.** `gbx_geoparquet_write` writes GeoParquet 1.1 and the ArcGIS-compatible variant, sorted by `xmin`. Both read back with equal row counts and equal geometry for every sampled building.
6. **Serve tiles.** `gbx_st_asmvt_pyramid` and `gbx_tiles_write` write 258 MVT tiles for zoom 12 to 14 into a Delta tile table. A SQL warehouse serves one tile in about 1 second.

---

## Files

| File | Purpose |
|---|---|
| `01_bigdata_formats.ipynb` | The walk-through: evaluate, load, govern, query, exchange out, serve tiles. |

---

## Prerequisites

- **Serverless environment 6** (Python 3.12). On Databricks Runtime 19, install the same env6 wheel.
- **GeoBrix 0.6.1.** The `%pip` cell installs the env6 wheel from the v0.6.1 GitHub release, then `overturemaps>=2,<3`, which has no env wheel extra (other installs: [Installation](https://databrickslabs.github.io/geobrix/docs/installation)).
- **A schema you can write to.** The notebook creates the schema, a Volume named `files` and six tables there. Set the `catalog` and `schema` widgets.
- **A SQL warehouse** for the query timings and the tile lookups. Set the `warehouse_id` widget. Leave it empty to skip them.
- **Network access** to Overture's public catalog and files, and to the Esri basemap tiles for the maps.

---

## Run order

Run all cells from top to bottom. The `%pip` cell and `%restart_python` restart the Python kernel.

1. **Install and restart.**
2. **Settings.** The widgets, `AREA`, `INTERACTIVE_PLOTS` and the map cap.
3. **Find and evaluate.** Discover, footers, download, evaluate.
4. **Load native.** Read, `GEOGRAPHY`, first map.
5. **Govern as tables.** Delta, the unsorted copy, Iceberg, time travel.
6. **Query.** Points in polygons, intersects, pruning on a SQL warehouse.
7. **Exchange out.** Write, evaluate, read back, row groups.
8. **Tiles.** Pyramid, tile table, lookups, tiles in view.
9. **What the example created.** `CLEAN_UP = True` drops its tables and files.

---

## Key GeoBrix functions shown

- **GeoParquet** (`databricks.labs.gbx.geoparquet`): `gbx_geoparquet_evaluate`, `gbx_geoparquet_read` (native mode) and `gbx_geoparquet_write` (`version="1.1"`, `profile="arcgis"`, `sort_col`).
- **Overture** (`databricks.labs.gbx.sample`): `OvertureClient.discover` and `download`.
- **Tiles** (`databricks.labs.gbx.tiles.functions`): `gbx_tiles_write`, with `gbx_st_asmvt_pyramid` for the MVT bytes.
- **Databricks built-ins** (not GeoBrix): `st_contains`, `st_intersects`, `st_area`, `st_distance`, `st_buffer`, `st_xmin` and the other bbox accessors.
- **GeoBrix viz** (`gbx.vizx`): `plot_static` and `plot_interactive`.
- **Reference**: [GeoParquet reader](https://databrickslabs.github.io/geobrix/docs/readers/geoparquet) ·
  [GeoParquet writer](https://databrickslabs.github.io/geobrix/docs/writers/geoparquet) ·
  [Tile tables](https://databrickslabs.github.io/geobrix/docs/writers/tile-tables) ·
  [Big Data Formats](https://databrickslabs.github.io/geobrix/docs/formats/overview).

---

## Gotchas

- **`as_geography=True` keeps planar columns as `GEOMETRY`.** It applies to columns the file declares `GEOGRAPHY` or with non-planar edges. Overture's geometry is planar, so convert one column with `st_geogfromwkb(st_asbinary(geometry))`.
- **Use `overturemaps` 2 or later.** Version 1.0.x is yanked on PyPI, so `overturemaps>=1.0.2,<2` cannot be installed.
- **The catalog lists two copies of each part file.** `discover` returns the AWS and the Azure copy. The notebook keeps the AWS one.
- **Overture's catalog can answer 429.** The notebook waits and asks again.
- **A small target file size.** The tables are small, so the buildings use `delta.targetFileSize = 1mb` to give clustering files to skip. A production table keeps the default.
- **Time changes little at this size.** The layout saves files and bytes read. A 2X-Small warehouse needs about 0.3 to 0.4 seconds for either table.
- **Dense places make big tiles.** The busiest zoom 14 tile holds 11,425 places and is 1.1 MB. Filter or cap places for a production tile table.
- **A notebook map is not a tile server.** It draws up to `MAP_CAP` features. An app serves tiles from the table.

---

## Related resources

- [Big Data Formats example page](https://databrickslabs.github.io/geobrix/docs/notebooks/bigdata-formats)
- [Delta Lake](https://databrickslabs.github.io/geobrix/docs/formats/delta-lake) and [Iceberg](https://databrickslabs.github.io/geobrix/docs/formats/iceberg)
- [PMTiles writer](https://databrickslabs.github.io/geobrix/docs/writers/pmtiles), [terrain tiles](https://databrickslabs.github.io/geobrix/docs/writers/terrain-tiles) and [Strata](https://databrickslabs.github.io/geobrix/docs/notebooks/strata), which serves tiles from a Volume and from tables
