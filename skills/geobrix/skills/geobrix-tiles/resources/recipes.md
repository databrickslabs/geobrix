<!-- Generated; do not edit. -->

# Recipes of `geobrix-tiles`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Cut one feature into a vector tile for every web tile it touches

Source: [`docs/tests/python/api/vectorx_functions_python_light.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/vectorx_functions_python_light.py) (`st_asmvt_pyramid_python_example`)

Run by: `docs/tests/python/api/test_vectorx_functions_python_light.py::test_st_asmvt_pyramid_python_light_example`.

Prerequisites: a function that takes `spark`.

```python
_WKB_POINT_0_0 = "010100000000000000000000000000000000000000"


def st_asmvt_pyramid_python_example(spark):
    result = spark.sql(f"""
        WITH feats AS (
            SELECT unhex('{_WKB_POINT_0_0}') AS geom_wkb,
                   named_struct('name', 'origin', 'id', 1L) AS attrs
        )
        SELECT t.*
        FROM feats, LATERAL gbx_st_asmvt_pyramid(geom_wkb, attrs, 0, 2, 'layer', 4096) t
        """)
    rows = result.collect()
    return rows[0]["mvt_bytes"] if rows else None
```

## Render one terrain tile of a DEM

Source: [`docs/tests-dbr/python/formats/terrain_tiles_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests-dbr/python/formats/terrain_tiles_examples.py) (`render_tile`)

Run by: `docs/tests-dbr/python/formats/test_terrain_tiles_examples.py::test_render_tile`.

Prerequisites: a function that takes `spark`; reads `dem` (a table or view you create first); imports `databricks.labs.gbx`.

```python
RENDER_SQL = """SELECT gbx_rst_terrainxyz(tile, 8, 133, 90) AS png
FROM dem
"""


def render_tile(spark):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_rst_terrainxyz"])
    # A tile with no height gives NULL, never a transparent image
    png = spark.sql(RENDER_SQL).first().png
    return png
```

## Render a terrain pyramid and write it to a tile table

Source: [`docs/tests-dbr/python/formats/terrain_tiles_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests-dbr/python/formats/terrain_tiles_examples.py) (`write_terrain_tiles`)

Run by: `docs/tests-dbr/python/formats/test_terrain_tiles_examples.py::test_write_terrain_tiles`, `docs/tests-dbr/python/formats/test_terrain_tiles_examples.py::test_tilejson`.

Prerequisites: a function that takes `spark`, `table`; reads `dem` (a table or view you create first); imports `databricks.labs.gbx`, `databricks.labs.gbx.tiles.functions`.

```python
PYRAMID_SQL = """SELECT t.z, t.x, t.y, t.bytes
FROM dem, LATERAL gbx_rst_terrainpyramid(tile, 6, 8, 'terrain-rgb') t
"""


def write_terrain_tiles(spark, table):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.tiles.functions import gbx_tiles_write

    register(spark, only=["gbx_rst_terrainpyramid"])
    # One row per tile: z, x, y and the image bytes
    tiles = spark.sql(PYRAMID_SQL)
    # encoding= records how the heights are packed, so a client can read the table's TileJSON
    gbx_tiles_write(tiles, table, encoding="terrain-rgb", metadata={"name": "terrain"})
    return table
```

## Export a tile table to a PMTiles archive

Source: [`docs/tests-dbr/python/formats/terrain_tiles_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests-dbr/python/formats/terrain_tiles_examples.py) (`to_pmtiles`)

Run by: `docs/tests-dbr/python/formats/test_terrain_tiles_examples.py::test_to_pmtiles_and_decode_the_archive`.

Prerequisites: a function that takes `spark`, `table`, `archive`; imports `databricks.labs.gbx.tiles.functions`.

```python
def to_pmtiles(spark, table, archive):
    from databricks.labs.gbx.tiles.functions import gbx_tiles_to_pmtiles

    # The archive metadata carries the same encoding
    gbx_tiles_to_pmtiles(spark, table, archive)
    return archive
```
