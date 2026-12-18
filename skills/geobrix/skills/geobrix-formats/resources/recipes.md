<!-- Generated; do not edit. -->

# Recipes of `geobrix-formats`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Read a GeoTIFF

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`READ_GEOTIFF_LIGHT`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_read_geotiff_light_snippet`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`.

```python
# Read GeoTIFF rasters (lightweight gtiff_gbx reader — pure-Python, no GDAL install)
from databricks.labs import gbx
gbx.register(spark)   # register the lightweight readers once per session
rasters = spark.read.format("gtiff_gbx").load("/Volumes/main/default/geobrix_samples/geobrix-examples/nyc/sentinel2/nyc_sentinel2_red.tif")
rasters.limit(3).show()
```

## Read a shapefile

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`READ_SHAPEFILE_LIGHT`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_read_shapefile_light_snippet`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`.

```python
# Read shapefile (lightweight shapefile_gbx reader — pyogrio-backed, no OGR install)
from databricks.labs import gbx
gbx.register(spark)   # register the lightweight readers once per session
shapes = spark.read.format("shapefile_gbx").load("/Volumes/main/default/geobrix_samples/geobrix-examples/nyc/subway/nyc_subway.shp.zip")
shapes.limit(3).show()
```

## Read GeoJSON

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`READ_GEOJSON`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_read_geojson_snippet`.

Prerequisites: uses `spark` without defining it.

```python
# Read GeoJSON
geojson_df = spark.read.format("geojson_gbx").option("multi", "false").load(
    "/Volumes/main/default/geobrix_samples/geobrix-examples/nyc/taxi-zones/nyc_taxi_zones.geojson"
)
geojson_df.limit(3).show()
```

## Read a cut of a Zarr store as a table of cells

Source: [`docs/tests/python/api/zarr_functions_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/zarr_functions_examples.py) (`read_a_store`)

Run by: `docs/tests/python/api/test_zarr_functions_examples.py::test_read_a_store`.

Prerequisites: a function that takes `spark`, `table`; imports `databricks.labs.gbx.zarr`.

```python
def read_a_store(spark, table):
    from databricks.labs.gbx.zarr import gbx_zarr_read

    cells = gbx_zarr_read(
        spark,
        table,
        variables=["t2m"],
        sel={"time": "2023-01-01T06:00", "latitude": slice(50, 48), "longitude": 2.0},
        output="table",
    )
    cells.orderBy("latitude").show()
    return cells
```

## Read GeoParquet files

Source: [`docs/tests-dbr/python/formats/geoparquet_read_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests-dbr/python/formats/geoparquet_read_examples.py) (`read_default`)

Run by: `docs/tests-dbr/python/formats/test_geoparquet_read_examples.py::test_read_default`.

Prerequisites: a function that takes `spark`, `roads`; imports `databricks.labs.gbx.geoparquet`.

```python
def read_default(spark, roads):
    from databricks.labs.gbx.geoparquet import gbx_geoparquet_read

    df = gbx_geoparquet_read(spark, roads)
    for name, dtype in df.dtypes:
        print(name, dtype)
    return df
```
