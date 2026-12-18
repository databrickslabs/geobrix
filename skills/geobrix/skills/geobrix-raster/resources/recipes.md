<!-- Generated; do not edit. -->

# Recipes of `geobrix-raster`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Read rasters as tiles and call a function

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`USE_RASTERX`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_use_rasterx_snippet`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`, `databricks.labs.gbx.rasterx`.

```python
# Register, load raster, apply RasterX
from databricks.labs import gbx
from databricks.labs.gbx.rasterx import functions as rx
gbx.register(spark)
rasters = spark.read.format("raster_gbx").load("/Volumes/main/default/geobrix_samples/geobrix-examples/nyc/sentinel2/nyc_sentinel2_red.tif")
rasters.select(rx.rst_boundingbox("tile").alias("bbox"), rx.rst_width("tile"), rx.rst_height("tile")).limit(3).show()
```

## Clip every tile of a table to a polygon

Source: [`docs/tests/python/api/rasterx_tileops_python_light.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/rasterx_tileops_python_light.py) (`rst_clip_python_example`)

Run by: `docs/tests/python/api/test_rasterx_tileops_python_light.py::test_rst_clip_python_example`.

Prerequisites: a function that takes `spark`; reads `rasters` (a table or view you create first); imports `databricks.labs.gbx.rasterx`, `pyspark`.

```python
def rst_clip_python_example(spark):
    from databricks.labs.gbx.rasterx import functions as rx  # noqa: PLC0415
    from pyspark.sql import functions as f  # noqa: PLC0415

    df = spark.table("rasters")
    # WKT polygon in raster's native CRS (upper-left quadrant of the tile extent)
    clip_geom = "POLYGON((2121950 -10791280, 2123140 -10791280, 2123140 -10790470, 2121950 -10790470, 2121950 -10791280))"
    result = df.select(
        rx.rst_clip("tile", f.lit(clip_geom), f.lit(True)).alias("tile")
    ).first()
    return result["tile"]
```

## Compute NDVI on every tile

Source: [`docs/tests/python/api/rasterx_bandmath_python_light.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/rasterx_bandmath_python_light.py) (`rst_ndvi_python_example`)

Run by: `docs/tests/python/api/test_rasterx_bandmath_python_light.py::test_rst_ndvi_python_example`.

Prerequisites: a function that takes `spark`; reads `multiband_rasters` (a table or view you create first); imports `databricks.labs.gbx.rasterx`, `pyspark`.

```python
def rst_ndvi_python_example(spark):
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = spark.table("multiband_rasters")
    result = df.select(rx.rst_ndvi("tile", f.lit(1), f.lit(2)).alias("tile")).first()
    return result["tile"]
```

## Convert tiles to Cloud Optimized GeoTIFF

Source: [`docs/tests/python/api/rasterx_tileops_python_light.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/rasterx_tileops_python_light.py) (`rst_cog_convert_python_example`)

Run by: `docs/tests/python/api/test_rasterx_tileops_python_light.py::test_rst_cog_convert_python_light_example`.

Prerequisites: a function that takes `spark`; reads `rasters` (a table or view you create first); imports `databricks.labs.gbx.rasterx`.

```python
def rst_cog_convert_python_example(spark):
    from databricks.labs.gbx.rasterx import functions as rx_api  # noqa: PLC0415

    df = spark.table("rasters")
    result = df.select(rx_api.rst_cog_convert("tile").alias("tile")).first()
    return result["tile"]
```
