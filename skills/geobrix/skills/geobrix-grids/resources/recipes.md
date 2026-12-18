<!-- Generated; do not edit. -->

# Recipes of `geobrix-grids`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Use a BNG function in SQL

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`USE_BNG`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_use_bng_snippet`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`.

```python
# Register GeoBrix, then use BNG in SQL (gbx_bng_cellarea returns square kilometres)
from databricks.labs import gbx
gbx.register(spark)
spark.sql("SELECT gbx_bng_cellarea('TQ3080') as area_km2").show()
```

## Index a point on a BNG cell and read the cell area

Source: [`docs/tests/python/packages/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/packages/examples.py) (`gridx_basic_usage`)

Run by: `docs/tests/python/packages/test_examples.py::test_gridx_basic_usage`.

Prerequisites: a function that takes `spark`; imports `databricks.labs`.

```python
def gridx_basic_usage(spark):
    from databricks.labs import gbx

    gbx.register(spark)

    # London (TQ area) in BNG: easting 530000, northing 180000
    # Resolution: BNG resolution index (3 = 1 km) or string ('1km'). gbx_bng_cellarea returns km².
    bng_cells = spark.sql(
        """
        SELECT
          gbx_bng_pointascell('POINT(530000 180000)', '1km') as bng_cell,
          gbx_bng_cellarea(gbx_bng_pointascell('POINT(530000 180000)', '1km')) as cell_area_km2
        """
    )
    bng_cells.show()
    return bng_cells
```

## Index a point with Quadbin

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`USE_QUADBIN`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_use_quadbin_snippet`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`, `databricks.labs.gbx.gridx.quadbin`, `pyspark`.

```python
# Register GeoBrix, index a point with quadbin, inspect the cell
from databricks.labs import gbx
from databricks.labs.gbx.gridx.quadbin import functions as qx
from pyspark.sql import Row
from pyspark.sql.functions import lit
gbx.register(spark)
# A point in NYC (WGS84 lon/lat) -> a resolution-15 quadbin cell, then its resolution
points = spark.createDataFrame([Row(lon=-73.985, lat=40.748)])
points.select(
    qx.quadbin_pointascell("lon", "lat", lit(15)).alias("cell")
).select(
    "cell",
    qx.quadbin_resolution("cell").alias("res"),
).show()
```
