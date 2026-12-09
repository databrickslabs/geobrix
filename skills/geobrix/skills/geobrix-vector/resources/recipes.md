<!-- Generated; do not edit. -->

# Recipes of `geobrix-vector`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Convert a legacy Mosaic geometry to WKB

Source: [`docs/tests/python/quickstart/examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/quickstart/examples.py) (`USE_VECTORX`)

Run by: `docs/tests/python/quickstart/test_examples.py::test_exec_use_vectorx_snippet`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs`, `databricks.labs.gbx.vectorx`, `pyspark`.

```python
# Register VectorX, create legacy point struct, convert to WKB
from databricks.labs import gbx
from databricks.labs.gbx.vectorx import functions as vx
from pyspark.sql import Row
from pyspark.sql.types import ArrayType, DoubleType, IntegerType, StructField, StructType
gbx.register(spark)
legacy_schema = StructType([
    StructField("typeId", IntegerType()),
    StructField("srid", IntegerType()),
    StructField("boundaries", ArrayType(ArrayType(ArrayType(DoubleType())))),
    StructField("holes", ArrayType(ArrayType(ArrayType(ArrayType(DoubleType()))))),
])
row = Row(geom_legacy=(1, 0, [[[30.0, 10.0]]], []))
shapes = spark.createDataFrame([row], StructType([StructField("geom_legacy", legacy_schema)]))
shapes.select(vx.st_legacyaswkb("geom_legacy").alias("wkb")).show()
```

## Repair an invalid geometry

Source: [`docs/tests/python/api/vectorx_functions_python_light.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/vectorx_functions_python_light.py) (`st_makevalid_python_example`)

Run by: `docs/tests/python/api/test_vectorx_functions_python_light.py::test_st_makevalid_python_example`.

Prerequisites: a function that takes `spark`; imports `databricks.labs.gbx.vectorx`, `shapely`.

```python
def st_makevalid_python_example(spark):
    from databricks.labs.gbx.vectorx import functions as vx  # noqa: PLC0415
    from shapely import from_wkt, to_wkb  # noqa: PLC0415

    bowtie = from_wkt("POLYGON((0 0,1 1,1 0,0 1,0 0))")
    df = spark.createDataFrame([(to_wkb(bowtie),)], ["geom"])
    return df.select(vx.st_makevalid("geom").alias("clean")).first()["clean"]
```

## Reproject a geometry

Source: [`docs/tests/python/api/vectorx_functions_python_light.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/vectorx_functions_python_light.py) (`st_transformcrs_python_example`)

Run by: `docs/tests/python/api/test_vectorx_functions_python_light.py::test_st_transformcrs_python_example`.

Prerequisites: a function that takes `spark`; reads `vector_geoms` (a table or view you create first); imports `databricks.labs.gbx.vectorx`.

```python
def st_transformcrs_python_example(spark):
    from databricks.labs.gbx.vectorx import functions as vx  # noqa: PLC0415

    df = spark.table("vector_geoms")
    result = df.select(vx.st_transformcrs("geom", "EPSG:32633").alias("utm33n")).first()
    return result["utm33n"]
```

## Wrap longitudes back into the range -180 to 180

Source: [`docs/tests/python/api/vectorx_functions_python_light.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/vectorx_functions_python_light.py) (`st_wrapx_python_example`)

Run by: `docs/tests/python/api/test_vectorx_functions_python_light.py::test_st_wrapx_python_example`.

Prerequisites: a function that takes `spark`; imports `databricks.labs.gbx.vectorx`, `pyspark`, `shapely`.

```python
def st_wrapx_python_example(spark):
    from pyspark.sql import functions as f  # noqa: PLC0415
    from databricks.labs.gbx.vectorx import functions as vx  # noqa: PLC0415
    from shapely import to_wkb  # noqa: PLC0415
    from shapely.geometry import Point  # noqa: PLC0415

    df = spark.createDataFrame([(to_wkb(Point(190.0, 10.0)),)], ["geom"])
    return df.select(
        vx.st_wrapx("geom", f.lit(180.0), f.lit(-360.0)).alias("wrapped")
    ).first()["wrapped"]
```

## Subdivide large polygons

Source: [`docs/tests/python/api/subdivide_geometries_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/subdivide_geometries_examples.py) (`SUBDIVIDE_SQL`)

Run by: `docs/tests/python/api/test_subdivide_geometries_examples.py::test_subdivide_sql_keeps_the_key_and_covers_each_geometry`, `docs/tests/python/api/test_subdivide_geometries_examples.py::test_subdivide_python_gives_the_same_parts_as_sql`.

Prerequisites: reads `features` (a table or view you create first).

```sql
SELECT f.geo_id, s.part, s.geom
FROM features f, LATERAL gbx_st_subdivide(f.geom, 256) s
```

## Repair a geometry, then subdivide it

Source: [`docs/tests/python/api/subdivide_geometries_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/subdivide_geometries_examples.py) (`VALID_FIRST_SQL`)

Run by: `docs/tests/python/api/test_subdivide_geometries_examples.py::test_makevalid_first_repairs_a_bow_tie_before_the_split`.

Prerequisites: reads `features` (a table or view you create first).

```sql
SELECT f.geo_id, s.part, s.geom
FROM features f, LATERAL gbx_st_subdivide(gbx_st_makevalid(f.geom), 256) s
```
