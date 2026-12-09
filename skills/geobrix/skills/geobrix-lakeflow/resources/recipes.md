<!-- Generated; do not edit. -->

# Recipes of `geobrix-lakeflow`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Register inside the dataset function

Source: [`docs/tests/python/ingestion/lakeflow_sdp_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/ingestion/lakeflow_sdp_examples.py) (`DATASET_REGISTERS`)

Run by: `docs/tests/python/ingestion/test_lakeflow_sdp_examples.py::test_dataset_function_snippet_registers_in_its_body_and_runs`.

Prerequisites: reads `wells` (a table or view you create first); imports `databricks.labs`, `pyspark`.

```python
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from databricks.labs import gbx


@dp.materialized_view
def wells_bng():
    spark = SparkSession.getActiveSession()
    gbx.register(spark)  # in this function, not at module import
    return spark.read.table("wells").selectExpr(
        "well_id", "gbx_bng_pointascell(geom_wkt, 3) AS bng_cell"
    )
```

## Register only the functions and readers a pipeline uses

Source: [`docs/tests/python/ingestion/lakeflow_sdp_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/ingestion/lakeflow_sdp_examples.py) (`REGISTER_ONLY_HELPER`)

Run by: `docs/tests/python/ingestion/test_lakeflow_sdp_examples.py::test_register_only_helper_registers_what_it_names_and_runs`.

Prerequisites: reads `wells` (a table or view you create first); imports `databricks.labs`, `databricks.labs.gbx`, `pyspark`.

```python
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from databricks.labs import gbx
from databricks.labs.gbx import manager


def register_gbx(spark):
    gbx.register(spark, only=["bng_pointascell"])  # the SQL functions this pipeline calls
    manager.register_sources(spark, only=["geojson_gbx"])  # the readers it uses


@dp.materialized_view
def wells_bng():
    spark = SparkSession.getActiveSession()
    register_gbx(spark)  # first line of every dataset function
    return spark.read.table("wells").selectExpr(
        "well_id", "gbx_bng_pointascell(geom_wkt, 3) AS bng_cell"
    )
```

## Query the latest and the past content of an ingested table

Source: [`docs/tests/python/ingestion/auto_loader_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/ingestion/auto_loader_examples.py) (`QUERY_CURRENT`)

Run by: `docs/tests/python/ingestion/test_auto_loader_examples.py::test_query_current_and_as_of`.

Prerequisites: reads `main.geo.boroughs_current`, `main.geo.boroughs`, `main.geo.boroughs_file_versions` (a table or view you create first).

```sql
-- latest content of every file
SELECT * FROM main.geo.boroughs_current;

-- what was current at a point in time
SELECT r.* FROM main.geo.boroughs r
JOIN main.geo.boroughs_file_versions v
  ON r._source_path = v._source_path AND r._source_hash = v._source_hash
WHERE v.__START_AT <= TIMESTAMP'2026-10-17 12:00:00'
  AND (v.__END_AT IS NULL OR v.__END_AT > TIMESTAMP'2026-10-17 12:00:00');
```

## Query the bad records of an ingested table

Source: [`docs/tests/python/ingestion/auto_loader_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/ingestion/auto_loader_examples.py) (`QUERY_BAD_RECORDS`)

Run by: `docs/tests/python/ingestion/test_auto_loader_examples.py::test_query_bad_records`.

Prerequisites: reads `main.geo.boroughs_bad_records` (a table or view you create first).

```sql
-- what was set aside, per file and kind
SELECT _source_path, error_class, count(*) AS records, max(quarantined_at) AS last_seen
FROM main.geo.boroughs_bad_records
GROUP BY _source_path, error_class
ORDER BY last_seen DESC;

-- the features set aside from one file, with their other columns
SELECT record_index, error_class, error_message, raw
FROM main.geo.boroughs_bad_records
WHERE _source_path = '/Volumes/main/geo/landing/boroughs/boroughs.geojson'
  AND record_index LIKE 'feature=%';
```
