<!-- Generated; do not edit. -->

# Recipes of `geobrix-uc`

Each recipe is an excerpt of code that a GeoBrix test or an executed notebook runs. Sample paths and UPPER_CASE
names (`SAMPLE`, `OUT_DIR`) are placeholders: replace them with your own Volume paths. A function excerpt
leaves out its docstring. The Prerequisites line comes from a scan of the excerpt.

## Preview the install statements

Source: [`docs/tests/python/api/uc_functions_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/uc_functions_examples.py) (`preview_install`)

Run by: `docs/tests/python/api/test_uc_functions_examples.py::test_the_install_preview_is_one_create_per_function_plus_default_wrappers`, `docs/tests/python/api/test_uc_functions_examples.py::test_every_function_carries_a_version_comment`.

Prerequisites: imports `databricks.labs.gbx`.

```python
def preview_install():
    import databricks.labs.gbx as gbx

    statements = gbx.uc.install(
        "main",
        "geobrix",
        "/Volumes/main/geobrix/artifacts/env6",
        dry_run=True,
    )
    return statements
```

## Install only some functions

Source: [`docs/tests/python/api/uc_functions_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/uc_functions_examples.py) (`install_only_the_bng_cells`)

Run by: `docs/tests/python/api/test_uc_functions_examples.py::test_only_installs_the_table_function_and_the_function_it_calls`.

Prerequisites: imports `databricks.labs.gbx`.

```python
def install_only_the_bng_cells():
    import databricks.labs.gbx as gbx

    statements = gbx.uc.install(
        "main",
        "geobrix",
        "/Volumes/main/geobrix/artifacts/env6",
        only=["bng_kring", "bng_kringexplode"],
        dry_run=True,
    )
    return statements
```

## Build a Genie surface over a table of rasters

Source: [`docs/tests/python/api/uc_functions_examples.py`](https://github.com/databrickslabs/geobrix/blob/main/docs/tests/python/api/uc_functions_examples.py) (`GENIE_SURFACE_PYTHON`)

Run by: `docs/tests/python/api/test_uc_functions_examples.py::test_the_genie_surface_call_on_the_page_runs_with_its_arguments`.

Prerequisites: uses `spark` without defining it; imports `databricks.labs.gbx.uc`.

```python
from databricks.labs.gbx.uc import genie_surface

genie_surface.genie_surface(
    spark,
    source="main.rasters.scenes",
    schema="main.rasters",
    uc_schema="main.geobrix_uc",
)
```
