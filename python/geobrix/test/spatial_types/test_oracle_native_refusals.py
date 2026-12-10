"""The cases the native leg of the family oracle lists as INPUT refusals (``oracle_native.INPUT_REFUSAL_CASES``) are refused.

A listed case runs again with its original input when the native type refuses its native one. An entry whose case no longer
meets a refusal would hide a flaw behind that second run, so each entry must still be refused: the case's own argument view,
rebuilt native, fails with one of the type's input-refusal codes (``oracle_native.INPUT_REFUSALS``).
"""

import pytest

_types = pytest.importorskip("pyspark.sql.types")
if not hasattr(_types, "GeometryType"):
    pytest.skip("PySpark has no GEOMETRY type (needs 4.2)", allow_module_level=True)

from databricks.labs.gbx import manifest  # noqa: E402
from databricks.labs.gbx.bench import oracle_native as on  # noqa: E402
from databricks.labs.gbx.bench import oracles  # noqa: E402

pytestmark = pytest.mark.spatial_types

CASES = {c.cid: c for table in oracles.TABLES.values() for c in table}


@pytest.mark.parametrize("cid", sorted(on.INPUT_REFUSAL_CASES))
def test_a_listed_input_refusal_case_is_still_refused_as_a_native_input(
    native_spark, tmp_path, cid
):
    case = CASES[cid]
    fn = manifest.load().functions[case.fn]
    rows = oracles.argument_rows(case, str(tmp_path))
    schema = oracles.argument_schema(case, rows)
    refused = None
    with on.native_inputs(native_spark, fn) as views:
        try:
            native_spark.createDataFrame([tuple(r) for r in rows], schema).collect()
        except Exception as e:  # noqa: BLE001 - the refusal is the point
            refused = str(e)
    assert (
        views
    ), f"{cid}: no argument view was built native, so nothing could refuse it"
    assert refused is not None and on.is_input_refusal(
        refused
    ), f"{cid}: the native type no longer refuses this input (drop the entry): {refused}"
