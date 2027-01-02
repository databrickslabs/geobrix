"""What one registration asks a Spark Connect server: every request is a round trip (Serverless measured
150-800 ms each, 8 in flight), so the registrar does not ask for what it can know itself.
"""

import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.manager import l3


def _callable_returns() -> list:
    return sorted(
        {
            f.levels["L3"]["returns"]
            for f in manifest.load().functions.values()
            if "callable" in (f.levels.get("L3") or {})
        }
    )


@pytest.mark.parametrize("returns", _callable_returns())
def test_a_callable_rows_return_type_is_built_without_the_server(spark, returns):
    """A DDL string handed to ``udf.register`` is parsed by the server on Spark Connect (two requests per function,
    each registration). Every return type a callable row names is built here, with no request, and equals Spark's
    own parse."""
    from unittest import mock

    from pyspark.sql import types as T

    with mock.patch.object(
        T, "_parse_datatype_string", side_effect=AssertionError("asked Spark")
    ):
        built = l3._return_type(returns)
    assert isinstance(built, T.DataType), (returns, built)
    if returns != "bng_chips":
        assert built == T._parse_datatype_string(returns)
