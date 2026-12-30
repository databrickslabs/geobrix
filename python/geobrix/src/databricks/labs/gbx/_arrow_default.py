"""``udf`` and ``udtf`` as PySpark's, with one read of each Arrow default per registration.

A PySpark ``udf(...)`` or ``udtf(...)`` made with no ``useArrow`` reads the session's
``spark.sql.execution.pythonUDF.arrow.enabled`` (``pythonUDTF`` for a table function) when it is
made, and takes the Arrow form when it is ``true``. GeoBrix makes about 30 of them at module
import, and a full ``register(spark)`` imports those modules: on Spark Connect each read is a
round trip (about 30 ms on Serverless), the same two answers 30 times.

These wrappers behave as PySpark's. Inside ``one_read_per_conf(spark)`` (the imports of a
registration) the first one of each kind reads the conf from ``spark`` as PySpark would, and the
others take that answer. Outside it, or when that read fails, PySpark reads the conf itself, as
before. An explicit ``useArrow`` is passed through unchanged.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager

from databricks.labs.gbx import _pyspark  # noqa: F401

# isort: split
from pyspark.sql import functions as _F
from pyspark.sql.types import StringType

_KEYS = {
    "udf": "spark.sql.execution.pythonUDF.arrow.enabled",
    "udtf": "spark.sql.execution.pythonUDTF.arrow.enabled",
}
_LOCK = threading.Lock()
_SCOPE = None  # (spark, {conf key: bool}) while a registration imports modules


@contextmanager
def one_read_per_conf(spark):
    """Within it, each Arrow default is read from ``spark`` once and shared."""
    global _SCOPE
    before = _SCOPE
    _SCOPE = (spark, {})
    try:
        yield
    finally:
        _SCOPE = before


def _default(kind: str):
    """The shared answer for ``kind``, or ``None`` (PySpark reads it) outside a scope or when the read fails."""
    scope = _SCOPE
    if scope is None:
        return None
    spark, seen = scope
    key = _KEYS[kind]
    with _LOCK:
        if key not in seen:
            try:
                seen[key] = str(spark.conf.get(key)).lower() == "true"
            except Exception:  # noqa: BLE001 - PySpark reads it, as it would have
                return None
        return seen[key]


def udf(
    f=None, returnType=StringType(), *, useArrow=None
):  # noqa: N803 - PySpark's names
    """``pyspark.sql.functions.udf``, its Arrow default shared within ``one_read_per_conf``."""
    if useArrow is None:
        useArrow = _default("udf")
    return _F.udf(f, returnType, useArrow=useArrow)


def udtf(cls=None, *, returnType=None, useArrow=None):  # noqa: N803 - PySpark's names
    """``pyspark.sql.functions.udtf``, its Arrow default shared within ``one_read_per_conf``."""
    if useArrow is None:
        useArrow = _default("udtf")
    return _F.udtf(cls, returnType=returnType, useArrow=useArrow)
