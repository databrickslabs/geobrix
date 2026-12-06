"""What this runtime accepts, measured by probe queries and cached per session (Decision 11).

``GEOMETRY(n)`` / ``GEOGRAPHY(n)`` acceptance changes per runtime (DBR 19 adds GEOGRAPHY 4269 and 4267), so it is
asked, never predicted from ``spark.version``: ``SELECT typeof(CAST(NULL AS GEOMETRY(n)))`` fails at analysis when
the runtime refuses ``n``, so ANSI mode cannot turn it into a NULL. Only an invalid-SRID / invalid-CRS error means "refused"; any other
error (a lost connection) propagates, so a transient failure never stamps SRID 0. A refusal is an
``IllegalArgumentException`` (condition ``ST_INVALID_SRID_VALUE``, ``INVALID_CRS_VALUE`` on DBR 17.3), classic and
Connect alike; ``GEOGRAPHY(n)`` takes 4326 only on DBR 18 and 17.3, and 4326, 4269 and 4267 on DBR 19 and Serverless.
Spark Connect safe.
"""

import re
from dataclasses import dataclass
from typing import Dict, Optional, Protocol


class Caps(Protocol):
    spark_version: str

    def geometry_ok(self, srid: int) -> bool: ...

    def geography_ok(self, srid: int) -> bool: ...


@dataclass
class StaticCaps:
    """Fixed capabilities, for tests: ``geometry=None`` accepts every SRID; SRID 0 is always accepted."""

    geometry: Optional[frozenset] = None
    geography: frozenset = frozenset({4326})
    spark_version: str = "test"

    def geometry_ok(self, srid: int) -> bool:
        return int(srid) == 0 or self.geometry is None or int(srid) in self.geometry

    def geography_ok(self, srid: int) -> bool:
        return int(srid) in self.geography


DBR18_CAPS = StaticCaps(geography=frozenset({4326}), spark_version="4.1.0")
DBR19_CAPS = StaticCaps(geography=frozenset({4326, 4269, 4267}), spark_version="4.2.0")


# The condition of a refused SRID or CRS: ST_INVALID_SRID_VALUE (SQLSTATE 22023) on DBR 18, 19 and Serverless; DBR 17.3
# names the CRS one INVALID_CRS_VALUE (no ST_ prefix).
_REFUSAL_CONDITION = re.compile(r"^(ST_)?INVALID_(SRID|CRS)_VALUE$")
_REFUSAL_TEXT = re.compile(
    r"\[(ST_)?INVALID_(SRID|CRS)_VALUE\]|Invalid or unsupported SRID"
)


def _refusal_classes() -> tuple:
    """The classes a refusal can arrive as: IllegalArgumentException (measured, classic and Connect), and
    AnalysisException (a ParseException is one) for a runtime that analyses the type instead. The Connect classes
    subclass these, and are named too, defensively: ``pyspark.errors.exceptions.connect`` needs grpc.
    """
    from pyspark.errors import AnalysisException, IllegalArgumentException

    classes = [AnalysisException, IllegalArgumentException]
    try:
        from pyspark.errors.exceptions import connect

        classes += [connect.AnalysisException, connect.IllegalArgumentException]
    except ImportError:
        pass
    return tuple(classes)


def _is_refusal(err: Exception) -> bool:
    """True when ``err`` says the runtime refuses the type (an invalid SRID or CRS), not that something else broke."""
    from pyspark.errors import ParseException

    if isinstance(
        err, ParseException
    ):  # a runtime that cannot parse the type cannot hold it
        return True
    try:
        condition = err.getCondition()
    except Exception:  # no JVM or no error info to ask: fall back to the text
        condition = None
    if condition is not None and _REFUSAL_CONDITION.match(condition):
        return True
    try:
        text = str(err)
    except Exception:
        return False
    return bool(_REFUSAL_TEXT.search(text))


def type_accepted(spark, type_text: str) -> bool:
    """True when this runtime accepts the type ``type_text`` (``GEOMETRY(27700)``); False when it refuses it.

    Any other error is re-raised: a lost connection or a permission error is not a refusal.
    """
    try:
        spark.sql(f"SELECT typeof(CAST(NULL AS {type_text})) AS t").collect()
        return True
    except _refusal_classes() as err:
        if _is_refusal(err):
            return False
        raise


class RuntimeCaps:
    def __init__(self, spark):
        self._spark = spark
        self._geometry: Dict[int, bool] = {}
        self._geography: Dict[int, bool] = {}
        self.spark_version = str(spark.version)

    def _probe(self, cache: Dict[int, bool], kind: str, srid: int) -> bool:
        srid = int(srid)
        if srid not in cache:
            cache[srid] = type_accepted(self._spark, f"{kind}({srid})")
        return cache[srid]

    def geometry_ok(self, srid: int) -> bool:
        return self._probe(self._geometry, "GEOMETRY", srid)

    def geography_ok(self, srid: int) -> bool:
        return self._probe(self._geography, "GEOGRAPHY", srid)


_SESSION_CAPS: Dict[int, RuntimeCaps] = {}


def caps_for(spark) -> RuntimeCaps:
    """The capabilities of ``spark``'s runtime, probed once per SRID for the session's life."""
    hit = _SESSION_CAPS.get(id(spark))
    if hit is None or hit._spark is not spark:
        hit = RuntimeCaps(spark)
        _SESSION_CAPS[id(spark)] = hit
    return hit
