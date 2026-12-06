"""What this runtime accepts, measured by probe queries and cached per session (Decision 11).

``GEOMETRY(n)`` / ``GEOGRAPHY(n)`` acceptance changes per runtime (DBR 19 adds GEOGRAPHY 4269 and 4267), so it is
asked, never predicted from ``spark.version``: ``SELECT typeof(CAST(NULL AS GEOMETRY(n)))`` fails at analysis when
the runtime refuses ``n``, so ANSI mode cannot turn it into a NULL. Only an invalid-SRID / invalid-CRS error means
"refused", and only a ParseException means "no such type" (``geo_types_ok``); any other error (a lost connection) propagates, so a transient failure never stamps SRID 0. A refusal is an
``IllegalArgumentException`` (condition ``ST_INVALID_SRID_VALUE``, ``INVALID_CRS_VALUE`` on DBR 17.3), classic and
Connect alike; ``GEOGRAPHY(n)`` takes 4326 only on DBR 18 and 17.3, and 4326, 4269 and 4267 on DBR 19 and Serverless.
Spark Connect safe.
"""

import re
import weakref
from dataclasses import dataclass
from typing import Dict, Optional, Protocol


class Caps(Protocol):
    spark_version: str

    def geometry_ok(self, srid: int) -> bool: ...

    def geography_ok(self, srid: int) -> bool: ...

    def geo_types_ok(self) -> bool: ...


@dataclass
class StaticCaps:
    """Fixed capabilities, for tests: ``geometry=None`` accepts every SRID; SRID 0 is always accepted."""

    geometry: Optional[frozenset] = None
    geography: frozenset = frozenset({4326})
    spark_version: str = "test"
    geo_types: bool = True  # False: a runtime with no GEOMETRY / GEOGRAPHY type at all

    def geo_types_ok(self) -> bool:
        return self.geo_types

    def geometry_ok(self, srid: int) -> bool:
        return int(srid) == 0 or self.geometry is None or int(srid) in self.geometry

    def geography_ok(self, srid: int) -> bool:
        return int(srid) in self.geography


DBR18_CAPS = StaticCaps(geography=frozenset({4326}), spark_version="4.1.0")
DBR19_CAPS = StaticCaps(geography=frozenset({4326, 4269, 4267}), spark_version="4.2.0")


# The condition of a refused SRID or CRS: ST_INVALID_SRID_VALUE (SQLSTATE 22023) on DBR 18, 19 and Serverless; DBR 17.3
# names the CRS one INVALID_CRS_VALUE (no ST_ prefix). A sub-condition (``.SOMETHING``) is the same refusal.
_REFUSAL_CONDITION = re.compile(r"^(ST_)?INVALID_(SRID|CRS)_VALUE(\.\w+)?$")
_REFUSAL_TEXT = re.compile(
    r"\[(ST_)?INVALID_(SRID|CRS)_VALUE(\.\w+)?\]|Invalid or unsupported SRID"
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
    """True when ``err`` says the runtime refuses the SRID or CRS (an invalid-SRID / invalid-CRS condition)."""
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


# The three answers of a probe: the type is accepted; the type exists but this SRID is refused; no such type.
ACCEPTED, REFUSED, NO_TYPE = "accepted", "refused", "no_type"


def probe_type(spark, type_text: str) -> str:
    """``ACCEPTED``, ``REFUSED`` (an invalid SRID or CRS) or ``NO_TYPE`` (the SQL does not parse: no GEOMETRY /
    GEOGRAPHY type on this runtime). Any other error is re-raised: a lost connection or a permission error is not a
    refusal.
    """
    from pyspark.errors import ParseException

    try:
        spark.sql(f"SELECT typeof(CAST(NULL AS {type_text})) AS t").collect()
        return ACCEPTED
    except _refusal_classes() as err:
        if isinstance(err, ParseException):
            return NO_TYPE
        if _is_refusal(err):
            return REFUSED
        raise


def type_accepted(spark, type_text: str) -> bool:
    """True when this runtime accepts the type ``type_text`` (``GEOMETRY(27700)``); False when it refuses it."""
    return probe_type(spark, type_text) == ACCEPTED


class RuntimeCaps:
    """The probe results of one session. Built directly it holds the session; ``caps_for`` makes it hold the session
    weakly, so the per-session cache never keeps a session alive."""

    def __init__(self, spark):
        self._held = spark
        self._spark_ref = None
        self._geometry: Dict[int, str] = {}
        self._geography: Dict[int, str] = {}
        self._version: Optional[str] = None

    def _hold_weakly(self) -> "RuntimeCaps":
        self._spark_ref, self._held = weakref.ref(self._held), None
        return self

    @property
    def _spark(self):
        spark = self._held if self._spark_ref is None else self._spark_ref()
        if spark is None:
            raise RuntimeError("the Spark session of these capabilities is gone")
        return spark

    @property
    def spark_version(self) -> str:
        """Informational only; no capability decision reads it. Read on first use (an RPC on Spark Connect)."""
        if self._version is None:
            self._version = str(self._spark.version)
        return self._version

    def _probe(self, cache: Dict[int, str], kind: str, srid: int) -> str:
        srid = int(srid)
        if srid not in cache:
            cache[srid] = probe_type(self._spark, f"{kind}({srid})")
        return cache[srid]

    def geometry_ok(self, srid: int) -> bool:
        return self._probe(self._geometry, "GEOMETRY", srid) == ACCEPTED

    def geography_ok(self, srid: int) -> bool:
        return self._probe(self._geography, "GEOGRAPHY", srid) == ACCEPTED

    def geo_types_ok(self) -> bool:
        """True when this runtime has a GEOMETRY type at all (``GEOMETRY(4326)`` parses), however it treats an SRID.
        False means every SRID reads as refused for that reason; say so, not "this runtime refuses GEOMETRY(n)".
        """
        return self._probe(self._geometry, "GEOMETRY", 4326) != NO_TYPE


# Keyed by the session, weakly; the values hold the session weakly too, so neither keeps it alive.
_SESSION_CAPS: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()


def caps_for(spark) -> RuntimeCaps:
    """The capabilities of ``spark``'s runtime, probed once per SRID for the session's life."""
    hit = _SESSION_CAPS.get(spark)
    if hit is None:
        hit = RuntimeCaps(spark)._hold_weakly()
        _SESSION_CAPS[spark] = hit
    return hit
