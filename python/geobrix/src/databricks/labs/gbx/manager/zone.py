"""The session time zone a SQL function is created under, for a row that fixes it (the L0 key ``session_zone``).

Spark keeps the SQL config of the session that creates a SQL function and reads a cast inside the function with it. A
function that casts a TIMESTAMP argument to a TIMESTAMP_NTZ would read the wall clock in whatever zone the session held
at creation. A row that wants one rule in every session says ``session_zone`` (``UTC``), and its function is created
with the zone set to that and the session's own zone put back after, in a ``finally``. Both changes are SQL
(``SET TIME ZONE``), so they work on Spark Connect.
"""

from __future__ import annotations

import contextlib
import threading
from typing import Iterator, Optional

from databricks.labs.gbx.uc.sqlbody import ZONE_RESTORE as RESTORE
from databricks.labs.gbx.uc.sqlbody import set_zone_statement as set_statement

ZONE_KEY = "spark.sql.session.timeZone"
# re-entrant: a `creating` nested in the same thread finds the zone already set and changes nothing
_LOCK = threading.RLock()


def zone_of(fn) -> Optional[str]:
    """The zone the session function of ``fn`` is created under (its L0 ``session_zone``), or None."""
    return (fn.levels.get("L0") or {}).get("session_zone")


@contextlib.contextmanager
def creating(spark, fn) -> Iterator[None]:
    """Hold the session's time zone at the row's ``session_zone`` while the body runs; no change for a row without one.

    The change is session-wide for the moment of the CREATE, so ``register`` creates such a row after the others, one at
    a time (see ``manager.register``).
    """
    zone = zone_of(fn)
    if zone is None:
        yield
        return
    with _LOCK:
        before = spark.conf.get(ZONE_KEY, None)
        if before == zone:
            yield
            return
        spark.sql(set_statement(zone))
        try:
            yield
        finally:
            # a session that does not report its zone goes back to its default
            spark.sql(RESTORE if before is None else set_statement(before))
