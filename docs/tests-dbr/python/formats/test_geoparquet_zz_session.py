"""GeoParquet end to end on Databricks: what a dropped Spark Connect session raises (must-cover item 17).

The file sorts last and its tests carry both ``smoke`` and ``slow``: a smoke run (DBR 17.3, Serverless environment 5)
takes it, a full run (``-m "not slow"``) does not, and on Serverless environment 6 it runs on its own
(``--path formats/test_geoparquet_zz_session.py``). It stops a session it made with ``newSession()``, which a classic
session cannot do without ending the run, so it skips there.
"""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
from _helpers import condition_of, first_line, is_connect  # noqa: E402

from databricks.labs.gbx.geoparquet import gbx_geoparquet_evaluate  # noqa: E402

pytestmark = [pytest.mark.smoke, pytest.mark.slow]


def test_a_dropped_connect_session_is_a_transport_error(gpq, rec):
    """What a stopped Connect session raises, and whether the evaluator's own classification calls it a transport
    error (so it is raised, never turned into a "Spark alone" finding)."""
    if not is_connect(gpq.spark):
        pytest.skip("a classic session cannot be stopped without ending this run")
    from databricks.labs.gbx.geoparquet._evaluate import _is_transport_error

    try:
        other = gpq.spark.newSession()
    except Exception as e:  # a client with no newSession: the record says so
        rec("i17_dropped_session", {"newSession": f"{type(e).__name__}: {first_line(e)}"}, ok=False)
        pytest.skip("this Connect client cannot make a second session")
    other.stop()
    try:
        other.sql("SELECT 1").collect()
    except Exception as e:
        rec("i17_dropped_session", {"class": type(e).__name__, "module": type(e).__module__, "condition": condition_of(e),
                                    "line": first_line(e), "transport": _is_transport_error(e)}, ok=_is_transport_error(e))  # fmt: skip
    else:
        rec("i17_dropped_session", "no error on a stopped session", ok=False)
    try:  # the evaluator on the dropped session: it must raise, not return a verdict
        gbx_geoparquet_evaluate(other, f"{gpq.fixtures}/b_geom_epsg_27700.parquet").collect()
    except Exception as e:
        rec("i17_dropped_session_evaluate", {"class": type(e).__name__, "line": first_line(e)})
    else:
        rec("i17_dropped_session_evaluate", "returned findings from a stopped session", ok=False)
        pytest.fail("the evaluator returned findings from a stopped session")
    assert gpq.spark.sql("SELECT 1").first()[0] == 1  # the test session is still alive
