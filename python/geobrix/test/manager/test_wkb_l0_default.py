"""A name whose default level is the SQL kernel (L0) gets it when it is registered alone.

A full ``register(spark)`` probes whether the session creates SQL functions, because some name has a JVM row. A
registration of one name (the first use of a Python API function, or ``register_family``) used to skip that probe
for a name with no JVM row, so ``gbx_tiles_time_token`` and the other wkb names that default to L0 lost their kernel:
``select`` saw "SQL functions are unavailable" and went to the Python level, which then needed the same wrapper.
"""

import pytest

from databricks.labs.gbx import _api, manager
from databricks.labs.gbx.manager import capabilities, levels

TOKEN = "gbx_tiles_time_token"
# every name that a wkb session sends to the SQL kernel first
WKB_L0_DEFAULTS = sorted(
    n
    for n, order in levels.PREFERENCE.items()
    if order[0] == "L0" or ("L0" in order and "L1" not in order)
)


@pytest.fixture
def fresh(spark):
    s = spark.newSession()
    if not capabilities.sql_functions_supported(s):
        pytest.skip("this session creates no SQL functions")
    return s


def _level(choices, name):
    return choices[name].level


def test_the_list_of_wkb_l0_names_includes_the_token():
    assert TOKEN in WKB_L0_DEFAULTS


@pytest.mark.parametrize("name", WKB_L0_DEFAULTS)
def test_register_only_one_name_picks_the_sql_kernel(fresh, name):
    choices = manager.register(fresh, only=[name])
    assert _level(choices, name) == "L0", choices.get(name)
    assert fresh.catalog.functionExists(name)


def test_register_family_with_no_level_picks_the_sql_kernel(fresh):
    choices = manager.register_family(fresh, (TOKEN,))
    assert _level(choices, TOKEN) == "L0", choices.get(TOKEN)


def test_the_python_apis_first_use_registers_the_sql_kernel(fresh):
    _api.ensure(fresh, TOKEN)
    assert fresh.catalog.functionExists(TOKEN)
    row = fresh.sql(
        f"SELECT {TOKEN}(TIMESTAMP_NTZ'2026-06-01 12:05:00', 'PT1H') AS t"
    ).first()
    assert row["t"] == "20260601T12Z"


def test_a_session_that_creates_no_sql_functions_still_falls_back(fresh, monkeypatch):
    """The probe decides: where it says no, the kernel is skipped with its reason, as before."""
    monkeypatch.setattr(capabilities, "_sql_functions", lambda spark: False)
    choices = manager.register(fresh, only=[TOKEN])
    assert TOKEN not in choices or _level(choices, TOKEN) != "L0"


def test_quadbin_kring_falls_back_to_python_with_a_reason(fresh, monkeypatch, capsys):
    """Where SQL functions are unavailable the first call of a name that defaults to L0 lands on L3 and says why."""
    monkeypatch.setattr(capabilities, "_sql_functions", lambda spark: False)
    choices = manager.register(fresh, only=["gbx_quadbin_kring"])
    assert _level(choices, "gbx_quadbin_kring") == "L3"
    out = capsys.readouterr().out
    assert "gbx_quadbin_kring" in out and "SQL functions" in out, out


def test_the_first_use_runs_no_jvm_probe(fresh, monkeypatch):
    """The SQL-function probe is the session's own statements: neither the JAR identity nor the GDAL probe runs."""

    def boom(*_a, **_k):
        raise AssertionError(
            "a JVM probe ran on the first use of a name with no JVM row"
        )

    monkeypatch.setattr(capabilities, "_identity", boom)
    monkeypatch.setattr(capabilities, "_gdal", boom)
    capabilities.forget(fresh)
    choices = manager.register(fresh, only=["gbx_quadbin_kring"])
    assert _level(choices, "gbx_quadbin_kring") == "L0"


def test_a_serverless_session_runs_no_sql_probe(fresh, monkeypatch):
    """Serverless reports no SQL functions to the other levels and never runs the SQL probe for a name with no JVM row."""
    probed = []
    monkeypatch.setattr(capabilities, "is_connect", lambda spark: True)
    monkeypatch.setattr(capabilities, "is_serverless", lambda: True)
    monkeypatch.setattr(
        capabilities,
        "_sql_functions",
        lambda spark: probed.append(1) or True,
    )
    capabilities.forget(fresh)
    choices = manager.register(fresh, only=["gbx_quadbin_kring"])
    assert probed == []
    assert _level(choices, "gbx_quadbin_kring") != "L0"
