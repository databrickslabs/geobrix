"""The ``geometry=`` mode of ``register`` and what it changes at registration, on a session stub (no native types).

The native types themselves are covered by ``test/native`` (``gbx:test:pyrx --native``, PySpark 4.2). Here: the mode is
kept per session, a bad value and ``target="uc"`` refuse with a Fix, the JVM level is skipped for a geometry input in
native mode, a SQL wrapper never types a geometry in native mode, and a mode switch registers again the names it changes.
"""

import pytest

import databricks.labs.gbx as gbx
from databricks.labs.gbx import _api, manager, manifest
from databricks.labs.gbx.manager import capabilities, l3, levels

from .connect_stub import ConnectStub

MAN = manifest.load()


def _caps(jar=True):
    return capabilities.Capabilities(
        connect=False,
        serverless=False,
        jar=capabilities.JarIdentity("0.6.1", "sha") if jar else None,
        jar_reason="" if jar else "no JAR",
        gdal_reason="",
        sql_functions=True,
    )


def test_the_default_mode_is_wkb_and_is_kept_per_session():
    a, b = ConnectStub(), ConnectStub()
    assert _api.geometry_mode(a) == "wkb"
    _api.set_geometry_mode(a, "native")
    assert _api.geometry_mode(a) == "native"
    assert _api.geometry_mode(b) == "wkb"


def test_a_session_that_cannot_be_weakly_referenced_keeps_its_mode():
    class Slotted:
        __slots__ = ()

    s = Slotted()
    _api.set_geometry_mode(s, "native")
    assert _api.geometry_mode(s) == "native"
    assert _api.geometry_mode(Slotted()) == "wkb"


@pytest.mark.parametrize("bad", ["geojson", "NATIVE", "", 1])
def test_an_unknown_mode_is_refused_with_a_fix(bad):
    with pytest.raises(ValueError, match=r"Fix: pass geometry=") as err:
        manager.register(ConnectStub(), only=["gbx_st_crs"], geometry=bad)
    assert "wkb" in str(err.value) and "native" in str(err.value)
    with pytest.raises(ValueError, match="Fix:"):
        _api.set_geometry_mode(ConnectStub(), bad)


@pytest.mark.parametrize("mode", ["wkb", "native"])
def test_geometry_with_target_uc_is_refused_with_a_fix(mode):
    for call in (
        lambda: manager.register(ConnectStub(), target="uc", geometry=mode),
        lambda: gbx.register(ConnectStub(), "uc", geometry=mode),
    ):
        with pytest.raises(ValueError) as err:
            call()
        text = str(err.value)
        assert "native GEOMETRY" in text
        assert text.rstrip().rsplit(". ", 1)[-1].startswith("Fix: "), text


def test_a_native_session_skips_the_jvm_level_for_a_geometry_input():
    fn = MAN.functions["gbx_bng_polyfill"]  # a geometry input, JVM first
    assert fn.takes_geometry and levels.order(fn)[0] == "L1"
    assert levels.select(fn, _caps()).level == "L1"
    assert levels.select(fn, _caps(), geometry="wkb").level == "L1"
    choice = levels.select(fn, _caps(), geometry="native")
    assert choice.level == "L3"
    assert any(levels.NATIVE_JVM_REASON in r for r in choice.reasons)


def test_a_forced_level_ignores_the_mode():
    fn = MAN.functions["gbx_bng_polyfill"]
    assert levels.select(fn, _caps(), ("L1", "-"), geometry="native").level == "L1"


def test_native_mode_leaves_the_jvm_level_of_a_function_without_a_geometry_input():
    fn = MAN.functions["gbx_bng_cellarea"]
    assert not fn.takes_geometry and levels.order(fn)[0] == "L1"
    assert levels.select(fn, _caps(), geometry="native").level == "L1"


def test_the_geometry_inputs_of_the_manifest_are_found():
    names = {n for n, f in MAN.functions.items() if f.takes_geometry}
    # every one the survey listed, whatever its SQL signature spells (BINARY|STRING, an array of them, GEOMETRY)
    for expected in (
        "gbx_st_makevalid",
        "gbx_st_split",
        "gbx_bng_polyfill",
        "gbx_h3_geomkring",
        "gbx_rst_clip",
        "gbx_rst_sample",
        "gbx_rst_fromfile",
        "gbx_rst_viewshed",
        "gbx_rst_rasterize",
        "gbx_st_triangulate",
        "gbx_st_subdivide",
        "gbx_st_asmvt",
    ):
        assert expected in names, expected
    assert "gbx_bng_cellarea" not in names and "gbx_rst_width" not in names
    assert len(names) >= 50


def test_native_mode_registers_no_sql_wrapper_over_a_geometry_input(monkeypatch):
    """A wrapper declares a geometry as BINARY, which refuses a native value; the light UDF itself takes every form."""
    fn = MAN.functions[
        "gbx_rst_viewshed"
    ]  # its FILE-reference wrapper types the observer
    wrappers, engine_c0 = [], []
    monkeypatch.setattr(capabilities, "_sql_functions", lambda spark: True)
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.jvm._create_wrapper",
        lambda spark, fn_, ddl: wrappers.append(ddl),
    )
    monkeypatch.setattr(
        l3,
        "register_engine_c0",
        lambda spark, fn_, name, file_ref=False: engine_c0.append((name, file_ref)),
    )
    monkeypatch.setattr(
        "databricks.labs.gbx.ds.file_gbx.file_ref_sql", lambda tile, spark=None: "NULL"
    )

    wkb_session = ConnectStub()
    l3.register_l3_engine(wkb_session, fn)
    assert wrappers and "observer_geom BINARY" in wrappers[0]
    assert engine_c0 == [("gbx__l3f_rst_viewshed", True)]

    wrappers.clear()
    engine_c0.clear()
    native_session = ConnectStub()
    _api.set_geometry_mode(native_session, "native")
    assert l3.untyped_geometry(native_session, fn)
    assert l3.register_l3_engine(native_session, fn) == "engine-c0"
    assert wrappers == []
    assert engine_c0 == [("gbx_rst_viewshed", False)]


def test_a_function_without_a_geometry_input_keeps_its_wrapper_in_native_mode():
    s = ConnectStub()
    _api.set_geometry_mode(s, "native")
    assert not l3.untyped_geometry(s, MAN.functions["gbx_rst_width"])


def test_mode_switch_registers_again_the_names_the_mode_changes(monkeypatch):
    stub = ConnectStub()
    installed = []
    real = manager._install

    def spy(spark, fn, choice, caps, forced, lines):
        installed.append((fn.sql_name, _api.geometry_mode(spark)))
        return real(spark, fn, choice, caps, forced, lines)

    monkeypatch.setattr(manager, "_install", spy)
    names = ["gbx_st_makevalid", "gbx_st_crs", "gbx_bng_eastnorthasbng"]
    manager.register(stub, only=names)
    assert sorted(installed) == sorted((n, "wkb") for n in names)
    installed.clear()

    manager.register(stub, only=["gbx_st_makevalid"], geometry="native")
    assert _api.geometry_mode(stub) == "native"
    # the geometry name that was not asked for comes again, in the new mode; the one with no geometry does not
    assert sorted(installed) == [
        ("gbx_st_crs", "native"),
        ("gbx_st_makevalid", "native"),
    ]
    installed.clear()

    # the same mode again changes nothing else
    manager.register(stub, only=["gbx_st_makevalid"], geometry="native")
    assert installed == [("gbx_st_makevalid", "native")]
    installed.clear()

    # a first call of the Python API registers in the session's mode
    _api.ensure(stub, "gbx_st_wrapx")
    assert installed == [("gbx_st_wrapx", "native")]
    installed.clear()

    manager.register(stub, only=["gbx_st_crs"], geometry="wkb")
    assert sorted(installed) == [
        ("gbx_st_crs", "wkb"),
        ("gbx_st_makevalid", "wkb"),
        ("gbx_st_wrapx", "wkb"),
    ]


def test_register_family_passes_the_mode_on():
    stub = ConnectStub()
    manager.register_family(stub, ("gbx_st_crs",), geometry="native")
    assert _api.geometry_mode(stub) == "native"
