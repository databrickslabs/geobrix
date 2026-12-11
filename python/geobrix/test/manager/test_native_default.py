"""The native-mode default table (`levels.NATIVE_PREFERENCE`): a level measured faster in a native session becomes that
session's default, never a wkb session's, and never for a function whose geometry input it cannot take."""

import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.manager import capabilities as caps_mod
from databricks.labs.gbx.manager import levels

MAN = manifest.load()
F = MAN.functions


def _caps(**kw):
    base = dict(connect=False, serverless=False, jar=caps_mod.JarIdentity("0.6.1", "x"), jar_reason="", gdal_reason="", sql_functions=True)
    base.update(kw)
    return caps_mod.Capabilities(**base)


def test_every_native_default_meets_the_input_contract_and_names_a_level_the_function_has():
    for name, order in levels.NATIVE_PREFERENCE.items():
        fn = F[name]
        for level in order:
            assert level in fn.levels, (name, level)
            assert levels.native_default_gap(fn, level) is None, (name, level)
        assert order[-1] == "L3", name  # the Python level is the last resort


def test_a_level_that_takes_a_geometry_alone_is_no_default_for_a_function_that_takes_one(monkeypatch):
    fn = F["gbx_st_crs"]  # a geometry input, a SQL kernel
    monkeypatch.setitem(levels.NATIVE_PREFERENCE, "gbx_st_crs", ("L0", "L3"))
    assert levels.native_default_gap(fn, "L0") == levels.NATIVE_DEFAULT_CONTRACT_REASON
    # listed, and the contract refuses it by itself: the table cannot put a GEOMETRY-only level first
    assert levels.native_default(fn, "L0", "native") is False
    fn_jvm = F["gbx_bng_polyfill"]  # a geometry input, a JVM form
    monkeypatch.setitem(levels.NATIVE_PREFERENCE, "gbx_bng_polyfill", ("L1", "L3"))
    assert levels.select(fn_jvm, _caps(), geometry="native").level == "L3"
    assert levels.select(fn_jvm, _caps(), geometry="wkb").level == "L1"


def test_a_listed_kernel_is_the_default_of_a_native_session_only(monkeypatch):
    fn = F["gbx_h3_cell_bbox"]  # a cell id in, a struct out: the contract has nothing to refuse
    assert levels.select(fn, _caps(), geometry="native").level == "L3"
    monkeypatch.setitem(levels.NATIVE_PREFERENCE, "gbx_h3_cell_bbox", ("L0", "L3"))
    assert levels.select(fn, _caps(), geometry="native").level == "L0"
    assert levels.select(fn, _caps(), geometry="wkb").level == "L3"
    assert levels.order(fn) == levels.order(fn, "wkb") != ("L0", "L3")
    # where SQL functions cannot be created the next level serves it, and says why
    got = levels.select(fn, _caps(sql_functions=False), geometry="native")
    assert got.level == "L3" and got.reasons


def test_a_listed_jvm_form_with_no_geometry_input_is_the_default_of_a_native_session(monkeypatch):
    fn = F["gbx_custom_centroid"]  # a cell id and a grid in, a geometry out: the native JVM form wraps the result
    assert levels.native_default_gap(fn, "L1") is None
    monkeypatch.setitem(levels.NATIVE_PREFERENCE, "gbx_custom_centroid", ("L1", "L3"))
    assert levels.select(fn, _caps(), geometry="native").level == "L1"
    assert levels.select(fn, _caps(jar=None, jar_reason="no JAR"), geometry="native").level == "L3"


@pytest.mark.parametrize("name", sorted(levels.NATIVE_PREFERENCE))
def test_a_native_default_is_measured_and_a_wkb_session_keeps_its_row(name):
    fn = F[name]
    assert levels.order(fn, "wkb") == levels.order(fn)
