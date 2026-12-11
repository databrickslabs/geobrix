"""The native-mode default table (`levels.NATIVE_PREFERENCE`): a level measured faster in a native session becomes that
session's default, never a wkb session's, and never for a function whose geometry input it cannot take.
"""

import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.manager import capabilities as caps_mod
from databricks.labs.gbx.manager import levels

MAN = manifest.load()
F = MAN.functions


def _caps(**kw):
    base = dict(
        connect=False,
        serverless=False,
        jar=caps_mod.JarIdentity("0.6.1", "x"),
        jar_reason="",
        gdal_reason="",
        sql_functions=True,
    )
    base.update(kw)
    return caps_mod.Capabilities(**base)


def test_every_native_default_meets_the_input_contract_and_names_a_level_the_function_has():
    for name, order in levels.NATIVE_PREFERENCE.items():
        fn = F[name]
        for level in order:
            assert level in fn.levels, (name, level)
            assert levels.native_default_gap(fn, level) is None, (name, level)
        assert order[-1] == "L3", name  # the Python level is the last resort


def test_a_level_that_takes_a_geometry_alone_is_no_default_for_a_function_that_takes_one(
    monkeypatch,
):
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
    fn = F[
        "gbx_h3_cell_bbox"
    ]  # a cell id in, a struct out: the contract has nothing to refuse
    assert levels.NATIVE_PREFERENCE["gbx_h3_cell_bbox"] == ("L0", "L3")
    assert levels.select(fn, _caps(), geometry="native").level == "L0"
    assert levels.select(fn, _caps(), geometry="wkb").level == "L3"
    assert levels.order(fn) == levels.order(fn, "wkb") != ("L0", "L3")
    # where SQL functions cannot be created the next level serves it, and says why
    got = levels.select(fn, _caps(sql_functions=False), geometry="native")
    assert got.level == "L3" and got.reasons
    # not listed: the function takes its row
    monkeypatch.delitem(levels.NATIVE_PREFERENCE, "gbx_h3_cell_bbox")
    assert levels.select(fn, _caps(), geometry="native").level == "L3"


def test_a_listed_jvm_form_with_no_geometry_input_is_the_default_of_a_native_session(
    monkeypatch,
):
    fn = F[
        "gbx_custom_centroid"
    ]  # a cell id and a grid in, a geometry out: the native JVM form wraps the result
    assert levels.native_default_gap(fn, "L1") is None
    assert levels.select(fn, _caps(), geometry="native").level == "L1"
    monkeypatch.delitem(levels.NATIVE_PREFERENCE, "gbx_custom_centroid")
    assert levels.select(fn, _caps(), geometry="native").level == "L3"
    monkeypatch.setitem(levels.NATIVE_PREFERENCE, "gbx_custom_centroid", ("L1", "L3"))
    assert (
        levels.select(fn, _caps(jar=None, jar_reason="no JAR"), geometry="native").level
        == "L3"
    )


@pytest.mark.parametrize("name", sorted(levels.NATIVE_PREFERENCE))
def test_a_native_default_is_measured_and_a_wkb_session_keeps_its_row(name):
    fn = F[name]
    assert levels.order(fn, "wkb") == levels.order(fn)


def _register_names(
    monkeypatch, caps, supported, names=("gbx_h3_cell_bbox",), mode="native"
):
    """`manager._register_names` with the install stubbed: the level each name gets, and the `need_jvm` the probe was asked with."""
    from databricks.labs.gbx import manager

    asked, installed = [], {}
    monkeypatch.setattr(
        caps_mod, "detect", lambda spark, need_jvm: asked.append(need_jvm) or caps
    )
    monkeypatch.setattr(caps_mod, "forget", lambda spark: None)
    monkeypatch.setattr(caps_mod, "sql_functions_supported", lambda spark: supported)
    monkeypatch.setattr(
        manager,
        "_install_one",
        lambda spark, c, fn, choice, forced: installed.update(
            {fn.sql_name: (choice.level, c.sql_functions)}
        )
        or (choice, []),
    )
    monkeypatch.setattr(
        manager,
        "_api",
        type(
            "A",
            (),
            {
                "mark_registered": staticmethod(lambda *a: None),
                "chosen": staticmethod(lambda s: {}),
            },
        ),
    )
    monkeypatch.setattr(manager.messages, "say_grouped", lambda spark, lines: "")
    manager._register_names(
        object(), MAN, list(names), mode, list(names), {}, {}, None, None
    )
    return asked, installed


def test_a_native_kernel_default_asks_for_the_sql_function_probe_and_is_taken_on_serverless(
    monkeypatch,
):
    """A session reports SQL functions only when asked: the default must ask, and Serverless (which reports none) is probed."""
    monkeypatch.setitem(levels.NATIVE_PREFERENCE, "gbx_h3_cell_bbox", ("L0", "L3"))
    asked, installed = _register_names(
        monkeypatch,
        _caps(serverless=True, connect=True, jar=None, sql_functions=False),
        supported=True,
    )
    assert asked == [True]  # the probe the kernel needs
    assert installed["gbx_h3_cell_bbox"] == ("L0", True)
    # a Serverless session whose probe fails keeps the Python level
    _, installed = _register_names(
        monkeypatch,
        _caps(serverless=True, connect=True, jar=None, sql_functions=False),
        supported=False,
    )
    assert installed["gbx_h3_cell_bbox"][0] == "L3"


def test_a_wkb_registration_does_not_probe_for_a_native_default(monkeypatch):
    monkeypatch.setitem(levels.NATIVE_PREFERENCE, "gbx_h3_cell_bbox", ("L0", "L3"))
    asked, installed = _register_names(
        monkeypatch, _caps(sql_functions=True), supported=True, mode="wkb"
    )
    assert asked == [False] and installed["gbx_h3_cell_bbox"][0] == "L3"
