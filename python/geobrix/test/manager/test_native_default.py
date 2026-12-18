"""The native-mode default table (`levels.NATIVE_PREFERENCE`): a level measured faster in a native session becomes that
session's default, never a wkb session's, and never for a function whose geometry input it cannot take.
"""

import dataclasses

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


# The functions the 2026-12-11 decision made native defaults: a geometry parameter is a GEOMETRY in a native session.
KERNELS_WITH_GEOMETRY = ["gbx_st_crs", "gbx_st_setcrs", "gbx_st_makevalid"]
JVM_WITH_GEOMETRY = [
    "gbx_bng_pointascell",
    "gbx_bng_polyfill",
    "gbx_bng_geomkring",
    "gbx_bng_geomkloop",
    "gbx_bng_tessellate",
    "gbx_bng_cellunion",
    "gbx_bng_cellintersection",
    "gbx_custom_pointascell",
    "gbx_custom_polyfill",
    "gbx_custom_geomkring",
    "gbx_custom_geomkloop",
    "gbx_st_transformcrs",
]


def test_every_native_default_meets_the_input_contract_and_names_a_level_the_function_has():
    for name, order in levels.NATIVE_PREFERENCE.items():
        fn = F[name]
        for level in order:
            assert level in fn.levels, (name, level)
            assert levels.native_default_gap(fn, level) is None, (name, level)
        assert order[-1] == "L3", name  # the Python level is the last resort


def test_the_native_default_table_lists_the_measured_functions_and_no_other():
    assert {n for n, o in levels.NATIVE_PREFERENCE.items() if o[0] == "L0"} == set(
        KERNELS_WITH_GEOMETRY + ["gbx_h3_cell_bbox"]
    )
    assert {n for n, o in levels.NATIVE_PREFERENCE.items() if o[0] == "L1"} == set(
        JVM_WITH_GEOMETRY + ["gbx_custom_centroid", "gbx_rst_boundingbox"]
    )
    for name in KERNELS_WITH_GEOMETRY + JVM_WITH_GEOMETRY:
        assert F[name].takes_geometry or any(p.geometry_fields for p in F[name].params)


def test_a_native_default_takes_a_geometry_when_the_level_has_a_native_form():
    """The contract: the level types each geometry parameter GEOMETRY. It holds where the row has a native form, and a table or
    aggregate function has none, so none of those is a default."""
    for name in KERNELS_WITH_GEOMETRY:
        assert levels.native_default_gap(F[name], "L0") is None
    for name in JVM_WITH_GEOMETRY:
        assert levels.native_default_gap(F[name], "L1") is None
    # a function that has no native form has no default there, however it is listed
    for name in ("gbx_bng_tessellateexplode", "gbx_st_triangulate"):
        assert levels.native_default_gap(F[name], "L1") == levels.NATIVE_JVM_OUT_REASON
    # a kernel marked for wkb mode only is no native level
    kernel = dataclasses.replace(
        F["gbx_st_crs"],
        levels={
            **F["gbx_st_crs"].levels,
            "L0": {**F["gbx_st_crs"].levels["L0"], "modes": ["wkb"]},
        },
    )
    assert levels.native_default_gap(kernel, "L0") == levels.l0_mode_skip(
        kernel, "native"
    )
    # the Python level is always allowed
    assert levels.native_default_gap(F["gbx_st_crs"], "L3") is None


def test_a_geometry_parameter_that_is_an_array_is_no_native_default():
    fn = F["gbx_st_crs"]
    arr = dataclasses.replace(fn.params[0], session=("ARRAY<BINARY>", "ARRAY<STRING>"))
    assert arr.is_geometry
    odd = dataclasses.replace(fn, params=(arr,) + tuple(fn.params[1:]))
    assert levels.native_default_gap(odd, "L0") == levels.NATIVE_DEFAULT_ARRAY_REASON


@pytest.mark.parametrize("name", KERNELS_WITH_GEOMETRY)
def test_a_listed_kernel_that_takes_a_geometry_is_the_native_default_with_and_without_the_jar(
    name,
):
    fn = F[name]
    assert levels.select(fn, _caps(), geometry="native").level == "L0"
    assert (
        levels.select(fn, _caps(jar=None, jar_reason="no JAR"), geometry="native").level
        == "L0"
    )
    # wkb mode is its row: the Python level (the kernel serves native mode only)
    assert levels.select(fn, _caps(), geometry="wkb").level == "L3"
    # where SQL functions cannot be created, the Python level serves it and says why
    got = levels.select(fn, _caps(sql_functions=False), geometry="native")
    assert got.level == "L3" and got.reasons


@pytest.mark.parametrize("name", JVM_WITH_GEOMETRY)
def test_a_listed_jvm_form_that_takes_a_geometry_is_the_native_default_only_with_the_jar(
    name,
):
    fn = F[name]
    assert levels.select(fn, _caps(), geometry="native").level == "L1"
    assert levels.select(fn, _caps(), geometry="wkb").level == "L1"  # the wkb row
    nojar = levels.select(fn, _caps(jar=None, jar_reason="no JAR"), geometry="native")
    assert nojar.level == "L3" and "no JAR" in nojar.reasons[0]
    connect = levels.select(
        fn, _caps(connect=True, jar=None, jar_reason="Spark Connect"), geometry="native"
    )
    assert connect.level == "L3"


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


def _wkb_row(fn):
    """The order a wkb session takes for ``fn``, written out from the wkb tables alone (never `NATIVE_PREFERENCE`)."""
    return (
        levels.PREFERENCE.get(fn.sql_name)
        or levels.FAMILY_PREFERENCE.get(fn.family)
        or tuple(lv for lv in ("L1", "L3") if lv in fn.levels)
    )


def _wkb_pick(fn, caps):
    try:
        got = levels.select(fn, caps, geometry="wkb")
    except levels.NoLevelAvailable as e:
        return ("none", e.reasons)
    return (got.level, got.variant, got.reasons)


def test_the_wkb_order_of_every_row_is_its_wkb_table_and_never_a_native_default():
    for name, fn in F.items():
        assert levels.order(fn, "wkb") == _wkb_row(fn), name
        assert levels.order(fn) == _wkb_row(fn), name  # the default mode is wkb
    # a native session is told apart only by the rows the native table lists
    differs = {n for n, fn in F.items() if levels.order(fn, "native") != _wkb_row(fn)}
    assert differs and differs <= set(levels.NATIVE_PREFERENCE)


@pytest.mark.parametrize(
    "caps",
    [_caps(), _caps(jar=None, jar_reason="no JAR"), _caps(sql_functions=False)],
    ids=["jar", "no-jar", "no-sql-functions"],
)
def test_a_wkb_session_selects_the_same_level_with_the_native_table_emptied(
    caps, monkeypatch
):
    with_table = {n: _wkb_pick(fn, caps) for n, fn in F.items()}
    monkeypatch.setattr(levels, "NATIVE_PREFERENCE", {})
    assert {n: _wkb_pick(fn, caps) for n, fn in F.items()} == with_table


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


def test_the_native_kernels_that_take_a_geometry_are_taken_on_serverless_and_fall_back_where_sql_functions_fail(
    monkeypatch,
):
    names = tuple(KERNELS_WITH_GEOMETRY)
    serverless = _caps(serverless=True, connect=True, jar=None, sql_functions=False)
    asked, installed = _register_names(monkeypatch, serverless, True, names=names)
    assert asked == [True]
    assert {n: installed[n] for n in names} == {n: ("L0", True) for n in names}
    _, installed = _register_names(monkeypatch, serverless, False, names=names)
    assert {installed[n][0] for n in names} == {"L3"}
    # a wkb registration leaves them at the Python level
    _, installed = _register_names(
        monkeypatch, _caps(sql_functions=True), True, names=names, mode="wkb"
    )
    assert {installed[n][0] for n in names} == {"L3"}


def test_a_jvm_default_on_compute_without_the_jar_falls_back_and_the_note_names_the_reason(
    monkeypatch,
):
    """The registrar's line for a function whose native default is the JVM form on compute that has none: the reason, and the level used."""
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.manager import l3

    fn = F["gbx_bng_polyfill"]
    nojar = _caps(jar=None, jar_reason="no GeoBrix JAR on this compute")
    choice = levels.select(fn, nojar, geometry="native")
    monkeypatch.setattr(l3, "register_l3", lambda *a, **k: None)
    monkeypatch.setattr(l3, "l3_variant", lambda fn: ("-", None))
    lines = []
    got = manager._install(object(), fn, choice, nojar, False, lines)
    assert got.level == "L3"
    assert lines == [
        (
            "gbx_bng_polyfill",
            "geobrix: JVM level unavailable: no GeoBrix JAR on this compute; using the Python level",
        )
    ]
