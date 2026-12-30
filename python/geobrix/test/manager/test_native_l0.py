"""The native-mode SQL kernels (L0) of four functions: the manifest keys that mark them, the level selection, the text of
each kernel, and that none is a default.

Runs on the host venv (no GEOMETRY type needed): what the kernels do on a session is `test/spatial_types/test_native_l0.py`
(crs and setcrs, on PySpark 4.2) and `docs/tests-dbr/` (the three that call a built-in OSS Spark lacks).
"""

import copy
import json
import re

import pytest

from databricks.labs.gbx import _api, manifest
from databricks.labs.gbx.core import crs as gcrs
from databricks.labs.gbx.manager import capabilities as caps_mod
from databricks.labs.gbx.manager import levels, sqlwrap
from databricks.labs.gbx.uc import sqlbody

MAN = manifest.load()
NAMES = (
    "gbx_st_crs",
    "gbx_st_setcrs",
    "gbx_st_makevalid",
    "gbx_h3_cell_bbox",
)
# the kernels that need a native GEOMETRY (the built-ins take one): native mode only. `gbx_h3_cell_bbox` takes a cell id and
# returns a struct of doubles, so its kernel serves both modes
NATIVE_ONLY = NAMES[:3]
BOTH_MODES = ("gbx_h3_cell_bbox",)
# the kernels that route the arguments they do not serve to the row's Python level (every one now)
ROUTING = NAMES


def _caps(**kw):
    base = dict(
        connect=False,
        serverless=False,
        jar=None,
        jar_reason="no geobrix JAR on classpath",
        gdal_reason="",
        sql_functions=True,
    )
    base.update(kw)
    return caps_mod.Capabilities(**base)


@pytest.mark.parametrize("name", NAMES)
def test_each_function_has_a_sql_kernel_and_no_uc_sql_body(name):
    fn = MAN.functions[name]
    assert levels.l0_modes(fn) == (
        ("wkb", "native") if name in BOTH_MODES else ("native",)
    )
    # Unity Catalog is native already: the row's UC form is what it was (a stub, or the handler), never this body
    assert "sql" not in fn.levels.get("L4", {}), name
    assert sqlbody.l4_source(fn) is None


@pytest.mark.parametrize("name", NATIVE_ONLY)
def test_a_native_kernel_that_takes_a_geometry_is_the_native_default_and_no_wkb_level(
    name,
):
    """The three kernels that take a GEOMETRY are 2x to 3.7x faster than the Python level (NK, DBR 19 and Serverless): they are the
    default of a native session, where a geometry parameter is a GEOMETRY, and no level of a wkb session (the table never lists them
    for it and the family order has none).
    """
    fn = MAN.functions[name]
    assert "L0" not in levels.PREFERENCE.get(name, ())
    assert levels.NATIVE_PREFERENCE[name] == ("L0", "L3")
    assert "L0" not in levels.order(fn)
    assert "L0" not in levels.order(fn, "wkb")
    assert "L0" not in levels.FAMILY_PREFERENCE.get(fn.family, ())
    assert levels.native_default_gap(fn, "L0") is None
    assert levels.native_default(fn, "L0", "native") and not levels.native_default(
        fn, "L0", "wkb"
    )
    assert levels.select(fn, _caps(), geometry="native").level == "L0"
    assert levels.select(fn, _caps(), geometry="wkb").level != "L0", name


@pytest.mark.parametrize("name", NATIVE_ONLY)
def test_a_native_kernel_is_a_level_of_a_native_session_only(name):
    """`prefer="L0"` (not forced) takes the kernel in native mode and falls back, saying why, in wkb mode."""
    fn = MAN.functions[name]
    assert levels.select(fn, _caps(), prefer="L0", geometry="native").level == "L0"
    wkb = levels.select(fn, _caps(), prefer="L0", geometry="wkb")
    assert wkb.level != "L0"
    assert levels.NATIVE_L0_ONLY_REASON in " ".join(wkb.reasons)
    # a session that cannot create SQL functions has no kernel, in either mode
    for mode in ("wkb", "native"):
        assert (
            levels.select(
                fn, _caps(sql_functions=False), prefer="L0", geometry=mode
            ).level
            != "L0"
        )


def test_the_cell_box_kernel_is_a_level_of_both_modes_and_forceable_in_each():
    """It takes a cell id and returns doubles: nothing in it needs a native GEOMETRY."""
    fn = MAN.functions["gbx_h3_cell_bbox"]
    for mode in ("wkb", "native"):
        assert levels.l0_mode_skip(fn, mode) is None
        assert levels.select(fn, _caps(), prefer="L0", geometry=mode).level == "L0"
    # the default of a native session only (2.9x to 3.6x and 1.75x to 1.87x on DBR 19, 1.3x to 3.4x on Serverless): it takes a
    # cell id, so it takes every input the Python level takes, and a wkb session keeps its row
    assert levels.select(fn, _caps(), geometry="native").level == "L0"
    assert levels.select(fn, _caps(), geometry="wkb").level != "L0"
    assert levels.native_default_gap(fn, "L0") is None
    # the same kernel text in both (no geometry parameter or result to retype)
    assert sqlwrap.sql_kernel(fn) == sqlwrap.sql_kernel(fn, native=True)


def test_a_kernel_without_modes_serves_both_modes():
    """The kernels of 0.6.0 (quadbin, BNG) name no mode: nothing about them changed."""
    for name in ("gbx_quadbin_distance", "gbx_bng_eastnorthasbng"):
        fn = MAN.functions[name]
        assert levels.l0_modes(fn) == ("wkb", "native")
        assert levels.l0_mode_skip(fn, "wkb") is None
        assert levels.l0_mode_skip(fn, "native") is None
        assert levels.select(fn, _caps(), geometry="wkb").level == "L0"
        assert levels.select(fn, _caps(), geometry="native").level == "L0"
    assert levels.l0_modes(MAN.functions["gbx_bng_kring"]) == ()  # no kernel


@pytest.mark.parametrize("name", NATIVE_ONLY)
def test_a_forced_native_kernel_in_a_wkb_session_is_refused_with_the_reason(name):
    """A forced level that cannot serve is an error, not a silent fall back (the A/B must never time the wrong level)."""
    from databricks.labs.gbx import manager

    class Spark:  # a session that has never seen a mode: wkb; no statement may reach it
        def sql(self, text):  # pragma: no cover - the refusal comes first
            raise AssertionError(text)

    with pytest.raises(RuntimeError, match="forced L0 failed.*wkb mode"):
        manager._install(
            Spark(),
            MAN.functions[name],
            levels.Choice("L0", "-", ()),
            _caps(),
            forced=True,
            lines=[],
        )


def test_a_mode_change_registers_a_native_only_kernel_name_again():
    """A kernel that serves native mode only may belong to a function that takes and returns no geometry; a session that
    changes mode must register such a name again, as it does the names the mode changes. (No row is like that today: the
    row below is the cell box with its kernel marked native only.)"""
    from databricks.labs.gbx import manager

    raw = copy.deepcopy(_load_raw())
    _row(raw, "gbx_h3_cell_bbox")["levels"]["L0"]["modes"] = ["native"]
    man = manifest.parse(raw)

    class Spark:
        pass

    spark = Spark()
    _api.mark_registered(
        spark,
        ["gbx_h3_cell_bbox", "gbx_bng_kring"],
        {
            "gbx_h3_cell_bbox": levels.Choice("L3", "c0", ()),
            "gbx_bng_kring": levels.Choice("L3", "c0", ()),
        },
    )
    mode, names = manager._switch_mode(spark, "native", man, ["gbx_rst_width"])
    assert mode == "native"
    assert "gbx_h3_cell_bbox" in names and "gbx_bng_kring" not in names


# ------------------------------------------------------------------------------------------------ the manifest keys


def _row(raw, name):
    return next(r for r in raw["functions"] if r["sql_name"] == name)


def _load_raw():
    from pathlib import Path

    root = Path(manifest.__file__).parent / "functions.json"
    return json.loads(root.read_text())


@pytest.mark.parametrize(
    "modes", [[], ["gpu"], ["native", "native"], "native", ["wkb", "native", "uc"]]
)
def test_modes_must_list_each_known_mode_once(modes):
    raw = copy.deepcopy(_load_raw())
    _row(raw, "gbx_st_crs")["levels"]["L0"]["modes"] = modes
    with pytest.raises(ValueError, match="gbx_st_crs L0: modes"):
        manifest.parse(raw)


def test_a_kernel_that_calls_the_python_level_needs_one_and_is_not_a_uc_body():
    raw = copy.deepcopy(_load_raw())
    row = _row(raw, "gbx_st_setcrs")
    row["levels"]["L4"] = {"sql": "L0"}
    with pytest.raises(ValueError, match="Unity Catalog has no function"):
        manifest.parse(raw)
    raw = copy.deepcopy(_load_raw())
    del _row(raw, "gbx_st_setcrs")["levels"]["L3"]
    with pytest.raises(ValueError, match=r"\{l3\} calls the row's Python level"):
        manifest.parse(raw)


def test_the_l0_keys_are_the_documented_ones():
    assert manifest.LEVEL_KEYS["L0"] == {"sql", "sql_helpers", "modes", "session_zone"}


# ----------------------------------------------------------------------------------------------- the kernel text


def _kernel(name):
    return sqlwrap.sql_kernel(MAN.functions[name], native=True)


@pytest.mark.parametrize("name", NAMES)
def test_a_native_kernel_declares_geometry_parameters_and_result(name):
    fn = MAN.functions[name]
    ddl = _kernel(name)
    head = ddl.split(" RETURN ", 1)[0]
    for p in fn.params:
        want = "GEOMETRY(ANY)" if p.is_geometry else None
        if want:
            assert f"{p.name} GEOMETRY(ANY)" in head
    if fn.returns_geometry:
        assert "RETURNS GEOMETRY(ANY)" in head
    else:
        assert "GEOMETRY(ANY) RETURN" not in head.split("RETURNS", 1)[1]
    assert "{" not in re.sub(r"\{\d+,\d+\}", "", ddl.split(" RETURN ", 1)[1]), (
        "a placeholder is left in the kernel: " + ddl[:200]
    )


@pytest.mark.parametrize("name", ROUTING)
def test_a_routing_kernel_names_its_python_level_and_nulls_the_argument_it_does_not_serve(
    name,
):
    """Spark runs the Python function of a CASE branch on every row, so the call is given NULL for the row the built-in
    serves: `IF(<served>, NULL, <argument>)` as an argument."""
    fn = MAN.functions[name]
    assert sqlwrap.routes_to_l3(fn)
    private = sqlwrap.l3_private(fn)
    assert private == "gbx__l3_" + name[len("gbx_") :]
    ddl = _kernel(name)
    nulled = fn.params[
        0
    ].name  # the first parameter: the one whose NULL makes the Python function return at once
    assert f"{private}(IF(" in ddl and f", NULL, {nulled}" in ddl
    # the same private name the JVM dispatch wrapper uses for the light function: one convention
    from databricks.labs.gbx.manager import jvm

    assert jvm._priv(fn, "L3") == private


def test_the_crs_kernel_serves_the_epsg_range_and_routes_every_other_srid_to_python():
    """SRID 0 or less is NULL and 1 to 32767 is `EPSG:<n>` in SQL (but for the ESRI-only codes of that range); a code above
    the range is `ESRI:<n>` or `EPSG:<n>` by the PROJ database at run time, in the Python level.
    """
    text = _kernel("gbx_st_crs")
    assert "st_srid(geom) <= 0 THEN NULL" in text
    assert "concat('EPSG:', st_srid(geom))" in text
    assert "gbx__l3_st_crs(IF(" in text
    assert "ESRI" not in text.replace(
        "gbx__srid_is_epsg", ""
    ), "no ESRI label is spelled in SQL"


def test_the_built_ins_each_kernel_calls():
    """What each kernel needs from the product (the functions OSS Spark 4.2 lacks are judged on a workspace)."""
    calls = {
        "gbx_st_crs": {"st_srid"},
        "gbx_st_setcrs": {"st_setsrid", "st_asbinary"},
        "gbx_st_makevalid": {"st_makevalid"},
        "gbx_h3_cell_bbox": {
            "h3_centeraswkb",
            "h3_boundaryaswkb",
            "st_geomfromwkb",
            "st_envelope",
            "st_xmin",
            "st_ymin",
            "st_xmax",
            "st_ymax",
        },
    }
    for name, want in calls.items():
        text = _kernel(name)
        got = set(re.findall(r"\b((?:st|h3)_[a-z0-9_]+)\(", text))
        assert want <= got, (name, want - got)
        assert not {g for g in got if g.startswith("gbx_")}


def test_transformcrs_has_no_sql_kernel_because_the_built_in_ignores_the_area_of_use():
    """The built-in `st_transform` does not apply the target CRS's area of use: a Databricks run showed it returning
    coordinates for POINT (150 -80) to EPSG:27700, where the Python level answers NULL. A level that answers differently is
    wrong, so the function has no L0 (and a table of target boxes would drift). Its JVM form keeps its own served test.
    """
    fn = MAN.functions["gbx_st_transformcrs"]
    assert "L0" not in fn.levels
    assert levels.l0_modes(fn) == ()
    chosen = levels.select(fn, _caps(), prefer="L0", geometry="native")
    assert chosen.level != "L0"
    # the JVM form's served test is about the target CRS alone (the JVM transforms Z and M as the Python level does) and carries the
    # helpers it calls
    jvm = fn.levels["L1"]
    assert {h["name"] for h in jvm["native_helpers"]} == {
        "gbx__srid_is_epsg",
        "gbx__crs_epsg",
    }
    assert jvm["native_serves"] == "{q}gbx__crs_epsg(target_crs) IS NOT NULL"


def test_the_epsg_range_pattern_has_every_epsg_code_of_the_range_and_no_esri_only_code():
    """`gbx__srid_is_epsg` is a pattern over the digits of 1 to 32767 less the ESRI-only codes PROJ lists in that range (34
    of them: ESRI has codes as low as 2181). This environment's PROJ must agree: every EPSG code of the range matches, no
    ESRI-only code of it does. Nothing above the range matches (the Python level labels those). Newer PROJ versions add
    ESRI codes from 37000 up, which the range never reaches."""
    helper = next(
        h
        for h in MAN.functions["gbx_st_crs"].levels["L0"]["sql_helpers"]
        if h["name"] == "gbx__srid_is_epsg"
    )
    pattern = re.fullmatch(r"CAST\(n AS STRING\) RLIKE '(.*)'", helper["sql"]).group(1)
    rx = re.compile(pattern)
    esri = {int(c) for c in gcrs._esri_codes()}
    epsg = {int(c) for c in gcrs._epsg_codes()}
    in_range = range(1, 32768)
    missed = [
        n for n in in_range if n in epsg and n not in esri and not rx.match(str(n))
    ]
    wrong = [n for n in in_range if n in esri and n not in epsg and rx.match(str(n))]
    assert not missed, ("EPSG codes the pattern misses", missed[:10])
    assert not wrong, ("ESRI-only codes the pattern lists", wrong[:10])
    assert len([n for n in in_range if n in esri and n not in epsg]) >= 34
    assert not any(
        rx.match(str(n)) for n in (0, 32768, 37000, 54008, 102100, 900913, 1000000)
    )
    assert not rx.match(
        "04326"
    )  # a leading zero is no SRID (the kernel casts the digits first)


def test_the_helpers_two_functions_share_are_spelled_the_same():
    """A helper that two rows carry is one definition (the manifest gate says so; this pins the two that are shared)."""
    seen = {}
    for name in NAMES:
        for h in MAN.functions[name].levels["L0"].get("sql_helpers", ()):
            seen.setdefault(h["name"], []).append((name, h["sql"]))
    shared = {k: v for k, v in seen.items() if len(v) > 1}
    assert set(shared) == {"gbx__srid_is_epsg", "gbx__wkb_class"}
    # the cell box spells its four reads of the geometry out: a helper read four times would bind it in a lambda, which
    # Photon and the optimizer's constant folding both pass over, and common subexpression elimination serves the copies
    assert "sql_helpers" not in MAN.functions["gbx_h3_cell_bbox"].levels["L0"]
    for k, v in shared.items():
        assert len({sql for _, sql in v}) == 1, k


def test_the_kernels_stay_within_four_times_their_text_when_inlined():
    for name in NAMES:
        fn = MAN.functions[name]
        body, helpers = sqlbody.l0_source(fn)
        source = len(body) + sum(len(h["sql"]) for h in helpers)
        inlined = sqlbody.inlined(body, helpers)
        assert len(inlined) <= 4 * source, name
        # a lambda is not folded by the optimizer and not run by Photon: a served test reads each argument once
        assert "transform(array(" not in inlined, name
