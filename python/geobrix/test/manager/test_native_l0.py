"""The native-mode SQL kernels (L0) of five functions: the manifest keys that mark them, the level selection, the text of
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
    "gbx_st_transformcrs",
    "gbx_st_makevalid",
    "gbx_h3_cell_bbox",
)
# the kernels that route the arguments they do not serve to the row's Python level
ROUTING = NAMES[1:]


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
def test_each_function_has_a_native_only_sql_kernel_and_no_uc_sql_body(name):
    fn = MAN.functions[name]
    assert levels.l0_modes(fn) == ("native",)
    # Unity Catalog is native already: the row's UC form is what it was (a stub, or the handler), never this body
    assert "sql" not in fn.levels.get("L4", {}), name
    assert sqlbody.l4_source(fn) is None


@pytest.mark.parametrize("name", NAMES)
def test_no_native_kernel_is_a_default_level(name):
    """L0 goes into PREFERENCE only after the A/B measurement (Task 8): until then no order names it."""
    fn = MAN.functions[name]
    assert "L0" not in levels.PREFERENCE.get(name, ())
    assert "L0" not in levels.order(fn)
    assert "L0" not in levels.FAMILY_PREFERENCE.get(fn.family, ())
    for mode in ("wkb", "native"):
        got = levels.select(fn, _caps(), geometry=mode)
        assert got.level != "L0", (name, mode)


@pytest.mark.parametrize("name", NAMES)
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


@pytest.mark.parametrize("name", NAMES)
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


def test_a_mode_change_registers_a_native_kernel_name_again():
    """`gbx_h3_cell_bbox` takes no geometry and returns none, but its kernel exists in native mode only: a session that
    changes mode must register it again, as it does the names the mode changes."""
    from databricks.labs.gbx import manager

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
    mode, names = manager._switch_mode(spark, "native", MAN, ["gbx_rst_width"])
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
    assert manifest.LEVEL_KEYS["L0"] == {"sql", "sql_helpers", "modes"}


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
    assert "{" not in ddl.split(" RETURN ", 1)[1].replace("{1,9}", ""), (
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


def test_the_crs_kernel_calls_no_python():
    fn = MAN.functions["gbx_st_crs"]
    assert not sqlwrap.routes_to_l3(fn)
    assert "gbx__l3" not in _kernel("gbx_st_crs")


def test_the_built_ins_each_kernel_calls():
    """What each kernel needs from the product (the functions OSS Spark 4.2 lacks are judged on a workspace)."""
    calls = {
        "gbx_st_crs": {"st_srid"},
        "gbx_st_setcrs": {"st_setsrid", "st_asbinary"},
        "gbx_st_transformcrs": {"st_transform", "st_srid", "st_asbinary"},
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


def test_transformcrs_sends_a_geometry_with_z_or_m_a_source_crs_or_no_srid_to_python():
    """The partial-Z and no-SRID refusals, and the dropping of M, live in the Python level: each of these must reach it (the
    kernel's served condition lists them: a source CRS, no SRID, a WKB that is not plain X and Y), and the condition is the
    same in the WHEN and the NULLing IF."""
    text = _kernel("gbx_st_transformcrs")
    for cond in (
        "source_crs IS NULL AND st_srid(geom) > 0",
        "st_asbinary(geom)",  # the dimension class of the WKB, read once to say: X and Y only
    ):
        assert text.count(cond) >= 2, cond


def test_the_esri_only_codes_the_kernels_spell_cover_the_proj_database_and_name_no_epsg_code():
    """`gbx__srid_is_esri` is a pattern over the digits of the ESRI codes that are no EPSG code: the union of PROJ 9.5 (host venv)
    and PROJ 9.9 (the container), because a newer PROJ adds ESRI codes and the runtimes carry different ones. This environment's
    PROJ must have no ESRI-only code the pattern misses (`gbx_st_crs` would write `EPSG:<n>` where Python writes `ESRI:<n>`),
    and the pattern must list no EPSG code (that would write `ESRI:` for a real EPSG CRS). A PROJ that adds codes fails the
    first half: regenerate the pattern as the union."""
    helper = next(
        h
        for h in MAN.functions["gbx_st_crs"].levels["L0"]["sql_helpers"]
        if h["name"] == "gbx__srid_is_esri"
    )
    pattern = re.fullmatch(r"CAST\(n AS STRING\) RLIKE '(.*)'", helper["sql"]).group(1)
    rx = re.compile(pattern)
    esri = {int(c) for c in gcrs._esri_codes()}
    epsg = {int(c) for c in gcrs._epsg_codes()}
    missed = [n for n in sorted(esri - epsg) if not rx.match(str(n))]
    wrong = [n for n in sorted(epsg) if rx.match(str(n))]
    assert not missed, ("ESRI-only codes the pattern misses", missed[:10])
    assert not wrong, ("EPSG codes the pattern lists", wrong[:10])
    # nothing outside the registry shape: no 7-digit code, no code that starts with 0
    assert not rx.match("0") and not rx.match("1000000") and not rx.match("054008")


def test_the_helpers_two_functions_share_are_spelled_the_same():
    """A helper that two rows carry is one definition (the manifest gate says so; this pins the three that are shared)."""
    seen = {}
    for name in NAMES:
        for h in MAN.functions[name].levels["L0"].get("sql_helpers", ()):
            seen.setdefault(h["name"], []).append((name, h["sql"]))
    shared = {k: v for k, v in seen.items() if len(v) > 1}
    assert set(shared) == {"gbx__srid_is_esri", "gbx__crs_epsg", "gbx__wkb_class"}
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
        assert len(sqlbody.inlined(body, helpers)) <= 4 * source, name
