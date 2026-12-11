"""The JVM level in native mode, as SQL text, on a session stub (no native types, no JAR).

The JVM returns EWKB bytes. A native session wraps each geometry result in ``st_geomfromewkb(<jvm expression>)`` (and sets the
SRID a ``fixed`` rule declares); an aggregate or a table function cannot sit under a SQL function, so it takes the Python
level. The text is checked here; the real ``st_geomfromewkb`` runs on Databricks (OSS PySpark 4.2 lacks it).
"""

import pytest

from databricks.labs.gbx import _native_out, manifest
from databricks.labs.gbx.manager import capabilities, jvm, levels, sqlwrap

MAN = manifest.load()


def _caps():
    return capabilities.Capabilities(
        connect=False,
        serverless=False,
        jar=capabilities.JarIdentity("0.6.1", "sha"),
        jar_reason="",
        gdal_reason="",
        sql_functions=True,
    )


def test_a_bare_geometry_is_wrapped_and_a_fixed_rule_sets_the_srid():
    plan = _native_out.plan_for(MAN.functions["gbx_bng_centroid"])
    sql = _native_out.geometry_sql("gbx__l1_bng_centroid({args})", plan, "BINARY")
    assert sql == "st_setsrid(st_geomfromewkb(gbx__l1_bng_centroid({args})), 27700)"
    # an `input` rule keeps the SRID the EWKB carries (a JVM function that writes one: none of the raster rows does)
    plan = _native_out.plan_for(MAN.functions["gbx_st_makevalid"])
    assert _native_out.geometry_sql("f(x)", plan, "BINARY") == "st_geomfromewkb(f(x))"


def test_a_struct_and_an_array_of_structs_wrap_only_their_geometry_fields():
    plan = _native_out.plan_for(MAN.functions["gbx_bng_cellunion"])
    row = MAN.functions["gbx_bng_cellunion"].returns_session
    sql = _native_out.geometry_sql("f(a, b)", plan, row)
    assert sql.startswith(
        "transform(array(f(a, b)), gbx_r -> IF(gbx_r IS NULL, NULL, named_struct("
    )
    assert "'cellid', gbx_r.cellid, 'core', gbx_r.core" in sql
    assert (
        "'chip', st_setsrid(st_geomfromewkb(gbx_r.chip), 27700)" in sql
        and sql.endswith(")[0]")
    )
    plan = _native_out.plan_for(MAN.functions["gbx_quadbin_tessellate"])
    row = MAN.functions["gbx_quadbin_tessellate"].returns_session
    sql = _native_out.geometry_sql("f(g)", plan, row)
    assert sql.startswith(
        "transform(f(g), gbx_e -> IF(gbx_e IS NULL, NULL, named_struct("
    )
    assert (
        "'cell', gbx_e.cell, 'geom', st_setsrid(st_geomfromewkb(gbx_e.geom), 4326)"
        in sql
    )


def test_the_declared_return_type_is_geometry_in_native_text():
    f = MAN.functions
    assert _native_out.sql_return_type(f["gbx_bng_centroid"], True) == "GEOMETRY(ANY)"
    assert (
        _native_out.sql_return_type(f["gbx_bng_cellunion"], True)
        == "struct<cellid:string,core:boolean,chip:geometry(any)>"
    )
    assert (
        _native_out.sql_return_type(f["gbx_quadbin_tessellate"], True)
        == "array<struct<cell:bigint,geom:geometry(any)>>"
    )
    # a function with no geometry, and one that states its format, keep their type
    assert _native_out.sql_return_type(f["gbx_bng_cellarea"], True) == "DOUBLE"
    assert _native_out.sql_return_type(f["gbx_bng_aswkb"], True) == "BINARY"
    assert _native_out.sql_return_type(f["gbx_bng_aswkt"], True) == "STRING"


def test_the_virtual_tile_dispatch_wraps_the_jvm_branch_and_declares_the_geometry():
    # no raster row takes this branch in native mode today (see the levels test below); a tile function whose JVM level
    # returns EWKB bytes with a fixed SRID would
    import dataclasses

    fn = dataclasses.replace(
        MAN.functions["gbx_rst_boundingbox"], geometry_srid="fixed:4326"
    )
    plan = _native_out.plan_for(fn)
    ddl = jvm.dispatch_ddl(
        fn, "gbx__l1_rst_boundingbox", "gbx__l3_rst_boundingbox", plan
    )
    assert "RETURNS GEOMETRY(ANY)" in ddl
    assert "st_setsrid(st_geomfromewkb(gbx__l1_rst_boundingbox(" in ddl
    assert (
        "gbx__l3_rst_boundingbox(" in ddl
    )  # the light branch is the registered, native UDF
    wkb = jvm.dispatch_ddl(fn, "gbx__l1_rst_boundingbox", "gbx__l3_rst_boundingbox")
    assert (
        "st_geomfromewkb" not in wkb and "RETURNS BINARY" in wkb
    )  # wkb mode: as before


def test_the_result_wrapper_calls_the_private_function_with_every_parameter():
    fn = MAN.functions["gbx_quadbin_cellunion"]
    plan = _native_out.plan_for(fn)
    expr = _native_out.geometry_sql("gbx__l1_quadbin_cellunion({args})", plan, "BINARY")
    ddl = sqlwrap.result_wrapper(fn, expr, _native_out.sql_return_type(fn, True))
    assert ddl.startswith("CREATE OR REPLACE TEMPORARY FUNCTION gbx_quadbin_cellunion(")
    assert (
        "RETURNS GEOMETRY(ANY) RETURN st_setsrid(st_geomfromewkb(gbx__l1_quadbin_cellunion(cells)), 4326)"
        in ddl
    )


@pytest.mark.parametrize(
    "name,level",
    [
        ("gbx_bng_centroid", "L1"),  # a scalar: wrapped
        (
            "gbx_rst_boundingbox",
            "L1",
        ),  # the JVM form that writes the raster's SRID: 1.10x, 1.26x and 1.35x the Python level (NK, DBR 19)
        (
            "gbx_bng_cellunion",
            "L1",
        ),  # a chip that is a struct with a GEOMETRY field: the JVM form, 2.9x to 3.9x the Python level (NK, DBR 19)
        (
            "gbx_custom_centroid",
            "L1",
        ),  # the SRID is the grid argument's: the JVM form that sets it, 8x to 33x the Python level (NK, DBR 19)
        ("gbx_st_legacyaswkb", "L1"),  # the same, from the legacy struct: 4.3x to 17.9x
        (
            "gbx_bng_tessellateexplode",
            "L3",
        ),  # a table function (and it takes a geometry)
    ],
)
def test_native_mode_keeps_the_jvm_level_where_its_result_can_be_wrapped(name, level):
    fn = MAN.functions[name]
    assert levels.select(fn, _caps(), geometry="wkb").level == "L1"
    choice = levels.select(fn, _caps(), geometry="native")
    assert choice.level == level
    if level == "L3":
        assert any(
            levels.NATIVE_JVM_REASON in r
            or levels.NATIVE_JVM_OUT_REASON in r
            or levels.NATIVE_JVM_RASTER_REASON in r
            or levels.NATIVE_JVM_SRID_REASON in r
            or levels.NATIVE_JVM_CHIP_REASON in r
            for r in choice.reasons
        )


def test_an_aggregate_that_returns_a_geometry_takes_the_python_level_in_native_mode():
    import dataclasses

    # no geometry aggregate has a JVM companion today: the rule is for one that gets it
    fn = dataclasses.replace(MAN.functions["gbx_bng_cellunion"], kind="aggregate")
    assert levels.select(fn, _caps(), geometry="wkb").level == "L1"
    choice = levels.select(fn, _caps(), geometry="native")
    assert choice.level == "L3" and any(
        levels.NATIVE_JVM_OUT_REASON in r for r in choice.reasons
    )


def test_wkb_mode_text_is_what_it_was():
    for name in ("gbx_bng_centroid", "gbx_bng_cellunion", "gbx_rst_boundingbox"):
        fn = MAN.functions[name]
        assert _native_out.sql_return_type(fn) == sqlwrap.sql_type(fn.returns_session)


def test_a_raster_function_that_takes_the_input_srid_has_a_native_form_that_writes_it():
    """Keyed on the row (an `input` rule and a tile first parameter), not on the name. The JVM writes plain WKB for a raster, so a
    native session gets the raster's SRID from the JVM form of the row's native companion, which wraps the result: it is the
    default where the NK A/B measured it faster (`NATIVE_PREFERENCE`), and a row with the same shape that is not listed keeps the
    Python level."""
    import dataclasses

    fn = MAN.functions["gbx_rst_boundingbox"]
    assert fn.geometry_srid == "input" and fn.params[0].session[0] == "TILE"
    wkb = levels.select(fn, _caps(), geometry="wkb")
    assert wkb.level == "L1"
    choice = levels.select(fn, _caps(), geometry="native")
    assert choice.level == "L1" and not choice.reasons
    # a row of the same shape that no measurement lists takes the Python level, and says why
    other = dataclasses.replace(fn, sql_name="gbx_rst_somebox")
    assert levels.select(other, _caps(), geometry="native").level == "L3"
    assert "SRID" in levels.NATIVE_JVM_SRID_REASON
    # a forced level is the caller's call
    assert levels.select(fn, _caps(), ("L1", "-"), geometry="native").level == "L1"
    # another row with the same shape is held the same, whatever its name
    other = dataclasses.replace(fn, sql_name="gbx_rst_somebox")
    assert levels.native_jvm_skip(other) == levels.NATIVE_JVM_SRID_REASON
    # without a native companion the JVM writes no SRID and there is no form to force
    plain = dataclasses.replace(
        fn, levels={**fn.levels, "L1": {"companion": fn.levels["L1"]["companion"]}}
    )
    assert levels.native_jvm_form_gap(plain) == levels.NATIVE_JVM_RASTER_REASON
    assert levels.native_jvm_skip(plain) == levels.NATIVE_JVM_RASTER_REASON
    assert "raster's SRID" in levels.NATIVE_JVM_RASTER_REASON
    # a raster row that is not an `input` rule, and an `input` row with no tile, are not
    assert (
        levels.native_jvm_skip(dataclasses.replace(fn, geometry_srid="fixed:4326"))
        is None
    )
    assert levels.native_jvm_skip(MAN.functions["gbx_bng_centroid"]) is None
    assert (
        levels.native_jvm_skip(MAN.functions["gbx_rst_width"]) is None
    )  # no geometry result
