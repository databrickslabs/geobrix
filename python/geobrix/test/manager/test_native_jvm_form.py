"""The native JVM form: the JVM function behind a builder that takes every geometry form, in a ``geometry="native"`` session.

The JVM takes and returns bytes. A native session that runs the JVM level of a geometry function installs a builder under the SQL
name (``L1Installer.installNative``), not a SQL function: Spark refuses a SQL function inside a generator, and the canonical
``explode(gbx_bng_polyfill(g, 3))`` is one. The builder sees the types of its arguments at analysis: a GEOMETRY reaches the JVM as
``st_asewkb(<arg>)``, a BINARY or STRING as it is, and a geometry result is made with ``st_geomfromewkb`` (its SRID from the row's
``geometry_srid`` rule). The form is the native default of every scalar that has one (``levels.NATIVE_PREFERENCE``), where the JAR is
present; a function without the JAR takes the Python level. These tests read the spec the manager hands the installer, on a session
stub; the builder itself is tested in Scala (``NativeFormTest``), OSS PySpark 4.2 has neither ``st_asewkb`` nor ``st_geomfromewkb``,
and the live comparison with the Python level is ``docs/tests-dbr/python/native_jvm/test_native_jvm_forms.py`` (Databricks).
"""

import dataclasses
import json
import re
from types import SimpleNamespace

import pytest

from databricks.labs.gbx import _api, _native_out, manager, manifest
from databricks.labs.gbx.manager import capabilities, jvm, levels, sqlwrap

MAN = manifest.load()
F = MAN.functions

# the scalars that take a geometry
GEOMETRY_IN = [
    "gbx_bng_geomkloop",
    "gbx_bng_geomkring",
    "gbx_bng_pointascell",
    "gbx_bng_polyfill",
    "gbx_bng_tessellate",
    "gbx_custom_geomkloop",
    "gbx_custom_geomkring",
    "gbx_custom_pointascell",
    "gbx_custom_polyfill",
    "gbx_st_transformcrs",
]
# the scalars that return a geometry whose SRID the JVM does not write (a grid, a legacy geometry, a raster)
SRID_FROM_INPUT = ["gbx_custom_centroid", "gbx_rst_boundingbox"]
# the chip functions: a struct parameter with a GEOMETRY field, converted for the JVM
CHIP_FORMS = ["gbx_bng_cellintersection", "gbx_bng_cellunion"]
HAS_FORM = GEOMETRY_IN + SRID_FROM_INPUT + CHIP_FORMS
# the table functions: a SQL function cannot wrap one
NO_FORM = [
    "gbx_bng_geomkloopexplode",
    "gbx_bng_geomkringexplode",
    "gbx_bng_tessellateexplode",
    "gbx_custom_geomkloopexplode",
    "gbx_custom_geomkringexplode",
    "gbx_st_interpolateelevationbbox",
    "gbx_st_triangulate",
]


class _Conf:
    def __init__(self):
        self.values = {}

    def get(self, key, default=None):
        return self.values.get(key, default)

    def set(self, key, value):
        self.values[key] = value


class JvmStub:
    """A classic session that records the SQL it is given and the JVM functions the installer is asked for."""

    def __init__(self, mode="native"):
        self.sql_text, self.installs, self.generators, self.natives = [], [], [], []
        self.conf = _Conf()
        self._jsparkSession = object()
        installer = SimpleNamespace(
            acceptedArities=lambda fqn, lo, hi: ",".join(
                str(n) for n in range(lo, hi + 1)
            ),
            install=lambda js, name, fqn: self.installs.append((name, fqn)) or "ok",
            installGenerator=lambda js, name, fqn: self.generators.append((name, fqn))
            or "ok",
            installNative=lambda js, name, fqn, spec: self.natives.append(
                (name, fqn, json.loads(spec))
            )
            or "ok",
        )
        kernels = SimpleNamespace(L1Installer=installer)
        gbx = SimpleNamespace(kernels=kernels)
        self._jvm = SimpleNamespace(
            com=SimpleNamespace(
                databricks=SimpleNamespace(labs=SimpleNamespace(gbx=gbx))
            )
        )
        _api.set_geometry_mode(self, mode)

    def sql(self, text):
        self.sql_text.append(text)


@pytest.fixture(autouse=True)
def _no_light_side(monkeypatch):
    # the virtual-tile branch of a raster function registers the Python level under its private name; a stub registers none
    monkeypatch.setattr(
        jvm, "_install_light_side", lambda spark, fn: jvm._priv(fn, "L3")
    )


def _caps():
    return capabilities.Capabilities(
        connect=False,
        serverless=False,
        jar=capabilities.JarIdentity("0.6.1", "sha"),
        jar_reason="",
        gdal_reason="",
        sql_functions=True,
    )


def _ddl(name, mode="native"):
    stub = JvmStub(mode)
    why = jvm.install_l1(stub, F[name], _caps())
    assert why is None, why
    return stub, stub.sql_text


def _form(name):
    """``(stub, spec, template)`` of the native form the manager installs for ``name``: one builder under the SQL name, no SQL
    function, no private JVM function."""
    stub, sql = _ddl(name)
    assert sql == [] and stub.installs == [], (name, sql, stub.installs)
    ((installed, fqn, spec),) = stub.natives
    assert installed == name and fqn == F[name].levels["L1"]["companion"]
    return stub, spec, spec["template"]


# --------------------------------------------------------------------------------------------------- which names have a form


def test_the_names_with_a_native_jvm_form_are_the_scalars_that_take_or_need_a_geometry():
    """Derived from the manifest, so a new JVM-first geometry function that is listed in neither set fails here."""
    derived = {
        f.sql_name
        for f in F.values()
        if "L1" in f.levels
        and (f.takes_geometry or levels.native_jvm_skip(f) is not None)
    }
    assert derived == set(HAS_FORM) | set(NO_FORM)
    for name in HAS_FORM:
        assert F[name].kind == "scalar"
        assert levels.native_jvm_form_gap(F[name]) is None, name
    for name in NO_FORM:
        assert F[name].kind == "generator"
        assert levels.native_jvm_form_gap(F[name]) == levels.NATIVE_JVM_OUT_REASON


# the forms the NK A/B measured at least 1.2x faster: a native session takes them by default (a GEOMETRY in each geometry parameter)
MEASURED_DEFAULTS = HAS_FORM


@pytest.mark.parametrize("name", HAS_FORM + NO_FORM)
def test_a_native_session_chooses_the_jvm_level_by_default_where_it_was_measured_and_has_a_form(
    name,
):
    fn = F[name]
    assert levels.select(fn, _caps(), geometry="wkb").level == "L1"
    for prefer in (None, "L1"):
        choice = levels.select(fn, _caps(), prefer=prefer, geometry="native")
        if name in MEASURED_DEFAULTS:
            assert choice.level == "L1", (name, prefer)
        else:
            assert choice.level == "L3", (name, prefer)
            assert choice.reasons, name
    # a wkb session keeps its row
    assert levels.PREFERENCE.get(name, ("L1", "L3")) == ("L1", "L3")


def test_a_native_session_without_the_jar_takes_the_python_level_and_says_why():
    nojar = capabilities.Capabilities(
        connect=False,
        serverless=False,
        jar=None,
        jar_reason="no GeoBrix JAR on this compute",
        gdal_reason="",
        sql_functions=True,
    )
    for name in MEASURED_DEFAULTS:
        fn = F[name]
        choice = levels.select(fn, nojar, geometry="native")
        assert choice.level == "L3", name
        assert choice.reasons and "no GeoBrix JAR" in choice.reasons[0], name
        assert "JVM level unavailable" in choice.reasons[0], name


def test_every_native_form_of_a_scalar_is_a_measured_native_default():
    """A function with a native JVM form and a JVM level is listed in the native default table with L1 first, so the table and the
    forms cannot drift: a new form is a default only with a measurement (a row in the table), never by accident.
    """
    forms = {
        f.sql_name
        for f in F.values()
        if "L1" in f.levels
        and (f.takes_geometry or levels.native_jvm_skip(f) is not None)
        and levels.native_jvm_form_gap(f) is None
    }
    listed = {n for n, o in levels.NATIVE_PREFERENCE.items() if o[0] == "L1"}
    assert forms == listed


def test_the_measured_native_defaults_have_a_native_form():
    listed = sorted(n for n, o in levels.NATIVE_PREFERENCE.items() if o[0] == "L1")
    assert listed == sorted(MEASURED_DEFAULTS)
    for name in listed:
        assert levels.native_default_gap(F[name], "L1") is None
        assert levels.native_jvm_form_gap(F[name]) is None


def test_an_unlisted_function_with_a_geometry_input_keeps_the_python_level_in_a_native_session(
    monkeypatch,
):
    """The form exists for it, but it is no default until a measurement lists it: the Python level takes every form."""
    for name, reason in (
        ("gbx_bng_polyfill", levels.NATIVE_JVM_REASON),
        ("gbx_bng_cellunion", levels.NATIVE_JVM_CHIP_REASON),
    ):
        monkeypatch.delitem(levels.NATIVE_PREFERENCE, name)
        choice = levels.select(F[name], _caps(), geometry="native")
        assert choice.level == "L3" and any(reason in r for r in choice.reasons), name
        assert levels.select(F[name], _caps(), geometry="wkb").level == "L1"


def test_a_kernel_default_says_what_it_takes_and_a_jvm_form_says_nothing_because_it_takes_every_form():
    kernel = levels.native_default_note(F["gbx_st_crs"], "L0")
    assert kernel.startswith("geobrix: gbx_st_crs runs on a SQL expression")
    assert "a geometry argument must be a GEOMETRY" in kernel
    assert "st_geomfromwkb" in kernel and "st_geomfromtext" in kernel
    # the JVM form takes a GEOMETRY, BINARY or STRING, and a chip with a GEOMETRY or BINARY field: nothing to say
    for name in GEOMETRY_IN + CHIP_FORMS:
        assert levels.native_default_note(F[name], "L1") is None, name
    # no geometry in: nothing to say; the Python level takes every form: nothing to say
    assert levels.native_default_note(F["gbx_custom_centroid"], "L0") is None
    assert levels.native_default_note(F["gbx_bng_polyfill"], "L3") is None
    assert not hasattr(levels, "native_jvm_forced_note")


def test_the_reason_a_geometry_function_is_not_a_jvm_default_says_the_python_level_takes_every_form_too():
    reason = levels.NATIVE_JVM_REASON
    assert "Python level" in reason and "takes every geometry form" in reason
    assert "GEOMETRY alone" not in reason and "st_geomfromwkb" not in reason


def test_a_raster_function_that_cannot_have_the_form_says_why():
    plain = dataclasses.replace(
        F["gbx_rst_boundingbox"],
        levels={
            **F["gbx_rst_boundingbox"].levels,
            "L1": {"companion": F["gbx_rst_boundingbox"].levels["L1"]["companion"]},
        },
    )
    assert levels.native_jvm_form_gap(plain) == levels.NATIVE_JVM_RASTER_REASON
    stub = JvmStub()
    why = jvm.install_l1(stub, plain, _caps())
    assert why and levels.NATIVE_JVM_RASTER_REASON in why and not stub.installs


# --------------------------------------------------------------------------------------------------- the wrapper text


@pytest.mark.parametrize("name", GEOMETRY_IN)
def test_a_geometry_input_is_a_geometry_parameter_of_the_form_and_the_form_is_no_sql_function(
    name,
):
    fn = F[name]
    stub, spec, template = _form(name)
    assert [p["name"] for p in spec["params"]] == [p.name for p in fn.params]
    assert (spec["min"], spec["max"]) == (fn.min_args, fn.max_args)
    for p, item in zip(fn.params, spec["params"]):
        # the installer wraps a GEOMETRY argument for the JVM; a BINARY or STRING argument it passes as it is
        assert item["kind"] == ("geometry" if p.is_geometry else "plain"), p.name
        assert ("default" in item) == (p.default is not None), p.name
        if p.default is not None:
            assert item["default"].startswith(f"CAST({p.default} AS ")
    assert template.count("gbx__jvm(") >= 1
    assert "st_asewkb" not in template, "the installer wraps the argument, by its type"
    # the result: a geometry where the row returns one, the JVM function's own result where it does not
    plan = _native_out.plan_for(fn)
    assert ("st_geomfromewkb" in template) == (plan is not None), name
    if plan is not None:
        assert f" AS {_native_out.sql_return_type(fn, True)})" in template
    else:
        assert "CAST(" not in template
    # nothing but the builder is installed: not a temporary function, not a private JVM function
    assert stub.sql_text == [] and stub.installs == []


def test_the_text_of_each_shape():
    # a scalar that returns text: the JVM function as it is
    _, spec, template = _form("gbx_bng_pointascell")
    assert template == "gbx__jvm(geom, resolution)"
    # an optional argument keeps its default, and the grid struct goes on as it is
    _, spec, template = _form("gbx_custom_geomkring")
    assert template == "gbx__jvm(geom, grid, resolution, k, mode, coverage)"
    by_name = {p["name"]: p for p in spec["params"]}
    assert by_name["mode"]["default"] == "CAST('boundary-out' AS STRING)"
    assert by_name["grid"]["kind"] == "plain"
    # chips: the geometry field of each struct, with the fixed SRID
    _, spec, template = _form("gbx_bng_tessellate")
    assert (
        " THEN CAST(transform(gbx__jvm(geom, resolution, keep_core_geom), gbx_e -> "
        in template
    )
    assert (
        "AS array<struct<cellid:string,core:boolean,chip:geometry(any)>>) ELSE "
        in template
    )
    assert "'chip', st_setsrid(st_geomfromewkb(gbx_e.chip), 27700)" in template
    assert {p["name"]: p.get("default") for p in spec["params"]}[
        "keep_core_geom"
    ] == "CAST(false AS BOOLEAN)"


def test_transformcrs_takes_the_two_argument_form_when_source_crs_is_null():
    """The JVM function answers NULL for a NULL argument, so `source_crs` NULL must call the two-argument form."""
    _, spec, template = _form("gbx_st_transformcrs")
    inner = (
        "CASE WHEN source_crs IS NULL THEN "
        "st_geomfromewkb(gbx__jvm(geom, target_crs)) ELSE "
        "st_geomfromewkb(gbx__jvm(geom, target_crs, source_crs)) END"
    )
    assert inner in template
    assert spec["params"][2] == {
        "name": "source_crs",
        "kind": "plain",
        "default": "CAST(NULL AS STRING)",
    }
    assert (spec["min"], spec["max"]) == (2, 3)


def _wkb_view(served):
    """The `native_serves` text the form holds: the plain WKB of the geometry is read through `gbx__wkb`, which is the argument itself
    for a BINARY or STRING."""
    assert "st_asbinary(geom)" in served
    return served.replace("st_asbinary(geom)", "gbx__wkb(geom)")


def test_transformcrs_serves_only_the_targets_the_sql_kernel_serves_and_sends_the_rest_to_python():
    """A target with no integer SRID (WKT, a +proj string, a non-EPSG authority) or an ESRI-only or out-of-range code is the Python
    level's: it refuses a result with no SRID (with its Fix) or returns the ESRI code. The geometry is never tested: the JVM
    transforms Z and M as the Python level does (`test_parity_transformcrs_zm.py`), so a row of any dimension is the JVM's. The row
    declares the helpers of its served test itself (it has no SQL kernel: the built-in transform ignores the target's area of use).
    """
    from databricks.labs.gbx.uc import sqlbody

    fn = F["gbx_st_transformcrs"]
    serves = fn.levels["L1"]["native_serves"]
    assert serves == "{q}gbx__crs_epsg(target_crs) IS NOT NULL"
    assert "L0" not in fn.levels
    served = sqlbody.inlined(serves, fn.levels["L1"]["native_helpers"])
    assert "geom" not in served and "gbx__wkb" not in served, served
    _, _, template = _form("gbx_st_transformcrs")
    assert template.startswith(
        "CASE WHEN " + served + " THEN CAST(CASE WHEN source_crs IS NULL THEN "
    )
    assert template.endswith(
        f" END AS GEOMETRY(ANY)) ELSE gbx__l3_st_transformcrs(IF({served}, NULL, geom), target_crs, source_crs) END"
    ), template[-400:]
    # a row with no such condition has no routing
    assert "gbx__l3_" not in _form("gbx_bng_polyfill")[2]


def test_a_served_test_reads_the_wkb_of_a_geometry_parameter_only():
    fn = F["gbx_bng_tessellate"]
    assert (
        sqlwrap._served_sql(fn, "f(st_asbinary(geom)) = 0") == "f(gbx__wkb(geom)) = 0"
    )
    assert (
        sqlwrap._served_sql(fn, "f(st_asbinary( geom )) = 0") == "f(gbx__wkb(geom)) = 0"
    )
    with pytest.raises(ValueError, match="other than a geometry parameter"):
        sqlwrap._served_sql(fn, "f(st_asbinary(resolution)) = 0")


def test_tessellate_serves_only_two_dimensional_geometries_and_sends_the_rest_to_python():
    """The Python level keeps the Z or M of a chip where the JVM function writes plain 2D chips, so a form that served such a geometry
    would not be the Python level's. The row declares the dimension helper itself (it has no SQL kernel), spelled as the SQL kernels'.
    """
    from databricks.labs.gbx.uc import sqlbody

    fn = F["gbx_bng_tessellate"]
    spec = fn.levels["L1"]
    assert spec["native_serves"] == "{q}gbx__wkb_class(st_asbinary(geom)) = 0"
    kernel_helper = next(
        h
        for h in F["gbx_st_setcrs"].levels["L0"]["sql_helpers"]
        if h["name"] == "gbx__wkb_class"
    )
    (own,) = spec["native_helpers"]
    assert (own["name"], own["sql"], own["returns"]) == (
        kernel_helper["name"],
        kernel_helper["sql"],
        kernel_helper["returns"],
    ), "one definition of the dimension test"
    served = _wkb_view(sqlbody.inlined(spec["native_serves"], spec["native_helpers"]))
    _, _, template = _form("gbx_bng_tessellate")
    assert template.startswith("CASE WHEN " + served + " THEN CAST(transform(")
    assert template.endswith(
        f" ELSE gbx__l3_bng_tessellate(IF({served}, NULL, geom), resolution, keep_core_geom) END"
    ), template[-400:]


def test_a_form_that_reads_z_and_m_as_the_python_level_does_has_no_routing():
    """Cells, the legacy decode and the CRS transform agree with the Python level for every dimension (integration tests); only the
    tessellation's chips differ by dimension. Both rows still route: the tessellation by the dimension of the geometry, the CRS
    transform by the target CRS."""
    routed = sorted(
        f.sql_name for f in F.values() if "native_serves" in f.levels.get("L1", {})
    )
    assert routed == ["gbx_bng_tessellate", "gbx_st_transformcrs"]


def _bad_row(name, **changes):
    fn = F[name]
    return {
        **fn.levels,
        "L1": {**fn.levels["L1"], **changes},
    }


@pytest.mark.parametrize(
    "mutation,fragment",
    [
        (
            "a parameter the row does not have",
            "{q}gbx__crs_epsg(target_crz) IS NOT NULL",
        ),
        ("unbalanced brackets", "{q}gbx__crs_epsg(target_crs) IS NOT (NULL"),
        ("a helper nobody declares", "{q}gbx__nothing(target_crs) IS NOT NULL"),
        ("no comparison", "{q}gbx__crs_epsg(target_crs)"),
        ("empty", " "),
    ],
)
def test_the_manifest_refuses_a_native_serves_that_is_not_a_boolean_over_the_rows_parameters(
    mutation, fragment
):
    fn = F["gbx_st_transformcrs"]
    bad = manifest.native_serves_problems(
        "gbx_st_transformcrs",
        fn.params,
        _bad_row("gbx_st_transformcrs", native_serves=fragment),
    )
    assert bad, mutation
    assert (
        manifest.native_serves_problems("gbx_st_transformcrs", fn.params, fn.levels)
        == []
    )


def test_the_manifest_refuses_native_helpers_that_are_malformed_or_stand_alone():
    fn = F["gbx_bng_tessellate"]
    helper = fn.levels["L1"]["native_helpers"][0]
    assert (
        manifest.native_serves_problems("gbx_bng_tessellate", fn.params, fn.levels)
        == []
    )
    without = {k: v for k, v in fn.levels["L1"].items() if k != "native_serves"}
    assert manifest.native_serves_problems(
        "gbx_bng_tessellate", fn.params, {**fn.levels, "L1": without}
    ) == ["gbx_bng_tessellate L1: native_helpers without native_serves"]
    broken = {k: v for k, v in helper.items() if k != "returns"}
    assert manifest.native_serves_problems(
        "gbx_bng_tessellate",
        fn.params,
        _bad_row("gbx_bng_tessellate", native_helpers=[broken]),
    )
    renamed = dict(helper, name="Not_a_helper")
    assert manifest.native_serves_problems(
        "gbx_bng_tessellate",
        fn.params,
        _bad_row("gbx_bng_tessellate", native_helpers=[renamed]),
    )


def test_the_notes_say_how_to_ask_for_the_jvm_form():
    for text in (
        levels.NATIVE_JVM_REASON,
        levels.NATIVE_JVM_SRID_REASON,
        levels.NATIVE_JVM_CHIP_REASON,
    ):
        assert (
            "register_family(" in text
            and "level='L1'" in text
            and "geometry='native'" in text
        )


@pytest.mark.parametrize(
    "name",
    [
        "gbx_bng_geomkloop",
        "gbx_bng_geomkring",
        "gbx_bng_polyfill",
        "gbx_bng_tessellate",
        "gbx_bng_pointascell",
        "gbx_custom_geomkloop",
        "gbx_custom_geomkring",
        "gbx_custom_polyfill",
        "gbx_custom_pointascell",
    ],
)
def test_a_resolution_reaches_the_jvm_function_as_written_so_both_the_index_and_the_size_name_work(
    name,
):
    """The row declares `("INT", "STRING")`; the JVM function reads the digits of an index and a size name alike
    (`Coerce.bngResolution(.., digitStrings = true)`, `Custom_GridSpec.asResolution`), as the Python level does. The form has no
    declared parameter types, so the argument is passed as the caller wrote it: no cast to text, no narrowing to one of the two.
    """
    _, spec, template = _form(name)
    by_name = {p["name"]: p for p in spec["params"]}
    assert by_name["resolution"] == {"name": "resolution", "kind": "plain"}
    assert "resolution" in template and "CAST(resolution" not in template


def test_a_wkb_session_wrapper_keeps_the_manifests_first_type():
    fn = F["gbx_bng_polyfill"]
    assert sqlwrap._sig(fn).startswith("geom BINARY, resolution INT")
    assert sqlwrap._sig(fn, True) == "geom GEOMETRY(ANY), resolution INT"


def test_a_native_form_takes_one_trailing_null_default_and_refuses_two():
    fn = F["gbx_st_transformcrs"]
    p = fn.params[1]
    two = dataclasses.replace(
        fn,
        min_args=1,
        params=(fn.params[0], dataclasses.replace(p, default="NULL"), fn.params[2]),
    )
    with pytest.raises(ValueError, match="one trailing NULL-default"):
        sqlwrap.native_form_template(two, None, "BINARY")
    stub = JvmStub()
    assert "NULL-default" in (jvm.install_l1(stub, two, _caps()) or "")


@pytest.mark.parametrize(
    "name,rule,srid",
    [
        ("gbx_custom_centroid", "grid", "grid.srid"),
    ],
)
def test_a_result_whose_srid_is_a_struct_field_is_set_in_sql(name, rule, srid):
    fn = F[name]
    assert fn.geometry_srid == rule
    _, spec, template = _form(name)
    # `grid.srid` is a field of the argument the installer puts in place of `grid`
    g = "st_geomfromewkb(gbx__jvm(cell, grid))"
    assert template == (
        f"CAST(IF(COALESCE({srid}, 0) > 0, st_setsrid({g}, {srid}), {g}) AS GEOMETRY(ANY))"
    ), template
    # the JVM function reads no geometry here, so no parameter is a geometry
    assert all(p["kind"] == "plain" for p in spec["params"])


def test_legacyaswkb_stays_binary_wkb_in_both_modes_and_its_jvm_form_is_the_plain_function():
    """Like every `*_aswkb`, it states its format: BINARY WKB in a native session too. Its JVM form (3.9x and 5.8x, the wkb-mode
    default) is installed as it is, with no wrapper, and no native default row is needed for it.
    """
    fn = F["gbx_st_legacyaswkb"]
    assert fn.geometry_srid == "format" and not fn.returns_geometry
    assert "gbx_st_legacyaswkb" not in levels.NATIVE_PREFERENCE
    assert levels.native_jvm_form_gap(fn) is None
    for mode in ("wkb", "native"):
        assert levels.select(fn, _caps(), geometry=mode).level == "L1"
        stub = JvmStub(mode)
        assert jvm.install_l1(stub, fn, _caps()) is None
        assert stub.installs == [(fn.sql_name, fn.levels["L1"]["companion"])]
        assert stub.sql_text == []  # no SQL wrapper: the JVM function returns the bytes
    assert _native_out.sql_return_type(fn, True) == "BINARY"


def test_every_function_named_as_a_format_states_it_in_its_srid_rule():
    """`*_aswkb` and `*_aswkt` return the format they name in both modes: their rule is `format`."""
    for name, f in F.items():
        if name.endswith(("aswkb", "aswkt")):
            assert f.geometry_srid == "format", name


def test_a_geometry_wrapper_is_not_built_in_a_wkb_session():
    for name in HAS_FORM:
        if name == "gbx_rst_boundingbox":
            continue  # a tile function: its dispatch wrapper exists in both modes (below)
        stub, sql = _ddl(name, mode="wkb")
        assert sql == [], name  # the bare companion under the SQL name
        assert stub.natives == [], name
        assert stub.installs == [(name, F[name].levels["L1"]["companion"])]


def test_the_boundingbox_form_installs_the_native_companion_and_dispatches_virtual_tiles_to_python():
    fn = F["gbx_rst_boundingbox"]
    spec = fn.levels["L1"]
    stub, sql = _ddl("gbx_rst_boundingbox")
    # the native companion under the private name; the plain one is not installed in a native session
    assert stub.installs == [("gbx__l1_rst_boundingbox", spec["native_companion"])]
    assert spec["native_companion"] != spec["companion"]
    ddl = sql[0]
    assert ") RETURNS GEOMETRY(ANY) RETURN CASE " in ddl
    assert "st_geomfromewkb(gbx__l1_rst_boundingbox(" in ddl
    assert "gbx__l3_rst_boundingbox(" in ddl  # a virtual tile goes to the Python level
    assert "st_setsrid" not in ddl  # the SRID is the raster's: the EWKB carries it
    # a wkb session: the plain companion, the BINARY dispatch wrapper
    stub, sql = _ddl("gbx_rst_boundingbox", mode="wkb")
    assert stub.installs == [("gbx__l1_rst_boundingbox", spec["companion"])]
    assert "RETURNS BINARY" in sql[0] and "st_geomfromewkb" not in sql[0]


@pytest.mark.parametrize("name", NO_FORM)
def test_a_table_function_has_no_form_and_says_why(name):
    stub = JvmStub()
    why = jvm.install_l1(stub, F[name], _caps())
    assert why == f"{name}: {levels.NATIVE_JVM_OUT_REASON}"
    assert stub.installs == [] and stub.generators == [] and stub.sql_text == []


def test_a_table_function_is_the_jvm_generator_in_a_wkb_session():
    stub = JvmStub("wkb")
    assert jvm.install_l1(stub, F["gbx_bng_tessellateexplode"], _caps()) is None
    assert stub.generators and not stub.sql_text


def test_a_function_without_a_geometry_is_installed_as_it_always_was_in_a_native_session():
    stub = JvmStub("native")
    assert jvm.install_l1(stub, F["gbx_bng_kring"], _caps()) is None
    assert stub.installs == [
        ("gbx_bng_kring", F["gbx_bng_kring"].levels["L1"]["companion"])
    ]
    assert stub.sql_text == []


# --------------------------------------------------------------------------------------------------- forced through the registrar


@pytest.fixture
def forced(monkeypatch):
    monkeypatch.setenv("GBX_REGISTER_WORKERS", "1")
    monkeypatch.setattr(capabilities, "detect", lambda spark, need_jvm=False: _caps())
    monkeypatch.setattr(capabilities, "forget", lambda spark: None)
    from databricks.labs.gbx import _native_out as no

    monkeypatch.setattr(no, "adapt_udf", lambda f, plan, rt=None: f)
    monkeypatch.setattr(no, "adapt_udtf", lambda f, plan: f)
    return JvmStub("wkb")


def test_forcing_the_jvm_level_in_a_native_session_builds_the_form_and_says_what_it_takes(
    forced,
):
    res = manager.register(
        forced,
        only=["gbx_bng_polyfill"],
        geometry="native",
        _levels={"gbx_bng_polyfill": ("L1", "-")},
    )
    assert res["gbx_bng_polyfill"].level == "L1"
    # a builder under the SQL name, not a SQL function: `explode(gbx_bng_polyfill(...))` must work
    assert [n for n, _, _ in forced.natives] == ["gbx_bng_polyfill"]
    assert forced.sql_text == []
    assert not any("GEOMETRY" in note for note in res.notes), res.notes


def test_forcing_the_jvm_level_of_a_table_function_is_refused_with_the_reason(forced):
    with pytest.raises(RuntimeError, match="forced L1 failed") as err:
        manager.register(
            forced,
            only=["gbx_bng_tessellateexplode"],
            geometry="native",
            _levels={"gbx_bng_tessellateexplode": ("L1", "-")},
        )
    assert "cannot take an aggregate or a table function" in str(err.value)


def test_a_native_session_without_a_force_registers_the_jvm_form_and_asks_nothing_of_the_argument(
    forced,
):
    res = manager.register(forced, only=HAS_FORM, geometry="native")
    assert {c.level for c in res.values()} == {"L1"}
    # the JVM form takes every geometry form, so it has no line about a GEOMETRY to say
    assert not [
        n for n in res.notes if "must be a GEOMETRY" in n or "GEOMETRY chip" in n
    ], res.notes
    assert not [n for n in res.notes if "runs on the JVM level" in n], res.notes
    # every scalar with a form is a builder under its SQL name: none is a SQL function a generator would refuse
    built = {n for n, _, _ in forced.natives}
    assert built == set(GEOMETRY_IN + CHIP_FORMS + ["gbx_custom_centroid"]), built
    assert forced.sql_text == [] or all(
        "gbx_bng_polyfill" not in t for t in forced.sql_text
    )


def test_a_native_session_on_compute_without_the_jar_registers_the_python_level_and_says_why(
    forced,
    monkeypatch,
):
    nojar = capabilities.Capabilities(
        connect=False,
        serverless=False,
        jar=None,
        jar_reason="no GeoBrix JAR on this compute",
        gdal_reason="",
        sql_functions=True,
    )
    monkeypatch.setattr(capabilities, "detect", lambda spark, need_jvm=False: nojar)
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.jvm.install_l1",
        lambda spark, fn, caps: pytest.fail("no JAR: no JVM form"),
    )
    from databricks.labs.gbx.manager import l3

    registered = []
    monkeypatch.setattr(
        l3,
        "register_l3",
        lambda spark, fn, variant, **k: registered.append(fn.sql_name),
    )
    res = manager.register(forced, only=GEOMETRY_IN, geometry="native")
    assert {c.level for c in res.values()} == {"L3"}
    assert sorted(registered) == sorted(GEOMETRY_IN)
    assert any(
        "JVM level unavailable: no GeoBrix JAR" in n and "using the Python level" in n
        for n in res.notes
    ), res.notes


# --------------------------------------------------------------------------------------------------- the manifest and the Scala


@pytest.mark.parametrize("name", ["gbx_rst_boundingbox"])
def test_a_native_companion_is_declared_by_an_object_of_the_same_sql_name(name):
    from pathlib import Path

    fn = F[name]
    spec = fn.levels["L1"]
    fqn = spec["native_companion"]
    pkg, _, obj = fqn.rpartition(".")
    root = Path(__file__).resolve().parents[4] / "src/main/scala"
    texts = [p.read_text() for p in (root / pkg.replace(".", "/")).glob("*.scala")]
    assert any(
        f"object {obj} " in t and "override def name: String" in t for t in texts
    )
    # the same arity as the plain companion: the SQL surface does not change
    assert fn.min_args == fn.max_args == 1


def test_only_a_row_that_needs_one_names_a_native_companion():
    named = [
        f.sql_name for f in F.values() if "native_companion" in f.levels.get("L1", {})
    ]
    assert named == ["gbx_rst_boundingbox"]


# --------------------------------------------------------------------------------------------------- the staged JAR (Docker)


@pytest.mark.integration
def test_the_native_boundingbox_companion_of_the_manifest_is_in_the_jar_and_writes_the_rasters_srid(
    jvm_spark,
):
    """Against the staged JAR: the manifest's `native_companion` installs under the private name, and it writes EWKB with the
    raster's EPSG code where the plain companion writes WKB with none. (The SQL wrapper over it needs `GEOMETRY`, which this
    PySpark lacks; its text is checked above and its answers are in `docs/tests-dbr`.)
    """
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin

    from databricks.labs.gbx.manager import jvm as mjvm

    spec = F["gbx_rst_boundingbox"].levels["L1"]
    assert (
        mjvm.install_companion(
            jvm_spark, spec["native_companion"], "gbx__l1_rst_boundingbox"
        )
        is None
    )
    assert (
        mjvm.install_companion(jvm_spark, spec["companion"], "gbx_rst_boundingbox")
        is None
    )
    assert (
        mjvm.install_companion(
            jvm_spark,
            F["gbx_rst_fromcontent"].levels["L1"]["companion"],
            "gbx_rst_fromcontent",
        )
        is None
    )
    with rasterio.MemoryFile() as mem:
        with mem.open(
            driver="GTiff",
            height=10,
            width=10,
            count=1,
            dtype="uint8",
            crs="EPSG:32633",
            transform=from_origin(500000.0, 5500000.0, 100.0, 100.0),
        ) as dst:
            dst.write(np.ones((1, 10, 10), dtype="uint8"))
        content = mem.read()
    jvm_spark.createDataFrame(
        [(bytearray(content),)], "content binary"
    ).createOrReplaceTempView("_gbx_bbox_native")
    row = jvm_spark.sql(
        "SELECT gbx_rst_boundingbox(t) AS wkb, gbx__l1_rst_boundingbox(t) AS ewkb "
        "FROM (SELECT gbx_rst_fromcontent(content, 'GTiff') AS t FROM _gbx_bbox_native)"
    ).collect()[0]
    wkb, ewkb = bytes(row["wkb"]), bytes(row["ewkb"])
    import shapely

    assert (
        wkb[4] & 0x20 == 0 and shapely.from_wkb(wkb).geom_type == "Polygon"
    )  # plain WKB, as before
    assert ewkb[4] & 0x20 != 0  # the SRID flag
    assert int.from_bytes(ewkb[5:9], "little") == 32633
    assert shapely.equals(
        shapely.from_wkb(wkb), shapely.from_wkb(ewkb)
    )  # the same box (the vertex order is the Python level's; below)


_POLY_WKT = "POLYGON((530000 180000, 532500 180000, 532500 181500, 530000 181500, 530000 180000))"
_POINT_WKT = "POINT(530500 180500)"
_GRID_LITERAL = (
    "named_struct('bound_x_min', 0L, 'bound_x_max', 1000000L, 'bound_y_min', 0L, 'bound_y_max', 1000000L, "
    "'cell_splits', 2, 'root_cell_size_x', 1000, 'root_cell_size_y', 1000, 'srid', 27700)"
)


@pytest.mark.integration
@pytest.mark.parametrize(
    "call",
    [
        "array_sort(gbx_bng_polyfill('{poly}', {r}))",
        "array_sort(gbx_bng_geomkring('{poly}', {r}, 1))",
        "array_sort(gbx_bng_geomkloop('{poly}', {r}, 1))",
        "gbx_bng_pointascell('{point}', {r})",
        "array_sort(transform(gbx_bng_tessellate('{poly}', {r}, true), c -> c.cellid))",
    ],
)
@pytest.mark.parametrize("res", ["3", "'3'", "'1km'", "'100m'", "-3", "'-3'"])
def test_the_jvm_function_reads_every_bng_resolution_form_the_python_level_reads(
    jvm_spark, call, res
):
    """The native wrapper types a resolution STRING and passes it on, so the JVM function must read the digits of an index and
    a size name as the Python level does: 3, '3', '1km' and '100m' give the same answer at both levels.
    """
    name = re.search(r"gbx_bng_\w+", call).group(0)
    sql = "SELECT " + call.format(poly=_POLY_WKT, point=_POINT_WKT, r=res)
    answers = {}
    for level in ("L1", "L3"):
        manager.register(jvm_spark, only=[name], _levels={name: (level, "-")})
        answers[level] = jvm_spark.sql(sql).collect()[0][0]
    assert answers["L1"] == answers["L3"], (name, res)


@pytest.mark.integration
@pytest.mark.parametrize(
    "call",
    [
        "array_sort(gbx_custom_polyfill('{poly}', {g}, {r}))",
        "array_sort(gbx_custom_geomkring('{poly}', {g}, {r}, 1))",
        "gbx_custom_pointascell('{point}', {g}, {r})",
    ],
)
@pytest.mark.parametrize("res", ["0", "'0'", "1", "'1'"])
def test_the_jvm_function_reads_every_custom_grid_resolution_form_the_python_level_reads(
    jvm_spark, call, res
):
    name = re.search(r"gbx_custom_\w+", call).group(0)
    sql = "SELECT " + call.format(
        poly=_POLY_WKT, point=_POINT_WKT, g=_GRID_LITERAL, r=res
    )
    answers = {}
    for level in ("L1", "L3"):
        manager.register(jvm_spark, only=[name], _levels={name: (level, "-")})
        answers[level] = jvm_spark.sql(sql).collect()[0][0]
    assert answers["L1"] == answers["L3"], (name, res)


# --------------------------------------------------------------------------------------------------- Z and M


def _iso_wkb(kind, coords_class, rings):
    """A little-endian ISO WKB polygon (kind 3) or point (kind 1) of the class 0 (XY), 1000 (Z), 2000 (M) or 3000 (ZM)."""
    import struct

    dims = {0: 2, 1000: 3, 2000: 3, 3000: 4}[coords_class]
    out = struct.pack("<BI", 1, kind + coords_class)
    if kind == 1:
        return out + struct.pack(f"<{dims}d", *rings)
    out += struct.pack("<I", len(rings))
    for ring in rings:
        out += struct.pack("<I", len(ring))
        for pt in ring:
            out += struct.pack(f"<{dims}d", *pt)
    return out


_Z_RING = {
    0: [
        (530000, 180000),
        (532500, 180000),
        (532500, 181500),
        (530000, 181500),
        (530000, 180000),
    ],
    1000: [
        (530000, 180000, 5),
        (532500, 180000, 6),
        (532500, 181500, 7),
        (530000, 181500, 8),
        (530000, 180000, 5),
    ],
    2000: [
        (530000, 180000, 5),
        (532500, 180000, 6),
        (532500, 181500, 7),
        (530000, 181500, 8),
        (530000, 180000, 5),
    ],
    3000: [
        (530000, 180000, 5, 1),
        (532500, 180000, 6, 2),
        (532500, 181500, 7, 3),
        (530000, 181500, 8, 4),
        (530000, 180000, 5, 1),
    ],
}
_Z_POINT = {
    0: (530500, 180500),
    1000: (530500, 180500, 9),
    2000: (530500, 180500, 9),
    3000: (530500, 180500, 9, 1),
}
DIMENSIONS = [0, 1000, 2000, 3000]
_DIM_IDS = ["xy", "z", "m", "zm"]


def _hex_polygon(cls):
    return _iso_wkb(3, cls, [_Z_RING[cls]]).hex()


def _hex_point(cls):
    return _iso_wkb(1, cls, _Z_POINT[cls]).hex()


def _both_levels(spark, name, sql):
    out = {}
    for level in ("L1", "L3"):
        manager.register(spark, only=[name], _levels={name: (level, "-")})
        try:
            out[level] = spark.sql(sql).collect()[0][0]
        except (
            Exception
        ) as exc:  # noqa: BLE001 - what a level refuses is part of its answer
            out[level] = f"<error: {type(exc).__name__}>"
    return out


@pytest.mark.integration
@pytest.mark.parametrize("cls", DIMENSIONS, ids=_DIM_IDS)
@pytest.mark.parametrize(
    "call",
    [
        "array_sort(gbx_bng_polyfill(X'{poly}', 3))",
        "array_sort(gbx_bng_geomkring(X'{poly}', 3, 1))",
        "array_sort(gbx_bng_geomkloop(X'{poly}', 3, 1))",
        "gbx_bng_pointascell(X'{point}', 3)",
        "array_sort(gbx_custom_polyfill(X'{poly}', {grid}, 0))",
        "array_sort(gbx_custom_geomkring(X'{poly}', {grid}, 0, 1))",
        "gbx_custom_pointascell(X'{point}', {grid}, 0)",
    ],
)
def test_the_jvm_level_reads_z_and_m_geometries_as_the_python_level_does(
    jvm_spark, call, cls
):
    """A native wrapper hands the JVM `st_asewkb(<geometry>)`, which can carry Z and M. The JVM function and the Python level must
    answer the same for those inputs (cells, and the chips of a tessellation with their Z), or the form is not the Python level's.
    """
    name = re.search(r"gbx_(bng|custom)_\w+", call).group(0)
    sql = "SELECT " + call.format(
        poly=_hex_polygon(cls), point=_hex_point(cls), grid=_GRID_LITERAL
    )
    got = _both_levels(jvm_spark, name, sql)
    assert got["L1"] == got["L3"], (name, cls, got)


@pytest.mark.integration
@pytest.mark.parametrize("cls", [1000, 2000, 3000], ids=["z", "m", "zm"])
def test_the_tessellation_chips_of_a_z_or_m_polygon_differ_between_the_levels_and_so_the_form_routes_them(
    jvm_spark, cls
):
    """The Python level keeps the dimension of a chip, the JVM function writes plain 2D chips: the same cells, other chip bytes. That is
    why the native form of `gbx_bng_tessellate` serves 2D geometries only (`native_serves`); when the JVM keeps the dimension, this
    test fails and the routing goes."""
    sql = (
        "SELECT array_sort(transform(gbx_bng_tessellate(X'{poly}', 3, true), c -> struct(c.cellid, c.core, hex(c.chip))))"
    ).format(poly=_hex_polygon(cls))
    got = _both_levels(jvm_spark, "gbx_bng_tessellate", sql)
    assert [r[:2] for r in got["L1"]] == [r[:2] for r in got["L3"]], "the same cells"
    assert got["L1"] != got["L3"], "the chips differ (Z or M kept by one level only)"
    xy = _both_levels(
        jvm_spark, "gbx_bng_tessellate", sql.replace(_hex_polygon(cls), _hex_polygon(0))
    )
    assert xy["L1"] == xy["L3"], "a 2D polygon gives the same chips at both levels"


@pytest.mark.integration
@pytest.mark.parametrize("cls", [0, 1000], ids=["xy", "z"])
def test_the_legacy_decode_keeps_z_as_the_python_level_does(jvm_spark, cls):
    pts = [(0.0, 0.0), (10.0, 0.0), (10.0, 10.0), (0.0, 10.0), (0.0, 0.0)]
    if cls:
        pts = [
            (x, y, 5.0 + (i % 4)) for i, (x, y) in enumerate(pts)
        ]  # closed in Z too: the last vertex is the first
    ring = (
        "array("
        + ", ".join("array(" + ", ".join(f"{v}D" for v in p) + ")" for p in pts)
        + ")"
    )
    struct = f"named_struct('typeId', 5, 'srid', 27700, 'boundaries', array({ring}), 'holes', array(array()))"
    got = _both_levels(
        jvm_spark, "gbx_st_legacyaswkb", f"SELECT hex(gbx_st_legacyaswkb({struct}))"
    )
    assert got["L1"] == got["L3"], got


def _tile_bytes(crs, transform):
    import numpy as np
    import rasterio

    with rasterio.MemoryFile() as mem:
        kw = dict(
            driver="GTiff",
            height=10,
            width=10,
            count=1,
            dtype="uint8",
            transform=transform,
        )
        if crs is not None:
            kw["crs"] = crs
        with mem.open(**kw) as dst:
            dst.write(np.ones((1, 10, 10), dtype="uint8"))
        return mem.read()


def _python_box(content, native):
    """The bytes the Python level writes for the box of a GeoTIFF: with the SRID of a native session, or plain."""
    import rasterio

    from databricks.labs.gbx import _native_out
    from databricks.labs.gbx.pyrx.core import accessors

    with rasterio.MemoryFile(content) as mem, mem.open() as ds:
        if native:
            with _native_out.stamp():
                return bytes(accessors.boundingbox(ds))
        return bytes(accessors.boundingbox(ds))


_BOX_TRANSFORMS = [
    ("north-up", (100, 0, 500000, 0, -100, 5500000)),
    ("south-up", (100, 0, 500000, 0, 100, 5499000)),
    ("east-west-flipped", (-100, 0, 501000, 0, -100, 5500000)),
    ("flipped-both-ways", (-100, 0, 501000, 0, 100, 5499000)),
    ("rotated", (100, 20, 500000, 30, -100, 5500000)),
]


@pytest.mark.integration
@pytest.mark.parametrize(
    "crs",
    ["EPSG:32633", "EPSG:4326", "ESRI:54008", None],
    ids=["utm", "geographic", "esri", "no-crs"],
)
@pytest.mark.parametrize(
    "coeffs", [t[1] for t in _BOX_TRANSFORMS], ids=[t[0] for t in _BOX_TRANSFORMS]
)
def test_the_boundingbox_bytes_of_the_jvm_are_the_bytes_of_the_python_level(
    jvm_spark, crs, coeffs
):
    """ONE canonical ring at every level and in every form, byte for byte, for every raster orientation: the plain companion against the
    Python level in a wkb session, and the native companion against it in a native session (EWKB with the raster's SRID).
    """
    from rasterio.transform import Affine

    from databricks.labs.gbx.manager import jvm as mjvm

    spec = F["gbx_rst_boundingbox"].levels["L1"]
    for fqn, name in (
        (spec["native_companion"], "gbx__l1_rst_boundingbox"),
        (spec["companion"], "gbx_rst_boundingbox"),
        (F["gbx_rst_fromcontent"].levels["L1"]["companion"], "gbx_rst_fromcontent"),
    ):
        assert mjvm.install_companion(jvm_spark, fqn, name) is None
    content = _tile_bytes(crs, Affine(*coeffs))
    jvm_spark.createDataFrame(
        [(bytearray(content),)], "content binary"
    ).createOrReplaceTempView("_gbx_bbox_bytes")
    row = jvm_spark.sql(
        "SELECT gbx_rst_boundingbox(t) AS plain, gbx__l1_rst_boundingbox(t) AS native "
        "FROM (SELECT gbx_rst_fromcontent(content, 'GTiff') AS t FROM _gbx_bbox_bytes)"
    ).collect()[0]
    assert row["plain"] is not None and row["native"] is not None
    assert bytes(row["plain"]) == _python_box(content, native=False)
    assert bytes(row["native"]) == _python_box(content, native=True)


def _check_surfaces():
    import importlib.util
    import sys
    from pathlib import Path

    path = (
        Path(__file__).resolve().parents[4]
        / "scripts"
        / "manifest"
        / "check_surfaces.py"
    )
    spec = importlib.util.spec_from_file_location(
        "gbx_manifest_check_surfaces_native", path
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.parametrize(
    "name",
    sorted(
        f.sql_name
        for f in F.values()
        if "native_serves" in f.levels.get("L1", {})
        or "native_companion" in f.levels.get("L1", {})
    ),
)
def test_the_gate_accepts_the_native_keys_of_the_manifest_and_refuses_a_mutation_of_each(
    name,
):
    gate = _check_surfaces()
    fn = F[name]
    assert gate.native_form_findings(fn) == []
    spec = fn.levels["L1"]
    if "native_companion" in spec:
        bad = dataclasses.replace(
            fn,
            levels={
                **fn.levels,
                "L1": {**spec, "native_companion": spec["native_companion"] + "Typo"},
            },
        )
        (finding,) = gate.native_form_findings(bad)
        assert "native_companion" in finding and "does not declare that name" in finding
    if "native_serves" in spec:
        bad = dataclasses.replace(
            fn,
            levels={
                **fn.levels,
                "L1": {
                    **spec,
                    "native_serves": spec["native_serves"]
                    .replace("(target_crs)", "(target_crz)")
                    .replace("= 0", "= (0"),
                },
            },
        )
        assert gate.native_form_findings(
            bad
        ), "a fragment with an unknown parameter or an open bracket is a finding"


# --------------------------------------------------------------------------------------------------- chips: a struct that holds a geometry

CHIP_JVM_FNS = [
    "gbx_bng_cellintersection",
    "gbx_bng_cellunion",
]  # the chip functions with a JVM level (the JVM-first default)
CHIP_TWINS = [
    "gbx_bng_cellintersection_agg",
    "gbx_bng_cellintersection_array",
    "gbx_bng_cellunion_agg",
    "gbx_bng_cellunion_array",
]


def test_the_chip_parameters_declare_which_field_holds_the_geometry():
    holders = {
        (f.sql_name, p.name): p.geometry_fields
        for f in F.values()
        for p in f.params
        if p.geometry_fields
    }
    assert sorted({n for n, _ in holders}) == sorted(CHIP_JVM_FNS + CHIP_TWINS)
    assert set(holders.values()) == {("chip",)}
    for n in CHIP_JVM_FNS + CHIP_TWINS:
        assert manifest.geometry_fields_problems(F[n]) == [], n


def test_the_default_native_level_of_the_chip_functions_is_the_jvm_form_and_wkb_mode_keeps_it():
    """The chip functions are measured native defaults (2.9x to 4.1x): a native session takes the JVM form, which takes GEOMETRY chips
    (a BINARY chip needs `st_geomfromwkb` on its chip field); the Python level takes a chip in any form and serves them without the
    JAR. The `_agg` and `_array` twins have no JVM level, so they are Python in both modes.
    """
    nojar = capabilities.Capabilities(
        connect=False,
        serverless=False,
        jar=None,
        jar_reason="no JAR",
        gdal_reason="",
        sql_functions=True,
    )
    for n in CHIP_JVM_FNS:
        assert levels.select(F[n], _caps(), geometry="wkb").level == "L1", n
        choice = levels.select(F[n], _caps(), geometry="native")
        assert choice.level == "L1" and not choice.reasons, n
        assert levels.native_default_gap(F[n], "L1") is None
        assert levels.select(F[n], nojar, geometry="native").level == "L3", n
        assert (
            levels.select(F[n], _caps(), ("L3", "-"), geometry="native").level == "L3"
        )
    for n in CHIP_TWINS:
        assert "L1" not in F[n].levels, n
        assert levels.select(F[n], _caps(), geometry="native").level == "L3", n


def test_the_chip_reason_is_in_user_words_and_says_how_to_ask_for_the_jvm_form():
    text = levels.NATIVE_JVM_CHIP_REASON
    assert "Python level" in text and "GEOMETRY chips only" not in text
    assert "register_family(" in text and "level='L1'" in text


def test_a_forced_chip_function_installs_the_form_and_says_nothing_about_its_chips(
    monkeypatch,
):
    from databricks.labs.gbx import _native_out as no

    monkeypatch.setenv("GBX_REGISTER_WORKERS", "1")
    monkeypatch.setattr(capabilities, "detect", lambda spark, need_jvm=False: _caps())
    monkeypatch.setattr(capabilities, "forget", lambda spark: None)
    monkeypatch.setattr(no, "adapt_udf", lambda f, plan, rt=None: f)
    monkeypatch.setattr(no, "adapt_udtf", lambda f, plan: f)
    stub = JvmStub("wkb")
    res = manager.register_family(
        stub, ("gbx_",), only=["gbx_bng_cellunion"], level="L1", geometry="native"
    )
    assert res["gbx_bng_cellunion"].level == "L1"
    ((name, _, spec),) = stub.natives
    assert name == "gbx_bng_cellunion" and stub.sql_text == []
    assert [p["kind"] for p in spec["params"]] == ["chips", "chips"]
    assert not any("chip" in note for note in res.notes), res.notes


@pytest.mark.parametrize("name", CHIP_JVM_FNS)
def test_a_chip_parameter_names_its_geometry_field_and_the_result_goes_back_to_a_native_chip(
    name,
):
    """The installer rebuilds a chip struct (or each member of an array of them) with `st_asewkb` on the geometry field where that
    field is a GEOMETRY, and passes a chip with a BINARY field as it is (`NativeFormTest`); a NULL chip struct stays NULL. The
    manager says which field holds the geometry, and the result goes back to a native chip with the grid's SRID.
    """
    _, spec, template = _form(name)
    assert spec["params"] == [
        {"name": "left_chip", "kind": "chips", "fields": ["chip"]},
        {"name": "right_chip", "kind": "chips", "fields": ["chip"]},
    ]
    chip = "struct<cellid:string,core:boolean,chip:geometry(any)>"
    assert template.startswith("CAST(transform(array(gbx__jvm(left_chip, right_chip))")
    assert template.endswith(f" AS {chip})")
    assert "'chip', st_setsrid(st_geomfromewkb(gbx_r.chip), 27700)" in template
    assert "gbx__l3_" not in template  # nothing routes to Python


@pytest.mark.parametrize("name", CHIP_JVM_FNS)
def test_a_wkb_session_keeps_the_chip_functions_as_the_bare_jvm_function(name):
    stub, sql = _ddl(name, mode="wkb")
    assert sql == [] and stub.installs == [(name, F[name].levels["L1"]["companion"])]


def test_an_array_of_chips_names_its_geometry_field_and_the_installer_converts_each_member():
    """A native array of chips has no JVM level (it is a Python function), but the parameter declaration is the same shape: the
    installer's `transform` over the array is tested in Scala."""
    p = F["gbx_bng_cellunion_array"].params[0]
    assert p.geometry_fields == ("chip",)
    assert sqlwrap.native_struct_type(p) == (
        "array<struct<cellid:string,core:boolean,chip:geometry(any)>>"
    )


@pytest.mark.parametrize(
    "name", ["gbx_bng_cellunion_agg", "gbx_bng_cellintersection_agg"]
)
def test_an_aggregate_over_chips_cannot_have_a_form_and_says_why(name):
    """A SQL function cannot wrap an aggregate: were the row to get a JVM level, a native session would skip it for the Python level."""
    fn = dataclasses.replace(
        F[name], levels={**F[name].levels, "L1": {"companion": "x.Y"}}
    )
    assert levels.native_jvm_form_gap(fn) == levels.NATIVE_JVM_OUT_REASON
    assert levels.native_jvm_skip(fn) == levels.NATIVE_JVM_OUT_REASON
    assert levels.select(fn, _caps(), prefer="L1", geometry="wkb").level == "L1"
    choice = levels.select(fn, _caps(), prefer="L1", geometry="native")
    assert choice.level == "L3" and any(
        levels.NATIVE_JVM_OUT_REASON in r for r in choice.reasons
    )
    stub = JvmStub()
    assert levels.NATIVE_JVM_OUT_REASON in (jvm.install_l1(stub, fn, _caps()) or "")


@pytest.mark.parametrize(
    "mutation",
    [
        "a field that is not there",
        "a field that is not binary",
        "a struct that declares nothing",
        "a parameter that is no struct",
    ],
)
def test_the_gate_refuses_a_bad_geometry_fields_declaration(mutation):
    fn = F["gbx_bng_cellunion"]
    left, right = fn.params
    bad = {
        "a field that is not there": dataclasses.replace(
            left, geometry_fields=("geom",)
        ),
        "a field that is not binary": dataclasses.replace(
            left, geometry_fields=("core",)
        ),
        "a struct that declares nothing": dataclasses.replace(left, geometry_fields=()),
        "a parameter that is no struct": dataclasses.replace(
            left, session=("BINARY",), geometry_fields=("chip",)
        ),
    }[mutation]
    found = manifest.geometry_fields_problems(
        dataclasses.replace(fn, params=(bad, right))
    )
    assert found, mutation
    assert manifest.geometry_fields_problems(fn) == []
    assert (
        _check_surfaces().native_form_findings(
            dataclasses.replace(fn, params=(bad, right))
        )
        != []
    )


def test_the_jvm_refusal_of_a_crs_with_no_integer_srid_is_the_python_levels_text():
    """`gbx_rst_boundingbox` in a native session refuses a raster whose CRS has no integer code at both levels, with one text: the
    Scala exception is built from the same words as `_native_out.no_srid_text` (the JVM run is `RST_BoundingBoxEwkbTest` and the
    Databricks parity test)."""
    import pathlib

    root = pathlib.Path(__file__).resolve().parents[4]
    scala = (
        root
        / "src/main/scala/com/databricks/labs/gbx/operations/NativeOutputException.scala"
    ).read_text()
    py = _native_out.no_srid_text("gbx_rst_boundingbox")
    template, fix = py.split("gbx_rst_boundingbox: ", 1)[1].split(" Fix: ", 1)
    assert (
        template in scala
    )  # "the result has a CRS with no integer SRID, which a native GEOMETRY cannot carry."
    assert ("Fix: " + fix).replace('"', '\\"') in scala
    assert (
        "case e: NativeOutputException"
        in (
            root
            / "src/main/scala/com/databricks/labs/gbx/rasterx/util/RST_ErrorHandler.scala"
        ).read_text()
    )  # safeEval rethrows it: it is a Fix, not data to swallow as NULL


# ------------------------------------------------------------------------------------------------- a JAR older than the builder


def _without_native_builder(stub, error):
    """``stub`` whose installer has no `installNative`: `error` is what its absence raises (an AttributeError on a stand-in; a Py4J
    error on a real JVM)."""
    installer = stub._jvm.com.databricks.labs.gbx.kernels.L1Installer

    def missing(*_):
        raise error

    installer.installNative = missing
    return stub


@pytest.mark.parametrize(
    "error",
    [
        AttributeError("'L1Installer' object has no attribute 'installNative'"),
        RuntimeError(
            "An error occurred while calling z:com.databricks.labs.gbx.kernels.L1Installer.installNative. Trace:\n"
            "py4j.Py4JException: Method installNative([class org.apache.spark.sql.classic.SparkSession, class java.lang.String, "
            "class java.lang.String, class java.lang.String]) does not exist"
        ),
    ],
    ids=["stand-in installer", "py4j method missing"],
)
def test_a_jar_without_the_native_builder_gives_a_plain_reason_not_the_py4j_message(
    error,
):
    stub = _without_native_builder(JvmStub("native"), error)
    why = jvm.install_l1(stub, F["gbx_bng_polyfill"], _caps())
    assert why == (
        "gbx_bng_polyfill: the JAR has no native builder; using the Python level"
    )
    assert "Py4J" not in why and "installNative" not in why
    assert stub.natives == [] and stub.installs == []


def test_another_install_failure_keeps_its_own_text():
    stub = JvmStub("native")
    installer = stub._jvm.com.databricks.labs.gbx.kernels.L1Installer

    def boom(*_):
        raise RuntimeError("the template reads `resolution` inside a lambda")

    installer.installNative = boom
    why = jvm.install_l1(stub, F["gbx_bng_polyfill"], _caps())
    assert "JVM level install failed" in why and "inside a lambda" in why
    assert "no native builder" not in why


def test_the_register_line_for_an_old_jar_says_the_python_level_runs_the_function():
    """Through `register`: the function falls back to the Python level and the choice carries the plain reason."""
    stub = JvmStub("native")
    _without_native_builder(stub, AttributeError("no attribute 'installNative'"))
    why = jvm.install_l1(stub, F["gbx_bng_polyfill"], _caps())
    assert why.endswith("the JAR has no native builder; using the Python level")
