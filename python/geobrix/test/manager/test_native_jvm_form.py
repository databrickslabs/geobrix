"""The native JVM form: the JVM function behind a SQL wrapper that takes a GEOMETRY, in a ``geometry="native"`` session.

The JVM takes and returns bytes. A native session that forces the JVM level of a geometry function gets a SQL function over it:
each geometry parameter is typed ``GEOMETRY(ANY)`` and reaches the JVM as ``st_asewkb(<param>)``, and a geometry result is made
with ``st_geomfromewkb`` (its SRID from the row's ``geometry_srid`` rule). The form is never chosen by default. These tests read
the DDL text on a session stub; OSS PySpark 4.2 has neither ``st_asewkb`` nor ``st_geomfromewkb``, and the live comparison with
the Python level is ``docs/tests-dbr/python/native_jvm/test_native_jvm_forms.py`` (Databricks).
"""

import dataclasses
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
SRID_FROM_INPUT = ["gbx_custom_centroid", "gbx_st_legacyaswkb", "gbx_rst_boundingbox"]
HAS_FORM = GEOMETRY_IN + SRID_FROM_INPUT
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
        self.sql_text, self.installs, self.generators = [], [], []
        self.conf = _Conf()
        self._jsparkSession = object()
        installer = SimpleNamespace(
            acceptedArities=lambda fqn, lo, hi: ",".join(
                str(n) for n in range(lo, hi + 1)
            ),
            install=lambda js, name, fqn: self.installs.append((name, fqn)) or "ok",
            installGenerator=lambda js, name, fqn: self.generators.append((name, fqn))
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


@pytest.mark.parametrize("name", HAS_FORM + NO_FORM)
def test_a_native_session_never_chooses_the_jvm_level_by_default(name):
    fn = F[name]
    assert levels.select(fn, _caps(), geometry="wkb").level == "L1"
    for prefer in (None, "L1"):
        choice = levels.select(fn, _caps(), prefer=prefer, geometry="native")
        assert choice.level == "L3", (name, prefer)
        assert choice.reasons, name
    # the table of preferences names no native form: the form is a forced level, whatever the measurement says later
    assert levels.PREFERENCE.get(name, ("L1", "L3")) == ("L1", "L3")


def test_a_geometry_input_says_what_the_forced_form_takes():
    reason = levels.NATIVE_JVM_REASON
    assert "GEOMETRY" in reason and "st_geomfromwkb" in reason
    assert "st_geomfromtext" in reason and "Python level" in reason
    note = levels.native_jvm_forced_note(F["gbx_bng_polyfill"])
    assert (
        "gbx_bng_polyfill" in note
        and "GEOMETRY alone" in note
        and "st_geomfromwkb" in note
    )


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
def test_a_geometry_input_is_typed_geometry_and_reaches_the_jvm_as_ewkb(name):
    fn = F[name]
    stub, sql = _ddl(name)
    assert len(sql) == 1 and stub.installs == [
        (f"gbx__l1_{name[len('gbx_'):]}", fn.levels["L1"]["companion"])
    ]
    ddl = sql[0]
    assert ddl.startswith(f"CREATE OR REPLACE TEMPORARY FUNCTION {name}(")
    sig = ddl[ddl.index("(") + 1 : ddl.index(") RETURNS")]
    parts = _native_out._split_top(sig)
    assert [p.split(" ")[0] for p in parts] == [p.name for p in fn.params]
    for p, text in zip(fn.params, parts):
        if p.is_geometry:
            assert text.startswith(f"{p.name} GEOMETRY(ANY)"), text
            assert f"st_asewkb({p.name})" in ddl
        else:
            assert "GEOMETRY" not in text, text
        if p.default is not None:
            assert f"DEFAULT {p.default}" in text
    # the result: a geometry where the row returns one, the manifest's type where it does not
    plan = _native_out.plan_for(fn)
    want = _native_out.sql_return_type(fn, True)
    assert f") RETURNS {want} RETURN " in ddl
    assert ("st_geomfromewkb" in ddl) == (plan is not None), name
    # no BINARY or STRING geometry parameter survives
    assert not re.search(rf"\b{fn.params[0].name} (BINARY|STRING)\b", ddl)


def test_the_text_of_each_shape():
    # a scalar that returns text: only the input changes
    assert _ddl("gbx_bng_pointascell")[1] == [
        "CREATE OR REPLACE TEMPORARY FUNCTION gbx_bng_pointascell(geom GEOMETRY(ANY), resolution STRING) "
        "RETURNS STRING RETURN gbx__l1_bng_pointascell(st_asewkb(geom), resolution)"
    ]
    # an optional argument keeps its default, and the grid struct goes on as it is
    ddl = _ddl("gbx_custom_geomkring")[1][0]
    assert "mode STRING DEFAULT 'boundary-out'" in ddl
    assert ddl.endswith(
        "RETURN gbx__l1_custom_geomkring(st_asewkb(geom), grid, resolution, k, mode, coverage)"
    )
    # chips: the geometry field of each struct, with the fixed SRID
    ddl = _ddl("gbx_bng_tessellate")[1][0]
    assert (
        "RETURNS array<struct<cellid:string,core:boolean,chip:geometry(any)>> RETURN CASE WHEN "
        in ddl
        and " THEN transform(gbx__l1_bng_tessellate(" in ddl
    )
    assert "'chip', st_setsrid(st_geomfromewkb(gbx_e.chip), 27700)" in ddl
    assert "gbx__l1_bng_tessellate(st_asewkb(geom), resolution, keep_core_geom)" in ddl


def test_transformcrs_takes_the_two_argument_form_when_source_crs_is_null():
    """The JVM function answers NULL for a NULL argument, so `source_crs` NULL must call the two-argument form."""
    ddl = _ddl("gbx_st_transformcrs")[1][0]
    inner = (
        "CASE WHEN source_crs IS NULL THEN "
        "st_geomfromewkb(gbx__l1_st_transformcrs(st_asewkb(geom), target_crs)) ELSE "
        "st_geomfromewkb(gbx__l1_st_transformcrs(st_asewkb(geom), target_crs, source_crs)) END"
    )
    assert inner in ddl
    assert ddl.startswith(
        "CREATE OR REPLACE TEMPORARY FUNCTION gbx_st_transformcrs(geom GEOMETRY(ANY), target_crs STRING, "
        "source_crs STRING DEFAULT NULL) RETURNS GEOMETRY(ANY) RETURN CASE WHEN "
    ), ddl


def test_transformcrs_serves_only_the_targets_and_dimensions_the_sql_kernel_serves_and_sends_the_rest_to_python():
    """A target with no integer SRID (WKT, a +proj string, a non-EPSG authority) or an ESRI-only or out-of-range code, and any
    geometry with Z or M, is the Python level's: it refuses a result with no SRID (with its Fix), keeps or refuses Z and drops M
    where the JVM would write plain WKB or keep them. The two tests are the 6a kernel's own.
    """
    from databricks.labs.gbx.uc import sqlbody

    fn = F["gbx_st_transformcrs"]
    serves = fn.levels["L1"]["native_serves"]
    assert serves == (
        "{q}gbx__crs_epsg(target_crs) IS NOT NULL AND {q}gbx__wkb_class(st_asbinary(geom)) = 0"
    )
    kernel = fn.levels["L0"]["sql"]
    for part in serves.split(" AND "):
        assert (
            part in kernel
        ), part  # the kernel's own target test and its own dimension test
    served = sqlbody.inlined(serves, fn.levels["L0"]["sql_helpers"])
    ddl = _ddl("gbx_st_transformcrs")[1][0]
    assert (
        " RETURN CASE WHEN " + served + " THEN CASE WHEN source_crs IS NULL THEN "
        in ddl
    )
    assert ddl.endswith(
        f" END ELSE gbx__l3_st_transformcrs(IF({served}, NULL, geom), target_crs, source_crs) END"
    ), ddl
    # a row with no such condition has no routing
    assert "gbx__l3_" not in _ddl("gbx_bng_polyfill")[1][0]


def test_tessellate_serves_only_two_dimensional_geometries_and_sends_the_rest_to_python():
    """The Python level keeps the Z or M of a chip where the JVM function writes plain 2D chips, so a form that served such a geometry
    would not be the Python level's. The row declares the kernel's dimension helper itself (it has no SQL kernel).
    """
    from databricks.labs.gbx.uc import sqlbody

    fn = F["gbx_bng_tessellate"]
    spec = fn.levels["L1"]
    assert spec["native_serves"] == "{q}gbx__wkb_class(st_asbinary(geom)) = 0"
    kernel_helper = next(
        h
        for h in F["gbx_st_transformcrs"].levels["L0"]["sql_helpers"]
        if h["name"] == "gbx__wkb_class"
    )
    (own,) = spec["native_helpers"]
    assert (own["name"], own["sql"], own["returns"]) == (
        kernel_helper["name"],
        kernel_helper["sql"],
        kernel_helper["returns"],
    ), "one definition of the dimension test"
    served = sqlbody.inlined(spec["native_serves"], spec["native_helpers"])
    ddl = _ddl("gbx_bng_tessellate")[1][0]
    assert " RETURN CASE WHEN " + served + " THEN transform(" in ddl
    assert ddl.endswith(
        f" ELSE gbx__l3_bng_tessellate(IF({served}, NULL, geom), resolution, keep_core_geom) END"
    ), ddl[-400:]


def test_a_form_that_reads_z_and_m_as_the_python_level_does_has_no_routing():
    """Cells and the legacy decode agree with the Python level for every dimension (integration tests); only the tessellation's chips
    and the CRS transform differ, and they are the two rows that route."""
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
    for text in (levels.NATIVE_JVM_REASON, levels.NATIVE_JVM_SRID_REASON):
        assert (
            "register_family(" in text
            and "level='L1'" in text
            and "geometry='native'" in text
        )
    assert "level='L1'" in levels.native_jvm_forced_note(F["gbx_bng_polyfill"])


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
def test_a_resolution_is_typed_text_so_both_the_index_and_the_size_name_work(name):
    """A SQL function has one type per parameter. The row declares `("INT", "STRING")`; the JVM function reads the digits of an
    index and a size name alike (`Coerce.bngResolution(.., digitStrings = true)`, `Custom_GridSpec.asResolution`), as the Python
    level does, so the wrapper types it STRING and an INT argument arrives as its digits.
    """
    fn = F[name]
    ddl = _ddl(name)[1][0]
    assert "resolution STRING" in ddl and "resolution INT" not in ddl
    # a parameter that is not a number-or-text one keeps its type
    for p in fn.params:
        if p.name != "resolution" and not p.is_geometry:
            assert sqlwrap.accepts_number_and_text(p) is False, p.name
    assert sqlwrap.accepts_number_and_text(
        next(p for p in fn.params if p.name == "resolution")
    )


def test_a_wkb_session_wrapper_keeps_the_manifests_first_type():
    fn = F["gbx_bng_polyfill"]
    assert sqlwrap._sig(fn).startswith("geom BINARY, resolution INT")
    assert sqlwrap._sig(fn, True) == "geom GEOMETRY(ANY), resolution INT"
    assert sqlwrap._sig(fn, True, True) == "geom GEOMETRY(ANY), resolution STRING"


def test_a_result_wrapper_takes_one_trailing_null_default_and_refuses_two():
    fn = F["gbx_st_transformcrs"]
    p = fn.params[1]
    two = dataclasses.replace(
        fn,
        min_args=1,
        params=(fn.params[0], dataclasses.replace(p, default="NULL"), fn.params[2]),
    )
    with pytest.raises(ValueError, match="one trailing NULL-default"):
        sqlwrap.result_wrapper(two, "f({args})", "BINARY", native=True)
    stub = JvmStub()
    assert "NULL-default" in (jvm.install_l1(stub, two, _caps()) or "")


@pytest.mark.parametrize(
    "name,rule,srid",
    [
        ("gbx_custom_centroid", "grid", "grid.srid"),
        ("gbx_st_legacyaswkb", "arg:geom", "geom.srid"),
    ],
)
def test_a_result_whose_srid_is_a_struct_field_is_set_in_sql(name, rule, srid):
    fn = F[name]
    assert fn.geometry_srid == rule
    stub, sql = _ddl(name)
    call = f"gbx__l1_{name[len('gbx_'):]}("
    jvm_call = next(
        s
        for s in re.findall(rf"{re.escape(call)}[^()]*(?:\([^()]*\))?[^()]*\)", sql[0])
    )
    g = f"st_geomfromewkb({jvm_call})"
    assert sql[0].endswith(
        f"RETURNS GEOMETRY(ANY) RETURN IF(COALESCE({srid}, 0) > 0, st_setsrid({g}, {srid}), {g})"
    ), sql[0]
    # the JVM function reads no geometry here, so nothing is typed GEOMETRY on the way in
    assert "st_asewkb" not in sql[0]


def test_a_geometry_wrapper_is_not_built_in_a_wkb_session():
    for name in HAS_FORM:
        if name == "gbx_rst_boundingbox":
            continue  # a tile function: its dispatch wrapper exists in both modes (below)
        stub, sql = _ddl(name, mode="wkb")
        assert sql == [], name  # the bare companion under the SQL name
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
    assert any("GEOMETRY(ANY)" in s and "st_asewkb(geom)" in s for s in forced.sql_text)
    assert any("takes a GEOMETRY alone" in note for note in res.notes), res.notes


def test_forcing_the_jvm_level_of_a_table_function_is_refused_with_the_reason(forced):
    with pytest.raises(RuntimeError, match="forced L1 failed") as err:
        manager.register(
            forced,
            only=["gbx_bng_tessellateexplode"],
            geometry="native",
            _levels={"gbx_bng_tessellateexplode": ("L1", "-")},
        )
    assert "cannot wrap an aggregate or a table function" in str(err.value)


def test_a_native_session_without_a_force_registers_the_python_level(
    forced, monkeypatch
):
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.jvm.install_l1",
        lambda spark, fn, caps: pytest.fail("the JVM form is never a default"),
    )
    from databricks.labs.gbx.manager import l3

    monkeypatch.setattr(l3, "register_l3", lambda *a, **k: None)
    res = manager.register(forced, only=HAS_FORM[:3], geometry="native")
    assert {c.level for c in res.values()} == {"L3"}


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


@pytest.mark.integration
@pytest.mark.parametrize(
    "crs,transform_args",
    [
        ("EPSG:32633", (500000.0, 5500000.0, 100.0, 100.0)),
        ("EPSG:4326", (10.0, 50.0, 0.1, 0.1)),
        ("ESRI:54008", (-1000000.0, 5000000.0, 1000.0, 1000.0)),
        (None, (10.0, 50.0, 0.1, 0.1)),
    ],
    ids=["utm", "geographic", "esri", "no-crs"],
)
def test_the_boundingbox_bytes_of_the_jvm_are_the_bytes_of_the_python_level(
    jvm_spark, crs, transform_args
):
    """Same polygon, same vertices in the same order, byte for byte: the native companion against the Python level in a native
    session, and (for a raster with no CRS) the plain companion against the Python level in a wkb session.
    """
    from rasterio.transform import from_origin

    from databricks.labs.gbx.manager import jvm as mjvm

    spec = F["gbx_rst_boundingbox"].levels["L1"]
    for fqn, name in (
        (spec["native_companion"], "gbx__l1_rst_boundingbox"),
        (spec["companion"], "gbx_rst_boundingbox"),
        (F["gbx_rst_fromcontent"].levels["L1"]["companion"], "gbx_rst_fromcontent"),
    ):
        assert mjvm.install_companion(jvm_spark, fqn, name) is None
    content = _tile_bytes(crs, from_origin(*transform_args))
    jvm_spark.createDataFrame(
        [(bytearray(content),)], "content binary"
    ).createOrReplaceTempView("_gbx_bbox_bytes")
    row = jvm_spark.sql(
        "SELECT gbx_rst_boundingbox(t) AS plain, gbx__l1_rst_boundingbox(t) AS native "
        "FROM (SELECT gbx_rst_fromcontent(content, 'GTiff') AS t FROM _gbx_bbox_bytes)"
    ).collect()[0]
    assert bytes(row["native"]) == _python_box(content, native=True)
    if crs is None:
        # the plain form answered NULL for a raster with no CRS; it now gives the box, as the Python level does
        assert row["plain"] is not None
        assert bytes(row["plain"]) == _python_box(content, native=False)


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
