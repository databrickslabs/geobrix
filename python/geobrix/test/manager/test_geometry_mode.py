"""The ``geometry=`` mode of ``register`` and what it changes at registration, on a session stub (no native types).

The native types themselves are covered by ``test/spatial_types`` (``gbx:test:pyrx --spatial-types``, PySpark 4.2). Here: the mode is
kept per session, a bad value and ``target="uc"`` refuse with a Fix, the JVM level is skipped for a geometry input in
native mode, a SQL wrapper never types a geometry in native mode, and a mode switch registers again the names it changes.
"""

import dataclasses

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


@pytest.fixture(autouse=True)
def _no_native_types_needed(monkeypatch):
    """A stub session has no GEOMETRY type (the host PySpark is 4.0): a native registration here keeps the function it was
    given. What the adapters make of it is ``test/spatial_types/test_output_forms.py``, on PySpark 4.2.
    """
    from databricks.labs.gbx import _native_out

    monkeypatch.setattr(_native_out, "adapt_udf", lambda f, plan, rt=None: f)
    monkeypatch.setattr(_native_out, "adapt_udtf", lambda f, plan: f)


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


def test_a_native_session_takes_the_jvm_form_for_a_geometry_input_it_was_measured_on(
    monkeypatch,
):
    fn = MAN.functions["gbx_bng_polyfill"]  # a geometry input, JVM first
    assert fn.takes_geometry and levels.order(fn)[0] == "L1"
    assert levels.select(fn, _caps()).level == "L1"
    assert levels.select(fn, _caps(), geometry="wkb").level == "L1"
    # measured faster (6.2x to 8.5x): the native default, which takes a GEOMETRY
    choice = levels.select(fn, _caps(), geometry="native")
    assert choice.level == "L1" and not choice.reasons
    # a geometry input the table does not list keeps the Python level, which takes every form
    monkeypatch.delitem(levels.NATIVE_PREFERENCE, "gbx_bng_polyfill")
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
        "gbx_rst_samplepoints",
        "gbx_rst_fromfile",
        "gbx_rst_viewshed",
        "gbx_rst_rasterize",
        "gbx_st_triangulate",
        "gbx_st_subdivide",
        "gbx_st_asmvt",
    ):
        assert expected in names, expected
    assert "gbx_bng_cellarea" not in names and "gbx_rst_width" not in names
    # the three array twins hold geometries in an ARRAY<BINARY> and an array of structs: the manifest marks them
    for twin in (
        "gbx_st_coverageisvalid_array",
        "gbx_st_coverageinvalidedges_array",
        "gbx_st_asmvt_array",
    ):
        assert twin in names, twin
        assert any(p.geometry for p in MAN.functions[twin].params), twin
    assert (
        len(names) == 59
    )  # the survey's count: a function that takes a geometry and is missed here is missed everywhere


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


# ---------------------------------------------------------------------------------------------------------------------
# No geometry-taking site bypasses the shared parser (the manifest says which functions take a geometry)
# ---------------------------------------------------------------------------------------------------------------------


def _modules_of_geometry_functions():
    """The modules the light (session) level of every geometry-taking function resolves its code from. (A Unity Catalog
    handler receives the types its signature declares, ``BINARY`` for a geometry in an array, never a native value.)
    """
    from collections.abc import Mapping

    mods = set()

    def walk(spec):
        for v in spec.values():
            if isinstance(v, str) and ":" in v and v.startswith("databricks."):
                mods.add(v.partition(":")[0])
            elif isinstance(v, Mapping):
                walk(v)

    for fn in MAN.functions.values():
        if fn.takes_geometry:
            walk(fn.levels.get("L3", {}))
    return sorted(mods)


def _geometry_names():
    """The names the manifest gives to geometry inputs (parameter names, and the geometry key of an MVT feature)."""
    names = {"geom", "geometry"}
    for fn in MAN.functions.values():
        names |= {p.name for p in fn.params if p.is_geometry}
    return names


def bytes_calls_on_geometry(source: str, geometry_names) -> list:
    """The ``bytes(x)`` calls in ``source`` whose argument is a geometry input: ``x`` is (or is a member of, or is an item
    of) a name in ``geometry_names``. ``bytes(g)`` raises on a native value, so a geometry goes through the shared parser
    (``_geom.geom_to_wkb`` or ``parse_geom``), which passes WKB bytes on unchanged. Returns ``(line, text)`` pairs.
    """
    import ast

    tree = ast.parse(source)
    found = []

    def roots(node):
        return {n.id for n in ast.walk(node) if isinstance(n, ast.Name)} | {
            n.value
            for n in ast.walk(node)
            if isinstance(n, ast.Constant) and isinstance(n.value, str)
        }

    for func in [
        n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.Lambda))
    ]:
        # the loop and comprehension variables that iterate over a geometry name
        aliases = set(geometry_names)
        for n in ast.walk(func):
            if isinstance(n, (ast.comprehension, ast.For)) and roots(n.iter) & aliases:
                aliases |= {t.id for t in ast.walk(n.target) if isinstance(t, ast.Name)}
        for n in ast.walk(func):
            if (
                isinstance(n, ast.Call)
                and isinstance(n.func, ast.Name)
                and n.func.id == "bytes"
                and len(n.args) == 1
                and roots(n.args[0]) & aliases
            ):
                found.append((n.lineno, ast.unparse(n)))
    return sorted(set(found))


def test_the_guard_finds_the_bypass_it_exists_for():
    old = (
        "def _array_coverage(geoms, gap_width, kernel, fn):\n"
        "    members = [bytes(g) for g in geoms if g is not None]\n"
        "def _asmvt_array_udf(features, layer_name, extent=None):\n"
        '    feats = [{"geometry": bytes(r["geom"])} for r in features]\n'
        "def fine(tile):\n"
        "    return bytes(tile.raster)\n"
    )
    hits = bytes_calls_on_geometry(old, _geometry_names())
    assert [t for _, t in hits] == ["bytes(g)", "bytes(r['geom'])"]


def test_no_function_that_takes_a_geometry_calls_bytes_on_it():
    import importlib.util

    offenders = []
    for mod in _modules_of_geometry_functions():
        spec = importlib.util.find_spec(mod)
        source = open(spec.origin, encoding="utf-8").read()
        for line, text in bytes_calls_on_geometry(source, _geometry_names()):
            offenders.append(f"{mod}:{line}: {text}")
    assert offenders == [], (
        "a geometry input read with bytes() refuses a native GEOMETRY / GEOGRAPHY value; "
        "use _geom.geom_to_wkb or _geom.parse_geom: " + "; ".join(offenders)
    )


# ---------------------------------------------------------------------------------------------------------------------
# A registration changes with the mode (Review Focus 3), and a failed one changes nothing
# ---------------------------------------------------------------------------------------------------------------------


@pytest.fixture
def jvm_session(monkeypatch):
    """A session stub that has a JAR: the JVM level installs (recorded) for the names that have one."""
    monkeypatch.setenv("GBX_REGISTER_WORKERS", "1")
    monkeypatch.setattr(
        capabilities, "detect", lambda spark, need_jvm=False: _caps(jar=True)
    )
    installed_l1 = []
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.jvm.install_l1",
        lambda spark, fn, caps: installed_l1.append(fn.sql_name),
    )
    stub = ConnectStub()
    stub.installed_l1 = installed_l1
    return stub


def test_a_mode_switch_keeps_a_measured_native_default_at_the_jvm_level(jvm_session):
    stub = jvm_session
    manager.register(stub, only=["gbx_bng_polyfill", "gbx_st_crs"])
    assert stub.installed_l1 == ["gbx_bng_polyfill"]
    native = manager.register(stub, only=["gbx_st_crs"], geometry="native")
    # a native default: the JVM form comes again, wrapped to take a GEOMETRY; the kernel replaces the Python level of the other name
    assert (
        native["gbx_bng_polyfill"].level == "L1"
        and not native["gbx_bng_polyfill"].reasons
    )
    assert native["gbx_st_crs"].level == "L0"
    assert stub.installed_l1 == ["gbx_bng_polyfill", "gbx_bng_polyfill"]
    wkb = manager.register(stub, only=["gbx_st_crs"], geometry="wkb")
    assert wkb["gbx_bng_polyfill"].level == "L1" and wkb["gbx_st_crs"].level == "L3"


def test_a_mode_switch_moves_a_name_between_the_jvm_and_the_python_level(
    jvm_session, monkeypatch
):
    # a name the native table does not list keeps the Python level in a native session (it takes every geometry form)
    monkeypatch.delitem(levels.NATIVE_PREFERENCE, "gbx_bng_polyfill")
    stub = jvm_session
    first = manager.register(stub, only=["gbx_bng_polyfill", "gbx_st_crs"])
    assert first["gbx_bng_polyfill"].level == "L1"
    assert (
        stub.installed_l1 == ["gbx_bng_polyfill"]
        and "gbx_bng_polyfill" not in stub.registered
    )

    native = manager.register(stub, only=["gbx_st_crs"], geometry="native")
    # the geometry name that was not asked for comes again, now at the Python level, and the JVM level is not used
    assert native["gbx_bng_polyfill"].level == "L3"
    assert any(
        levels.NATIVE_JVM_REASON in r for r in native["gbx_bng_polyfill"].reasons
    )
    assert stub.installed_l1 == ["gbx_bng_polyfill"]
    assert "gbx_bng_polyfill" in stub.registered
    assert _api.chosen(stub)["gbx_bng_polyfill"][0] == "L3"

    wkb = manager.register(stub, only=["gbx_st_crs"], geometry="wkb")
    assert wkb["gbx_bng_polyfill"].level == "L1"
    assert stub.installed_l1 == ["gbx_bng_polyfill", "gbx_bng_polyfill"]
    assert _api.chosen(stub)["gbx_bng_polyfill"][0] == "L1"


def _viewshed_wrappers(monkeypatch, form="engine-c1"):
    """The CREATE FUNCTION text of ``gbx_rst_viewshed``, for a session of each mode, FILE supported."""
    fn = MAN.functions["gbx_rst_viewshed"]
    ddls = []
    monkeypatch.setattr(capabilities, "_sql_functions", lambda spark: True)
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.jvm._create_wrapper",
        lambda spark, fn_, ddl: ddls.append(ddl),
    )
    monkeypatch.setattr(l3, "register_engine_c0", lambda *a, **k: None)
    monkeypatch.setattr(
        "databricks.labs.gbx.ds.file_gbx.file_ref_sql",
        lambda tile, spark=None: f"try_to_file({tile}.path)",
    )
    out = {}
    stub = ConnectStub()
    for mode in ("wkb", "native", "wkb"):
        _api.set_geometry_mode(stub, mode)
        ddls.clear()
        l3.register_l3_engine(stub, fn, form)
        out.setdefault(mode, []).append(list(ddls))
    return out


@pytest.mark.parametrize("form", ["engine-c0", "engine-c1"])
def test_viewshed_keeps_its_file_reference_wrapper_in_native_mode(monkeypatch, form):
    """FILE input in native mode: the wrapper that mints the FILE reference stays, its observer typed GEOMETRY and passed
    as the native struct; wkb mode keeps the BINARY wrapper, and switching back restores it.
    """
    out = _viewshed_wrappers(monkeypatch, form)
    wkb_ddl, native_ddl = out["wkb"][0][0], out["native"][0][0]
    assert "observer_geom BINARY" in wkb_ddl and "st_srid(" not in wkb_ddl
    assert "try_to_file(tile.path)" in wkb_ddl
    assert "observer_geom GEOMETRY(ANY)" in native_ddl
    assert "try_to_file(tile.path)" in native_ddl  # the FILE reference is still minted
    assert (
        "named_struct('srid', st_srid(observer_geom), 'wkb', st_asbinary(observer_geom))"
        in native_ddl
    )
    assert native_ddl != wkb_ddl
    assert out["wkb"][1][0] == wkb_ddl  # and back to the wkb wrapper, byte for byte
    # the other parameters keep their types and defaults
    assert "observer_height DOUBLE" in native_ddl


def test_viewshed_without_file_support_registers_untyped_in_native_mode(monkeypatch):
    """Where FILE is not supported the wrapper would carry nothing, so the light UDF takes every form of the observer."""
    fn = MAN.functions["gbx_rst_viewshed"]
    wrappers = []
    monkeypatch.setattr(capabilities, "_sql_functions", lambda spark: True)
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.jvm._create_wrapper",
        lambda spark, fn_, ddl: wrappers.append(ddl),
    )
    monkeypatch.setattr(l3, "register_engine_c0", lambda *a, **k: None)
    monkeypatch.setattr(
        "databricks.labs.gbx.ds.file_gbx.file_ref_sql", lambda tile, spark=None: "NULL"
    )
    stub = ConnectStub()
    _api.set_geometry_mode(stub, "native")
    assert l3.untyped_geometry(stub, fn) and not l3.native_wrapper(stub, fn)
    l3.register_l3_engine(stub, fn, "engine-c1")
    assert wrappers == []


def test_a_failed_register_leaves_the_session_in_its_mode_and_registrations(
    jvm_session, monkeypatch
):
    stub = jvm_session
    manager.register(stub, only=["gbx_bng_polyfill", "gbx_st_makevalid", "gbx_st_crs"])
    before = dict(_api.chosen(stub))
    assert before["gbx_bng_polyfill"][0] == "L1"

    seen = []
    real = manager._install_one

    def flaky(spark, caps, fn, choice, forced):
        seen.append((fn.sql_name, _api.geometry_mode(spark), choice.level))
        if fn.sql_name == "gbx_st_crs" and _api.geometry_mode(spark) == "native":
            raise RuntimeError("injected failure")
        return real(spark, caps, fn, choice, forced)

    monkeypatch.setattr(manager, "_install_one", flaky)
    first_time = (
        "gbx_st_explainvalidity"  # registered for the first time by the call that fails
    )
    assert first_time not in before
    stub.sql_text.clear()
    with pytest.raises(RuntimeError, match="injected failure"):
        manager.register(stub, only=["gbx_st_makevalid", first_time], geometry="native")

    # the mode is the one the session had, and the registration state is untouched
    assert _api.geometry_mode(stub) == "wkb"
    assert dict(_api.chosen(stub)) == before
    # the name the failed call registered for the first time is dropped; the names the session had are not
    assert (first_time, "native", "L3") in [
        (n, m, lvl) for n, m, lvl in seen if n == first_time
    ]
    drops = [t for t in stub.sql_text if t.startswith("DROP TEMPORARY FUNCTION")]
    # the native kernel of `gbx_st_makevalid` drops the name before it creates it (its own install, not the restore); the restore drops
    # the name the failed call registered for the first time and no name the session had
    assert sorted(drops) == sorted(
        [
            f"DROP TEMPORARY FUNCTION IF EXISTS {first_time}",
            "DROP TEMPORARY FUNCTION IF EXISTS gbx_st_makevalid",
        ]
    )
    # the names the failed call touched were registered again in wkb mode, at the level each had, the JVM one included
    tail = [t for t in seen if t[1] == "wkb"]
    assert ("gbx_bng_polyfill", "wkb", "L1") in tail
    assert {n for n, _, _ in tail} == {
        "gbx_bng_polyfill",
        "gbx_st_makevalid",
        "gbx_st_crs",
    }  # and the first-time name is not installed again
    assert stub.installed_l1[-1] == "gbx_bng_polyfill"

    # a retry that works moves the session to native, and its mode is what the session says
    monkeypatch.setattr(manager, "_install_one", real)
    again = manager.register(stub, only=["gbx_st_makevalid"], geometry="native")
    assert _api.geometry_mode(stub) == "native"
    assert again["gbx_bng_polyfill"].level == "L1" and again["gbx_st_crs"].level == "L0"


def test_a_failed_probe_leaves_the_mode_too(jvm_session, monkeypatch):
    stub = jvm_session
    manager.register(stub, only=["gbx_st_crs"])

    def boom(spark, need_jvm=False):
        raise RuntimeError("no capabilities")

    monkeypatch.setattr(capabilities, "detect", boom)
    with pytest.raises(RuntimeError, match="no capabilities"):
        manager.register(stub, only=["gbx_st_crs"], geometry="native")
    assert _api.geometry_mode(stub) == "wkb"


def test_a_mode_switch_selects_a_native_default_again_for_a_function_with_no_geometry(
    jvm_session,
):
    """`gbx_h3_cell_bbox` takes and returns no geometry, and its native default (the SQL kernel) differs from its wkb one: a mode
    switch registers it again, so the session has the level the mode's table gives."""
    stub = jvm_session
    first = manager.register(stub, only=["gbx_h3_cell_bbox"])
    assert first["gbx_h3_cell_bbox"].level == "L3"
    native = manager.register(stub, only=["gbx_st_crs"], geometry="native")
    assert native["gbx_h3_cell_bbox"].level == "L0"
    wkb = manager.register(stub, only=["gbx_st_crs"], geometry="wkb")
    assert wkb["gbx_h3_cell_bbox"].level == "L3"
    assert _api.chosen(stub)["gbx_h3_cell_bbox"][0] == "L3"


def test_a_failed_register_brings_back_a_level_that_was_forced(
    jvm_session, monkeypatch
):
    """A native JVM form that was asked for (it is no default here) comes back at the JVM level after a failed mode switch: the
    restore does not fall to the Python level the mode's default would give it."""
    monkeypatch.delitem(levels.NATIVE_PREFERENCE, "gbx_bng_polyfill")
    stub = jvm_session
    manager.register(
        stub,
        only=["gbx_bng_polyfill", "gbx_st_crs"],
        geometry="native",
        _levels={"gbx_bng_polyfill": ("L1", "-")},
    )
    assert _api.chosen(stub)["gbx_bng_polyfill"][0] == "L1"
    real = manager._install_one
    seen = []

    def flaky(spark, caps, fn, choice, forced):
        seen.append((fn.sql_name, _api.geometry_mode(spark), choice.level))
        if fn.sql_name == "gbx_st_crs" and _api.geometry_mode(spark) == "wkb":
            raise RuntimeError("injected failure")
        return real(spark, caps, fn, choice, forced)

    monkeypatch.setattr(manager, "_install_one", flaky)
    with pytest.raises(RuntimeError, match="injected failure"):
        manager.register(stub, only=["gbx_st_crs"], geometry="wkb")
    assert _api.geometry_mode(stub) == "native"
    assert _api.chosen(stub)["gbx_bng_polyfill"][0] == "L1"
    assert (
        "gbx_bng_polyfill",
        "native",
        "L1",
    ) in seen  # installed again at the level it had, in the mode it had


def test_a_failed_register_on_serverless_brings_back_a_native_kernel(monkeypatch):
    """The restore runs the SQL-function probe a full registration runs, so a Serverless session's native kernel comes back as a
    kernel, not at the Python level."""
    from databricks.labs.gbx.manager import capabilities as caps_mod

    monkeypatch.setenv("GBX_REGISTER_WORKERS", "1")
    serverless = _caps(jar=False)
    serverless = dataclasses.replace(
        serverless, serverless=True, connect=True, sql_functions=False
    )
    monkeypatch.setattr(caps_mod, "detect", lambda spark, need_jvm=False: serverless)
    monkeypatch.setattr(caps_mod, "sql_functions_supported", lambda spark: True)
    stub = ConnectStub()
    manager.register(stub, only=["gbx_st_crs"], geometry="native")
    assert _api.chosen(stub)["gbx_st_crs"][0] == "L0"
    real = manager._install_one

    def flaky(spark, caps, fn, choice, forced):
        if fn.sql_name == "gbx_bng_polyfill" and _api.geometry_mode(spark) == "wkb":
            raise RuntimeError("injected failure")
        return real(spark, caps, fn, choice, forced)

    monkeypatch.setattr(manager, "_install_one", flaky)
    with pytest.raises(RuntimeError, match="injected failure"):
        manager.register(stub, only=["gbx_bng_polyfill"], geometry="wkb")
    assert _api.geometry_mode(stub) == "native"
    assert _api.chosen(stub)["gbx_st_crs"][0] == "L0"
