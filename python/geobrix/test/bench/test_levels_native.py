"""The NK set (`bench/levels_native.py`): the A/B of the four native-mode SQL kernels and of the sixteen JVM forms, and what the
levels harness does for it."""

import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.bench import levels
from databricks.labs.gbx.bench import levels_forms as lf
from databricks.labs.gbx.bench import preflight
from databricks.labs.gbx.manager import levels as mlevels

KERNEL_FNS = {
    "gbx_st_crs",
    "gbx_st_setcrs",
    "gbx_st_makevalid",
    "gbx_h3_cell_bbox",
}
# the scalars with a native JVM form (`manager.jvm.install_l1` in native mode); `gbx_st_transformcrs` has no kernel (it is in `JVM_FNS` only)
JVM_FNS = {
    "gbx_bng_centroid",
    "gbx_bng_pointascell",
    "gbx_bng_geomkring",
    "gbx_bng_geomkloop",
    "gbx_bng_polyfill",
    "gbx_bng_tessellate",
    "gbx_custom_pointascell",
    "gbx_custom_geomkring",
    "gbx_custom_geomkloop",
    "gbx_custom_polyfill",
    "gbx_custom_centroid",
    "gbx_st_legacyaswkb",
    "gbx_rst_boundingbox",
    "gbx_st_transformcrs",
    "gbx_bng_cellunion",
    "gbx_bng_cellintersection",
}
FNS = (
    KERNEL_FNS | JVM_FNS
)  # transformcrs: a JVM form, no kernel (the built-in ignores the area of use)


def test_every_function_has_one_l3_form_per_shape_and_one_form_of_each_other_level_it_has():
    forms = lf.FORMS["NK"]
    assert {f.fn for f in forms} == FNS
    for fn in FNS:
        mine = [f for f in forms if f.fn == fn]
        want = (
            {"L3"}
            | ({"L0"} if fn in KERNEL_FNS else set())
            | ({"L1"} if fn in JVM_FNS else set())
        )
        assert {f.level for f in mine} == want, fn
        assert len({lf.form_id(f) for f in mine}) == len(
            mine
        )  # unique ids: --levels-forms picks one
        for f in mine:
            assert levels.is_native_form(f)
            assert f.input in lf.INPUTS and (f.input in lf.BASE_ROWS)
            assert "{" not in f.sql.replace("{src}", ""), f.sql
        # each pair differs in the level only: same SQL, same input
        for shape in {f.sql for f in mine}:
            assert {f.level for f in mine if f.sql == shape} >= {"L3"}
            assert len({f.level for f in mine if f.sql == shape}) >= 2, fn


def test_the_jvm_forms_are_named_native_l1_and_pair_with_native_l3():
    ids = {lf.form_id(f) for f in lf.FORMS["NK"]}
    for fn in JVM_FNS:
        assert f"{fn}:native-l1" in ids and f"{fn}:native-l3" in ids, fn
    # a table function has no native JVM form, so no form of it is timed against the Python level
    man = manifest.load().functions
    assert not any(man[f.fn].kind == "generator" for f in lf.FORMS["NK"])
    assert (
        man["gbx_bng_tessellate"].kind == "scalar" and "gbx_bng_tessellate" in JVM_FNS
    )


def test_the_plain_wkb_legs_pair_l1_with_l3_over_binary_in_a_native_session():
    ids = {lf.form_id(f): f for f in lf.FORMS["NK"]}
    for fn in ("gbx_bng_polyfill", "gbx_st_transformcrs"):
        l1, l3 = ids[f"{fn}:native-wkb-l1"], ids[f"{fn}:native-wkb-l3"]
        assert (l1.level, l3.level) == ("L1", "L3")
        assert l1.sql == l3.sql and l1.input == l3.input
        assert "st_asbinary(" in l1.sql and "AS GEOMETRY" not in l1.sql
        assert levels.is_native_form(l1)
        # the GEOMETRY pair of the function is still there, with a different SQL
        assert ids[f"{fn}:native-l1"].sql != l1.sql


def test_a_jvm_form_runs_on_dedicated_compute_only_and_needs_the_jar():
    for f in lf.FORMS["NK"]:
        if f.level == "L1":
            assert f.computes == ("dedicated",), f.fn
            assert f.level in levels._JVM_LEVELS
        if f.level == "L3":
            assert "serverless" in f.computes


# a native default level of the JVM form: its result is a geometry the JVM wraps completely (a fixed SRID, no geometry argument),
# so a native session already runs it there; this set A/Bs it against the Python level to keep or end that
NATIVE_DEFAULT_L1 = {"gbx_bng_centroid"}


def test_a_jvm_form_names_a_function_whose_native_form_exists_and_is_no_default():
    from databricks.labs.gbx.manager import levels as mlevels

    man = manifest.load().functions
    for f in lf.FORMS["NK"]:
        if f.level != "L1":
            continue
        fn = man[f.fn]
        assert mlevels.native_jvm_form_gap(fn) is None, f.fn
        assert "L1" in fn.levels
        # the manager does not pick it by itself in a native session
        assert (
            mlevels.native_jvm_skip(fn) is not None
            or f.fn in NATIVE_DEFAULT_L1
            or not (fn.takes_geometry or fn.returns_geometry)
        ), f.fn


def test_a_kernel_form_names_a_function_whose_kernel_is_native_only_and_runs_where_sql_functions_do():
    man = manifest.load().functions
    for f in lf.FORMS["NK"]:
        if f.fn not in KERNEL_FNS or f.level == "L1":
            continue
        assert "native" in mlevels.l0_modes(man[f.fn])
        assert (
            "serverless" in f.computes
        )  # an L0 form's own probe says where it cannot run


def test_a_native_form_registers_in_native_mode_at_the_forced_level_and_a_mode_change_forgets_the_others(
    monkeypatch,
):
    calls = []

    def fake_register(spark, **kw):
        calls.append(kw)

    monkeypatch.setattr("databricks.labs.gbx.register", fake_register)
    ctx = levels._Ctx(
        spark=object(),
        warmup=0,
        measured=1,
        corpus="",
        schema=None,
        uc=None,
        registered={},
    )
    ctx.registered["gbx_bng_kring"] = ("L3", "c0")
    f0 = next(f for f in lf.FORMS["NK"] if f.fn == "gbx_st_crs" and f.level == "L0")
    levels._register_form(ctx, f0)
    assert (
        calls[-1]["_levels"] == {"gbx_st_crs": ("L0", "-")}
        and calls[-1]["geometry"] == "native"
    )
    assert ctx.geometry == "native" and ctx.registered == {"gbx_st_crs": ("L0", "-")}
    levels._register_form(ctx, f0)  # nothing changed: no second registration
    assert len(calls) == 1
    other = next(f for f in lf.FORMS["S"] if f.level == "L3")
    levels._register_form(ctx, other)  # a wkb form: the mode goes back
    assert calls[-1]["geometry"] == "wkb" and ctx.geometry == "wkb"


def _ctx_with_fake_register(monkeypatch, installs):
    """A context whose `register` records its calls and records what the manager would: `installs(kw)` gives the level."""
    from databricks.labs.gbx import _api

    spark = type("S", (), {})()
    calls = []

    def fake_register(s, **kw):
        calls.append(kw)
        for fn, (level, variant) in (kw.get("_levels") or {}).items():
            _api.chosen(s)[fn] = (installs(kw, level), variant)

    monkeypatch.setattr("databricks.labs.gbx.register", fake_register)
    ctx = levels._Ctx(
        spark=spark,
        warmup=0,
        measured=1,
        corpus="",
        schema=None,
        uc=None,
        registered={},
    )
    return ctx, calls, _api.chosen(spark)


def test_an_l3_form_registers_again_when_the_session_has_the_function_at_another_level(
    monkeypatch,
):
    """The context remembers what it asked for; the function may have been registered at the JVM level since (a form of another
    leg, a default registration). An L3 form that trusted its memory timed the JVM from the 4x rung on.
    """
    ctx, calls, chosen = _ctx_with_fake_register(monkeypatch, lambda kw, level: level)
    l3 = next(
        f for f in lf.FORMS["NK"] if f.fn == "gbx_st_transformcrs" and f.level == "L3"
    )
    levels._register_form(ctx, l3)
    levels._register_form(ctx, l3)  # nothing changed: no second registration
    assert len(calls) == 1
    chosen["gbx_st_transformcrs"] = ("L1", "-")  # the session changed behind its back
    levels._register_form(ctx, l3)
    assert len(calls) == 2
    assert calls[-1]["_levels"] == {"gbx_st_transformcrs": ("L3", "-")}
    assert chosen["gbx_st_transformcrs"][0] == "L3"


def test_an_l3_form_is_an_error_when_the_session_registers_the_jvm_level_instead(
    monkeypatch,
):
    ctx, calls, _ = _ctx_with_fake_register(monkeypatch, lambda kw, level: "L1")
    l3 = next(
        f for f in lf.FORMS["NK"] if f.fn == "gbx_st_transformcrs" and f.level == "L3"
    )
    with pytest.raises(
        RuntimeError, match="forces L3 and the session registered it at L1"
    ):
        levels._register_form(ctx, l3)


def test_the_preflight_does_not_pretend_to_run_a_native_form_locally(
    spark_session_local, tmp_path
):
    failures, skipped = preflight.probe_failures(
        spark_session_local, "NK", str(tmp_path), rows=4
    )
    assert failures == []
    native = [s for s in skipped if "native session" in s]
    assert len(native) == len(lf.FORMS["NK"]), skipped


def test_the_l0_form_is_not_applicable_where_the_session_cannot_create_sql_functions(
    monkeypatch,
):
    from databricks.labs.gbx.manager import capabilities

    monkeypatch.setattr(capabilities, "sql_functions_supported", lambda spark: False)
    ctx = levels._Ctx(
        spark=object(),
        warmup=0,
        measured=1,
        corpus="",
        schema=None,
        uc=None,
        registered={},
    )
    f0 = next(f for f in lf.FORMS["NK"] if f.level == "L0")
    assert "cannot create SQL functions" in levels._cannot_run_here(f0, None, ctx)
    f3 = next(f for f in lf.FORMS["NK"] if f.level == "L3")
    assert levels._cannot_run_here(f3, None, ctx) is None


def test_a_supervised_rung_hands_the_geometry_mode_back_so_the_next_form_registers_again(
    spark_session_local, monkeypatch
):
    """Forms of a set run one after another, each rung on a copy of the run's state. A rung that changed the geometry mode
    must hand it back, or the form after it (a wkb form after a native one) runs on the function the last mode registered.
    """
    from unittest import mock

    from databricks.labs.gbx.bench.levels import Form

    modes = []
    monkeypatch.setattr(
        "databricks.labs.gbx.register", lambda spark, **kw: modes.append(kw["geometry"])
    )
    sql = "SELECT 1 AS n, 1 AS fp, 1 AS n_out"
    forms = [
        Form(
            "NBT",
            "gbx_st_crs",
            "L3",
            v,
            "none",
            sql=sql,
            computes=("dedicated", "standard", "serverless"),
        )
        for v in ("wkb", "native", "wkb@rev", "native@rev")
    ]
    with mock.patch.dict(lf.FORMS, {"NBT": forms}):
        got = levels.run_mvp(
            spark_session_local,
            "NBT",
            "t",
            0,
            1,
            corpus="",
            schema=None,
            scales=(1,),
            where="test",
        )
    assert [r.status for r in got] == ["ok"] * 4, [r.failure_mode for r in got]
    assert modes == ["wkb", "native", "wkb", "native"]


def test_the_l0_note_says_why_a_session_cannot_create_sql_functions(monkeypatch):
    from databricks.labs.gbx.manager import capabilities

    monkeypatch.setattr(capabilities, "sql_functions_supported", lambda spark: False)
    monkeypatch.setattr(
        capabilities, "sql_functions_why", lambda spark: "ParseException: no SQL UDF"
    )
    ctx = levels._Ctx(
        spark=object(),
        warmup=0,
        measured=1,
        corpus="",
        schema=None,
        uc=None,
        registered={},
    )
    f0 = next(f for f in lf.FORMS["NK"] if f.level == "L0")
    assert levels._cannot_run_here(f0, None, ctx).endswith(
        "(ParseException: no SQL UDF)"
    )


def test_the_l0_form_runs_where_the_session_creates_sql_functions(monkeypatch):
    """`detect(need_jvm=False)` never probes, so it cannot be what judges the kernel level: the probe is."""
    from databricks.labs.gbx.manager import capabilities

    monkeypatch.setattr(capabilities, "sql_functions_supported", lambda spark: True)
    ctx = levels._Ctx(
        spark=object(),
        warmup=0,
        measured=1,
        corpus="",
        schema=None,
        uc=None,
        registered={},
    )
    f0 = next(f for f in lf.FORMS["NK"] if f.level == "L0")
    assert levels._cannot_run_here(f0, None, ctx) is None


def test_the_chip_input_is_built_in_a_wkb_session_and_the_run_mode_comes_back(
    monkeypatch,
):
    """Delta refuses GEOMETRY(ANY): the BNG chips of the cell-union forms are stored as BINARY, whatever mode the run is in."""
    from databricks.labs.gbx import _api
    from databricks.labs.gbx.bench import levels_jvm

    calls = []
    monkeypatch.setattr(_api, "geometry_mode", lambda spark: "native")
    monkeypatch.setattr(
        "databricks.labs.gbx.register", lambda spark, **kw: calls.append(kw)
    )
    monkeypatch.setattr(lf, "INPUTS", {**lf.INPUTS, "bng_polys": lambda *a: "polys"})
    monkeypatch.setattr(levels_jvm, "_register_shift", lambda spark: None)
    monkeypatch.setattr(lf, "_table", lambda *a, **k: "chips")
    assert levels_jvm._bng_chips(object(), 100, "", None) == "chips"
    assert [c["geometry"] for c in calls] == ["wkb", "native"]
