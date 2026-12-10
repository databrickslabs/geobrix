"""The NK set (`bench/levels_native.py`): the A/B of the five native-mode SQL kernels, and what the levels harness does for it."""

from databricks.labs.gbx import manifest
from databricks.labs.gbx.bench import levels
from databricks.labs.gbx.bench import levels_forms as lf
from databricks.labs.gbx.bench import preflight
from databricks.labs.gbx.manager import levels as mlevels

FNS = {
    "gbx_st_crs",
    "gbx_st_setcrs",
    "gbx_st_transformcrs",
    "gbx_st_makevalid",
    "gbx_h3_cell_bbox",
}


def test_every_kernel_function_has_one_l3_and_one_l0_form_per_shape():
    forms = lf.FORMS["NK"]
    assert {f.fn for f in forms} == FNS
    for fn in FNS:
        mine = [f for f in forms if f.fn == fn]
        assert (
            sorted(f.level for f in mine).count("L0")
            == sorted(f.level for f in mine).count("L3")
            >= 1
        )
        assert len({lf.form_id(f) for f in mine}) == len(
            mine
        )  # unique ids: --levels-forms picks one
        for f in mine:
            assert f.variant.split("@")[0] == levels.NATIVE_VARIANT
            assert f.input in lf.INPUTS and (f.input in lf.BASE_ROWS)
            assert "{" not in f.sql.replace("{src}", ""), f.sql
        # the pair differs in the level only: same SQL, same input
        for shape in {f.sql for f in mine}:
            assert {f.level for f in mine if f.sql == shape} == {"L0", "L3"}


def test_a_kernel_form_names_a_function_whose_kernel_is_native_only_and_runs_where_sql_functions_do():
    man = manifest.load().functions
    for f in lf.FORMS["NK"]:
        assert mlevels.l0_modes(man[f.fn]) == ("native",)
        if f.level == "L0":
            assert (
                "serverless" not in f.computes
            )  # no SQL functions there: not applicable by design
        else:
            assert "serverless" in f.computes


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

    class Caps:
        sql_functions = False

    monkeypatch.setattr(capabilities, "detect", lambda spark, need_jvm=False: Caps())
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
