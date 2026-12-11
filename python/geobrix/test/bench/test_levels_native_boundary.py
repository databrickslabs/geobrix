"""The NB set (`bench/levels_native_boundary.py`): the boundary of native mode per family against wkb mode, and the native pipeline."""

from databricks.labs.gbx import manifest
from databricks.labs.gbx.bench import levels
from databricks.labs.gbx.bench import levels_forms as lf
from databricks.labs.gbx.bench import levels_native_boundary as nb


def test_every_function_has_a_wkb_a_bridge_and_a_native_form_and_a_geometry_argument_has_two_floors():
    forms = lf.FORMS["NB"]
    for spec in nb.SPECS:
        mine = {f.variant for f in forms if f.fn == spec.fn and not f.run}
        base = {"wkb", "wkb-bridge", "native"}
        want = (
            base
            | {v + "-rev" for v in base}
            | ({"floor", "native-floor"} if spec.geom_in else set())
        )
        assert mine == want, spec.fn
    ids = [lf.form_id(f) for f in forms]
    assert len(ids) == len(set(ids))  # `--levels-forms` picks one


def test_the_forms_name_manifest_functions_and_inputs_the_harness_builds():
    man = manifest.load().functions
    for f in lf.FORMS["NB"]:
        assert f.fn in man, f.fn
        assert f.input in lf.INPUTS and f.input in lf.BASE_ROWS, f.input
        assert "{" not in f.sql.replace("{src}", ""), f.sql


def test_the_native_forms_are_the_native_variants_and_the_others_run_in_a_wkb_session():
    for f in lf.FORMS["NB"]:
        assert levels.is_native_form(f) == (f.variant.startswith("native")), f.variant
    assert all(not f.register for f in lf.FORMS["NB"] if "floor" in f.variant)


def test_a_wkb_form_takes_bytes_and_a_native_form_a_geometry_and_the_bridge_converts_both_ways():
    spec = next(s for s in nb.SPECS if s.fn == "gbx_st_simplifypreservetopology")
    wkb, bridge, native = (
        nb._geom_out(spec, v) for v in ("wkb", "wkb-bridge", "native")
    )
    assert "st_asewkb(st_geomfromwkt(" in wkb and "AS GEOMETRY(ANY)" not in wkb
    assert "st_asewkb(CAST(st_geomfromwkt(" in bridge and "st_geomfromewkb(" in bridge
    assert "gbx_st_simplifypreservetopology(CAST(st_geomfromwkt(" in native
    assert "st_geomfromewkb" not in native


def test_a_function_that_takes_no_geometry_has_no_floor_and_is_called_as_it_is():
    spec = next(s for s in nb.SPECS if s.fn == "gbx_quadbin_centroid")
    assert spec.geom_in is None
    assert nb._call(spec, "native") == "gbx_quadbin_centroid(cellid)"


def test_the_pipeline_differs_by_the_function_boundary_only():
    native = nb._pipeline_sql(True, "t", "/p")
    wkb = nb._pipeline_sql(False, "t", "/p")
    assert "gbx_st_simplifypreservetopology(g0, 0.001)" in native
    assert "gbx_st_simplifypreservetopology(st_asewkb(g0), 0.001)" in wkb
    assert "st_geomfromewkb" in wkb and "st_geomfromewkb" not in native
    for sql in (native, wkb):
        assert sql.startswith("CREATE OR REPLACE TABLE t AS") and "st_intersects" in sql
    assert {f.variant for f in lf.FORMS["NB"] if f.run and "pipeline" in f.variant} == {
        "wkb-pipeline",
        "native-pipeline",
        "wkb-pipeline-rev",
        "native-pipeline-rev",
        "native-pipeline-ab",
    }


def test_the_pipeline_input_is_written_under_the_corpus_once():
    assert getattr(lf.INPUTS["nb_census_gpq"], "writes_under_corpus", False)


def test_the_reverse_copies_run_after_the_forward_ones_in_the_opposite_order():
    ids = [f.variant for f in lf.FORMS["NB"] if f.fn == "gbx_quadbin_centroid"]
    assert ids == [
        "wkb",
        "wkb-bridge",
        "native",
        "native-rev",
        "wkb-bridge-rev",
        "wkb-rev",
        "native-ab",
    ]


def test_the_interleaved_form_alternates_the_three_forms_and_answers_with_their_medians(
    monkeypatch,
):
    """One `-ab` form per function: each round runs wkb, bridge and native (the order rotates), registering the mode of each."""
    import itertools

    calls, sqls = [], []

    class Row(list):
        pass

    class Spark:
        def sql(self, text):
            sqls.append(text)
            return self

        def collect(self):
            return [Row([10, 20, 10])]

    monkeypatch.setattr(
        "databricks.labs.gbx.register", lambda spark, **kw: calls.append(kw["geometry"])
    )
    clock = itertools.count()
    monkeypatch.setattr(nb.time, "perf_counter", lambda: float(next(clock)))
    monkeypatch.setenv("GBX_NB_AB_ROUNDS", "4")
    n, fp, n_out = nb.ab_gbx_quadbin_centroid(Spark(), "t")
    assert len(sqls) == 12 and (n, n_out) == (10, 10)
    assert calls[:3] == ["wkb", "wkb", "native"] and calls[3:6] == [
        "wkb",
        "native",
        "wkb",
    ]  # the order rotates
    assert calls[-1] == "native"  # the run leaves the mode its form declared
    assert fp.startswith("ab:") and fp.endswith(
        ",3"
    )  # medians of the 3 rounds after the first
    assert lf.form_id(
        next(f for f in lf.FORMS["NB"] if f.variant == "native-ab")
    ).endswith(":native-ab")
