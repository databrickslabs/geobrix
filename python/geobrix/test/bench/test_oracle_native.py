"""The native leg of the family oracle (bench/oracle_native.py), judged without PySpark 4.2: the comparison, the SRID rules,
the rebuilt input views and the tap are pure functions over values, and a native value is any object with ``getSrid`` and
``getBytes``. The leg itself runs in ``test_family_cross_tier.py`` (``gbx:test:pyrx --spatial-types``).
"""

import math
from types import SimpleNamespace

import pytest
import shapely

from databricks.labs.gbx import manifest
from databricks.labs.gbx.bench import oracle_native as on
from databricks.labs.gbx.bench import oracles

POINT = shapely.Point(11.0, 42.0)
WKB = shapely.to_wkb(POINT)
EWKB = shapely.to_wkb(shapely.set_srid(POINT, 4326), include_srid=True)


class Native:
    """A native value, as far as the leg reads one."""

    def __init__(self, wkb, srid):
        self._wkb, self._srid = wkb, srid

    def getBytes(self):
        return bytearray(self._wkb)

    def getSrid(self):
        return self._srid


def fn_of(name):
    return manifest.load().functions[name]


# --- the comparison ----------------------------------------------------------------------------------------------------


def test_equal_wkb_and_the_rule_srid_agree():
    assert on.diff(EWKB, Native(WKB, 4326), 4326, "input") == []


def test_a_wkb_leg_without_an_srid_agrees_with_a_native_value_that_has_one():
    # `wkb` mode writes no SRID for some families; native always carries one
    assert on.diff(WKB, Native(WKB, 27700), 27700, "fixed:27700") == []


def test_different_wkb_is_a_flaw():
    other = shapely.to_wkb(shapely.Point(1.0, 2.0))
    (flaw,) = on.diff(EWKB, Native(other, 4326), 4326, "input")
    assert "WKB differs" in flaw


def test_the_srid_must_be_the_rules():
    (flaw,) = on.diff(EWKB, Native(WKB, 3857), 4326, "input")
    assert "SRID 3857" in flaw and "4326" in flaw


def test_a_fixed_rule_overrides_the_srid_the_kernel_wrote():
    assert on.diff(EWKB, Native(WKB, 27700), 27700, "fixed:27700") == []


def test_a_kernel_srid_that_differs_from_a_non_fixed_rule_is_a_flaw():
    flaws = on.diff(EWKB, Native(WKB, 3857), 3857, "input")
    assert any("the wkb leg wrote SRID 4326" in f for f in flaws)


def test_without_a_rule_srid_the_native_srid_must_be_the_one_the_wkb_leg_wrote():
    assert on.diff(EWKB, Native(WKB, 4326), None, "input") == []
    assert on.diff(EWKB, Native(WKB, 3857), None, "input")


def test_null_maps_to_null_and_only_null():
    assert on.diff(None, None, 4326, "input") == []
    assert on.diff(EWKB, None, 4326, "input")
    assert on.diff(None, Native(WKB, 4326), 4326, "input")


def test_a_struct_a_list_and_a_row_compare_field_by_field():
    w = {"cellid": 7, "core": True, "chip": EWKB}
    n = {"cellid": 7, "core": True, "chip": Native(WKB, 27700)}
    assert on.diff(w, n, 27700, "fixed:27700") == []
    n["cellid"] = 8
    (flaw,) = on.diff(w, n, 27700, "fixed:27700")
    assert flaw.startswith("out.cellid")
    assert on.diff([EWKB, None], [Native(WKB, 4326), None], 4326, "input") == []
    assert on.diff([EWKB], [Native(WKB, 4326), None], 4326, "input")


def test_a_nan_equals_a_nan_and_other_numbers_must_be_equal():
    assert on.diff(math.nan, math.nan, None, "input") == []
    assert on.diff(1.0, 2.0, None, "input")


def test_a_row_that_states_its_format_stays_bytes_or_text():
    assert on.diff(b"\x01", b"\x01", None, "format") == []
    (flaw,) = on.diff(b"\x01", Native(WKB, 4326), None, "format")
    assert "states its format" in flaw


def test_native_where_the_wkb_leg_has_text_is_a_flaw():
    (flaw,) = on.diff("POINT (1 2)", Native(WKB, 0), 0, "input")
    assert "wkb leg has str" in flaw


def test_z_is_iso_in_the_native_value():
    z = shapely.to_wkb(
        shapely.set_srid(shapely.Point(1, 2, 3), 4326), include_srid=True
    )
    iso = shapely.to_wkb(shapely.Point(1, 2, 3), flavor="iso")
    assert on.diff(z, Native(iso, 4326), 4326, "input") == []


# --- the SRID rules ----------------------------------------------------------------------------------------------------


def test_the_input_rule_reads_the_first_geometry_argument():
    fn = fn_of("gbx_st_makevalid")
    assert on.expected_srid(fn, [EWKB, "x"][: len(fn.params)]) == 4326
    assert on.expected_srid(fn, [WKB]) == 0
    assert on.expected_srid(fn, ["SRID=3857;POINT (1 2)"]) == 3857
    assert on.expected_srid(fn, ["POINT (1 2)"]) == 0
    assert on.expected_srid(fn, [Native(WKB, 25832)]) == 25832


def test_the_fixed_rule_is_its_number():
    assert on.expected_srid(fn_of("gbx_bng_centroid"), [1, "x"]) == 27700
    assert on.expected_srid(fn_of("gbx_quadbin_centroid"), [1]) == 4326


def test_the_target_rule_is_the_authority_code_of_the_crs_asked_for():
    fn = fn_of("gbx_st_setcrs")
    assert on.expected_srid(fn, [WKB, "EPSG:3857"]) == 3857
    assert on.expected_srid(fn, [WKB, 4326]) == 4326
    assert on.expected_srid(fn, [WKB, None]) is None


def test_the_arg_rule_reads_the_named_argument():
    fn = fn_of("gbx_st_interpolateelevationbbox")
    row = [None] * len(fn.params)
    row[[p.name for p in fn.params].index("srid")] = 25833
    assert on.expected_srid(fn, row) == 25833
    # the SRID is a field of a struct argument (no manifest row has this rule today: the legacy decode is `format`)
    import dataclasses

    legacy = dataclasses.replace(fn_of("gbx_st_legacyaswkb"), geometry_srid="arg:geom")
    assert on.expected_srid(legacy, [{"typeId": 1, "srid": 27700}]) == 27700


def test_the_grid_rule_reads_the_srid_of_the_grid_spec():
    fn = fn_of("gbx_custom_centroid")
    assert on.expected_srid(fn, [5, {"srid": 3857}]) == 3857


def test_an_aggregate_reads_its_first_member():
    fn = fn_of("gbx_st_coverageinvalidedges")
    members = [None, EWKB, EWKB]
    assert on.expected_srid(fn, [members, 0.0][: 1 + len(fn.params) - 1]) == 4326


# --- the inputs --------------------------------------------------------------------------------------------------------


def test_split_columns_keeps_a_nested_type_whole():
    ddl = "_gbx_case int, c0 binary, c1 struct<a:int,b:array<double>>, c2 decimal(10,2)"
    assert on.split_columns(ddl) == [
        ("_gbx_case", "int"),
        ("c0", "binary"),
        ("c1", "struct<a:int,b:array<double>>"),
        ("c2", "decimal(10,2)"),
    ]


@pytest.mark.parametrize(
    "name,want",
    [
        ("gbx_st_makevalid", {"c0": "scalar"}),
        (
            "gbx_st_snap",
            {"c0": "scalar"},
        ),  # two geometries: the second stays WKB, so a call mixes the forms
        ("gbx_st_triangulate", {"c0": "array"}),
        ("gbx_st_coverageinvalidedges", {"c0": "scalar"}),
        ("gbx_bng_centroid", {}),
    ],
)
def test_the_first_geometry_parameter_becomes_native(name, want):
    assert on.native_columns(fn_of(name)) == want


def test_a_function_that_takes_a_table_has_no_native_column():
    tables = [
        f for f in manifest.load().functions.values() if f.table_input is not None
    ]
    assert all(on.native_columns(f) == {} for f in tables)


@pytest.fixture
def stub_native(monkeypatch):
    monkeypatch.setattr(
        on,
        "native_of",
        lambda v: (
            None
            if v is None
            else ("native", v.encode() if isinstance(v, str) else bytes(v))
        ),
    )


def test_a_binary_and_a_text_column_are_rebuilt_and_another_type_is_not(stub_native):
    data = [(0, WKB, "POINT (1 2)"), (1, None, None)]
    rows, schema = on.native_frame(
        data, "_gbx_i int, c0 binary, c1 string", {"c0": "scalar", "c1": "scalar"}
    )
    assert schema == "_gbx_i int, c0 geometry(any), c1 geometry(any)"
    assert rows == [(0, ("native", WKB), ("native", b"POINT (1 2)")), (1, None, None)]
    same, same_schema = on.native_frame(
        data, "_gbx_i int, c0 int, c1 string", {"c0": "scalar"}
    )
    assert (same, same_schema) == (data, "_gbx_i int, c0 int, c1 string")


def test_an_array_column_is_rebuilt_per_member(stub_native):
    rows, schema = on.native_frame(
        [([WKB, None],), (None,)], "c0 array<binary>", {"c0": "array"}
    )
    assert schema == "c0 array<geometry(any)>"
    assert rows == [([("native", WKB), None],), (None,)]
    _, text_schema = on.native_frame(
        [(["POINT (1 2)"],)], "c0 array<string>", {"c0": "array"}
    )
    assert text_schema == "c0 array<geometry(any)>"


def test_a_column_that_is_not_geometry_stays_as_given(monkeypatch):
    def refuse(v):
        raise ValueError("not a geometry")

    monkeypatch.setattr(on, "native_of", refuse)
    data = [(b"junk",)]
    assert on.native_frame(data, "c0 binary", {"c0": "scalar"}) == (data, "c0 binary")


def test_a_frame_with_nothing_to_rebuild_is_returned_as_it_came():
    data = [(1, 2.0)]
    assert on.native_frame(data, "c0 int, c1 double", {"c0": "scalar"}) == (
        data,
        "c0 int, c1 double",
    )
    assert on.native_frame(data, None, {"c0": "scalar"}) == (data, None)


def test_native_inputs_wraps_create_dataframe_and_restores_it(stub_native):
    seen = []

    class Session:
        def createDataFrame(self, data, schema=None):
            seen.append((data, schema))
            return "df"

    s = Session()
    with on.native_inputs(s, fn_of("gbx_st_makevalid")) as views:
        assert s.createDataFrame([(WKB,)], "c0 binary") == "df"
        assert s.createDataFrame([(1,)], "c0 int") == "df"
    assert views == ["c0 geometry(any)"]
    assert seen[0] == ([(("native", WKB),)], "c0 geometry(any)") and seen[1] == (
        [(1,)],
        "c0 int",
    )
    assert "createDataFrame" not in vars(s)  # the session's own method again


# --- the tap -----------------------------------------------------------------------------------------------------------


def test_a_tap_records_the_three_judges_and_leaves_the_module_as_it_was():
    case = SimpleNamespace(cid="a", kind="exact")
    raising = SimpleNamespace(cid="b", kind="raises")
    before = (oracles.verdict, oracles._check_rows, oracles.check)
    tap = on.Tap(judge=False)
    with tap.installed():
        assert oracles.verdict(case, ["o1", "o2"], [[1], [2]], "/tmp") is None
        assert oracles._check_rows(case, ["r"], [1]) is None
        assert oracles.check(case, "v", [1, 2]) is None
    assert (oracles.verdict, oracles._check_rows, oracles.check) == before
    assert tap.records["a"] == (
        ["v"],
        [[1, 2]],
    )  # the last judge to run: check (one call: one argument row)
    assert "b" not in tap.records and raising.cid == "b"


def test_a_tap_that_does_not_judge_still_judges_a_row_that_must_raise(monkeypatch):
    seen = []
    monkeypatch.setattr(oracles, "verdict", lambda *a: seen.append(a) or "judged")
    tap = on.Tap(judge=False)
    with tap.installed():
        assert (
            oracles.verdict(SimpleNamespace(cid="r", kind="raises"), [], [], "/tmp")
            == "judged"
        )
        assert (
            oracles.verdict(SimpleNamespace(cid="s", kind="exact"), [1], [[1]], "/tmp")
            is None
        )
    assert [a[0].cid for a in seen] == ["r"] and set(tap.records) == {"s"}


def test_a_tap_that_judges_returns_the_real_verdict_and_records(monkeypatch):
    monkeypatch.setattr(oracles, "verdict", lambda *a: "red")
    tap = on.Tap(judge=True)
    with tap.installed():
        assert (
            oracles.verdict(SimpleNamespace(cid="s", kind="exact"), [1], [[1]], "/tmp")
            == "red"
        )
    assert tap.records["s"] == ([1], [[1]])


def test_nested_judges_record_once(monkeypatch):
    inner = []
    monkeypatch.setattr(oracles, "check", lambda c, o, a: inner.append(c.cid))
    monkeypatch.setattr(
        oracles, "verdict", lambda c, o, a, t=None: oracles.check(c, o[0], a[0])
    )
    tap = on.Tap(judge=True)
    with tap.installed():
        oracles.verdict(SimpleNamespace(cid="n", kind="exact"), ["o"], [["a"]], "/tmp")
    assert inner == ["n"] and tap.records["n"] == (["o"], [["a"]])


def test_compare_pairs_each_output_with_its_argument_row():
    fn = fn_of("gbx_st_makevalid")
    ewkb3857 = shapely.to_wkb(shapely.set_srid(POINT, 3857), include_srid=True)
    w = ([EWKB, ewkb3857], [[EWKB], [ewkb3857]])
    ok = ([Native(WKB, 4326), Native(WKB, 3857)], [[EWKB], [ewkb3857]])
    assert on.compare(fn, w, ok) is None
    swapped = ([Native(WKB, 3857), Native(WKB, 4326)], [[EWKB], [ewkb3857]])
    assert "row 0" in on.compare(fn, w, swapped)
    assert "1 native results vs 2" in on.compare(fn, w, ([Native(WKB, 4326)], [[EWKB]]))


# --- which cases take native values -------------------------------------------------------------------------------------


def test_the_wkb_and_srid_of_bytes_and_text():
    assert on._wkb_and_srid(EWKB) == (4326, WKB)
    assert on._wkb_and_srid(WKB) == (0, WKB)
    assert on._wkb_and_srid("SRID=4326;POINT (11 42)") == (4326, WKB)
    assert on._wkb_and_srid("POINT (11 42)") == (0, WKB)
    iso_z = shapely.to_wkb(shapely.Point(1, 2, 3), flavor="iso")
    assert on._wkb_and_srid("POINT Z (1 2 3)") == (0, iso_z)
    with pytest.raises(Exception):
        on._wkb_and_srid(42)


@pytest.mark.parametrize(
    "value,bad",
    [
        (WKB, False),
        (EWKB, False),
        ("POINT (1 2)", False),
        ("SRID=3857;POINT Z (1 2 3)", False),
        (shapely.to_wkb(shapely.Point(float("inf"), 1)), True),
        (shapely.to_wkb(shapely.Point(float("nan"), 1)), True),
        (shapely.to_wkb(shapely.LineString([(0, 0, 1), (1, 1, float("nan"))])), True),
        (b"junk", True),
        ("not a geometry", True),
        ([WKB, shapely.to_wkb(shapely.Point(float("inf"), 1))], True),
        ([WKB, EWKB], False),
    ],
)
def test_a_value_a_native_geometry_cannot_hold_is_found(value, bad):
    assert on.has_non_finite(value) is bad


def test_one_case_in_three_keeps_its_form_by_its_id():
    cids = [f"case_{i}" for i in range(300)]
    kept = [c for c in cids if on.keeps_its_form(c)]
    assert 70 < len(kept) < 130
    assert kept == [c for c in cids if on.keeps_its_form(c)]  # stable


def test_partition_cases_splits_the_buildable_from_the_rest():
    fn = fn_of("gbx_st_makevalid")
    native_id = next(f"c{i}" for i in range(50) if not on.keeps_its_form(f"c{i}"))
    kept_id = next(f"c{i}" for i in range(50) if on.keeps_its_form(f"c{i}"))
    inf = shapely.to_wkb(shapely.Point(float("inf"), 1))
    rows = {native_id: [[EWKB]], kept_id: [[EWKB]], "inf": [[inf]], "junk": [[b"x"]]}
    cases = [SimpleNamespace(cid=c) for c in rows]
    # "inf" and "junk" hold values no native geometry takes whatever their id
    buildable, other = on.partition_cases(fn, cases, lambda c: rows[c.cid])
    assert [c.cid for c in buildable] == [native_id]
    assert {c.cid for c in other} == {kept_id, "inf", "junk"}


def test_a_refusal_of_the_native_type_is_told_from_any_other_failure():
    assert on.is_input_refusal(
        "[WKB_PARSE_ERROR] Error parsing WKB: Too few points in ring at position 9"
    )
    assert on.is_input_refusal(
        "[ST_INVALID_SRID_VALUE] Invalid or unsupported SRID value: 999999"
    )
    assert not on.is_input_refusal("raised ValueError: BNG resolution not supported")


def test_a_nan_z_refusal_needs_a_nan_z_in_the_wkb_result():
    fn = fn_of("gbx_st_setcrs")
    text = (
        "gbx_st_setcrs: a vertex has no Z (its Z is NaN), and a native GEOMETRY cannot hold NaN. "
        'Fix: give every vertex a Z, drop Z first with st_force2d, or register with geometry="wkb" to keep partial Z.'
    )
    partial = shapely.to_wkb(
        shapely.LineString([(0, 0, 1), (1, 1, float("nan"))]), flavor="iso"
    )
    whole = shapely.to_wkb(shapely.LineString([(0, 0, 1), (1, 1, 2)]), flavor="iso")
    assert on.refusal_flaw(fn, [], text, ([partial], [])) is None
    assert on.refusal_flaw(fn, [], text, ([{"g": [whole, partial]}], [])) is None
    assert "no vertex with a NaN Z" in on.refusal_flaw(fn, [], text, ([whole], []))
    assert "no vertex with a NaN Z" in on.refusal_flaw(fn, [], text, None)
    # the tap keeps either refusal and no other failure
    case = SimpleNamespace(cid="r", kind="exact")
    tap = on.Tap(judge=False, refusals=True)
    with tap.installed():
        assert oracles.check_error(case, RuntimeError(text)) is None
        assert "boom" in oracles.check_error(
            SimpleNamespace(cid="s", kind="exact"), RuntimeError("boom")
        )
    assert list(tap.refused) == ["r"]


# --- the result must BE native where the rule says geometry; the SRID rule must say something -------------------------------


def test_a_binary_result_where_the_rule_says_geometry_is_a_flaw():
    # equal bytes used to pass: an output that was never adapted looks the same as one that was
    (flaw,) = on.diff(EWKB, EWKB, 4326, "input")
    assert "BINARY where the rule 'input' gives GEOMETRY" in flaw
    assert on.diff(EWKB, Native(WKB, 4326), 4326, "input") == []


def test_a_row_that_states_its_format_may_stay_bytes_or_text():
    assert on.diff(b"\x01", b"\x01", None, "format") == []
    assert on.diff("POINT (1 2)", "POINT (1 2)", None, "format") == []


def test_only_the_listed_fields_of_a_struct_must_be_native():
    w = {"cellid": 7, "raster": b"\x00\x01", "chip": EWKB}
    ok = {"cellid": 7, "raster": b"\x00\x01", "chip": Native(WKB, 27700)}
    assert on.diff(w, ok, 27700, "fixed:27700", geom_fields=("chip",)) == []
    stayed = dict(ok, chip=EWKB)
    (flaw,) = on.diff(w, stayed, 27700, "fixed:27700", geom_fields=("chip",))
    assert flaw.startswith("out.chip: BINARY")
    # no listed fields: every bytes cell of the result is a geometry
    assert on.diff([EWKB, None], [EWKB, None], 4326, "input")


def test_the_members_of_an_array_of_structs_are_native_below_a_listed_field():
    w = [{"cellid": 1, "chip": EWKB}, {"cellid": 2, "chip": None}]
    ok = [{"cellid": 1, "chip": Native(WKB, 27700)}, {"cellid": 2, "chip": None}]
    assert on.diff(w, ok, 27700, "fixed:27700", geom_fields=("chip",)) == []
    bad = [{"cellid": 1, "chip": EWKB}, {"cellid": 2, "chip": None}]
    assert on.diff(w, bad, 27700, "fixed:27700", geom_fields=("chip",))


def test_a_row_the_rule_cannot_say_an_srid_for_is_a_flaw_not_a_pass():
    # no expected SRID and the wkb leg wrote none: the check used to pass whatever SRID came back
    (flaw,) = on.diff(WKB, Native(WKB, 3857), None, "arg:srid")
    assert "neither the rule" in flaw
    assert on.diff(WKB, Native(WKB, 3857), 3857, "arg:srid") == []


def test_a_generators_outputs_answer_its_one_call_so_the_rule_reads_its_arguments():
    """The two interpolation generators' arguments start with an ARRAY: the one argument row used to be taken for a list of
    rows and its first member (the points) for the call, so `arg:srid` read nothing and the SRID went unchecked.
    """
    fn = fn_of("gbx_st_interpolateelevationbbox")
    names = [p.name for p in fn.params]
    call = [None] * len(fn.params)
    call[0] = [WKB, WKB]
    call[names.index("srid")] = 25833
    outs_w = [{"elevation_point": WKB}] * 2
    ok = [{"elevation_point": Native(WKB, 25833)}] * 2
    assert on.compare(fn, (outs_w, [call]), (ok, [call])) is None
    wrong = [{"elevation_point": Native(WKB, 4326)}] * 2
    assert "SRID 4326, the rule 'arg:srid' gives 25833" in on.compare(
        fn, (outs_w, [call]), (wrong, [call])
    )
    geom = fn_of("gbx_st_interpolateelevationgeom")
    gcall = [None] * len(geom.params)
    gcall[[p.name for p in geom.params].index("grid_origin")] = EWKB
    outs = [{"elevation_point": WKB}]
    assert (
        on.compare(
            geom, (outs, [gcall]), ([{"elevation_point": Native(WKB, 4326)}], [gcall])
        )
        is None
    )
    assert on.compare(
        geom, (outs, [gcall]), ([{"elevation_point": Native(WKB, 3857)}], [gcall])
    )


def _oracle_cases():
    """``{cid: case}`` over every oracle table (a case id names one row)."""
    return {c.cid: c for table in oracles.TABLES.values() for c in table}


def test_every_listed_input_refusal_case_exists_and_takes_a_native_input(tmp_path):
    """A refusal entry is exercised only if its case is a native-buildable one (not a one-in-three that keeps its form, not a
    non-finite or malformed value): otherwise the native leg never meets the refusal and the entry is stale. That the native
    type still refuses the input is ``test/spatial_types/test_oracle_native_refusals.py`` (it needs PySpark 4.2).
    """
    cases = _oracle_cases()
    assert set(on.INPUT_REFUSAL_CASES) <= set(cases), sorted(
        set(on.INPUT_REFUSAL_CASES) - set(cases)
    )
    funcs = manifest.load().functions
    for cid in on.INPUT_REFUSAL_CASES:
        case = cases[cid]
        buildable, _ = on.partition_cases(
            funcs[case.fn],
            [case],
            lambda c: oracles.argument_rows(c, str(tmp_path)),
        )
        assert buildable == [case], f"{cid}: its input never becomes a native value"
        assert on.expects_native_views(
            funcs[case.fn], buildable, lambda c: oracles.argument_rows(c, str(tmp_path))
        ), f"{cid}: it holds no geometry value for a native column"


def _takes_a_native_view(name, tmp_path) -> bool:
    """True when the session rows of ``name`` that the native leg runs hold a geometry value in a native column (the leg then
    asserts a native view was built), by the leg's own classification (:func:`on.partition_cases`).
    """
    fn = manifest.load().functions[name]
    own = [
        c
        for c in _oracle_cases().values()
        if c.fn == name
        and "session" in c.surfaces
        and c.kind not in oracles._ALONE_KINDS
    ]
    arguments = lambda c: oracles.argument_rows(c, str(tmp_path))  # noqa: E731
    buildable, _ = on.partition_cases(fn, own, arguments)
    return on.expects_native_views(fn, buildable, arguments)


def test_every_function_without_a_native_view_exists_and_has_no_native_buildable_input(
    tmp_path,
):
    """An allow-list entry is stale when the function's rows would now build a native view (the leg then asserts one)."""
    funcs = manifest.load().functions
    assert set(on.NO_NATIVE_VIEW) <= set(funcs), sorted(
        set(on.NO_NATIVE_VIEW) - set(funcs)
    )
    stale = [n for n in on.NO_NATIVE_VIEW if _takes_a_native_view(n, tmp_path)]
    assert not stale, f"these rows now take a native view (drop the entries): {stale}"


def test_the_stale_view_check_sees_a_function_whose_rows_take_a_view(tmp_path):
    """The check has teeth although the allow-list is empty: `gbx_rst_fromfile` was listed for having no view, and its clip
    rows hold a geometry, so the check reads it as one that takes a view; a function with no geometry parameter does not.
    """
    assert _takes_a_native_view("gbx_rst_fromfile", tmp_path)
    assert not _takes_a_native_view("gbx_rst_width", tmp_path)


def test_the_tap_keeps_each_calls_argument_rows():
    tap = on.Tap(judge=False)
    gen = SimpleNamespace(cid="g", kind="exact")
    win = SimpleNamespace(cid="w", kind="windows_batch")
    with tap.installed():
        oracles._check_rows(gen, ["r1", "r2"], [["pts"], 3])
        oracles._check_rows(win, ["r"], [[1], [2]])
        oracles.check(SimpleNamespace(cid="a", kind="exact"), "v", [["m1", "m2"], 0.5])
    assert tap.records["g"] == (["r1", "r2"], [[["pts"], 3]])
    assert tap.records["w"] == (["r"], [[1], [2]])
    assert tap.records["a"] == (["v"], [[["m1", "m2"], 0.5]])


def test_the_listed_input_refusal_cases_and_the_view_allow_list_have_reasons():
    assert all(on.INPUT_REFUSAL_CASES.values()) and all(on.NO_NATIVE_VIEW.values())
    fn = fn_of("gbx_st_makevalid")
    rows = {"a": [[EWKB]], "b": [[None]], "r": [[EWKB]]}
    cases = [
        SimpleNamespace(cid=c, sql=("select 1" if c == "r" else None)) for c in rows
    ]
    assert on.expects_native_views(fn, cases[:1], lambda c: rows[c.cid])
    assert not on.expects_native_views(
        fn, cases[1:2], lambda c: rows[c.cid]
    )  # a NULL geometry builds no view
    assert not on.expects_native_views(
        fn, cases[2:], lambda c: rows[c.cid]
    )  # a recipe has no view


# --- the SQL kernels (L0) that serve native mode only --------------------------------------------------------------


def _native_kernels():
    from databricks.labs.gbx.manager import levels

    return [
        f
        for f in manifest.load().functions.values()
        if levels.l0_modes(f) == ("native",)
    ]


def test_a_kernel_is_workspace_only_exactly_when_it_calls_a_built_in_spark_4_2_lacks():
    """`NATIVE_KERNEL_WORKSPACE_ONLY` names the kernels the local leg skips. A kernel whose built-ins are all in OSS Spark 4.2
    runs there; one that calls another is judged on a workspace. A stale entry (the kernel changed) fails here.
    """
    import re

    from databricks.labs.gbx.manager import sqlwrap

    for fn in _native_kernels():
        called = set(
            re.findall(
                r"\b((?:st|h3)_[a-z0-9_]+)\(", sqlwrap.sql_kernel(fn, native=True)
            )
        )
        lacks = called - on.LOCAL_BUILT_INS
        assert (fn.sql_name in on.NATIVE_KERNEL_WORKSPACE_ONLY) == bool(lacks), (
            fn.sql_name,
            sorted(lacks),
        )
    names = {f.sql_name for f in _native_kernels()}
    assert set(on.NATIVE_KERNEL_WORKSPACE_ONLY) <= names
    assert all(on.NATIVE_KERNEL_WORKSPACE_ONLY.values())


def test_kernel_cases_leave_out_what_a_native_value_cannot_be():
    """A kernel takes a native GEOMETRY only: a row that must raise, a SRID the type does not know and a text that is no
    geometry are not its rows (a case kept in its WKB form for the other legs is, in a native-input form).
    """
    fn = manifest.load().functions["gbx_st_crs"]
    cases = [c for c in oracles.TABLES[fn.oracle] if c.fn == fn.sql_name]

    def args(c):
        return oracles.argument_rows(c, "/tmp")

    kept = {c.cid for c in on.kernel_cases(fn, cases, args)}
    assert "crs_ewkt" in kept and "crs_null" in kept
    assert not kept & set(on.INPUT_REFUSAL_CASES)
    assert all(c.kind not in ("raises", "uc_refused") for c in cases if c.cid in kept)
    # no case of the table keeps its WKB form back: every case a native value can be is built native
    fn2 = manifest.load().functions["gbx_st_setcrs"]
    cases2 = [c for c in oracles.TABLES[fn2.oracle] if c.fn == fn2.sql_name]
    native_in, other = on.partition_cases(
        fn2, on.kernel_cases(fn2, cases2, args), args, keep_forms=False
    )
    assert native_in and not other


# --- the native default leg ----------------------------------------------------------------------------------------------


def test_a_type_mismatch_naming_geometry_is_the_refusal_a_default_gives_a_wkb_or_wkt_input():
    kernel = (
        '[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot resolve "x" due to data type mismatch: '
        'cannot cast "BINARY" to "GEOMETRY(ANY)".'
    )
    builtin = (
        '[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The first parameter requires the "GEOMETRY" type, '
        'however "g" has the type "BINARY".'
    )
    assert on.is_type_refusal(kernel) and on.is_type_refusal(builtin)
    assert not on.is_type_refusal("[WKB_PARSE_ERROR] Invalid coordinate value")
    assert not on.is_type_refusal(
        "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] cannot cast INT to STRING"
    )


def test_the_tap_records_a_type_refusal_only_when_asked_and_only_for_a_case_that_must_not_raise():
    case = SimpleNamespace(cid="c1", kind="exact")
    raising = SimpleNamespace(cid="c2", kind="raises", expect="Fix:")
    text = 'DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION cannot cast "BINARY" to "GEOMETRY(ANY)"'
    from databricks.labs.gbx.bench import oracles

    tap = on.Tap(judge=False, type_errors=True)
    with tap.installed():
        assert oracles.check_error(case, RuntimeError(text)) is None
        # a row that must raise is judged for real: it does not mention what it expects
        assert oracles.check_error(raising, RuntimeError(text)) is not None
    assert list(tap.type_refused) == ["c1"] and "GEOMETRY" in tap.type_refused["c1"]
    plain = on.Tap(judge=False)
    with plain.installed():
        assert oracles.check_error(case, RuntimeError(text)) is not None
    assert plain.type_refused == {}


def test_default_cases_split_native_inputs_from_the_rows_that_keep_their_form():
    from databricks.labs.gbx.bench import oracles

    fn = fn_of("gbx_st_crs")
    cases = [c for c in oracles.TABLES[fn.oracle] if c.fn == fn.sql_name]
    typed, forms = on.default_cases(
        fn, cases, lambda c: oracles.argument_rows(c, "/tmp")
    )
    assert typed and forms
    assert not {c.cid for c in typed} & {c.cid for c in forms}
    assert {c.cid for c in typed} | {c.cid for c in forms} == {
        c.cid for c in cases if c.kind not in ("raises", "uc_refused")
    }
    assert all(c.cid not in on.INPUT_REFUSAL_CASES for c in typed)
