"""Contract checks generated from the per-surface manifest. No per-function tests."""

import dataclasses
import importlib
import json
import re
from pathlib import Path

import pytest

from databricks.labs.gbx import manifest
from databricks.labs.gbx.core import crs as gcrs
from databricks.labs.gbx.manager import capabilities as caps_mod
from databricks.labs.gbx.manager import levels
from databricks.labs.gbx.rasterx import functions as rx
from databricks.labs.gbx.uc import ddl, sqlbody

from .connect_stub import ConnectStub

MAN = manifest.load()
FNS = sorted(MAN.functions.values(), key=lambda f: f.sql_name)
REPO = Path(__file__).resolve().parents[4]


@pytest.mark.parametrize("fn", FNS, ids=lambda f: f.sql_name)
def test_signature_shape(fn):
    assert fn.sql_name.startswith("gbx_") and re.fullmatch(r"[a-z0-9_]+", fn.sql_name)
    # a source table function (no input row) may take no required argument
    assert (0 if fn.source else 1) <= fn.min_args <= fn.max_args == len(fn.params)
    names = [p.name for p in fn.params]
    assert len(set(names)) == len(names) and all(
        re.fullmatch(r"[a-z][a-z0-9_]*", n) for n in names
    )
    assert all(
        p.default is not None for p in fn.params[fn.min_args :]
    ), "only trailing params are optional"
    assert all(
        p.default is None for p in fn.params[: fn.min_args]
    ), "a required param carries no default"
    if "L4" in fn.levels:  # the UC DDL is emitted from these types
        assert fn.returns_uc and all(
            p.uc for p in fn.params
        ), "an L4 function types every UC param and return"


def _refs(fn):
    l3 = fn.levels.get("L3", {})
    out = [("L3", r) for r in l3.get("variants", {}).values()]
    out += [("L3", l3[k]) for k in ("factory", "callable", "udtf") if k in l3]
    if "handler" in fn.levels.get("L4", {}):
        out.append(("L4", fn.levels["L4"]["handler"]))
    return out


REFS = [
    pytest.param(f.sql_name, ref, id=f"{f.sql_name}-{lvl}-{ref.rpartition(':')[2]}")
    for f in FNS
    for lvl, ref in _refs(f)
]


@pytest.mark.parametrize("sql_name,ref", REFS)
def test_python_refs_resolve(sql_name, ref):
    assert manifest.resolve_ref(ref) is not None, ref


@pytest.mark.parametrize("fn", FNS, ids=lambda f: f.sql_name)
def test_oracle_rows_fit_signature(fn):
    from databricks.labs.gbx.bench import oracles

    rows = [c for c in oracles.TABLES[fn.oracle] if c.fn == fn.sql_name]
    assert rows, "every manifest function needs oracle rows"
    assert len({c.cid for c in rows}) == len(rows), "oracle row ids must be unique"
    # an aggregate's first argument is the group's rows: one row fills 1 parameter (a tile) or 2 (cellid, value)
    extra = oracles.group_width(fn) - 1 if fn.kind == "aggregate" else 0
    for c in rows:
        if (
            c.sql is not None
        ):  # a recipe row is one whole statement: no arguments to fit (`args` is only the data of its reference)
            # a UC statement, or a session one of an aggregate whose groups the statement holds (a grid in a column)
            assert not c.variants and (
                "uc" in c.surfaces
                or (fn.kind == "aggregate" and c.surfaces == ("session",))
            ), c.cid
            assert (
                c.kind
                in (
                    "ref",
                    "grid_stats_json",
                    "stats_merge_json",
                    "pixels",
                    "pixels_canvas",
                )
                or not c.args
            ), c.cid
            continue
        arg_rows = (
            c.args
            if c.kind in ("exact_rows", "windows_batch", "per_row")
            else (c.args, *c.variants)
        )
        assert all(
            fn.min_args <= len(r) + extra <= fn.max_args for r in arg_rows
        ), c.cid
        assert c.kind not in ("exact_rows", "per_row") or len(c.expect) == len(
            c.args
        ), c.cid
        assert c.surfaces and set(c.surfaces) <= {"session", "uc", "python"}, c.cid
        assert not c.variants or c.kind in ("exact", "null", "geom_srid"), c.cid
        if (
            c.kind == "raises"
        ):  # an error row names the offending value (or a tuple of alternatives), so a missing function cannot pass
            alts = c.expect if isinstance(c.expect, tuple) else (c.expect,)
            assert alts and all(isinstance(a, str) and a for a in alts), c.cid


@pytest.mark.parametrize(
    "fn",
    [f for f in FNS if "companion" in f.levels.get("L1", {})],
    ids=lambda f: f.sql_name,
)
def test_l1_companion_exists_in_source(fn):
    fqn = fn.levels["L1"]["companion"]
    pkg, _, obj = fqn.rpartition(".")
    src = REPO / "src/main/scala" / pkg.replace(".", "/")
    texts = [p.read_text() for p in src.glob("*.scala")]
    assert any(f"object {obj} " in t and f'"{fn.sql_name}"' in t for t in texts), fqn


@pytest.mark.parametrize("fn", FNS, ids=lambda f: f.sql_name)
def test_level_keys_are_in_the_closed_vocabulary(fn):
    assert set(fn.levels) <= set(manifest.LEVEL_KEYS), fn.levels.keys()
    for lvl, spec in fn.levels.items():
        assert set(spec) <= manifest.LEVEL_KEYS[lvl], (
            lvl,
            set(spec) - manifest.LEVEL_KEYS[lvl],
        )
        assert set(manifest.LEVEL_REQUIRED.get(lvl, ())) <= set(spec), lvl
        if lvl in manifest.LEVEL_REQUIRED_ANY:
            assert set(spec) & manifest.LEVEL_REQUIRED_ANY[lvl], lvl


@pytest.mark.parametrize("fn", FNS, ids=lambda f: f.sql_name)
def test_schema2_fields(fn):
    assert fn.status in manifest.STATUSES
    assert all(p.py in manifest.PY_MODES for p in fn.params)
    assert fn.doc.summary and fn.doc.page.startswith("api/"), fn.sql_name
    assert re.fullmatch(r"\d+\.\d+\.\d+", fn.since), fn.sql_name
    if fn.status == "stable":
        assert fn.python is not None and fn.python.module == manifest.package_of(
            fn.sql_name
        )
        assert (
            fn.example
        ), f"{fn.sql_name}: name the oracle row its generated example comes from"
    if fn.python is not None and fn.python.extras:
        assert fn.python.extras in manifest.PY_EXTRAS and fn.python.extra_impl
        assert manifest.resolve_ref(fn.python.extra_impl) is not None


@pytest.mark.parametrize("helper", MAN.helpers, ids=lambda h: h.name)
def test_helpers_import_and_have_oracle_rows(helper):
    import importlib

    from databricks.labs.gbx.bench import oracles

    assert callable(getattr(importlib.import_module(helper.module), helper.name))
    assert any(
        c.fn == helper.name for c in oracles.MVP_H
    ), "every helper needs oracle rows"


def test_manifest_is_hashable_and_immutable():
    fn = MAN.functions["gbx_st_makevalid"]
    assert hash(fn) is not None and fn in {fn}
    with pytest.raises(TypeError):
        fn.levels["L3"]["register"] = "x"
    with pytest.raises(TypeError):
        MAN.functions["gbx_other"] = fn
    with pytest.raises(TypeError):
        MAN.uc_dependencies["h3"] = "0"


def test_tile_sql_matches_v2_schema():
    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

    assert manifest.TILE_SQL == V2_TILE_SCHEMA.simpleString()


def test_uc_pins_match_env6_lock():
    lock = (REPO / "python/geobrix/requirements-light-env6-ci.txt").read_text()
    for name, ver in MAN.uc_dependencies.items():
        assert re.search(rf"^{re.escape(name)}=={re.escape(ver)}\b", lock, re.M), (
            name,
            ver,
        )


def test_uc_pins_are_only_what_neither_the_env_wheel_nor_the_base_provides():
    """uc_dependencies pins only PyPI packages: a name the env wheel vendors (its _vendor build shadows a PyPI copy) or the
    env 6 sandbox preinstalls is uc_provided, so the ENVIRONMENT never asks PyPI for it.
    """
    from databricks.labs.gbx._native import _selfcheck

    vendor_pure = (REPO / "python/geobrix/envs/env6/vendor-pure.txt").read_text()
    vendored = {b.lower() for b in _selfcheck.BINDINGS} | set(
        re.findall(r"^([A-Za-z0-9_.-]+)==", vendor_pure, re.M)
    )
    base = dict(
        ln.split("==")
        for ln in (REPO / "python/geobrix/envs/env6/base.txt").read_text().split()
        if "==" in ln
    )
    assert set(MAN.uc_dependencies) == {"h3", "quadbin"}
    for name, kind in MAN.uc_provided.items():
        assert (name in vendored) if kind == "vendored" else (name in base), (
            name,
            kind,
        )
    assert not set(MAN.uc_dependencies) & (vendored | set(base))


def test_a_uc_dep_that_is_neither_pinned_nor_provided_is_refused():
    raw = json.loads((Path(manifest.__file__).with_name("functions.json")).read_text())
    raw["uc_provided"] = {k: v for k, v in raw["uc_provided"].items() if k != "shapely"}
    with pytest.raises(ValueError, match="shapely"):
        manifest.parse(raw)
    raw["uc_provided"]["h3"] = "vendored"
    with pytest.raises(ValueError, match="both pinned"):
        manifest.parse(raw)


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


OK_JAR = caps_mod.JarIdentity("0.6.1", "dev")


def _l1_shape_ok(fn):
    l1 = fn.levels.get("L1", {})
    return (
        "L1" in fn.levels
        and l1.get("session_returns", fn.returns_session) == fn.returns_session
    )


@pytest.mark.parametrize("fn", FNS, ids=lambda f: f.sql_name)
@pytest.mark.parametrize(
    "case",
    [
        ("serverless", dict(connect=True, serverless=True)),
        ("no-jar", dict()),
        (
            "stale-jar",
            dict(jar=None, jar_reason="JAR 0.5.3 on classpath != wheel 0.6.1"),
        ),
        ("dedicated", dict(jar=OK_JAR, jar_reason="", jvm_gdal=MAN.gdal.pin)),
        (
            "standard",
            dict(connect=True, jar=OK_JAR, jar_reason="", jvm_gdal=MAN.gdal.pin),
        ),
        (
            "no-gdal",
            dict(jar=OK_JAR, jar_reason="", gdal_reason="GDAL natives not loadable"),
        ),
        # A dedicated JVM on another GDAL than the pin: the row's own L1 companion is unaffected (the pin is the GDAL spec
        # engine's, which has no JVM level).
        ("other-jvm-gdal", dict(jar=OK_JAR, jar_reason="", jvm_gdal="3.11.4")),
        # A row with no per-name order takes its family's: a family that prefers light selects L3 with no
        # reasons, even on a dedicated cluster where L1 is available.
        ("family-l3", dict(jar=OK_JAR, jar_reason="", jvm_gdal=MAN.gdal.pin)),
    ],
    ids=lambda c: c[0],
)
def test_level_selection_contract(fn, case, monkeypatch):
    """Invariants of the level table, generated per manifest row (not a hand-written expectation list)."""
    name, kw = case
    if name == "family-l3":
        monkeypatch.delitem(levels.PREFERENCE, fn.sql_name, raising=False)
        monkeypatch.setitem(levels.FAMILY_PREFERENCE, fn.family, ("L3",))
    # an env wheel: this process runs the light engine (a row whose only light form is the engine needs it at L3).
    # Where it cannot run is its own test.
    from databricks.labs.gbx.engine import run

    monkeypatch.setattr(run, "unavailable_reason", lambda: None)
    choice = levels.select(fn, _caps(**kw))
    pref = [lv for lv in levels.order(fn) if lv in fn.levels]
    if name == "family-l3":
        assert (choice.level, choice.reasons) == ("L3", ())
    assert choice.level in pref
    assert len(choice.reasons) == pref.index(
        choice.level
    )  # one reason per skipped, preferred level
    no_jvm = (
        "L0" if "L0" in pref else "L3"
    )  # a preferred SQL kernel needs no JAR and no Catalyst
    if name in ("serverless", "no-jar", "stale-jar"):
        assert choice.level == no_jvm
    if name == "standard":
        assert choice.level == no_jvm  # no JVM level is chosen on Connect
    if name == "dedicated" and pref[0] == "L1":
        assert (choice.level == "L1") == _l1_shape_ok(fn)
    if name == "no-gdal" and fn.levels.get("L1", {}).get("needs_gdal"):
        assert choice.level == "L3"
    if name == "other-jvm-gdal" and pref[0] == "L1":
        assert (choice.level == "L1") == _l1_shape_ok(fn)
        assert choice.variant == "-"


# Functions whose preferred levels may return different types (none today).
RETURN_TYPE_ALLOWLIST: dict = {}


def test_preferred_levels_share_one_return_type():
    """A SQL name returns one type on every compute: each preferred level's session return type
    (its `session_returns`, else the row's `returns.session`) is the same."""
    mixed = {}
    for name, pref in levels.PREFERENCE.items():
        fn = MAN.functions.get(name)
        if fn is None or name in RETURN_TYPE_ALLOWLIST:
            continue
        types = {
            lv: fn.levels[lv].get("session_returns", fn.returns_session)
            for lv in pref
            if lv in fn.levels
        }
        if len(set(types.values())) > 1:
            mixed[name] = types
    assert not mixed, f"preferred levels return different types: {mixed}"


# The orders the 0.6.0 measurements set (dedicated, 1 + 4 x m5d.2xlarge, DBR 19): a JVM level is kept, and first, only where it is
# at least 1.2x faster than the best light form at 4x or 16x rows. One pin each; the contract tests above hold the invariants.
@pytest.mark.parametrize(
    "name",
    [
        "gbx_bng_cellfill",
        "gbx_bng_kring",
        "gbx_bng_tessellate",
        "gbx_bng_tessellateexplode",
        "gbx_rst_bng_rasterize_agg",
    ],
)
def test_a_measured_jvm_win_is_first_with_the_jar(name):
    fn = MAN.functions[name]
    assert levels.order(fn) == ("L1", "L3")
    assert levels.select(fn, _caps(jar=OK_JAR)).level == "L1"
    assert levels.select(fn, _caps()).level == "L3"  # no JAR: light


def test_a_measured_jvm_loss_has_no_jvm_level():
    enab = MAN.functions["gbx_bng_eastnorthasbng"]
    assert "L1" not in enab.levels
    assert levels.order(enab) == ("L0", "L3")
    gfp = MAN.functions["gbx_rst_gridfrompoints"]
    assert "L1" not in gfp.levels and levels.order(gfp) == ("L3",)


@pytest.mark.parametrize(
    "name",
    [
        f"gbx_rst_combine{s}"
        for s in ("avg", "count", "max", "median", "min", "stddev", "sum")
    ]
    + ["gbx_rst_bng_tessellate"],
)
def test_the_combine_functions_and_the_raster_bng_tessellate_have_no_jvm_level(name):
    fn = MAN.functions[name]
    assert "L1" not in fn.levels
    assert levels.order(fn) == ("L3",)
    # the JAR does not change it
    assert levels.select(fn, _caps(jar=OK_JAR)).level == "L3"


@pytest.mark.parametrize(
    "name", ["gbx_rst_buildoverviews", "gbx_rst_percentile_stretch", "gbx_rst_filter"]
)
def test_a_function_whose_jvm_level_was_removed_has_only_light(name):
    # buildoverviews: light measured 2.2x faster than the JVM level, which is removed; percentile_stretch: the JVM
    # level took another percentile rule and rescale than light (not measured, and not worth aligning); filter: the JVM level left a different NoData mask than light for a gray + alpha mean (not measured)
    fn = MAN.functions[name]
    assert not {"L1", "L2"} & set(fn.levels)
    assert levels.order(fn) == ("L3",)
    assert levels.select(fn, _caps(jar=OK_JAR)).level == "L3"


# The JVM levels that measured under the 1.2x line against the best light form on dedicated compute (Task 25): their
# JVM expressions are deleted, so each runs light whether or not the JAR is there.
_CULLED_BY_THE_JVM_PASS = (
    "gbx_st_crs",
    "gbx_st_setcrs",
    "gbx_h3_cell_bbox",
    "gbx_rst_frombands",
    "gbx_rst_asformat",
    "gbx_rst_convolve",
    "gbx_rst_initnodata",
    "gbx_rst_updatetype",
    "gbx_pmtiles_agg",
)


@pytest.mark.parametrize("name", _CULLED_BY_THE_JVM_PASS)
def test_a_function_the_jvm_pass_culled_runs_light_with_the_jar(name):
    fn = MAN.functions[name]
    assert not {"L1", "L2"} & set(fn.levels)
    assert levels.select(fn, _caps(jar=OK_JAR)).level == "L3"


# The JVM levels that measured past the 1.2x line against the best light form at 4x rows in the same pass, with equal
# output: they run first with the JAR, and light without it.
_PROMOTED_BY_THE_JVM_PASS = (
    "gbx_bng_geomkloop",
    "gbx_bng_geomkring",
    "gbx_bng_kloop",
    "gbx_bng_polyfill",
    "gbx_custom_cellfill",
    "gbx_custom_geomkloop",
    "gbx_custom_geomkloopexplode",
    "gbx_custom_geomkring",
    "gbx_custom_geomkringexplode",
    "gbx_custom_kloop",
    "gbx_custom_kring",
    "gbx_custom_polyfill",
    "gbx_rst_custom_rasterize_agg",
    "gbx_rst_quadbin_rasterize_agg",
    "gbx_rst_h3_rasterize_agg",
    "gbx_st_legacyaswkb",
)


def test_tilexyz_runs_the_jvm_first_after_its_measure_against_the_arrow_light_form():
    """Against the light form that carries tiles as Arrow batches, the JVM tilexyz took 1.25x less time at 4x tiles and
    1.22x less at 16x (dedicated DBR 19, 5 iterations, equal output): it runs first, light behind it.
    """
    assert levels.order(MAN.functions["gbx_rst_tilexyz"])[:2] == ("L1", "L3")


def test_tilexyz_sends_only_a_tile_with_bytes_to_the_jvm():
    """tilexyz returns a transparent image for a NULL or error tile, where the standard dispatch gives NULL: its wrapper
    (ready for the JVM level) sends a virtual, NULL or error tile to light. On the rows the JVM serves light gets NULL
    for the tile and for z, so no tile bytes cross into Python there (Spark runs the UDF on every row of a CASE).
    """
    from databricks.labs.gbx.manager import jvm

    fn = MAN.functions["gbx_rst_tilexyz"]
    assert fn.accepts_virtual_tile and fn.levels["L1"]["dispatch"] == "bytes_to_jvm"
    ddl = jvm.dispatch_ddl(fn, "gbx__l1_x", "gbx__l3_x")
    body = ddl.split(" RETURN ", 1)[1]
    assert body.startswith(
        "CASE WHEN tile.raster IS NOT NULL THEN gbx__l1_x((IF(tile.raster IS NOT NULL, tile, NULL))"
    )
    assert (
        "ELSE gbx__l3_x((IF(tile.raster IS NOT NULL, NULL, tile)), (IF(tile.raster IS NOT NULL, NULL, z)), x, y,"
        in body
    )
    assert " IS NULL THEN NULL" not in body  # a NULL tile is light's to answer


def test_tilexyz_dispatch_keeps_tile_bytes_on_the_jvm_rows_out_of_python(spark):
    """Run the wrapper on Spark with stand-in levels: light must never receive a tile that has bytes, and each row
    gets the answer of the level that serves it (the JVM for bytes; light for a virtual or NULL tile).
    """
    from pyspark.sql.functions import udf

    from databricks.labs.gbx.manager import jvm
    from databricks.labs.gbx.manifest import TILE_SQL

    @udf("binary")
    def light(tile, z, x, y, fmt, size, resampling, rescale):
        if tile is not None and tile["raster"] is not None:
            raise AssertionError("tile bytes reached the light UDF")
        return None if z is None else b"light"

    spark.udf.register("gbx__l3_probe", light)
    spark.sql(
        f"CREATE OR REPLACE TEMPORARY FUNCTION gbx__l1_probe(tile {TILE_SQL}, z INT, x INT, y INT, f STRING, "
        "s INT, r STRING, c STRING) RETURNS BINARY RETURN IF(tile IS NULL, NULL, CAST('jvm' AS BINARY))"
    )
    fn = MAN.functions["gbx_rst_tilexyz"]
    # Through the install path: an earlier registration in this session may hold the name with a light UDF,
    # which CREATE OR REPLACE refuses; _create_wrapper drops it and creates again.
    jvm._create_wrapper(
        spark, fn, jvm.dispatch_ddl(fn, "gbx__l1_probe", "gbx__l3_probe")
    )
    try:
        got = _run_tilexyz_probe(spark, TILE_SQL)
    finally:
        spark.sql("DROP TEMPORARY FUNCTION IF EXISTS gbx_rst_tilexyz")
        spark.sql("DROP TEMPORARY FUNCTION IF EXISTS gbx__l1_probe")
    assert dict((r[0], r[1]) for r in got) == {
        "bytes": "jvm",
        "virtual": "light",
        "null": "light",
    }


def _run_tilexyz_probe(spark, TILE_SQL):
    return spark.sql(
        "SELECT k, CAST(gbx_rst_tilexyz(t, 1, 0, 0) AS STRING) FROM VALUES "
        f"('bytes', named_struct('cellid', -1L, 'raster', X'01', 'path', CAST(NULL AS STRING), "
        "'path_mode', CAST(NULL AS STRING), 'window', CAST(NULL AS struct<col_off:int,row_off:int,width:int,"
        "height:int>), 'clip_polygon', CAST(NULL AS BINARY), 'clip_crs', CAST(NULL AS STRING), "
        "'crs', CAST(NULL AS STRING), 'metadata', map('driver', 'GTiff'))), "
        f"('virtual', named_struct('cellid', -1L, 'raster', CAST(NULL AS BINARY), 'path', '/x.tif', "
        "'path_mode', CAST(NULL AS STRING), 'window', CAST(NULL AS struct<col_off:int,row_off:int,width:int,"
        "height:int>), 'clip_polygon', CAST(NULL AS BINARY), 'clip_crs', CAST(NULL AS STRING), "
        "'crs', CAST(NULL AS STRING), 'metadata', map('driver', 'GTiff'))), "
        f"('null', CAST(NULL AS {TILE_SQL})) AS v(k, t)"
    ).collect()


def test_an_unknown_l1_dispatch_is_refused():
    import dataclasses

    from databricks.labs.gbx.manager import jvm

    fn = MAN.functions["gbx_rst_tilexyz"]
    bad = dataclasses.replace(
        fn, levels={**fn.levels, "L1": {**fn.levels["L1"], "dispatch": "sideways"}}
    )
    with pytest.raises(ValueError, match="sideways"):
        jvm.dispatch_ddl(bad, "a", "b")


@pytest.mark.parametrize("name", _PROMOTED_BY_THE_JVM_PASS)
def test_a_function_the_jvm_pass_promoted_runs_the_jvm_first_with_the_jar(name):
    fn = MAN.functions[name]
    assert levels.order(fn) == ("L1", "L3")
    assert levels.select(fn, _caps(jar=OK_JAR)).level == "L1"
    assert levels.select(fn, _caps()).level == "L3"  # no JAR: light


def test_the_array_family_is_light_and_the_engine_rows_are_light():
    # frombands, the family's last JVM level, measured 0.62x and 0.57x of light: the family is light
    assert levels.FAMILY_PREFERENCE["raster-array-op"] == ("L3",)
    assert levels.order(MAN.functions["gbx_rst_frombands"]) == ("L3",)
    assert levels.order(MAN.functions["gbx_rst_merge"]) == ("L3",)
    # the engine's Catalyst level measured 1.0x to 1.15x of the light engine at 16x tiles (and returned error tiles
    # under load for transformcrs): it was removed, so the engine rows have no JVM level
    for name in ("gbx_rst_mapalgebra", "gbx_rst_slope", "gbx_rst_transformcrs"):
        assert levels.order(MAN.functions[name]) == ("L3",)
        assert "L1" not in MAN.functions[name].levels


def test_the_dem_verdicts_are_all_light():
    """TRI took 1.10x and 1.16x of the best light form at 4x and 16x tiles; aspect, TPI, roughness and colour relief
    stayed under 1.2x too, so none has a JVM level. Each light form is the faster of c0 and c1 in the 16x rows.
    """
    for name in (
        "gbx_rst_tri",
        "gbx_rst_aspect",
        "gbx_rst_tpi",
        "gbx_rst_roughness",
        "gbx_rst_color_relief",
        "gbx_rst_hillshade",
    ):
        assert levels.order(MAN.functions[name]) == ("L3",), name
        assert "L1" not in MAN.functions[name].levels, name
    forms = {
        "gbx_rst_tri": "engine-c0",
        "gbx_rst_roughness": "engine-c0",
        "gbx_rst_aspect": levels.ENGINE,
        "gbx_rst_tpi": levels.ENGINE,
        "gbx_rst_fillnodata": "engine-c0",
        "gbx_rst_summary": "engine-c0",
    }
    for name, form in forms.items():
        assert levels.engine_form(MAN.functions[name]) == form, name


# A value of one of these types cannot sit under `explode` or `inline`, where a SQL dispatch wrapper is refused.
_ONE_VALUE = {"INT", "BIGINT", "DOUBLE", "STRING", "BOOLEAN", "BINARY"}
JVM_FIRST_ACCESSORS = [
    f
    for f in FNS
    if f.family == "raster-accessor" and levels.order(f)[0] == "L1" and "L1" in f.levels
]


def test_the_accessors_that_return_one_value_run_on_the_jvm_first():
    names = {f.sql_name for f in JVM_FIRST_ACCESSORS}
    assert names == {f"gbx_rst_{n}" for n in ("boundingbox", "worldtorastercoordy")}


# The one-value accessors culled under the 1.2x keep rule against the Arrow light form (under 1.2x at 4x and 16x).
_CULLED_ONE_VALUE_ACCESSORS = [
    f"gbx_rst_{n}"
    for n in (
        "crs format height memsize numbands pixelheight pixelwidth rotation scalex scaley skewx skewy srid upperleftx "
        "upperlefty width rastertoworldcoordx rastertoworldcoordy worldtorastercoordx"
    ).split()
]


@pytest.mark.parametrize("name", _CULLED_ONE_VALUE_ACCESSORS)
def test_a_culled_one_value_accessor_has_no_jvm_level_and_runs_light(name):
    fn = MAN.functions[name]
    assert fn.returns_session in _ONE_VALUE
    assert "L1" not in fn.levels
    assert levels.select(fn, _caps(jar=OK_JAR)).level == "L3"


@pytest.mark.parametrize("fn", JVM_FIRST_ACCESSORS, ids=lambda f: f.sql_name)
def test_a_jvm_first_accessor_returns_one_value_and_has_the_virtual_dispatch(fn):
    """The decision is by the manifest return type: a name that returns an array, a map or a struct is never JVM first."""
    assert fn.returns_session in _ONE_VALUE
    assert fn.accepts_virtual_tile
    assert levels.order(fn) == ("L1", "L3")
    assert levels.select(fn, _caps(jar=OK_JAR)).level == "L1"
    assert levels.select(fn, _caps()).level == "L3"  # no JAR: light


_NO_JVM_ACCESSORS = [
    f"gbx_rst_{n}"
    for n in (
        "avg min max pixelcount sample getnodata type georeference bandmetadata subdatasets "
        "rastertoworldcoord worldtorastercoord"
    ).split()
]


@pytest.mark.parametrize("name", _NO_JVM_ACCESSORS)
def test_an_accessor_or_statistic_that_returns_an_array_map_or_struct_has_no_jvm_level(
    name,
):
    """It can sit under explode or inline, where the dispatch wrapper is refused, so the JVM form could not be the
    default; avg measured 0.59x and 0.65x of light at 4x and 16x rows, and the JVM class is removed.
    """
    fn = MAN.functions[name]
    assert fn.returns_session not in _ONE_VALUE
    assert "L1" not in fn.levels
    assert levels.order(fn) == ("L3",)
    assert (
        levels.select(fn, _caps(jar=OK_JAR)).level == "L3"
    )  # the JAR does not change it


def test_no_array_map_or_struct_function_of_the_accessors_and_statistics_is_jvm_first():
    for f in FNS:
        if (
            f.family in ("raster-accessor", "raster-stat")
            and f.returns_session not in _ONE_VALUE
        ):
            assert levels.order(f) == ("L3",), f.sql_name
            assert "L1" not in f.levels, f.sql_name


@pytest.mark.parametrize(
    "fn", [f for f in FNS if "L1" in f.levels], ids=lambda f: f.sql_name
)
def test_override_is_honoured(fn, monkeypatch):
    from databricks.labs.gbx.engine import run

    monkeypatch.setattr(run, "unavailable_reason", lambda: None)  # the env wheel
    assert levels.select(fn, _caps()).level != "L1"  # no JAR: the default is light
    assert levels.select(fn, _caps(), override=("L1", "-")).level == "L1"


def test_a_preferred_level_is_tried_first_and_falls_back_when_unavailable():
    """``prefer`` is not ``override``: with no JAR the preferred heavy level is skipped, with its reason, and a level
    the row does not have is ignored."""
    fn = MAN.functions["gbx_st_transformcrs"]
    assert (
        levels.select(fn, _caps(jar=OK_JAR, jar_reason=""), prefer="L1").level == "L1"
    )
    choice = levels.select(fn, _caps(), prefer="L1")
    assert choice.level == "L3" and any("unavailable" in r for r in choice.reasons)
    assert (
        levels.select(fn, _caps(), prefer="L2").level == "L3"
    )  # a level the row lacks is ignored


class _Session:
    """A session that records what an install registers (``udf.register``) and runs (``sql``)."""

    def __init__(self):
        self.registered, self.statements, self.udf = [], [], self

    def register(self, name, f, returnType=None):
        self.registered.append(name)

    def sql(self, text):
        self.statements.append(text)


@pytest.mark.parametrize(
    "sql_name,connect,want",
    [
        ("gbx_rst_slope", True, "engine-c0"),  # Connect: the row-wise UDF alone
        (
            "gbx_rst_slope",
            False,
            "engine-c1",
        ),  # classic with SQL functions: the batch UDF behind the wrapper
        (
            "gbx_rst_transformcrs",
            False,
            "engine-c1",
        ),  # measured: the batch form
        (
            "gbx_rst_mapalgebra",
            False,
            "engine-c0",
        ),  # measured: the row-wise form, though SQL functions work
    ],
    ids=[
        "slope-connect",
        "slope-classic",
        "transformcrs-classic",
        "mapalgebra-classic",
    ],
)
def test_an_unforced_engine_row_installs_the_form_it_measured_fastest(
    monkeypatch, sql_name, connect, want
):
    """The default (not forced) light install of a row whose only light form is the engine: c0 on Connect, else
    the form the level table records for the row (c1 behind the wrapper by default, c0 for map algebra).
    """
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds import file_gbx
    from databricks.labs.gbx.manager import jvm

    fn = MAN.functions[sql_name]
    monkeypatch.setattr(levels, "engine_unavailable", lambda f, lv, c: None)
    monkeypatch.setattr(caps_mod, "is_connect", lambda s: connect)
    monkeypatch.setattr(caps_mod, "_sql_functions", lambda s: True)
    monkeypatch.setattr(file_gbx, "report_detected_cap", lambda s=None: 1 << 26)
    spark = _Session()
    lines = []
    choice = manager._install(
        spark, fn, levels.Choice("L3", "-", ()), _caps(), forced=False, lines=lines
    )
    said = "\n".join(line for _, line in lines)
    assert choice.variant == want and "runs without" not in said
    if want == "engine-c0":
        assert spark.registered == [fn.sql_name]
    else:
        assert spark.registered == [jvm._priv(fn, "L3"), jvm._priv(fn, "L3c1")]
        assert any(fn.sql_name in s for s in spark.statements), spark.statements


@pytest.mark.parametrize(
    "sql_name", ["gbx_rst_slope", "gbx_rst_mapalgebra", "gbx_rst_transformcrs"]
)
def test_an_engine_only_light_level_says_why_when_the_engine_cannot_run(
    monkeypatch, sql_name
):
    """These rows have no light form besides the engine: where it cannot run, the level is unavailable with the
    engine's reason (selected, or pinned to L3), never a quiet fallback to another implementation.
    """
    from databricks.labs.gbx.engine import run

    monkeypatch.setattr(run, "unavailable_reason", lambda: "no payload osgeo here")
    fn = MAN.functions[sql_name]
    assert levels.engine_only(fn, "L3")
    with pytest.raises(levels.NoLevelAvailable, match="no payload osgeo here"):
        levels.select(fn, _caps())
    with pytest.raises(levels.NoLevelAvailable, match="no payload osgeo here"):
        levels.select(fn, _caps(), override=("L3", "-"))
    monkeypatch.setattr(run, "unavailable_reason", lambda: None)
    assert levels.select(fn, _caps(), override=("L3", "-")).variant == levels.ENGINE


def test_tile_reference_compares_a_grid_one_pixel_off_by_pixels():
    """A grid one pixel larger and shifted by one pixel is not accepted on its mean alone."""
    import numpy as np
    from rasterio.crs import CRS
    from rasterio.io import MemoryFile
    from rasterio.warp import calculate_default_transform

    from databricks.labs.gbx.bench import oracles

    case = next(c for c in oracles.MVP_S if c.cid == "tcrs_epsg")
    src_tile = oracles._build("tile_4326", "")
    with MemoryFile(oracles._raster_of(src_tile)) as mf, mf.open() as src:
        width, height, ref = oracles._reference_warp(src, "EPSG:3857")
        transform, _, _ = calculate_default_transform(
            src.crs, CRS.from_epsg(3857), src.width, src.height, *src.bounds
        )
        nodata = src.nodata

    def gtiff(pixels):
        profile = dict(driver="GTiff", count=1, dtype="float32", nodata=nodata)
        profile.update(crs=CRS.from_epsg(3857), transform=transform)
        with MemoryFile() as out:
            with out.open(
                height=pixels.shape[0], width=pixels.shape[1], **profile
            ) as ds:
                ds.write(pixels[None])
            return out.read()

    grid = ref.filled(nodata).astype("float32")
    shifted = np.full((height, width + 1), nodata, dtype="float32")
    shifted[:, 1:] = grid
    check = lambda raster: oracles._check_tile(  # noqa: E731
        case, {"raster": raster}, (src_tile, "EPSG:3857")
    )
    assert check(gtiff(grid)) is None
    assert "pixels match" in check(gtiff(shifted))


def test_pending_heavy_rows_name_real_oracle_rows():
    from databricks.labs.gbx.bench import oracles

    rows = {c.cid for table in oracles.TABLES.values() for c in table}
    assert set(oracles.HEAVY_PENDING) <= rows
    assert all(set(levels_) <= {"L1"} for levels_ in oracles.HEAVY_PENDING.values())


def _declares(fqn, kind):
    pkg, _, name = fqn.rpartition(".")
    src = REPO / "src/main/scala" / pkg.replace(".", "/")
    return any(
        re.search(rf"^{kind} {name}\b", p.read_text(), re.M)
        for p in src.glob("*.scala")
    )


@pytest.mark.parametrize(
    "fqn",
    [caps_mod.BUILDINFO_UDF, caps_mod.GDALPROBE_UDF],
    ids=lambda fqn: fqn.rpartition(".")[2],
)
def test_java_udf_classes_exist_in_source(fqn):
    """A mistyped class name would read as "no geobrix JAR on classpath" on every standard cluster."""
    assert _declares(fqn, "class"), fqn


@pytest.mark.parametrize(
    "identity,jar_found",
    [
        ("unknown|unknown", False),
        ("unknown|abc", False),
        ("dev|dev", False),
        ("0.5.3|abc", False),
        ("0.6.1|abc", True),
    ],
)
def test_jar_identity_is_judged_against_the_wheel(monkeypatch, identity, jar_found):
    """The JVM reports `<version>|<sha256>`; an unknown or development JAR is never used."""
    from types import SimpleNamespace as NS

    # an env wheel's own bundled JAR would judge the sha as well; this row is about the version
    monkeypatch.setattr(caps_mod, "_expected_sha", lambda: None)

    kernels = NS(
        BuildInfo=NS(identity=lambda: identity), KernelGdal=NS(probe=lambda: "ok:3")
    )
    spark = NS(
        _jvm=NS(com=NS(databricks=NS(labs=NS(gbx=NS(kernels=kernels))))),
        conf=NS(get=lambda k, d=None: d, set=lambda k, v: None),
    )
    assert (caps_mod.detect(spark, True).jar is not None) is jar_found


def test_detect_points_the_jvm_at_the_wheel_natives_before_probing_gdal(monkeypatch):
    """On a stock dedicated runtime the GDAL probe is the JVM's first GDAL load: it must already see the wheel's
    native directory, or it finds no JNI and every raster name falls back to light (measured on DBR 19).
    """
    from types import SimpleNamespace as NS

    from databricks.labs.gbx.manager import jvm

    seen = []
    monkeypatch.setattr(caps_mod, "_identity", lambda spark, connect: ("0.6.1|abc", ""))
    monkeypatch.setattr(caps_mod, "_expected_sha", lambda: "abc")
    monkeypatch.setattr(
        jvm, "_point_jvm_at_payload", lambda spark: seen.append("point")
    )
    monkeypatch.setattr(
        caps_mod,
        "_gdal",
        lambda spark, connect: (seen.append("probe"), ("", "3.13.3"))[1],
    )
    monkeypatch.setattr(caps_mod, "_sql_functions", lambda spark: True)
    assert caps_mod.detect(NS(), True).jvm_gdal == "3.13.3"
    assert seen == ["point", "probe"]


@pytest.mark.parametrize(
    "runtime,reason,expected",
    [
        # Serverless cannot create SQL functions (`Capabilities.sql_functions` is False): light Python serves everything
        ("client.6.0", "Spark Connect session (Serverless)", {"L3"}),
        # standard access mode probes it: a SQL kernel (L0) serves the rows that have one, light Python the rest
        (None, "Spark Connect session (standard access mode)", {"L0", "L3"}),
    ],
    ids=["serverless", "standard"],
)
def test_connect_session_never_touches_the_jvm(
    monkeypatch, capsys, runtime, reason, expected
):
    from databricks.labs.gbx import manager

    if (
        runtime is None
    ):  # standard access mode: the JAR is probed through Connect-safe calls
        monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    else:
        monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", runtime)
    stub = ConnectStub()
    out = manager.register(stub)
    # L0 is a SQL kernel (a `CREATE TEMPORARY FUNCTION` statement): it does not touch the JVM
    assert {c.level for c in out.values()} == expected
    l0 = {n for n, c in out.items() if c.level == "L0"}
    assert all(
        any(f"TEMPORARY FUNCTION {n}(" in t for t in stub.sql_text) for n in l0
    ), "an L0 name was reported without its SQL statement"
    # every manifest name, and the light data sources; a row whose only light form is the GDAL spec engine is
    # reported unregistered where this process cannot run it
    from databricks.labs.gbx.engine import run

    # (a row whose own UDF calls the engine, such as rst_chm, or that lists osgeo in its needs, goes the same way)
    no_engine = (
        {
            n
            for n, f in MAN.functions.items()
            if levels.engine_only(f, "L3")
            or "osgeo" in (f.levels.get("L3") or {}).get("needs", ())
        }
        if run.unavailable_reason()
        else set()
    )
    # A row whose Python level is only right behind a SQL wrapper (`needs_sql_function`, a bool or a ref decided on the
    # session's capabilities) is not registered where SQL functions cannot be created (Serverless): the manager says
    # why, and the UC function serves SQL. The set is read from each row's own key on this session's capabilities, not
    # listed here, so the equality holds only if exactly those rows are left out and every other row registers (a
    # refusal raised at install instead, which aborts `register`, fails it too).
    caps = caps_mod.detect(stub, True)
    no_wrapper = {
        n
        for n, f in MAN.functions.items()
        if not caps.sql_functions
        and levels.needs_sql_function(f.levels.get("L3") or {}, caps)
    }
    assert set(out) == set(MAN.functions) - no_engine - no_wrapper
    assert "raster_gbx" in stub.sources
    assert stub.touched == []  # _jvm/_jsc/sparkContext/conf.set never accessed
    printed = capsys.readouterr().out.splitlines()
    assert len(printed) <= 6, printed  # one line per reason, not one per name
    assert printed.count(manager.messages.REMINDER) == 1
    assert len(printed) == len(
        set(printed)
    )  # each reason line once per session, across all names
    assert any(f"{reason}; using the Python level" in p for p in printed)
    assert not any(
        "Error" in p for p in printed
    )  # a reason is plain words, never an exception class
    manager.register(stub)  # a second call in the same session says nothing new
    assert capsys.readouterr().out == ""


def test_one_unavailable_function_does_not_stop_the_rest(monkeypatch, capsys):
    import importlib.util

    from databricks.labs.gbx import manager

    real = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda n, *a, **k: None if n == "rasterio" else real(n, *a, **k),
    )
    from databricks.labs.gbx.engine import run

    # an activated payload's osgeo would serve transformcrs through the spec engine without rasterio
    monkeypatch.setattr(run, "unavailable_reason", lambda: "no osgeo in this test")
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.6.0")
    stub = ConnectStub()
    out = manager.register(stub)
    assert "gbx_rst_transformcrs" not in out and "gbx_bng_eastnorthasbng" in out
    assert (
        "gbx_st_makevalid" in stub.registered
    )  # registered after the skipped one (it takes its own defaults: no wrapper)
    # transformcrs is light-first like the other raster functions, so it is skipped in their group, with the reason
    skipped = [
        p
        for p in capsys.readouterr().out.splitlines()
        if "not registered" in p and "need rasterio" in p
    ]
    assert skipped, "the skipped functions were not reported with their reason"


def test_bad_target():
    from databricks.labs.gbx import manager

    with pytest.raises(ValueError, match="target"):
        manager.register(object(), target="both")


UC_FNS = [f for f in FNS if "L4" in f.levels]
# rows whose UC form is a SQL kernel (L4 sql): LANGUAGE SQL, no sandbox, no Python dependency
UC_SQL_FNS = [f for f in UC_FNS if "sql" in f.levels["L4"]]
# rows created as Scala: a Scala handler and no SQL kernel (which is chosen first: `ddl.chosen_form`)
UC_SCALA_FNS = [f for f in UC_FNS if "scala" in f.levels["L4"] and f not in UC_SQL_FNS]


def tvf_inner(fn):
    return fn.levels["L4"]["tvf_over"]


JAR = "/Volumes/c/s/v/geobrix-0.6.1-jar-with-dependencies.jar"


@pytest.mark.parametrize("fn", UC_FNS, ids=lambda f: f.sql_name)
def test_uc_ddl_contract(fn):
    stmts = ddl.function_ddl(
        fn,
        "cat",
        "sch",
        "file:///Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl",
        MAN.uc_dependencies,
        "0.6.1",
    )
    # a function created under a fixed time zone (L0 `session_zone`) has SET TIME ZONE and its restore around its CREATE
    pair = [s for s in stmts if s.startswith("SET TIME ZONE")]
    assert len(pair) == (2 if sqlbody.creation_zone(fn) else 0), stmts
    stmts = [s for s in stmts if not s.startswith("SET TIME ZONE")]
    impl = stmts[0]
    assert all("`cat`.`sch`." in s for s in stmts)  # 3-level names only
    if fn in UC_SQL_FNS:
        # a SQL kernel's DEFAULTs are declared on the function itself; its helpers come first, each a SQL function
        *helpers, text = stmts
        assert len(helpers) == len(ddl.sql_helper_names(fn))
        assert all("LANGUAGE SQL\nDETERMINISTIC" in h for h in helpers)
        assert (
            "LANGUAGE SQL\nDETERMINISTIC" in text
            and "PYTHON" not in text
            and "ENVIRONMENT" not in text
        )
        assert f"COMMENT {ddl.quote_str('geobrix 0.6.1: ' + fn.doc.summary)}" in text
        for p in fn.params:
            assert (
                f"{p.name} {ddl.sql_type(p.uc)}"
                + (f" DEFAULT {p.default}" if p.default else "")
                in text
            )
        return
    if "tvf_over" in fn.levels["L4"]:
        # A generator is a SQL table function over the array function: no Python, no environment.
        (tvf,) = stmts
        over = fn.levels["L4"]["tvf_over"]
        if over not in MAN.private and any(
            p.default for p in MAN.functions[over].params
        ):  # its public name is a SQL wrapper
            over = f"gbx__{over[len('gbx_'):]}"
        assert f"COMMENT {ddl.quote_str('geobrix 0.6.1: ' + fn.doc.summary)}" in tvf
        assert "LANGUAGE PYTHON" not in tvf
        assert f"RETURNS TABLE ({', '.join(f'{n} {t}' for n, t in fn.columns)})" in tvf
        call = f"`cat`.`sch`.{over}({', '.join(p.name for p in fn.params)})"
        # one row per struct element (`inline`), or per single value in the table's one column (`explode`)
        if ddl.sql_type(
            MAN.private[tvf_inner(fn)].returns
            if tvf_inner(fn) in MAN.private
            else MAN.functions[tvf_inner(fn)].returns_uc
        ).startswith("array<struct"):
            select = fn.levels["L4"].get("tvf_select")
            if select:  # a projection of the rows: the generator sits in a subquery
                assert tvf.endswith(
                    f"RETURN SELECT {select} FROM (SELECT inline({call}))"
                )
            else:
                assert tvf.endswith(f"RETURN SELECT inline({call})")
        else:
            assert tvf.endswith(f"RETURN SELECT explode({call}) AS {fn.columns[0][0]}")
        assert all(f"{p.name} {ddl.sql_type(p.uc)}" in tvf for p in fn.params)
        for p in fn.params:
            if p.default:
                assert f"{p.name} {ddl.sql_type(p.uc)} DEFAULT {p.default}" in tvf
        return
    assert "environment_version = '6'" in impl and "geobrix @ file:///Volumes/" in impl
    assert f"COMMENT {ddl.quote_str('geobrix 0.6.1: ' + fn.doc.summary)}" in impl
    assert "LANGUAGE PYTHON" in impl and "LANGUAGE SCALA" not in impl
    has_default = any(p.default for p in fn.params)
    assert len(stmts) == (2 if has_default else 1)
    if has_default:
        assert (
            f"gbx__{fn.sql_name[4:]}(" in impl
            and "LANGUAGE SQL" in stmts[1]
            and "DEFAULT" in stmts[1]
        )
    for p in fn.params:
        if "GEOMETRY" in p.session or p.uc == "GEOMETRY":
            assert f"{p.name} GEOMETRY" in impl


@pytest.mark.parametrize("fn", UC_SCALA_FNS, ids=lambda f: f.sql_name)
def test_uc_scala_ddl_contract(fn):
    """A row with a UC Scala handler becomes a LANGUAGE SCALA function on the Volume JAR: `java_dependencies`, env 6,
    DETERMINISTIC, the handler the manifest names. No JAR given: the Python function, as for every other row.
    """
    l4 = fn.levels["L4"]
    assert (
        l4["jar"] == "volume" and l4["handler"]
    ), "the Scala key comes with `jar` and keeps the Python handler"
    assert re.fullmatch(
        r"com\.databricks\.labs\.gbx\.kernels\.uc\.[A-Za-z]+\.[A-Za-z]+", l4["scala"]
    )
    args = (
        fn,
        "cat",
        "sch",
        "file:///Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl",
        MAN.uc_dependencies,
        "0.6.1",
    )
    (impl,) = ddl.function_ddl(*args, jar_uri=JAR)
    assert "LANGUAGE SCALA\nDETERMINISTIC\n" in impl and "LANGUAGE PYTHON" not in impl
    assert f"COMMENT {ddl.quote_str('geobrix 0.6.1: ' + fn.doc.summary)}" in impl
    assert (
        f"ENVIRONMENT (java_dependencies = '[\"{JAR}\"]', environment_version = '6')"
        in impl
    )
    assert impl.endswith(f"HANDLER '{l4['scala']}'")
    assert "geobrix @" not in impl and "AS $$" not in impl
    assert "`cat`.`sch`." in impl
    # the declared types are the UC types the Scala method takes: STRING, INT, DOUBLE, BINARY, ARRAY<STRING>
    for p in fn.params:
        assert p.uc in ("STRING", "INT", "DOUBLE"), (fn.sql_name, p.name, p.uc)
    assert fn.returns_uc in ("STRING", "DOUBLE", "BINARY", "array<string>")
    (py,) = ddl.function_ddl(*args)
    assert "LANGUAGE PYTHON" in py


def test_uc_scala_jar_path_is_checked_like_the_wheel():
    fn = MAN.functions["gbx_bng_cellarea"]
    with pytest.raises(ValueError, match="Fix:"):
        ddl.function_ddl(
            fn,
            "cat",
            "sch",
            "file:///v/w.whl",
            MAN.uc_dependencies,
            "0.6.1",
            jar_uri="/Volumes/a'b.jar",
        )


def test_uc_batch_style_is_python_even_with_a_jar():
    (stmt,) = ddl.function_ddl(
        MAN.functions["gbx_bng_eastnorthasbng"],
        "cat",
        "sch",
        "file:///Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl",
        MAN.uc_dependencies,
        "0.6.1",
        style="batch",
        name="gbx_probe_bng_eastnorthasbng_batch",
        jar_uri=JAR,
    )
    assert "LANGUAGE PYTHON\nPARAMETER STYLE PANDAS\n" in stmt


def test_uc_ddl_batch_style_names_a_pandas_handler_beside_the_product_function():
    (stmt,) = ddl.function_ddl(
        MAN.functions["gbx_bng_eastnorthasbng"],
        "cat",
        "sch",
        "file:///Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl",
        MAN.uc_dependencies,
        "0.6.1",
        style="batch",
        name="gbx_probe_bng_eastnorthasbng_batch",
    )
    assert "LANGUAGE PYTHON\nPARAMETER STYLE PANDAS\n" in stmt
    assert "`cat`.`sch`.gbx_probe_bng_eastnorthasbng_batch(" in stmt
    assert "bng_eastnorthasbng_batch as handler" in stmt


def test_uc_ddl_names_a_bench_probe_copys_implementation_beside_its_wrapper():
    # a probe copy (gbx_probe_*) with a DEFAULT: its wrapper calls gbx_probe_<x>_impl, not the public gbx__<x>
    impl, wrapper = ddl.function_ddl(
        MAN.functions["gbx_bng_geomkring"],
        "cat",
        "sch",
        "file:///Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl",
        MAN.uc_dependencies,
        "0.6.1",
        name="gbx_probe_bng_geomkring",
    )
    assert impl.startswith(
        "CREATE OR REPLACE FUNCTION `cat`.`sch`.gbx_probe_bng_geomkring_impl("
    )
    assert wrapper.startswith(
        "CREATE OR REPLACE FUNCTION `cat`.`sch`.gbx_probe_bng_geomkring("
    )
    assert "RETURN `cat`.`sch`.gbx_probe_bng_geomkring_impl(" in wrapper
    assert "gbx__bng_geomkring" not in impl + wrapper


@pytest.mark.parametrize(
    "value,want",
    [
        (3857, ("EPSG", 3857)),
        ("3857", ("EPSG", 3857)),
        ("EPSG:4326", ("EPSG", 4326)),
        ("epsg:4326", ("EPSG", 4326)),
        ("ESRI:102003", ("ESRI", 102003)),
        (102003, ("ESRI", 102003)),
        ("EPSG:102003", None),  # an ESRI code under the EPSG name is not an EPSG code
        # a digit run beyond any code gets the same Fix, not an int() error
        pytest.param("EPSG:" + "9" * 5000, None, id="epsg-5000-digits"),
        pytest.param("9" * 5000, None, id="5000-digits"),
        pytest.param(10**30, None, id="int-1e30"),
        ("IAU_2015:30100", None),
        ("urn:ogc:def:crs:EPSG::4326", None),
        ('GEOGCS["WGS 84"]', None),
        ("+proj=longlat +datum=WGS84", None),
        ('{"type": "GeographicCRS"}', None),
        (0, None),
        (-1, None),
        (True, None),
    ],
)
def test_uc_crs_parser_contract(value, want):
    """From the product CRS probe: an int SRID or EPSG:/ESRI:<n> only, as an INT; the rest refused."""
    if want:
        got = gcrs.parse_uc_crs(value, fn="gbx_x")
        assert (got.authority, got.srid) == want and isinstance(got.srid, int)
    else:
        # Raised, never NULL: with ANSI off a bad string would reach the product st_* as a silent NULL.
        with pytest.raises(ValueError, match=r"Fix: .*session function gbx_x"):
            gcrs.parse_uc_crs(value, fn="gbx_x")


class _UcGeometry:
    """A UC GEOMETRY argument as the handlers read it: WKB bytes and an SRID."""

    def __init__(self, wkt, srid):
        import shapely

        self._wkb, self._srid = shapely.from_wkt(wkt).wkb, srid

    def getBytes(self):
        return self._wkb

    def getSrid(self):
        return self._srid


@pytest.mark.parametrize(
    "name,wkt,srid,res",
    [
        ("bng_geomkring", "POINT(530500 180500)", 27700, 3),
        ("h3_geomkring", "POINT(-0.1 51.5)", 4326, 5),
    ],
)
def test_uc_geomkring_empty_coverage_is_the_default_and_a_bad_k_is_a_parameter_error(
    name, wkt, srid, res
):
    """An empty coverage means the default, as an empty mode does; k below 0 or not whole raises with a Fix, not NULL."""
    from databricks.labs.gbx.uc import handlers

    fn, geom = getattr(handlers, name), _UcGeometry(wkt, srid)
    default = fn(geom, res, 1)
    assert default and fn(geom, res, 1, "boundary-out", "") == default
    for bad in (-1, 1.5):
        with pytest.raises(ValueError, match=r"k must be a whole number.*Fix: "):
            fn(geom, res, bad)


def test_uc_handlers_import_and_run_in_a_sandbox_without_pyspark():
    """A UC Python sandbox holds the declared deps only: no pyspark, and none of the light tier's own extras."""
    import os
    import subprocess
    import sys

    from databricks.labs.gbx.bench import oracles

    code = (
        "import sys, tempfile\n"
        "for blocked in ('pyspark', 'pandas', 'pyarrow', 'scipy'):\n"
        "    sys.modules[blocked] = None  # an import of it raises ImportError\n"
        "from databricks.labs.gbx.bench import oracles\n"
        "ran = oracles.run_handlers(oracles.MVP_S, tmpdir=tempfile.mkdtemp())\n"
        "ran += oracles.run_handlers_rows(oracles.MVP_G, tmpdir=tempfile.mkdtemp())\n"
        "bad = [m for _, m in ran if m]\n"
        "assert ran and not bad, bad\n"
        "print(len(ran))\n"
    )
    src = (
        Path(manifest.__file__).resolve().parents[4]
    )  # the root of the databricks package
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(
            filter(None, [str(src), os.environ.get("PYTHONPATH")])
        ),
    }
    out = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr[-2000:]
    assert int(
        out.stdout
    ) == sum(  # every UC row ran: the scalars, and the table function's handler
        "uc" in c.surfaces and not oracles.engine_missing(c.fn) for c in oracles.MVP_S
    ) + sum(
        "uc" in c.surfaces and c.fn in (oracles.TE, oracles.RT) for c in oracles.MVP_G
    )


def _uc_handler_groups():
    """The UC functions grouped by the dependencies their handler declares (a table function runs its array function's)."""
    groups = {}
    for f in UC_FNS:
        l4 = f.levels["L4"]
        if f in UC_SQL_FNS:
            continue  # no Python, so no import to hold
        deps = (
            l4["deps"]
            if "deps" in l4
            else (
                MAN.private[l4["tvf_over"]].deps
                if l4["tvf_over"] in MAN.private
                else MAN.functions[l4["tvf_over"]].levels["L4"]["deps"]
            )
        )
        groups.setdefault(tuple(sorted(deps)), []).append(f.sql_name)
    return sorted(groups.items())


@pytest.mark.parametrize(
    "osgeo", ["osgeo", "no-osgeo"], ids=lambda v: v
)  # "no-osgeo": the GDAL policy's partial mode, whatever this process installs
@pytest.mark.parametrize(
    "deps,names",
    _uc_handler_groups(),
    ids=lambda v: "+".join(v) if isinstance(v, tuple) else None,
)
def test_uc_handlers_import_only_the_dependencies_they_declare(deps, names, osgeo):
    """The `deps="per-function"` install (and the cleanest check of what each handler needs): every oracle row of a UC
    function runs in a process where pyspark, pandas and every optional dependency its
    manifest block does not declare (h3, quadbin, rasterio, pyproj, scipy, numexpr, scikit-image, morecantile) cannot be imported:
    the test holds the handlers to their declared list as a contract, stricter than the real sandbox, which also
    carries PySpark, pandas and pyarrow.

    Each group runs twice: with GDAL's Python bindings as this process has them, and with ``osgeo`` and
    ``osgeo_utils`` unimportable. Without them the GDAL policy runs in its partial mode, which takes other code paths
    (it reads a file's first bytes itself where the full mode asks GDAL which driver reads it), so a process that
    carries the native payload, as CI does, still runs the handlers down those paths. A row of the GDAL spec engine
    needs ``osgeo`` and skips in the second run, as it does on a host with none."""
    import os
    import subprocess
    import sys

    # a group's declared dependencies are installed, and everything else the light tier could reach is not
    declared = {
        "scikit-image": "skimage"
    }  # the import name of a dependency whose name differs
    optional = sorted(
        {
            "h3",
            "quadbin",
            "rasterio",
            "pyproj",
            "scipy",
            "numexpr",
            "skimage",
            "morecantile",
        }
        - {declared.get(d, d) for d in deps}
    )
    block_osgeo = (
        # before anything imports: the policy takes its mode once per process
        "sys.modules.update(osgeo=None, osgeo_utils=None)\n"
        if osgeo == "no-osgeo"
        else ""
    )
    held_partial = (
        "from databricks.labs.gbx import _gdal_policy\n"
        "assert _gdal_policy.state_now_mode() != 'full', _gdal_policy.state_now_mode()\n"
        if osgeo == "no-osgeo"
        else ""
    )
    code = (
        "import sys\n"
        f"{block_osgeo}"
        "from databricks.labs.gbx import manifest\n"
        "from databricks.labs.gbx.bench import oracles\n"
        f"names = {list(names)!r}\n"
        "cases = [c for n in names for c in oracles.TABLES[manifest.load().functions[n].oracle] if c.fn == n]\n"
        "assert cases, names\n"
        "# the kernels re-import under the block\n"
        "for m in [m for m in sys.modules if m.startswith(('databricks.labs.gbx.py',))]:\n"
        "    del sys.modules[m]\n"
        f"for blocked in ('pyspark', 'pandas', 'pyarrow', *{optional!r}):\n"
        "    sys.modules[blocked] = None\n"
        "import tempfile\n"
        "ran = oracles.run_handlers(cases, tmpdir=tempfile.mkdtemp())\n"
        "ran += oracles.run_handlers_rows(cases, tmpdir=tempfile.mkdtemp())\n"
        "bad = [m for _, m in ran if m]\n"
        "assert ran and not bad, bad\n"
        f"{held_partial}"
        "print(len(ran))\n"
    )
    src = Path(manifest.__file__).resolve().parents[4]
    env = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(
            filter(None, [str(src), os.environ.get("PYTHONPATH")])
        ),
    }
    out = subprocess.run(
        [sys.executable, "-c", code], env=env, capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr[-2000:]
    assert int(out.stdout) > 0


class _UcSpark:
    """A session stand-in: records statements and answers information_schema.routines.

    Like Unity Catalog it stores the schema (`stored_schema`) and the routine names lower-case, and
    it applies the WHERE on the schema the query sends.
    """

    def __init__(self, routines=None, stored_schema="sch"):
        self.stmts, self.routines, self.stored_schema = [], routines, stored_schema
        self.conf = type("Conf", (), {"get": lambda _s, _k, _d=None: "UTC"})()

    def sql(self, query):
        self.stmts.append(query)
        rows = []
        if "information_schema.routines" in query:
            asked = re.search(r"lower\(routine_schema\) = '([^']*)'", query)
            if asked and asked.group(1) == self.stored_schema:
                rows = [
                    {"routine_name": n, "comment": c}
                    for n, c in (self.routines or {}).items()
                ]
        return type("R", (), {"collect": lambda _s, r=rows: r})()


def _as_run(stmts):
    """The statements as `_UcSpark` receives them: a dry run's zone restore is the zone the session held, UTC for the stub."""
    return ["SET TIME ZONE 'UTC'" if s == sqlbody.ZONE_RESTORE else s for s in stmts]


ENV6_WHEEL = "geobrix-0.6.1+env6-py3-none-any.whl"
ENV5_WHEEL = "geobrix-0.6.1+env5-py3-none-any.whl"
PLAIN_WHEEL = "geobrix-0.6.1-py3-none-any.whl"
UC_NAMES = {f.sql_name: f"geobrix 0.6.1: {f.doc.summary}" for f in UC_FNS}
# the private routines a table function reads are created and verified with it
PRIV_TVF = sorted(
    {
        f.levels["L4"]["tvf_over"]
        for f in UC_FNS
        if f.levels["L4"].get("tvf_over") in MAN.private
    }
)
# the private routines a SQL body calls (L4 `private`) are created and verified with it too
PRIV_SQL = sorted({p for f in UC_FNS for p in f.levels["L4"].get("private", ())})
UC_NAMES.update(
    {n: f"geobrix 0.6.1: {MAN.private[n].summary}" for n in PRIV_TVF + PRIV_SQL}
)
# the SQL helpers of a kernel are created and verified with it (one definition however many functions name it)
SQL_HELPERS = {h["name"]: h for f in UC_SQL_FNS for h in sqlbody.l4_source(f)[1]}
UC_NAMES.update(
    {
        n: f"geobrix 0.6.1: {h.get('summary') or 'SQL helper of a kernel'}"
        for n, h in SQL_HELPERS.items()
    }
)
VOLUME_DIR = "/Volumes/c/s/v/dir"


@pytest.fixture
def volume(monkeypatch):
    """Stand-in for the Volume folder: set `.files` to the wheel names it holds."""
    from databricks.labs.gbx.ds import _listing

    box = type("Volume", (), {"files": []})()
    monkeypatch.setattr(
        _listing,
        "list_files",
        lambda path, filter_regex=".*", **_kw: [  # the real filter, on the names given
            f"{path}/{n}" for n in box.files if re.match(filter_regex, f"{path}/{n}")
        ],
    )
    return box


@pytest.mark.parametrize(
    "files,wheel,error",
    [
        ([PLAIN_WHEEL], PLAIN_WHEEL, None),
        ([ENV6_WHEEL], ENV6_WHEEL, None),
        ([ENV5_WHEEL, ENV6_WHEEL], None, "one folder per environment"),
        ([PLAIN_WHEEL, ENV5_WHEEL], None, "one folder per environment"),
        ([ENV5_WHEEL], None, re.escape(ENV6_WHEEL)),
        ([], None, "exactly one"),
        ([PLAIN_WHEEL, ENV6_WHEEL], None, "exactly one"),
        (["geobrix-0.5.3-py3-none-any.whl"], None, "exactly one"),
    ],
    ids=[
        "plain",
        "env6",
        "env6-beside-env5",
        "plain-beside-env5",
        "env5-only",
        "none",
        "two",
        "other-version",
    ],
)
def test_uc_install_deploys_one_env6_wheel_and_verifies(
    volume, monkeypatch, files, wheel, error
):
    from databricks.labs.gbx import uc

    volume.files = files
    monkeypatch.setenv("DATABRICKS_ENV_VERSION", "6")
    spark = _UcSpark(UC_NAMES)
    if error:
        with pytest.raises(RuntimeError, match=error):
            uc.install("cat", "sch", VOLUME_DIR, spark=spark)
        assert not spark.stmts  # nothing is created from the wrong wheel
        return
    stmts = uc.install("cat", "sch", VOLUME_DIR, spark=spark)
    assert spark.stmts[: len(stmts)] == _as_run(stmts)  # every statement ran, in order
    assert f"geobrix @ file://{VOLUME_DIR}/{wheel}" in stmts[0]
    assert (
        "information_schema.routines" in spark.stmts[-1]
    )  # then the schema was verified


def test_uc_install_creates_the_scala_functions_when_the_folder_holds_the_jar(
    volume, monkeypatch
):
    from databricks.labs.gbx import uc

    volume.files = [ENV6_WHEEL, "geobrix-0.6.1-jar-with-dependencies.jar"]
    monkeypatch.setenv("DATABRICKS_ENV_VERSION", "6")
    spark = _UcSpark(UC_NAMES)
    stmts = uc.install("cat", "sch", VOLUME_DIR, spark=spark)
    jar = f"{VOLUME_DIR}/geobrix-0.6.1-jar-with-dependencies.jar"
    scala = [s for s in stmts if "LANGUAGE SCALA" in s]
    assert len(scala) == len(UC_SCALA_FNS) and all(jar in s for s in scala)
    assert {re.search(r"FUNCTION `cat`.`sch`.(\w+)\(", s).group(1) for s in scala} == {
        f.sql_name for f in UC_SCALA_FNS
    }
    # every other function stays on the wheel
    python = [
        f for f in UC_FNS if "tvf_over" not in f.levels["L4"] and f not in UC_SQL_FNS
    ]
    assert sum("LANGUAGE PYTHON" in s for s in stmts) == len(python) - len(
        UC_SCALA_FNS
    ) + len(PRIV_TVF) + len(PRIV_SQL)
    assert spark.stmts[: len(stmts)] == _as_run(stmts)


def test_uc_install_takes_the_exact_jar_beside_other_geobrix_jars(volume, monkeypatch):
    """A sources JAR or a rollback copy in the folder does not stop the install: the exact JAR is the one used."""
    from databricks.labs.gbx import uc

    volume.files = [
        ENV6_WHEEL,
        "geobrix-0.6.1.jar",
        "geobrix-0.6.1-sources.jar",
        "geobrix-0.5.3-jar-with-dependencies.jar",
        "geobrix-0.6.1-jar-with-dependencies.jar",
    ]
    monkeypatch.setenv("DATABRICKS_ENV_VERSION", "6")
    stmts = uc.install("cat", "sch", VOLUME_DIR, spark=_UcSpark(UC_NAMES))
    jar = f"{VOLUME_DIR}/geobrix-0.6.1-jar-with-dependencies.jar"
    scala = [s for s in stmts if "LANGUAGE SCALA" in s]
    assert len(scala) == len(UC_SCALA_FNS) and all(jar in s for s in scala)
    # the exact JAR twice is refused
    volume.files = [ENV6_WHEEL, *(["geobrix-0.6.1-jar-with-dependencies.jar"] * 2)]
    with pytest.raises(RuntimeError, match=r"more than once.*Fix: keep one copy"):
        uc.install("cat", "sch", VOLUME_DIR, spark=_UcSpark(UC_NAMES))


@pytest.mark.parametrize(
    "jars",
    [
        ["geobrix-0.6.1.jar"],
        ["geobrix-0.5.3-jar-with-dependencies.jar"],
        ["geobrix-0.6.1.jar", "geobrix-0.5.3-jar-with-dependencies.jar"],
    ],
    ids=["thin-only", "other-version", "two-others"],
)
def test_uc_install_refuses_a_folder_without_the_jar_with_dependencies_of_this_wheel(
    volume, monkeypatch, jars
):
    from databricks.labs.gbx import uc

    volume.files = [ENV6_WHEEL, *jars]
    monkeypatch.setenv("DATABRICKS_ENV_VERSION", "6")
    spark = _UcSpark(UC_NAMES)
    with pytest.raises(
        RuntimeError, match=r"Fix: stage geobrix-0\.6\.1-jar-with-dependencies\.jar"
    ):
        uc.install("cat", "sch", VOLUME_DIR, spark=spark)
    assert not spark.stmts
    # only Python-handler functions are selected: no function needs the JAR, so the folder's JARs are not read
    stmts = uc.install(
        "cat", "sch", VOLUME_DIR, spark=_UcSpark(UC_NAMES), only=["gbx_st_wrapx"]
    )
    assert stmts and not any("LANGUAGE SCALA" in s for s in stmts)
    plain = uc.install("cat", "sch", VOLUME_DIR, dry_run=True)
    assert not any("LANGUAGE SCALA" in s for s in plain)
    with_jar = uc.install("cat", "sch", VOLUME_DIR, dry_run=True, jar=JAR)
    assert sum("LANGUAGE SCALA" in s for s in with_jar) == len(UC_SCALA_FNS)


def test_uc_install_refuses_a_runtime_that_is_not_env6(volume, monkeypatch):
    from databricks.labs.gbx import uc

    volume.files = [ENV6_WHEEL]
    monkeypatch.setenv("DATABRICKS_ENV_VERSION", "5")
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.5.0")
    with pytest.raises(RuntimeError, match="env 6"):
        uc.install("cat", "sch", VOLUME_DIR, spark=_UcSpark(UC_NAMES))


def test_uc_install_dry_run_emits_the_ddl_without_a_session_or_a_wheel(monkeypatch):
    from databricks.labs.gbx import uc

    monkeypatch.delenv("DATABRICKS_ENV_VERSION", raising=False)
    everything = uc.install("cat", "sch", VOLUME_DIR, dry_run=True)
    assert len(everything) == sum(
        (
            1
            if "tvf_over" in f.levels["L4"] or f in UC_SQL_FNS
            else 2 if any(p.default for p in f.params) else 1
        )
        for f in UC_FNS
    ) + len(PRIV_TVF) + len(PRIV_SQL) + len(SQL_HELPERS) + 2 * sum(
        1 for f in UC_FNS if sqlbody.creation_zone(f)
    )  # each function created under a fixed time zone has its SET TIME ZONE and restore
    assert all(ENV6_WHEEL in s for s in everything if "LANGUAGE PYTHON" in s)
    only = uc.install(
        "cat", "sch", VOLUME_DIR, only=["gbx_bng_eastnorthasbng"], dry_run=True
    )
    # a SQL kernel brings its private helpers along, ahead of it: the named function is the last statement
    assert "gbx_bng_eastnorthasbng(" in only[-1]
    assert all("gbx__bng_" in s.split("(")[0] for s in only[:-1]) and len(only) > 1
    # a table function is created after the function it wraps, which `only` brings along
    tvf = uc.install(
        "cat", "sch", VOLUME_DIR, only=["gbx_bng_tessellateexplode"], dry_run=True
    )
    assert ["LANGUAGE PYTHON" in s for s in tvf] == [True, False, False]
    assert "RETURNS TABLE" in tvf[2] and "gbx_bng_tessellateexplode(" in tvf[2]
    hyphen = uc.install(
        "my-cat", "sch", VOLUME_DIR, only=["bng_eastnorthasbng"], dry_run=True
    )
    assert "`my-cat`.`sch`.gbx_bng_eastnorthasbng(" in hyphen[-1] and all(
        "`my-cat`.`sch`." in s for s in hyphen
    )  # a name is always quoted


@pytest.mark.parametrize(
    "catalog,schema,volume_dir",
    [
        ("cat", "x' OR '1'='1", VOLUME_DIR),
        ("ca`t", "sch", VOLUME_DIR),
        ("cat", "sch.other", VOLUME_DIR),
        ("cat", "", VOLUME_DIR),
        ("cat", "sch", "/Volumes/c/s/o'brien"),
        ("cat", "sch", "/Volumes/c/s/v/a\\b"),
        ("cat", "sch", "/Volumes/c/s/v/a\nb"),
        ("cat", "sch", "/Volumes/c/s/v/a\x00b"),
        ("cat", "sch", "/Volumes/c/s"),
        ("cat", "sch", "relative/dir"),
        ("cat", "sch", "dbfs:/Volumes/c/s/v/dir"),
    ],
)
def test_uc_names_and_paths_are_validated_before_any_sql_is_built(
    volume, monkeypatch, catalog, schema, volume_dir
):
    from databricks.labs.gbx import register, uc

    volume.files = [ENV6_WHEEL]
    monkeypatch.setenv("DATABRICKS_ENV_VERSION", "6")
    spark = _UcSpark(UC_NAMES)
    with pytest.raises(ValueError, match="Fix:"):
        uc.install(catalog, schema, volume_dir, spark=spark, dry_run=True)
    with pytest.raises(ValueError, match="Fix:"):
        uc.install(catalog, schema, volume_dir, spark=spark)
    if volume_dir == VOLUME_DIR:  # a hostile name must not reach verify's WHERE either
        with pytest.raises(ValueError, match="Fix:"):
            register(spark, target="uc", catalog=catalog, schema=schema)
    assert not spark.stmts


@pytest.mark.parametrize(
    "routines,schema,stored,error",
    [
        (UC_NAMES, "sch", "sch", None),
        (
            {
                **UC_NAMES,
                "gbx_st_makevalid": "geobrix 0.5.3: Repair an invalid geometry.",
            },
            "sch",
            "sch",
            "gbx_st_makevalid",
        ),
        (
            {n: c for n, c in UC_NAMES.items() if n != "gbx_st_makevalid"},
            "sch",
            "sch",
            "gbx_st_makevalid",
        ),
        # Unity Catalog stores names lower-case: the schema is asked for, and the routines compared, lower-cased
        (UC_NAMES, "GeoBrix_UC", "geobrix_uc", None),
        ({n.upper(): c for n, c in UC_NAMES.items()}, "sch", "sch", None),
    ],
    ids=["match", "old-version", "missing", "mixed-case-schema", "mixed-case-routines"],
)
def test_register_uc_checks_the_schema_against_this_wheel(
    routines, schema, stored, error
):
    from databricks.labs.gbx import register

    spark = _UcSpark(routines, stored_schema=stored)
    if error:
        with pytest.raises(RuntimeError, match=error):
            register(spark, target="uc", catalog="cat", schema=schema)
    else:
        assert register(spark, target="uc", catalog="cat", schema=schema) == {}
    with pytest.raises(ValueError, match="catalog= and schema="):
        register(_UcSpark(routines), target="uc")


class _ThroughUc:
    """A real session whose Unity Catalog metadata queries are answered by a `_UcSpark`."""

    def __init__(self, real, uc):
        self._real, self._uc = real, uc

    def sql(self, query):
        return (self._uc if "information_schema" in query else self._real).sql(query)

    def __getattr__(self, name):
        return getattr(self._real, name)


def test_register_session_says_once_when_the_uc_schema_has_another_version(
    spark, capsys
):
    """A session registration given a catalog and a schema reads their GeoBrix COMMENTs, and one line says the schema
    was made by another wheel (the unqualified names resolve to the session functions).
    """
    from databricks.labs.gbx import register

    routines = {
        "gbx_bng_cellarea": "geobrix 0.5.3: Return the area of a BNG cell in square kilometres.",
        "gbx_st_makevalid": "geobrix 0.5.4: Repair an invalid geometry.",
        "gbx_other": "someone else's function",
        "gbx_probe_probe_batch": "geobrix 0.4.0: A probe an older wheel left.",
        "gbx__private": "geobrix 0.4.1: A private name.",
    }
    fake = _UcSpark(routines)
    session = _ThroughUc(spark, fake)
    register(session, only=["gbx_bng_cellarea"], catalog="cat", schema="sch")
    register(session, only=["gbx_bng_cellarea"], catalog="cat", schema="sch")
    out = capsys.readouterr().out
    line = (
        "geobrix: Unity Catalog schema cat.sch has geobrix 0.5.3, 0.5.4, this wheel is 0.6.1; unqualified gbx_ names "
        "resolve to the session functions (re-run gbx.uc.install to update UC)"
    )
    assert out.count(line) == 1  # once per session, whatever the number of calls
    (query,) = [q for q in fake.stmts if "information_schema" in q][:1]
    assert (
        "`cat`.information_schema.routines" in query
        and "LIKE 'gbx!_%' ESCAPE '!'" in query
    )
    # the same schema at this version, and a call without a catalog, say nothing
    same = _ThroughUc(
        spark, _UcSpark({"gbx_bng_cellarea": UC_NAMES["gbx_bng_cellarea"]})
    )
    register(same, only=["gbx_bng_cellarea"], catalog="cat", schema="sch")
    register(spark, only=["gbx_bng_cellarea"])
    assert "Unity Catalog schema" not in capsys.readouterr().out


def test_register_session_survives_an_unreadable_uc_schema(spark, capsys):
    """The schema check is advisory: a query that raises is one line, and `register` still returns its names."""
    from databricks.labs.gbx import register

    class _Unreadable(_UcSpark):
        def sql(self, query):
            self.stmts.append(query)
            raise PermissionError("no USE SCHEMA")

    fake = _Unreadable()
    out_levels = register(
        _ThroughUc(spark, fake),
        only=["gbx_bng_cellarea"],
        catalog="cat",
        schema="sch",
    )
    assert list(out_levels) == ["gbx_bng_cellarea"]
    assert any("information_schema" in q for q in fake.stmts)
    out = capsys.readouterr().out
    line = "Unity Catalog schema cat.sch was not checked (PermissionError)"
    assert out.count(line) == 1


def test_register_session_validates_the_catalog_and_schema_names(spark):
    from databricks.labs.gbx import register

    fake = _UcSpark({})
    with pytest.raises(ValueError, match="Fix:"):
        register(
            _ThroughUc(spark, fake),
            only=["gbx_bng_cellarea"],
            catalog="ca`t",
            schema="sch",
        )
    assert not fake.stmts


def test_uc_scala_key_is_closed_and_paired_with_a_python_handler():
    """`scala` and `jar` come together, `jar` has the one value, and the row keeps the handler used without a JAR."""
    for f in UC_FNS:
        l4 = f.levels["L4"]
        assert ("scala" in l4) == ("jar" in l4), f.sql_name
        if "scala" in l4:
            assert l4["jar"] == "volume" and "handler" in l4, f.sql_name
            assert l4["scala"].startswith(
                "com.databricks.labs.gbx.kernels.uc."
            ), f.sql_name
            klass, _, method = l4["scala"].rpartition(".")
            src = REPO / "src/main/scala" / (klass.replace(".", "/") + ".scala")
            assert re.search(rf"def {method}\(", src.read_text()), l4["scala"]


# --- the JAR on standard access mode ----------------------------------------------------------------------
# The JVM level is refused on every Spark Connect session before the JAR's identity is read, so a standard
# session never uploads the JAR or registers a Java probe: that would be an upload of the whole JAR for nothing.


def _standard_stub(monkeypatch, tmp_path, jar=True):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.setattr(
        caps_mod, "_expected_sha", lambda: None
    )  # not the payload's bundled JAR
    path = tmp_path / "geobrix-0.6.1-jar-with-dependencies.jar"
    path.write_bytes(b"PK")
    if jar:
        monkeypatch.setenv("GBX_JAR_PATH", str(path))
    else:
        monkeypatch.delenv("GBX_JAR_PATH", raising=False)
        from databricks.labs.gbx import _native

        monkeypatch.setattr(_native, "jar_path", lambda root=None: None)
    stub = ConnectStub()
    stub.sandbox_classes = {
        caps_mod.BUILDINFO_CONNECT_UDF,
        caps_mod.GDALPROBE_CONNECT_UDF,
    }
    return stub, str(path)


def test_detect_on_standard_uploads_no_jar_and_registers_no_probe(
    monkeypatch, tmp_path
):
    stub, _ = _standard_stub(monkeypatch, tmp_path)
    caps = caps_mod.detect(stub, need_jvm=True)
    assert caps.connect and not caps.serverless and caps.jar is None
    assert caps.jar_reason == "Spark Connect session (standard access mode)"
    assert stub.artifacts == [] and stub.java_registered == []
    assert stub.touched == []
    # the SQL-function probe still runs: the SQL kernels (L0) are what a standard session serves
    assert caps.sql_functions
    assert any("gbx__probe_sqlfn" in t for t in stub.sql_text)


def test_register_on_standard_with_a_jar_staged_falls_back_with_the_same_reason(
    monkeypatch, tmp_path, capsys
):
    from databricks.labs.gbx import manager

    stub, _ = _standard_stub(monkeypatch, tmp_path)
    out = manager.register(stub)
    assert {c.level for c in out.values()} == {"L0", "L3"}
    assert stub.artifacts == [] and stub.java_registered == []
    printed = capsys.readouterr().out.splitlines()
    assert any(
        "Spark Connect session (standard access mode); using the Python level" in p
        for p in printed
    ), printed


def test_detect_on_classic_still_reads_the_jar_through_the_jvm():
    """Classic sessions keep the py4j probe: the Connect shortcut does not reach them."""
    import types

    calls = []

    class _Gateway:
        def __getattr__(self, name):
            calls.append(name)
            raise AttributeError(name)

    spark = types.SimpleNamespace(_jvm=_Gateway())
    raw, why = caps_mod._identity(spark, connect=False)
    assert raw is None and calls and why == "no geobrix JAR on classpath"


def _gates():
    import importlib.util
    import sys

    path = REPO / "scripts/manifest/check_surfaces.py"
    spec = importlib.util.spec_from_file_location("gbx_check_surfaces", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_replacement_gates_pass_on_the_committed_manifest():
    assert _gates().run() == []


def test_overlap_gate_refuses_a_uc_type_that_is_not_a_form_of_the_session_type(
    monkeypatch,
):
    gates = _gates()
    fn = MAN.functions["gbx_bng_eastnorthasbng"]
    bad = dataclasses.replace(
        fn, params=(dataclasses.replace(fn.params[0], uc="STRING"),) + fn.params[1:]
    )
    assert any("easting" in f for f in gates.overlap_findings([bad]))


# --- the replacement gates fire on what they guard (each case feeds a break and expects the finding) ----------


def _row(name, **changes):
    return dataclasses.replace(MAN.functions[name], **changes)


def test_oracle_gate_names_a_missing_table_a_missing_row_and_a_multi_row_example():
    from databricks.labs.gbx.bench import oracles

    gates = _gates()
    assert any(
        "does not exist" in f
        for f in gates.oracle_findings([_row("gbx_bng_eastnorthasbng", oracle="NOPE")])
    )
    fn = MAN.functions["gbx_bng_eastnorthasbng"]
    assert any(
        "no row in" in f
        for f in gates.oracle_findings([_row(fn.sql_name, sql_name="gbx_bng_zzz")])
    )
    assert any(
        "is not a single-row case" in f
        for f in gates.oracle_findings([_row(fn.sql_name, example="nonexistent")])
    )
    with_variants = next(
        c for c in oracles.TABLES[fn.oracle] if c.fn == fn.sql_name and c.variants
    )
    assert any(
        "is not a single-row case" in f
        for f in gates.oracle_findings([_row(fn.sql_name, example=with_variants.cid)])
    )


def test_completeness_gate_names_each_missing_surface(tmp_path, monkeypatch):
    gates = _gates()
    name = "gbx_rst_transformcrs"
    fn = MAN.functions[name]

    def found(fn_, **patch):
        for k, v in patch.items():
            monkeypatch.setattr(gates, k, v)
        return gates.completeness_findings(MAN, [fn_])

    # a function-info file and a docs page that lack the row
    info = tmp_path / "function-info.json"
    info.write_text('{"functions": {}}')
    assert any(
        "no entry in" in f and "function-info" in f
        for f in found(fn, FUNCTION_INFO=info)
    )
    monkeypatch.undo()
    docs = tmp_path / "docs"
    (docs / "api").mkdir(parents=True)
    (docs / f"{fn.doc.page}.mdx").write_text("### other\n")
    assert any("no section '### rst_transformcrs'" in f for f in found(fn, DOCS=docs))
    monkeypatch.undo()
    # a Python entry that is not in the generated region
    ghost = dataclasses.replace(fn.python, name="not_generated")
    assert any(
        "no generated Python entry not_generated" in f
        for f in found(_row(name, python=ghost))
    )
    # a UC handler that is not defined, and a table function over a row that does not exist
    l4 = {
        **fn.levels,
        "L4": {**fn.levels["L4"], "handler": "databricks.labs.gbx.uc.handlers:missing"},
    }
    assert any(
        "UC handler" in f and "not defined" in f for f in found(_row(name, levels=l4))
    )
    tvf = {**fn.levels, "L4": {"tvf_over": "gbx_nope"}}
    assert any("gbx_nope, which has no row" in f for f in found(_row(name, levels=tvf)))
    # a Scala companion that does not declare the name, and a surface with no wrapper in its own package
    bng = MAN.functions["gbx_bng_cellarea"]
    l1 = {
        **bng.levels,
        "L1": {
            **bng.levels["L1"],
            "companion": "com.databricks.labs.gbx.gridx.bng.BNG_Tessellate",
        },
    }
    assert any(
        "does not declare that name" in f for f in found(_row(bng.sql_name, levels=l1))
    )
    assert any(
        "no wrapper" in f
        for f in found(
            bng,
            _scala_wrappers=lambda: {"bng_cellarea": {"other/functions.scala": [[]]}},
        )
    )


def test_a_companion_must_declare_the_name_in_its_own_object():
    gates = _gates()
    text = 'object A extends X {\n  def name: String = "gbx_a"\n}\nobject B extends X {\n  override def name: String = "gbx_b"\n}\n'
    assert gates._declares_name(text, "A", "gbx_a")
    assert gates._declares_name(text, "B", "gbx_b")
    assert not gates._declares_name(
        text, "A", "gbx_b"
    )  # quoted in another object of the file
    assert not gates._declares_name(text, "C", "gbx_a")


def test_a_row_with_no_python_entry_still_needs_its_docs_section(tmp_path, monkeypatch):
    gates = _gates()
    docs = tmp_path / "docs"
    (docs / "api").mkdir(parents=True)
    fn = MAN.functions["gbx_bng_eastnorthasbng"]
    (docs / f"{fn.doc.page}.mdx").write_text("### other\n")
    monkeypatch.setattr(gates, "DOCS", docs)
    found = gates.completeness_findings(MAN, [dataclasses.replace(fn, python=None)])
    assert any("no section '### bng_eastnorthasbng'" in f for f in found)


def test_overlap_gate_compares_the_uc_return_type():
    gates = _gates()
    assert any(
        "UC returns INT" in f
        for f in gates.overlap_findings(
            [_row("gbx_bng_eastnorthasbng", returns_uc="INT")]
        )
    )
    # a BINARY session return may be GEOMETRY on UC
    makevalid = MAN.functions["gbx_st_makevalid"]
    assert makevalid.returns_session == "BINARY"
    assert (
        gates.overlap_findings([_row("gbx_st_makevalid", returns_uc="GEOMETRY")]) == []
    )


def test_collision_gate_fires_on_a_private_name_equal_to_a_public_one_and_a_duplicate_row(
    tmp_path, monkeypatch
):
    """The G2 seed: a manifest where `gbx__x` is also a public row (the private UC name of `gbx_x`, which has a
    defaulted parameter), a row that does not start gbx_, and the same row twice."""
    import json
    from types import SimpleNamespace

    gates = _gates()
    base = MAN.functions[
        "gbx_rst_slope"
    ]  # has defaulted parameters, so it has a private UC name
    assert any(p.default for p in base.params)
    private = dataclasses.replace(base, sql_name="gbx__rst_slope")
    unprefixed = dataclasses.replace(base, sql_name="rst_x")
    man = SimpleNamespace(
        functions={f.sql_name: f for f in (base, private, unprefixed)}
    )
    raw = tmp_path / "manifest"
    raw.mkdir()
    rows = [
        {"sql_name": n}
        for n in ("gbx_rst_slope", "gbx__rst_slope", "rst_x", "gbx_rst_slope")
    ]
    (raw / "functions.json").write_text(json.dumps({"functions": rows}))
    monkeypatch.setattr(gates, "PKG", tmp_path)
    found = gates.collision_findings(man)
    assert any("gbx_rst_slope: two manifest rows" in f for f in found)
    assert any("rst_x: a routine name must start gbx_" in f for f in found)
    assert any("gbx__rst_slope: a routine name must start gbx_" in f for f in found)
    assert any(
        "gbx_rst_slope: its UC private function name is a public name" in f
        for f in found
    )


def test_param_name_gate_covers_usage_arity_orphan_wrapper_and_snake_case(monkeypatch):
    gates = _gates()
    fn = MAN.functions["gbx_rst_worldtorastercoordy"]
    renamed = dataclasses.replace(
        fn, params=(fn.params[0], dataclasses.replace(fn.params[1], name="to_crs"))
    )
    found = gates.name_findings([renamed])
    assert any("function-info.json" in f and "to_crs" in f for f in found)
    for where in ("rasterx/functions.py", "functions.scala"):
        assert any("to_crs" in f and where in f for f in found), (where, found)
    camel = dataclasses.replace(
        fn, params=(fn.params[0], dataclasses.replace(fn.params[1], name="targetCrs"))
    )
    assert any("not snake_case" in f for f in gates.name_findings([camel]))
    # a Scala wrapper with more arguments than the signature, and a wrapper for a row with no Scala surface
    own = gates._rel(gates._scala_functions_file(fn))
    monkeypatch.setattr(
        gates,
        "_scala_wrappers",
        lambda: {"rst_worldtorastercoordy": {own: [["a", "b", "c", "d"]]}},
    )
    assert any(
        "Scala wrapper arities [4] above" in f for f in gates.name_findings([fn])
    )
    bare = _row(
        "gbx_rst_worldtorastercoordy",
        levels={k: v for k, v in fn.levels.items() if k != "L1"},
        gdal=None,
    )
    assert "scala" not in bare.surfaces
    assert any("delete the wrapper" in f for f in gates.name_findings([bare]))
    # a wrapper of the same name in ANOTHER package is not this row's
    monkeypatch.setattr(
        gates,
        "_scala_wrappers",
        lambda: {
            "rst_worldtorastercoordy": {
                "src/other/functions.scala": [["a", "b", "c", "d"]]
            }
        },
    )
    assert not any("Scala wrapper" in f for f in gates.name_findings([bare]))


def test_docs_tab_gate_rejects_a_bad_tab(tmp_path, monkeypatch):
    gates = _gates()
    fn = MAN.functions["gbx_rst_slope"]
    assert "scala" not in fn.surfaces
    docs = tmp_path / "docs"
    (docs / "api").mkdir(parents=True)
    src = tmp_path / "src.py"
    src.write_text("def rst_slope_python_example(spark):\n    return 1\n")
    (docs / f"{fn.doc.page}.mdx").write_text(
        '<FunctionExamples\n  name="rst_slope"\n'
        '  pythonHeavy={a}  pythonHeavySource="x.py"\n'
        '  python={b}  pythonSource="%s"\n'
        '  scala={c}  scalaSource="x.scala"\n/>\n' % src
    )
    monkeypatch.setattr(gates, "DOCS", docs)
    monkeypatch.setattr(gates, "REPO", tmp_path)
    found = gates.docs_findings([fn])
    assert any("'pythonHeavy' tab" in f for f in found)
    # no page shows a Scala tab: Scala is the performance tier, and the Scala tag links to the jar-functions page
    assert any("'scala' tab (Scala is the performance tier" in f for f in found)
    assert any("needs rst_slope_python_example_output" in f for f in found)
    assert not any("needs rst_slope_python_example in" in f for f in found)


def test_docs_tab_gate_requires_an_example_block_for_each_section(
    tmp_path, monkeypatch
):
    """A function whose section is on its page shows an example: SQL and Python tabs from its oracle row."""
    gates = _gates()
    fn = MAN.functions["gbx_rst_slope"]
    docs = tmp_path / "docs"
    (docs / "api").mkdir(parents=True)
    page = docs / f"{fn.doc.page}.mdx"
    monkeypatch.setattr(gates, "DOCS", docs)
    monkeypatch.setattr(gates, "REPO", tmp_path)
    section = (
        f"### slope\n\n{{/* BEGIN GENERATED {fn.sql_name}: edit manifest/functions.json */}}\n"
        f"{{/* END GENERATED {fn.sql_name} */}}\n\nProse.\n"
    )

    def missing():
        return [f for f in gates.docs_findings([fn]) if "has no <FunctionExamples" in f]

    # a section with no example block is named, with the row to take the example from
    page.write_text(section)
    (found,) = missing()
    assert fn.sql_name in found and fn.example in found
    # a page that shows no section of the function has nothing to hold
    page.write_text("No section here.\n")
    assert missing() == []
    # a block ends the finding
    src = tmp_path / "src.py"
    src.write_text(
        "def rst_slope_python_example(spark):\n    return 1\n"
        'rst_slope_python_example_output = "1"\n'
    )
    page.write_text(
        section
        + '\n<FunctionExamples\n  name="rst_slope"\n'
        + '  python={b}  pythonSource="%s"\n/>\n' % src
    )
    assert missing() == []


def test_every_section_on_a_function_page_has_an_example_block():
    """The pages as they stand: no function section ends at its signature and prose."""
    gates = _gates()
    found = [f for f in gates.docs_findings(FNS) if "has no <FunctionExamples" in f]
    assert found == []


def test_since_gate_names_a_stable_row_without_a_release():
    gates = _gates()
    for bad in ("", "0.4", "v0.4.0"):
        assert any(
            "`since`" in f
            for f in gates.since_findings([_row("gbx_rst_slope", since=bad)])
        ), bad
    probe = next((f for f in FNS if f.status != "stable"), None)
    if probe is not None:
        assert gates.since_findings([dataclasses.replace(probe, since="")]) == []


def test_geometry_gate_fails_a_geometry_row_without_a_geometry_srid():
    gates = _gates()
    fns = {f.sql_name: f for f in FNS}
    assert gates.geometry_findings(FNS) == []
    # a geometry result with no rule: named, with what to add
    bad = dataclasses.replace(fns["gbx_st_makevalid"], geometry_srid=None)
    found = gates.geometry_findings([bad])
    assert len(found) == 1 and "gbx_st_makevalid" in found[0]
    assert "geometry_srid" in found[0]
    # the same for a struct result and a table function
    for name in ("gbx_bng_tessellate", "gbx_st_subdivide", "gbx_rst_isoband"):
        assert gates.geometry_findings(
            [dataclasses.replace(fns[name], geometry_srid=None, geometry_fields=())]
        ), name
    # a rule that names nothing real, a bad word, a missing or a wrong field
    assert gates.geometry_findings(
        [dataclasses.replace(fns["gbx_st_makevalid"], geometry_srid="arg:nothing")]
    )
    assert gates.geometry_findings(
        [dataclasses.replace(fns["gbx_st_makevalid"], geometry_srid="sideways")]
    )
    assert gates.geometry_findings(
        [dataclasses.replace(fns["gbx_bng_tessellate"], geometry_fields=())]
    )
    assert gates.geometry_findings(
        [dataclasses.replace(fns["gbx_bng_tessellate"], geometry_fields=("core",))]
    )
    assert gates.geometry_findings(
        [dataclasses.replace(fns["gbx_st_makevalid"], geometry_fields=("chip",))]
    )
    # a name that states its format keeps it in both modes: `*_aswkb` and `*_aswkt` carry the `format` rule
    for name in ("gbx_st_legacyaswkb", "gbx_bng_aswkb", "gbx_bng_aswkt"):
        assert fns[name].geometry_srid == "format", name
        found = gates.geometry_findings(
            [
                dataclasses.replace(
                    fns[name], geometry_srid="arg:geom" if "legacy" in name else "input"
                )
            ]
        )
        assert any("states its format" in f for f in found), name
    # a result that is not a geometry says so in the gate, and may not carry a rule
    assert gates.geometry_findings([fns["gbx_rst_tilexyz"]]) == []
    assert gates.geometry_findings(
        [dataclasses.replace(fns["gbx_rst_tilexyz"], geometry_srid="input")]
    )
    # a function that returns bytes and is in neither place is refused, whatever its doc says
    stray = dataclasses.replace(fns["gbx_rst_tilexyz"], sql_name="gbx_rst_newbytes")
    found = gates.geometry_findings([stray])
    assert len(found) == 1 and "gbx_rst_newbytes" in found[0]
    # ... and a name that states a geometry format is held to a rule though its result is text
    wkt = dataclasses.replace(fns["gbx_bng_aswkt"], geometry_srid=None)
    assert gates.geometry_findings([wkt])


def test_removing_the_rule_of_any_geometry_row_fails_the_gate():
    """The gate does not lean on the wording of a doc: each of the 41 rows fails it without its rule."""
    gates = _gates()
    holds = [f for f in FNS if f.geometry_srid]
    assert len(holds) == 41
    passing = [
        f.sql_name
        for f in holds
        if not gates.geometry_findings(
            [dataclasses.replace(f, geometry_srid=None, geometry_fields=())]
        )
    ]
    assert passing == []


def test_every_row_that_returns_bytes_is_classified():
    gates = _gates()
    assert gates.geometry_findings(FNS) == []
    bytes_rows = [f for f in FNS if gates._bytes_result(f)]
    unruled = [f.sql_name for f in bytes_rows if not f.geometry_srid]
    assert unruled and set(unruled) == set(gates.NOT_GEOMETRY_RESULT)


def test_every_geometry_result_has_the_rule_native_mode_needs():
    from databricks.labs.gbx import _native_out

    rules = {f.sql_name: f.geometry_srid for f in FNS if f.geometry_srid}
    assert len(rules) == 41
    for name, rule in rules.items():
        _native_out.parse_rule(rule)
        plan = _native_out.plan_for(next(f for f in FNS if f.sql_name == name))
        assert (plan is None) == (rule == "format"), name
    # the names that state their format are the same in both modes
    assert {n for n, r in rules.items() if r == "format"} == {
        "gbx_bng_aswkb",
        "gbx_bng_aswkt",
        "gbx_custom_cellaswkb",
        "gbx_custom_cellaswkt",
        "gbx_quadbin_aswkb",
        "gbx_st_legacyaswkb",
    }
    assert sum(f.returns_geometry for f in FNS) == 35


# register() serves every manifest name: grouped fallback lines, the
# FILE-reference wrapper, and capabilities detected once per session.


def test_shared_fallback_reason_prints_once_with_a_count(capsys):
    from databricks.labs.gbx.manager import messages

    spark = object.__new__(type("S", (), {}))
    line = "geobrix: JVM level unavailable: Spark Connect session (Serverless); using the Python level"
    messages.say_grouped(spark, [(f"gbx_rst_f{i}", line) for i in range(40)])
    out = capsys.readouterr().out.strip().splitlines()
    assert len(out) == 1 and "40 functions" in out[0], out


def test_file_ref_wrapper_leaves_the_file_expression_as_given_for_any_parameter_name():
    """The caller builds the FILE expression around the tile parameter's own name; the wrapper must not rewrite a
    `tile.` inside a longer name (`raster_tile.` stays `raster_tile.`)."""
    from types import SimpleNamespace as NS

    from databricks.labs.gbx.manager import sqlwrap

    fn = NS(
        sql_name="gbx_rst_x",
        returns_session="TILE",
        params=[
            NS(name="raster_tile", session=["TILE"], default=None),
            NS(name="target_crs", session=["STRING"], default=None),
        ],
    )
    ddl = sqlwrap.file_ref_wrapper(
        fn, "gbx__l3f_rst_x", "try_to_file(raster_tile.path)"
    )
    assert (
        "gbx__l3f_rst_x(raster_tile, try_to_file(raster_tile.path), target_crs)" in ddl
    ), ddl


def test_first_python_call_carries_the_remote_read_switch(spark, monkeypatch):
    """The first Python use of a driver-reading name registers it with the driver's remote-path switch carried,
    so a first Python call reads a remote path the way SQL does after register()."""
    from databricks.labs.gbx import _api, _gdal_policy

    seen = []
    real = _gdal_policy._CarryingRegistration.register

    def spy(self, name, f, *a, **k):
        seen.append((name, self._allowed))
        return real(self, name, f, *a, **k)

    monkeypatch.setattr(_gdal_policy._CarryingRegistration, "register", spy)
    monkeypatch.setenv(_gdal_policy.REMOTE_ENV, "true")
    _api._done(spark).discard("gbx_rst_fromfile")
    _api.ensure(spark, "gbx_rst_fromfile")
    # the kernel carries its own defaults, so the UDF registers under the SQL name with no wrapper
    assert ("gbx_rst_fromfile", True) in seen, seen


def test_a_file_ref_row_registers_the_file_udf_behind_its_wrapper(monkeypatch):
    """An L3 `file_ref` row on a session with SQL functions: the light UDF that takes the FILE reference under its
    private name, and the wrapper that sends it under the SQL name."""
    from databricks.labs.gbx.ds import file_gbx
    from databricks.labs.gbx.manager import l3

    fn = MAN.functions["gbx_rst_updatetype"]
    assert "file_ref" in fn.levels["L3"]
    monkeypatch.setattr(caps_mod, "_sql_functions", lambda s: True)
    monkeypatch.setattr(file_gbx, "file_supported", lambda spark=None: False)
    spark = _Session()
    l3.register_l3(spark, fn, "c0")
    assert spark.registered == ["gbx__l3f_rst_updatetype"]
    assert any(
        "gbx__l3f_rst_updatetype(tile, NULL, " in s and s.startswith("CREATE")
        for s in spark.statements
    ), spark.statements


def test_the_managers_fromfile_is_the_materializing_udf_built_with_the_drivers_cap(
    monkeypatch,
):
    """`databricks.labs.gbx.register(spark)` is the only thing that installs `gbx_rst_fromfile`: the 2-argument
    materializing UDF, built by its manifest factory with the driver's connect-aware read cap (a worker has no
    session to measure it). The deleted heavy `rasterx.register` shim used to re-register the same UDF.
    """
    from databricks.labs.gbx.ds import file_gbx
    from databricks.labs.gbx.manager import l3
    from databricks.labs.gbx.pyrx import functions as prx

    row = MAN.functions["gbx_rst_fromfile"]
    spec = row.levels["L3"]
    assert spec["factory"] == (
        "databricks.labs.gbx.pyrx.functions:_build_fromfile_sql_materialized_udf"
    )
    assert spec["factory_args"] == "read_cap"
    built, made = [], object()
    monkeypatch.setattr(
        prx,
        "_build_fromfile_sql_materialized_udf",
        lambda cap: built.append(cap) or made,
    )
    monkeypatch.setattr(file_gbx, "report_detected_cap", lambda spark: 64 * 1024**2)
    monkeypatch.setattr(caps_mod, "_sql_functions", lambda s: False)

    class Session(_Session):
        def register(self, name, f, returnType=None):
            self.registered.append((name, f))

    spark = Session()
    l3.register_l3(spark, row, "-")
    assert built == [64 * 1024**2]
    assert spark.registered == [("gbx_rst_fromfile", made)]


def test_every_manifest_family_has_a_family_order():
    missing = sorted({f.family for f in FNS} - set(levels.FAMILY_PREFERENCE))
    assert not missing, missing
    assert all(o[-1] == "L3" for o in levels.FAMILY_PREFERENCE.values())


def test_l1_gives_the_jvm_the_light_read_cap_unless_the_session_names_one():
    """One number decides when a materialized tile is too large to read: the JVM's read cap is the light tier's
    decoded budget, and a value the session already has (a user's, a test's) is kept."""
    from databricks.labs.gbx.manager import jvm
    from databricks.labs.gbx.pyrx.core.budget import decoded_budget_bytes

    class Conf(dict):
        def get(self, k, default=None):
            return super().get(k, default)

        def set(self, k, v):
            self[k] = v

    class S:
        conf = Conf()

    jvm._pass_read_cap(S)
    assert S.conf[jvm.READ_CAP_KEY] == str(decoded_budget_bytes("classic"))
    S.conf[jvm.READ_CAP_KEY] = "4096"
    jvm._pass_read_cap(S)
    assert S.conf[jvm.READ_CAP_KEY] == "4096"


@pytest.mark.parametrize(
    "names,want",
    [
        (
            ["gbx_rst_a"],
            "geobrix: gbx_rst_a runs without the GDAL spec engine at the Python level (x)",
        ),
        (
            ["gbx_rst_a", "gbx_rst_b", "gbx_rst_c"],
            "geobrix: 3 functions (gbx_rst_a, gbx_rst_b, gbx_rst_c) run without the GDAL spec engine at the Python level (x)",
        ),
    ],
    ids=["one", "three"],
)
def test_a_grouped_line_agrees_in_number(capsys, names, want):
    from databricks.labs.gbx.manager import messages

    spark = object.__new__(type("S3", (), {}))
    messages.say_grouped(
        spark,
        [
            (
                n,
                f"geobrix: {n} runs without the GDAL spec engine at the Python level (x)",
            )
            for n in names
        ],
    )
    assert capsys.readouterr().out.strip() == want


# A tile decoded over the read cap: the gate's own Fix points at gbx_rst_retile, and a header answer needs no pixel, so
# neither may be refused by the size gate (the pixel readers stay gated).
_HEADER_ANSWERS = {
    "rst_width": 64,
    "rst_height": 48,
    "rst_numbands": 1,
    "rst_srid": 4326,
    "rst_format": "GTiff",
}


def _answers(spark, tmp_path, names, register_it, fixture="tile_4326", cap=None):
    """The accessors' answers for a fixture tile, with the read cap lowered to `cap` (when given) while `register_it`
    runs (a light function carries the cap from its registration) and while the query runs (the JVM reads it per
    query)."""
    from pyspark.sql.types import StructField, StructType

    from databricks.labs.gbx.bench import oracles
    from databricks.labs.gbx.ds.file_gbx import READ_CAP_KEY
    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

    tile = oracles._build(fixture, str(tmp_path))
    schema = StructType([StructField("tile", V2_TILE_SCHEMA)])
    spark.createDataFrame([(tile,)], schema).createOrReplaceTempView("_gbx_answers")
    if cap is not None:
        spark.conf.set(READ_CAP_KEY, str(cap))
    try:
        register_it()
        calls = ", ".join(f"gbx_{n}(tile) AS {n}" for n in names)
        return spark.sql(f"SELECT {calls} FROM _gbx_answers").collect()[0].asDict()
    finally:
        spark.conf.unset(READ_CAP_KEY)


def _light(spark, names):
    """Register `names` at the light level. A session that carries a staged JAR would otherwise pick the JVM level
    (the best one it has), and these tests assert the light kernels' contract; CI's light shards have no JAR.
    """
    from databricks.labs.gbx import register

    sql = [f"gbx_{n}" for n in names]
    return lambda: register(spark, only=sql, _prefer={n: "L3" for n in sql})


def _heavy(spark, names):
    """The Catalyst accessors under their own names (a function the manifest holds JVM first; an array, map or struct
    accessor has no Catalyst form)."""
    from databricks.labs.gbx.manager import jvm

    def install():
        jvm._point_jvm_at_payload(spark)
        inst = spark._jvm.com.databricks.labs.gbx.kernels.L1Installer
        base = "com.databricks.labs.gbx.rasterx.expressions.accessors.RST_"
        for n in names:
            cls = {
                "rst_numbands": "NumBands",
                "rst_srid": "SRID",
                "rst_boundingbox": "BoundingBox",
            }.get(n, n[len("rst_") :].capitalize())
            r = inst.install(spark._jsparkSession, f"gbx_{n}", base + cls)
            assert str(r) == "ok", r

    return install


def test_light_header_accessors_answer_for_a_tile_over_the_read_cap(spark, tmp_path):
    names = [*_HEADER_ANSWERS, "rst_avg"]
    got = _answers(spark, tmp_path, names, _light(spark, names), cap=4096)
    assert {k: got[k] for k in _HEADER_ANSWERS} == _HEADER_ANSWERS
    assert got["rst_avg"] is None, "a pixel reader still refuses the tile"


@pytest.mark.integration
def test_heavy_header_accessors_answer_for_a_tile_over_the_read_cap(
    jvm_spark, tmp_path
):
    names = list(
        _HEADER_ANSWERS
    )  # the JVM has no pixel reader of this kind left (avg is light only)
    got = _answers(jvm_spark, tmp_path, names, _heavy(jvm_spark, names), cap=4096)
    assert got == _HEADER_ANSWERS


def test_light_format_of_a_netcdf_tile_is_its_own(spark, tmp_path):
    names = ["rst_format"]
    got = _answers(spark, tmp_path, names, _light(spark, names), "tile_4326_netcdf")
    assert got["rst_format"] == "netCDF"


@pytest.mark.integration
def test_heavy_format_of_a_netcdf_tile_is_its_own_not_the_geotiff_it_is_read_as(
    jvm_spark, tmp_path
):
    """Heavy reads netCDF bytes as their GeoTIFF translation; the format still names the tile's own driver, as
    light's does."""
    names = ["rst_format"]
    got = _answers(
        jvm_spark, tmp_path, names, _heavy(jvm_spark, names), "tile_4326_netcdf"
    )
    assert got["rst_format"] == "netCDF"


@pytest.mark.integration
def test_heavy_and_light_accessors_agree_on_a_single_variable_netcdf_tile(
    jvm_spark, tmp_path
):
    """A non-container netCDF tile (one variable, a band): heavy reads its source dataset for the header and
    ungated accessors, and every one of these answers as light's, which never translates.
    """
    names = ["rst_format", "rst_boundingbox", "rst_srid"]
    light = _answers(
        jvm_spark, tmp_path, names, _light(jvm_spark, names), "tile_4326_netcdf"
    )
    heavy = _answers(
        jvm_spark, tmp_path, names, _heavy(jvm_spark, names), "tile_4326_netcdf"
    )
    from shapely import from_wkb

    # the box is one polygon; heavy writes it big-endian from another corner, so judge the geometry
    box = {
        k: from_wkb(bytes(v["rst_boundingbox"]))
        for k, v in (("h", heavy), ("l", light))
    }
    assert box["h"].equals(box["l"]), (box["h"].wkt, box["l"].wkt)
    differ = {
        k: (heavy[k], light[k])
        for k in names
        if k != "rst_boundingbox" and heavy[k] != light[k]
    }
    assert not differ, differ


def test_a_failing_data_source_registration_is_a_reported_line_not_a_failure(
    monkeypatch, capsys
):
    """The light data sources register last; if that fails the functions are registered all the same, the failure is
    one of the grouped lines, and the session still counts the names as done."""
    from databricks.labs.gbx import _api, manager

    def boom(spark):
        raise RuntimeError("no data source support here")

    monkeypatch.setattr(
        manager, "register_sources", lambda spark, only=None: boom(spark)
    )
    stub = ConnectStub()
    out = manager.register(stub)
    printed = capsys.readouterr().out.splitlines()
    assert any(
        "data sources not registered (RuntimeError: no data source support here)" in p
        for p in printed
    ), printed
    assert out and set(out) <= _api._done(stub), "the names are still marked registered"


from databricks.labs.gbx.pyrx.core import budget as _budget  # noqa: E402

# --- the read cap is decided on the driver and carried to the workers -----------------------------------------
# A Spark Connect session is Serverless OR standard access mode. A standard worker can read neither the classic
# memory env (budget.CLASSIC_MEMORY_ENV) nor a cgroup limit, so its own budget is Serverless's 64 MiB: the driver decides, whenever the compute is not Serverless.
_MIB = 1024 * 1024
_WORKER_MEM = _budget.CLASSIC_MEMORY_ENV[0]


@pytest.mark.parametrize(
    "env,want",
    [
        ({_WORKER_MEM: "4g"}, 1536 * _MIB),
        (
            {_WORKER_MEM: "4g", "DATABRICKS_RUNTIME_VERSION": "17.3"},
            1536 * _MIB,
        ),
        ({"DATABRICKS_RUNTIME_VERSION": "client.4.1"}, None),
        (
            {_WORKER_MEM: "4g", "DATABRICKS_RUNTIME_VERSION": "client.4.1"},
            None,
        ),
        ({_WORKER_MEM: "4g", "IS_SERVERLESS": "true"}, None),
        ({}, None),
    ],
    ids=[
        "standard",
        "standard-dbr",
        "serverless",
        "serverless-with-memory",
        "is-serverless",
        "no-driver-signal",
    ],
)
def test_a_connect_session_carries_the_classic_cap_unless_the_compute_is_serverless(
    monkeypatch, env, want
):
    from databricks.labs.gbx.ds.file_gbx import session_read_cap

    for k in (
        *_budget.CLASSIC_MEMORY_ENV,
        "IS_SERVERLESS",
        "DATABRICKS_RUNTIME_VERSION",
    ):
        monkeypatch.delenv(k, raising=False)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    assert session_read_cap(ConnectStub()) == want
    assert ConnectStub().touched == []  # nothing is read from the Connect session


def test_carrying_udf_carries_the_cap_beside_the_switch():
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType

    from databricks.labs.gbx import _gdal_policy

    probe = F.udf(lambda x: _gdal_policy.carried_read_cap(), LongType())
    assert _gdal_policy.carrying_udf(probe, True, cap=123).func(None) == 123


def test_every_pyrx_column_api_udf_carries_the_cap_at_the_call():
    """The structural invariant of the Column API: no module-level light UDF or UDTF is called bare (a bare call reaches
    a worker with no cap, and a standard-access worker then reads at Serverless's 64 MiB).
    """
    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.pyrx import functions as prx

    bare = sorted(
        n
        for n, v in vars(prx).items()
        if _gdal_policy.is_light_udf(v)
        and not isinstance(v, _gdal_policy.CapCarryingCall)
    )
    assert bare == []


def test_a_worker_with_no_memory_signal_reads_a_tile_at_the_classic_cap(spark):
    """End to end: the host's Python workers have no SPARK_*_MEMORY (a standard-access worker's position), so their own
    budget is 64 MiB. The session is classic, so the driver carries 1536 MiB, and a 67 MB tile is read through the
    Column API and through a registered function."""
    import numpy as np
    from pyspark.sql.types import StructField, StructType
    from rasterio.io import MemoryFile
    from rasterio.transform import from_origin

    from databricks.labs.gbx import register
    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

    side = 4200  # float32: 70.56 MB decoded, over Serverless's 64 MiB, a few KB encoded
    profile = dict(
        driver="GTiff",
        width=side,
        height=side,
        count=1,
        dtype="float32",
        compress="zstd",
        transform=from_origin(0, side, 1, 1),
        crs="EPSG:3857",
        tiled=True,
        blockxsize=256,
        blockysize=256,
    )
    with MemoryFile() as mf:
        with mf.open(**profile) as ds:
            ds.write(np.full((1, side, side), 2.0, dtype="float32"))
        raw = mf.read()
    tile = {
        "cellid": 0,
        "raster": raw,
        "path": None,
        "path_mode": None,
        "window": None,
        "clip_polygon": None,
        "clip_crs": None,
        "crs": None,
        "metadata": {},
    }
    df = spark.createDataFrame(
        [(tile,)], StructType([StructField("tile", V2_TILE_SCHEMA)])
    )
    register(
        spark, only=["gbx_rst_avg"]
    )  # with the cap this session carries now, whatever an earlier test set
    assert df.select(rx.rst_avg("tile")).first()[0] == [2.0]
    df.createOrReplaceTempView("_gbx_big")
    assert spark.sql("SELECT gbx_rst_avg(tile) FROM _gbx_big").first()[0] == [2.0]


def test_the_grouped_executor_reads_at_the_sessions_read_cap(spark, tmp_path):
    """`grouped_tile_map` (mapInPandas) carries the driver's cap with its closure."""
    from pyspark.sql.types import LongType, StructField, StructType

    from databricks.labs.gbx.bench import oracles
    from databricks.labs.gbx.ds.file_gbx import READ_CAP_KEY
    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA
    from databricks.labs.gbx.pyrx.grouped_exec import grouped_tile_map

    tile = oracles._build("tile_4326", str(tmp_path))  # 12 KiB decoded
    df = spark.createDataFrame(
        [(tile,)], StructType([StructField("tile", V2_TILE_SCHEMA)])
    )

    def width():
        out = grouped_tile_map(
            df,
            lambda ds, cellid: int(ds.width),
            return_field=StructField("w", LongType()),
        )
        return out.select("w").first()[0]

    assert width() == 64
    spark.conf.set(READ_CAP_KEY, "4096")
    try:
        assert width() is None
    finally:
        spark.conf.unset(READ_CAP_KEY)


# --- a member over the read cap is refused with its reason, never dropped ------------------------------------
# A validity probe asks "can this be opened"; the decode that follows applies the gate. A group of [normal tile,
# over-cap tile] is the error tile with the refusal, not a result built from the normal tile alone.
def _over_cap_group(spark, tmp_path, register_it, calls=None, columns=None, cap="4096"):
    """The one-row answer of a group of [normal tile, over-cap tile] (columns `tile` and `idx`, 1 and 2), under a read cap
    of 4 KiB (`cap`; None: the session's default, so the answer to compare a capped one with): `calls` are SQL select
    expressions over the view `_gbx_group`, or `columns()` are Column-API aggregate columns over the same DataFrame.
    """
    from pyspark.sql.types import IntegerType, StructField, StructType
    from rasterio.io import MemoryFile

    from databricks.labs.gbx.bench import oracles
    from databricks.labs.gbx.ds.file_gbx import READ_CAP_KEY
    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

    # the same 64 x 48 grid in two types, as combine needs aligned tiles: 3 KiB decoded as bytes, 12 KiB as float32
    with MemoryFile(oracles._tile_bytes("EPSG:4326")) as mf, mf.open() as src:
        profile = {**src.profile, "dtype": "uint8", "nodata": 255}
        pixels = (src.read() % 200).astype("uint8")
    with MemoryFile() as out:
        with out.open(**profile) as dst:
            dst.write(pixels)
        small = oracles._tile(out.read())
    large = oracles._build("tile_4326", str(tmp_path))
    schema = StructType(
        [StructField("tile", V2_TILE_SCHEMA), StructField("idx", IntegerType())]
    )
    df = spark.createDataFrame([(small, 1), (large, 2)], schema)
    df.createOrReplaceTempView("_gbx_group")
    if cap is not None:
        spark.conf.set(READ_CAP_KEY, cap)
    try:
        register_it()
        if columns is not None:
            return df.agg(*columns()).collect()[0].asDict(True)
        return spark.sql(f"SELECT {calls} FROM _gbx_group").collect()[0].asDict(True)
    finally:
        spark.conf.unset(READ_CAP_KEY)


def _refused_tile(tile):
    md = tile["metadata"] if tile else {}
    return tile is not None and tile["raster"] is None and "read cap" in str(md)


def _error_tile_with(tile, *words):
    """An error tile (no raster, no path) whose reason has every one of `words`."""
    md = str(tile["metadata"]) if tile else ""
    return (
        tile is not None
        and tile["raster"] is None
        and tile["path"] is None
        and all(w in md for w in words)
    )


def _tile_pixels(tile):
    """The pixel array of a result tile, by its bytes or (a virtual tile) its path: layouts differ between a streamed and
    an in-RAM result, the pixels do not."""
    import rasterio
    from rasterio.io import MemoryFile

    if tile is None:
        return None
    if tile["raster"] is not None:
        with MemoryFile(bytes(tile["raster"])) as mf, mf.open() as ds:
            return ds.read()
    if tile["path"] is not None:
        with rasterio.open(tile["path"]) as ds:
            return ds.read()
    return None


def _same_pixels_as_uncapped(got, uncapped):
    """`got` is a result tile (not an error tile) with the pixels of the same call without the cap."""
    mine, theirs = _tile_pixels(got), _tile_pixels(uncapped)
    assert mine is not None and theirs is not None, (got, uncapped)
    assert mine.shape == theirs.shape and (mine == theirs).all()


def test_light_array_merge_and_combine_stream_or_refuse_an_over_cap_member(
    spark, tmp_path
):
    """Under a cap of 4 KiB the group [3 KiB uint8, 12 KiB float32, 64 pixels wide] is folded, not refused: the merge
    streams (a member copied as it is is never decoded whole) and gives the uncapped pixels; combinemax folds in windows
    of one row (a row of the stack is 2048 bytes, the half of the budget a window may use) and gives the uncapped
    pixels; combineavg needs 2560 bytes for a row, so it is the row's error tile with the memory-budget Fix naming
    `combine_by_key`."""
    names = ["rst_merge", "rst_combineavg", "rst_combinemax"]
    calls = ", ".join(f"gbx_{n}(collect_list(tile)) AS {n}" for n in names)
    got = _over_cap_group(spark, tmp_path, _light(spark, names), calls)
    uncapped = _over_cap_group(spark, tmp_path, _light(spark, names), calls, cap=None)
    _same_pixels_as_uncapped(got["rst_merge"], uncapped["rst_merge"])
    _same_pixels_as_uncapped(got["rst_combinemax"], uncapped["rst_combinemax"])
    assert _error_tile_with(
        got["rst_combineavg"], "memory budget", "combine_by_key"
    ), got["rst_combineavg"]
    assert uncapped["rst_combineavg"]["raster"] is not None


_PYFUNC = "def f(in_ar, out_ar, *a, **kw): out_ar[:] = in_ar[0]"


def _aggregate_over_cap(spark, tmp_path, name, call, **kw):
    return _over_cap_group(
        spark, tmp_path, _light(spark, [name]), f"{call} AS a", **kw
    )["a"]


def test_light_merge_agg_streams_an_over_cap_member(spark, tmp_path):
    """The merge aggregate does not decode a member it copies as it is: the group is streamed, and the bytes are the
    mosaic of the uncapped call (a different layout, the same pixels)."""
    from rasterio.io import MemoryFile

    def pixels(raw):
        with MemoryFile(bytes(raw)) as mf, mf.open() as ds:
            return ds.read()

    got = _aggregate_over_cap(
        spark, tmp_path, "rst_merge_agg", "gbx_rst_merge_agg(tile)"
    )
    uncapped = _aggregate_over_cap(
        spark, tmp_path, "rst_merge_agg", "gbx_rst_merge_agg(tile)", cap=None
    )
    assert got is not None and (pixels(got) == pixels(uncapped)).all()


@pytest.mark.parametrize(
    "name, call, words",
    [
        (
            "rst_combineavg_agg",
            "gbx_rst_combineavg_agg(tile)",
            ("memory budget", "combine_by_key"),
        ),
        ("rst_frombands_agg", "gbx_rst_frombands_agg(tile, idx)", ("read cap",)),
        (
            "rst_derivedband_agg",
            f"gbx_rst_derivedband_agg(tile, '{_PYFUNC}', 'f')",
            ("read cap",),
        ),
    ],
)
def test_light_aggregates_raise_for_what_they_cannot_cover_never_a_null(
    spark, tmp_path, name, call, words
):
    """The bytes aggregates have no place for a reason, and a NULL reads as an empty group: a group they cannot fold
    (a row of the stack over the budget, a member decoded whole over the read cap) stops the query with the Fix.
    """
    with pytest.raises(Exception) as err:
        _aggregate_over_cap(spark, tmp_path, name, call)
    assert all(w in str(err.value) for w in words), str(err.value)[:600]


def test_light_frombands_refuses_an_over_cap_band(spark, tmp_path):
    got = _over_cap_group(
        spark,
        tmp_path,
        _light(spark, ["rst_frombands"]),
        "gbx_rst_frombands(collect_list(tile)) AS b",
    )
    assert _refused_tile(got["b"]), got


def _column_api_forms(tmp_path):
    """The Column API's forms of the array and aggregate functions, as thunks building their Column."""
    from pyspark.sql import functions as F

    from databricks.labs.gbx.pyrx import functions as prx

    out = str(tmp_path / "virtual")
    tiles = F.collect_list("tile")
    return {
        "merge-virtualize": lambda: rx.rst_merge(tiles, virtualize_dir=out),
        "merge-materialize": lambda: rx.rst_merge(tiles, materialize=True),
        "combineavg-virtualize": lambda: rx.rst_combineavg(tiles, virtualize_dir=out),
        "combinemax": lambda: rx.rst_combinemax(tiles),
        "combinemax-virtualize": lambda: rx.rst_combinemax(tiles, virtualize_dir=out),
        "frombands": lambda: rx.rst_frombands(tiles),
        "frombands-virtualize": lambda: rx.rst_frombands(tiles, virtualize_dir=out),
        "merge_agg": lambda: prx._light_rst_merge_agg("tile"),
        "merge_agg-virtualize": lambda: prx._light_rst_merge_agg(
            "tile", virtualize_dir=out
        ),
        "derivedband_agg": lambda: prx._light_rst_derivedband_agg("tile", _PYFUNC, "f"),
        "combineavg_agg": lambda: prx._light_rst_combineavg_agg("tile"),
    }


# What each form answers under the cap: "folded" (the pixels of the uncapped call), "refused" (the error tile with the
# read-cap reason of a member decoded whole), or the words of the memory-budget Fix of a stack too wide to fold.
_COLUMN_API_OUTCOME = {
    "merge-virtualize": "folded",
    "merge-materialize": "folded",
    "combineavg-virtualize": ("memory budget", "combine_by_key"),
    "combinemax": "folded",
    "combinemax-virtualize": "folded",
    "frombands": "refused",
    "frombands-virtualize": "refused",
    "merge_agg": "folded",
    "merge_agg-virtualize": "folded",
    "derivedband_agg": "refused",
    # a BINARY aggregate with a tile envelope still has no place for a reason: it raises, never an envelope of the error
    "combineavg_agg": "raises",
}


@pytest.mark.parametrize("form", sorted(_COLUMN_API_OUTCOME))
def test_column_api_forms_fold_or_refuse_an_over_cap_group_with_an_error_tile(
    spark, tmp_path, form
):
    """Every Column-API form of a group function (the force-output variants and the tile-returning aggregates too)
    folds what streaming covers, to the pixels of the uncapped call, and answers what it cannot as the group's error
    tile with the reason."""

    def run(cap):
        return _over_cap_group(
            spark,
            tmp_path,
            # the forms resolve their SQL function by name: light, whatever JAR the session carries
            _light(
                spark,
                ["rst_merge", "rst_combineavg", "rst_combinemax", "rst_frombands"],
            ),
            columns=lambda: [_column_api_forms(tmp_path)[form]().alias("out")],
            cap=cap,
        )["out"]

    outcome = _COLUMN_API_OUTCOME[form]
    if outcome == "raises":
        with pytest.raises(Exception, match="combine_by_key"):
            run("4096")
        assert (
            run(None)["raster"] is not None
        )  # uncapped, the envelope still carries the tile
        return
    got = run("4096")
    if outcome == "folded":
        _same_pixels_as_uncapped(got, run(None))
    elif outcome == "refused":
        assert _refused_tile(got), got
    else:
        assert _error_tile_with(got, *outcome), got


@pytest.mark.parametrize("name", ["_uf_merge", "_uf_combineavg", "_uf_frombands"])
def test_file_ref_forms_fold_or_refuse_an_over_cap_group_with_an_error_tile(
    tmp_path, name
):
    """The FILE-reference bodies (the forms a session with FILE support runs) answer as the others do: the merge
    streams, the combine refuses a stack too wide with the memory-budget Fix, frombands refuses the member.
    """
    from rasterio.io import MemoryFile

    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.bench import oracles
    from databricks.labs.gbx.pyrx import functions as prx

    with MemoryFile(oracles._tile_bytes("EPSG:4326")) as mf, mf.open() as src:
        profile = {**src.profile, "dtype": "uint8", "nodata": 255}
        pixels = (src.read() % 200).astype("uint8")
    with MemoryFile() as out:
        with out.open(**profile) as dst:
            dst.write(pixels)
        small = oracles._tile(out.read())
    tiles = [small, oracles._build("tile_4326", str(tmp_path))]
    with _gdal_policy.carried(None, 4096):
        tile = getattr(prx, name)._f.func(tiles, [None, None])
    if name == "_uf_merge":
        with _gdal_policy.carried(None, 1 << 30):
            _same_pixels_as_uncapped(
                tile, getattr(prx, name)._f.func(tiles, [None, None])
            )
    elif name == "_uf_combineavg":
        assert _error_tile_with(tile, "memory budget", "combine_by_key"), tile
    else:
        assert _refused_tile(tile), (name, tile)


# --- review of the read cap's carriage: the Column-API wrappers, the keyed helpers, the session value -------------


def test_a_cap_carrying_call_survives_a_copy():
    """A wrapper built without `__init__` (a copy, an unpickled object) has no `_f` yet: reading an attribute then is an
    AttributeError, not a recursion."""
    import copy

    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType

    from databricks.labs.gbx import _gdal_policy

    probe = _gdal_policy.CapCarryingCall(F.udf(lambda x: 1, LongType()))
    assert copy.copy(probe)._f is probe._f
    bare = _gdal_policy.CapCarryingCall.__new__(_gdal_policy.CapCarryingCall)
    with pytest.raises(AttributeError):
        bare.returnType  # noqa: B018


def test_with_cap_rebuilds_a_udtf_and_both_kinds_of_pandas_udf(spark):
    """`_with_cap` keeps a pandas UDF's kind (scalar and grouped aggregate) and its determinism, and a UDTF still
    runs with the cap carried into its handler."""
    import pandas as pd
    from pyspark.sql import functions as F

    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.ds.file_gbx import READ_CAP_KEY

    @F.pandas_udf("long")
    def scalar(v: pd.Series) -> pd.Series:
        from databricks.labs.gbx import _gdal_policy as gp

        return pd.Series([gp.carried_read_cap()] * len(v))

    @F.pandas_udf("long")
    def grouped(v: pd.Series) -> int:
        from databricks.labs.gbx import _gdal_policy as gp

        return gp.carried_read_cap()

    @F.udtf(returnType="cap: long")
    class Probe:
        def eval(self, x):
            from databricks.labs.gbx import _gdal_policy as gp

            yield (gp.carried_read_cap(),)

    nondeterministic = scalar.asNondeterministic()
    import warnings

    for original in (scalar, grouped, nondeterministic):
        with warnings.catch_warnings():
            # the rebuild must not take PySpark's explicit-eval-type path (SPARK-28264): the docs tests make it an error
            warnings.simplefilter("error")
            rebuilt = _gdal_policy._with_cap(original, 777)
        assert rebuilt.evalType == original.evalType
        assert rebuilt.deterministic == original.deterministic
    spark.conf.set(READ_CAP_KEY, "777")
    try:
        df = spark.range(3).withColumn("g", F.lit(1))
        assert (
            df.select(_gdal_policy.CapCarryingCall(scalar)("id"))
            .distinct()
            .collect()[0][0]
            == 777
        )
        assert (
            df.groupBy("g")
            .agg(_gdal_policy.CapCarryingCall(grouped)("id"))
            .collect()[0][1]
            == 777
        )
        assert _gdal_policy.CapCarryingCall(Probe)(F.lit(1)).collect()[0][0] == 777
    finally:
        spark.conf.unset(READ_CAP_KEY)


def test_with_cap_rebuilds_through_the_connect_class_on_a_remote_session(monkeypatch):
    """Under Spark Connect the rebuilt UDF is the Connect class (the classic one resolves through SparkContext._jvm when
    applied), with the original's eval type and return type. Connect cannot run here (no grpcio), so the module is a
    recording stand-in."""
    import sys
    import types

    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType

    from databricks.labs.gbx import _gdal_policy

    class ConnectUDF:
        def __init__(
            self, func, returnType, name=None, evalType=None, deterministic=True
        ):
            self.func, self.returnType, self.evalType = func, returnType, evalType

        def _wrapped(self):
            return self

    stand_in = types.ModuleType("pyspark.sql.connect.udf")
    stand_in.UserDefinedFunction = ConnectUDF
    original = F.udf(lambda x: 1, LongType())
    monkeypatch.setitem(sys.modules, "pyspark.sql.connect.udf", stand_in)
    monkeypatch.setattr("pyspark.sql.utils.is_remote", lambda: True)
    rebuilt = _gdal_policy._with_cap(original, 5)
    assert type(rebuilt) is ConnectUDF
    assert rebuilt.evalType == original.evalType
    assert rebuilt.returnType == original.returnType


def _held_udfs(obj, where, seen, found):
    """Every UDF / UDTF object held by `obj` (containers, a function's defaults and closure cells), as (where, object)."""
    import types

    from databricks.labs.gbx import _gdal_policy

    if id(obj) in seen:
        return
    seen.add(id(obj))
    if _gdal_policy.is_light_udf(obj) or isinstance(obj, _gdal_policy.CapCarryingCall):
        found.append((where, obj))
    elif isinstance(obj, dict):
        for k, v in obj.items():
            _held_udfs(v, f"{where}[{k!r}]", seen, found)
    elif isinstance(obj, (list, tuple, set, frozenset)):
        for i, v in enumerate(obj):
            _held_udfs(v, f"{where}[{i}]", seen, found)
    elif isinstance(obj, types.FunctionType) and obj.__module__ == (
        "databricks.labs.gbx.pyrx.functions"
    ):
        for i, v in enumerate(obj.__defaults__ or ()):
            _held_udfs(v, f"{where}.defaults[{i}]", seen, found)
        for name, cell in zip(obj.__code__.co_freevars, obj.__closure__ or ()):
            try:
                _held_udfs(cell.cell_contents, f"{where}.closure[{name}]", seen, found)
            except ValueError:  # an empty cell
                pass


def test_no_light_udf_is_held_bare_below_the_pyrx_namespace():
    """The Column API's cap is carried at the call of a module-level UDF; a UDF held in a container, a default or a
    closure would be called bare. The registries hold the wrappers (a registration unwraps them), and no function
    keeps a bare UDF of its own."""
    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.pyrx import functions as prx

    found, seen = [], set()
    for name, value in vars(prx).items():
        _held_udfs(value, name, seen, found)
    bare = sorted(
        w for w, o in found if not isinstance(o, _gdal_policy.CapCarryingCall)
    )
    assert bare == []


def test_session_read_cap_falls_back_to_the_classic_budget_for_a_bad_value():
    import types

    from databricks.labs.gbx.ds.file_gbx import session_read_cap
    from databricks.labs.gbx.pyrx.core.budget import decoded_budget_bytes

    classic = decoded_budget_bytes("classic")
    for bad in ("abc", "0", "-5", ""):
        spark = types.SimpleNamespace(
            conf=types.SimpleNamespace(get=lambda k, d=None, v=bad: v)
        )
        assert session_read_cap(spark) == classic, bad
    named = types.SimpleNamespace(
        conf=types.SimpleNamespace(get=lambda k, d=None: " 4096 ")
    )
    assert session_read_cap(named) == 4096


def test_transformcrs_is_light_on_a_dedicated_cluster_with_the_jvm_available(
    monkeypatch,
):
    """Light measured faster than the JVM level of `gbx_rst_transformcrs`, so its order omits L1 on purpose: a
    dedicated cluster with the JVM available still selects L3."""
    from databricks.labs.gbx.engine import run

    monkeypatch.setattr(run, "unavailable_reason", lambda: None)  # the env wheel
    fn = MAN.functions["gbx_rst_transformcrs"]
    assert levels.PREFERENCE["gbx_rst_transformcrs"] == ("L3",)
    dedicated = _caps(jar=OK_JAR, jar_reason="", jvm_gdal=MAN.gdal.pin)
    choice = levels.select(fn, dedicated)
    assert (choice.level, choice.reasons) == ("L3", ())


def test_color_relief_is_light_on_a_dedicated_cluster_with_the_jvm_available(
    monkeypatch,
):
    """Colour relief has no JVM level (it could not reach a Volume path), so a JAR cluster still gets the light form."""
    from databricks.labs.gbx.engine import run

    monkeypatch.setattr(run, "unavailable_reason", lambda: None)  # the env wheel
    fn = MAN.functions["gbx_rst_color_relief"]
    assert levels.PREFERENCE["gbx_rst_color_relief"] == ("L3",)
    dedicated = _caps(jar=OK_JAR, jar_reason="", jvm_gdal=MAN.gdal.pin)
    choice = levels.select(fn, dedicated)
    assert (choice.level, choice.reasons) == ("L3", ())


def test_a_full_registration_probes_the_session_again(monkeypatch, spark):
    from databricks.labs.gbx import register
    from databricks.labs.gbx.manager import capabilities

    calls = []
    real = capabilities._detect_uncached
    monkeypatch.setattr(
        capabilities,
        "_detect_uncached",
        lambda s, need_jvm: calls.append(need_jvm) or real(s, need_jvm),
    )
    capabilities._CACHE.clear()
    register(spark, only=["gbx_bng_eastnorthasbng"])
    register(spark, only=["gbx_st_makevalid"])
    assert len(calls) == 1  # the per-name first-use registrations share the probes
    register(spark)  # a JAR may have been staged since: probe again
    assert len(calls) == 2
    capabilities.forget(spark)
    register(spark, only=["gbx_st_makevalid"])
    assert len(calls) == 3


def test_the_keyed_helpers_carry_the_sessions_read_cap(spark, tmp_path):
    """`merge_by_key` / `combine_by_key` fold under the same budget as the aggregates, so their closures carry the
    driver's cap, as `grouped_tile_map`'s does: a cap too low for one row of the stack refuses the combine with a Fix,
    and the merge of the same members streams under it instead of failing."""
    from pyspark.sql.types import IntegerType, StructField, StructType

    from databricks.labs.gbx.bench import oracles
    from databricks.labs.gbx.ds.file_gbx import READ_CAP_KEY
    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA
    from databricks.labs.gbx.rasterx import helpers

    tile = oracles._build("tile_4326", str(tmp_path))  # 12 KiB decoded, 64 pixels wide
    df = spark.createDataFrame(
        [(1, tile), (1, tile)],  # two members: a lone member is returned as it is
        StructType(
            [StructField("k", IntegerType()), StructField("tile", V2_TILE_SCHEMA)]
        ),
    )

    def layout(raster):
        from rasterio.io import MemoryFile

        with MemoryFile(bytes(raster)) as mf, mf.open() as ds:
            return ds.tags(ns="IMAGE_STRUCTURE").get("LAYOUT")

    for fold in (helpers.merge_by_key, helpers.combine_by_key):
        assert fold(df, ["k"]).collect()[0]["raster"] is not None
    # the mosaic fits the default budget: built in RAM (a striped GeoTIFF); the streamed one is a COG, so the layout
    # says which path ran, and under the carried cap only the streaming path can have produced a COG
    assert layout(helpers.merge_by_key(df, ["k"]).collect()[0]["raster"]) != "COG"
    spark.conf.set(READ_CAP_KEY, "4096")
    try:
        assert layout(helpers.merge_by_key(df, ["k"]).collect()[0]["raster"]) == "COG"
        with pytest.raises(Exception, match="memory budget"):
            helpers.combine_by_key(df, ["k"]).collect()
    finally:
        spark.conf.unset(READ_CAP_KEY)


def _fake_wheel(
    tmp_path, jars, record_hash=None, name="geobrix-0.6.1+env6-py3-none-any.whl"
):
    """A wheel with the given JAR names (bytes b"jar-bytes") and a RECORD listing each one's sha256
    (``record_hash`` overrides the listed hash)."""
    import base64
    import hashlib
    import zipfile

    good = base64.urlsafe_b64encode(hashlib.sha256(b"jar-bytes").digest()).rstrip(b"=")
    whl = tmp_path / name
    with zipfile.ZipFile(whl, "w") as z:
        rows = []
        for jar in jars:
            member = f"databricks/labs/gbx/_jar/{jar}"
            z.writestr(member, b"jar-bytes")
            rows.append(f"{member},sha256={record_hash or good.decode()},9")
        z.writestr("databricks/labs/gbx/__init__.py", b"")
        z.writestr("geobrix-0.6.1.dist-info/RECORD", "\n".join(rows) + "\n")
    return str(whl)


def test_jar_from_wheel_takes_the_one_jar_and_refuses_otherwise(tmp_path):
    from databricks.labs.gbx import stage

    assert (
        stage.jar_from_wheel(
            _fake_wheel(tmp_path, ["geobrix-0.6.1-jar-with-dependencies.jar"])
        )
        == b"jar-bytes"
    )
    with pytest.raises(ValueError, match="Fix:"):
        stage.jar_from_wheel(_fake_wheel(tmp_path, []))


def test_jar_from_wheel_refuses_a_jar_of_another_version(tmp_path):
    from databricks.labs.gbx import stage

    whl = _fake_wheel(tmp_path, ["geobrix-0.5.3-jar-with-dependencies.jar"])
    with pytest.raises(ValueError, match=r"0\.5\.3.*0\.6\.1.*Fix:.*rebuild"):
        stage.jar_from_wheel(whl)


def test_jar_from_wheel_refuses_bytes_that_differ_from_the_record(tmp_path):
    from databricks.labs.gbx import stage

    whl = _fake_wheel(
        tmp_path,
        ["geobrix-0.6.1-jar-with-dependencies.jar"],
        record_hash="A" * 43,
    )
    with pytest.raises(ValueError, match=r"RECORD.*Fix:.*rebuild"):
        stage.jar_from_wheel(whl)


def test_stage_jar_writes_the_jar_and_its_sha_and_refuses_a_second_jar(
    tmp_path, monkeypatch, capsys
):
    import hashlib

    from databricks.labs.gbx import _native, stage

    src = tmp_path / "geobrix-0.6.1-jar-with-dependencies.jar"
    src.write_bytes(b"jar-bytes")
    vol = tmp_path / "vol"
    monkeypatch.setattr(_native, "jar_path", lambda root=None: str(src))
    monkeypatch.setattr(stage, "check_volume_dir", lambda p: p)
    dst = stage.stage_jar(str(vol))
    assert open(dst, "rb").read() == b"jar-bytes"
    assert (
        open(dst + ".sha256").read().split()[0]
        == hashlib.sha256(b"jar-bytes").hexdigest()
    )
    assert "cluster library" in capsys.readouterr().out
    (vol / "geobrix-0.5.3-jar-with-dependencies.jar").write_bytes(b"old")
    with pytest.raises(RuntimeError, match="one geobrix JAR"):
        stage.stage_jar(str(vol))


def test_stage_jar_recopies_a_jar_that_is_gone_or_truncated_behind_its_sidecar(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx import _native, stage

    src = tmp_path / "geobrix-0.6.1-jar-with-dependencies.jar"
    src.write_bytes(b"jar-bytes")
    vol = tmp_path / "vol"
    monkeypatch.setattr(_native, "jar_path", lambda root=None: str(src))
    monkeypatch.setattr(stage, "check_volume_dir", lambda p: p)
    dst = stage.stage_jar(str(vol))
    import os

    os.remove(dst)  # the sidecar still matches
    stage.stage_jar(str(vol))
    assert open(dst, "rb").read() == b"jar-bytes"
    with open(dst, "wb") as fh:
        fh.write(b"jar-by")
    stage.stage_jar(str(vol))
    assert open(dst, "rb").read() == b"jar-bytes"


def test_stage_jar_without_a_bundled_jar_or_off_a_volume_says_how_to_fix_it(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx import _native, stage

    monkeypatch.setattr(_native, "jar_path", lambda root=None: None)
    with pytest.raises(RuntimeError, match="Fix:.*env wheel"):
        stage.stage_jar("/Volumes/c/s/v/jars")
    src = tmp_path / "geobrix-0.6.1-jar-with-dependencies.jar"
    src.write_bytes(b"jar-bytes")
    monkeypatch.setattr(_native, "jar_path", lambda root=None: str(src))
    with pytest.raises(ValueError, match="Fix:"):
        stage.stage_jar(str(tmp_path / "not-a-volume"))


def test_stage_jar_is_a_lazy_package_export():
    import databricks.labs.gbx as gbx
    from databricks.labs.gbx import stage

    assert gbx.stage_jar is stage.stage_jar and "stage_jar" in gbx.__all__


# A netCDF / HDF file of several variables is a container: it has subdatasets and no band. Both tiers answer its header
# from the file itself, and a pixel function has no pixel to read: an empty answer (no band), not an error.
_CONTAINER_ANSWERS = ["rst_width", "rst_height", "rst_numbands", "rst_subdatasets"]
_CONTAINER_PIXEL = ["rst_avg", "rst_summary"]


def _container_answers(spark, names, register_it):
    import json

    from pyspark.sql.types import StructField, StructType

    from databricks.labs.gbx.pyrx.core.virtual_tile import V2_TILE_SCHEMA

    nc = sorted((REPO / "src/test/resources/binary/netcdf-coral").glob("*.nc"))[0]
    tile = {
        "cellid": 0,
        "raster": nc.read_bytes(),
        "path": None,
        "path_mode": None,
        "window": None,
        "clip_polygon": None,
        "clip_crs": None,
        "crs": None,
        "metadata": {"driver": "netCDF", "extension": "nc"},
    }
    schema = StructType([StructField("tile", V2_TILE_SCHEMA)])
    spark.createDataFrame([(tile,)], schema).createOrReplaceTempView("_gbx_container")
    register_it()
    calls = ", ".join(f"gbx_{n}(tile) AS {n}" for n in names)
    got = spark.sql(f"SELECT {calls} FROM _gbx_container").collect()[0].asDict()
    return {
        "size": (got["rst_width"], got["rst_height"], got["rst_numbands"]),
        "subdatasets": len(got["rst_subdatasets"] or {}) > 0,
        "avg": list(got["rst_avg"]) if got["rst_avg"] is not None else None,
        "summary_bands": json.loads(got["rst_summary"])["bands"],
    }


_CONTAINER_WANT = {
    "size": (512, 512, 0),
    "subdatasets": True,
    "avg": [],
    "summary_bands": [],
}


def _engine_unavailable_reason():
    from databricks.labs.gbx.engine import run

    return run.unavailable_reason()


# rst_summary is an engine-only row: a host venv without osgeo does not register it
needs_engine = pytest.mark.skipif(
    bool(_engine_unavailable_reason()),
    reason=str(_engine_unavailable_reason()),
)


@needs_engine
def test_light_container_tile_answers_its_header_and_has_no_pixel(spark):
    names = _CONTAINER_ANSWERS + _CONTAINER_PIXEL
    got = _container_answers(spark, names, _light(spark, names))
    assert got == _CONTAINER_WANT


@pytest.mark.integration
def test_heavy_container_tile_answers_its_header_and_has_no_pixel(jvm_spark):
    # the JVM answers the header; subdatasets, avg and the summary are light only
    jvm_names = ["rst_width", "rst_height", "rst_numbands"]
    light_names = ["rst_subdatasets", "rst_avg", "rst_summary"]

    def register_it():
        _light(jvm_spark, light_names)()
        _heavy(jvm_spark, jvm_names)()

    got = _container_answers(jvm_spark, jvm_names + light_names, register_it)
    assert got == _CONTAINER_WANT


def test_an_arrow_l3_row_registers_an_arrow_udtf_and_another_row_does_not(
    monkeypatch,
):
    """`arrow: true` on an L3 udtf row registers the same table function with Arrow batches where the session's tile
    UDTF transport is Arrow, and the row UDTF where it is not; a row without it registers the class as written.
    """
    from databricks.labs.gbx import _gdal_policy
    from databricks.labs.gbx.manager import l3

    seen = {}

    class _Udtf:
        def __init__(self):
            self.udtf = self

        def register(self, name, f):
            seen[name] = f

    monkeypatch.setattr(_gdal_policy, "carrying_session", lambda spark: _Udtf())
    # a session whose tile UDTF transport is Arrow (Spark 4.1+ with the legacy UDTF pandas conversion off)
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.capabilities.path", lambda spark, op: f"{op}:arrow"
    )
    l3.register_l3(None, MAN.functions["gbx_rst_retile"], "-")
    l3.register_l3(None, MAN.functions["gbx_bng_tessellateexplode"], "-")
    assert MAN.functions["gbx_rst_retile"].levels["L3"]["arrow"] is True
    from pyspark.rdd import PythonEvalType

    assert seen["gbx_rst_retile"].evalType == PythonEvalType.SQL_ARROW_TABLE_UDF
    assert seen["gbx_bng_tessellateexplode"].evalType == PythonEvalType.SQL_TABLE_UDF
    # a session that keeps the pickles registers the row UDTF for the same row
    monkeypatch.setattr(
        "databricks.labs.gbx.manager.capabilities.path",
        lambda spark, op: f"{op}:pickle",
    )
    l3.register_l3(None, MAN.functions["gbx_rst_retile"], "-")
    assert seen["gbx_rst_retile"].evalType == PythonEvalType.SQL_TABLE_UDF
    assert "arrow" in manifest.LEVEL_KEYS["L3"]


@pytest.mark.integration
def test_the_managers_choice_stands_with_the_jar_loaded(jvm_spark):
    """With the JAR loaded, the session runs the manager's choice for every name: a no-L1 name is the light table
    function (`LATERAL` resolves), a tile-struct aggregate returns BINARY (its Catalyst block is not selectable),
    and a tile op the table prefers light for is the light UDF. The Python API's per-session cache must agree with
    the session.
    """
    from databricks.labs.gbx import _api, manager

    tile = (
        "CAST(NULL AS STRUCT<cellid:BIGINT,raster:BINARY,metadata:MAP<STRING,STRING>>)"
    )
    manager.register_family(jvm_spark, ("gbx_rst_",))
    got = jvm_spark.sql(
        f"SELECT t.* FROM (SELECT 1 AS x), LATERAL gbx_rst_h3_rastertogridavg({tile}, 5) t"
    ).collect()
    assert (
        got == []
    )  # a NULL tile gives no rows; a JVM scalar here is UNRESOLVABLE_TABLE_VALUED_FUNCTION
    assert "gbx_rst_h3_rastertogridavg" in _api._done(jvm_spark)
    df = jvm_spark.sql(f"SELECT {tile} AS tile")
    assert rx.rst_h3_rastertogridavg(df, "tile", 5).collect() == []
    # a row with an L1 block that returns the tile struct: the session contract is BINARY
    kind = jvm_spark.sql(
        f"SELECT typeof(gbx_rst_combineavg_agg(t)) AS k FROM (SELECT {tile} AS t)"
    ).collect()[0]["k"]
    assert kind == "binary"
    # a function that returns a map (it can sit under explode) is light only: a Python UDF, not the JVM scalar
    full = f"CAST(NULL AS {manifest.TILE_SQL})"
    plan = (
        jvm_spark.sql(f"SELECT gbx_rst_metadata(t) AS w FROM (SELECT {full} AS t)")
        ._jdf.queryExecution()
        .executedPlan()
        .treeString()
    )
    assert "EvalPython" in plan, plan


@pytest.mark.parametrize(
    "fn", [f for f in FNS if f.table_input is not None], ids=lambda f: f.sql_name
)
def test_a_table_function_row_names_its_table_argument_and_its_output(fn):
    """A row with `table_input` is a generator whose first parameter is the TABLE argument; the partition keys are
    columns of the table and come back as columns of the output; its Python entry is DataFrame-first (the DataFrame is
    the table argument) and it has no UC level."""
    ti = fn.table_input
    assert fn.kind == "generator" and fn.params[0].session == ("TABLE",)
    assert ti.partition_by and set(ti.partition_by) <= {n for n, _ in ti.columns}
    assert ti.members, "a partition needs member columns"
    assert set(ti.partition_by) <= {n for n, _ in fn.columns}
    assert fn.python is not None and "L4" not in fn.levels
    # no other row takes a TABLE parameter, and none of them takes it anywhere but first
    assert all(p.session != ("TABLE",) for p in fn.params[1:])


def test_only_a_table_function_takes_a_table_parameter():
    assert all(
        f.table_input is not None
        for f in FNS
        if any(p.session == ("TABLE",) for p in f.params)
    )


# --- the light packages hold the implementation only: the Python-only API lives under rasterx / gridx / vectorx ---

_LIGHT = ("pyrx", "pygx", "pyvx")


def test_light_modules_define_no_public_callable():
    import importlib
    import inspect

    for pkg in _LIGHT:
        mod = importlib.import_module(f"databricks.labs.gbx.{pkg}.functions")
        public = [
            n
            for n, v in vars(mod).items()
            if not n.startswith("_")
            and inspect.isfunction(v)
            and v.__module__ == mod.__name__
        ]
        assert public == [], (pkg, public)


def test_removed_light_api_names_the_new_module(monkeypatch):
    import importlib

    from databricks.labs.gbx import _moved
    from databricks.labs.gbx.pygx import functions as old_gx
    from databricks.labs.gbx.pyrx import functions as old

    with pytest.raises(AttributeError, match=r"rasterx\.functions\.rst_width.*Fix:"):
        old.rst_width
    with pytest.raises(
        AttributeError, match=r"gridx\.bng\.functions\.bng_cellfill.*Fix:"
    ):
        getattr(old_gx, "bng_cellfill")
    # an unknown name is the plain AttributeError (no Fix), also when the manifest cannot be read
    for pkg in _LIGHT:
        mod = importlib.import_module(f"databricks.labs.gbx.{pkg}.functions")
        with pytest.raises(
            AttributeError, match="has no attribute 'no_such_name'"
        ) as e:
            getattr(mod, "no_such_name")
        assert "Fix:" not in str(e.value) and not hasattr(mod, "no_such_name")
    _moved._removed_index.cache_clear()

    try:
        for exc in (ValueError, ImportError, OSError):
            _moved._removed_index.cache_clear()
            monkeypatch.setattr(
                "databricks.labs.gbx.manifest.load",
                lambda exc=exc: (_ for _ in ()).throw(exc("boom")),
            )
            assert getattr(old, "rst_width", None) is None
            assert not hasattr(old, "rst_width")
    finally:
        monkeypatch.undo()
        _moved._removed_index.cache_clear()


@pytest.mark.parametrize(
    "pkg, name, home",
    [
        ("pyrx", "rst_viewshed_towers", "rasterx.helpers"),
        ("pyrx", "rst_clip_grouped", "rasterx.helpers"),
        ("pyrx", "bin_points_tiled", "rasterx.helpers"),
        ("pyrx", "rst_h3_gridspec", "rasterx.helpers"),
        ("pyrx", "tile_to_numpy", "rasterx.helpers"),
        ("pyrx", "rst_apply", "rasterx.helpers"),
        ("pyvx", "coverage_simplify", "vectorx.helpers"),
    ],
)
def test_a_removed_python_only_function_names_its_helpers_module(pkg, name, home):
    import importlib

    old = importlib.import_module(f"databricks.labs.gbx.{pkg}.functions")
    with pytest.raises(
        AttributeError,
        match=rf"{home}\.{name}.*Fix: from databricks\.labs\.gbx\.{home} import {name}",
    ):
        getattr(old, name)
    new = importlib.import_module(f"databricks.labs.gbx.{home}")
    assert callable(getattr(new, name))


@pytest.mark.parametrize(
    "name, module",
    [
        ("prepare_cogs", "databricks.labs.gbx.pyrx.core.preparer"),
        ("mint_vrt", "databricks.labs.gbx.ds._mosaic"),
        ("tile_to_numpy", "databricks.labs.gbx.pyrx.core.escape"),
        ("rst_apply", "databricks.labs.gbx.pyrx.core.escape"),
        ("tile_chain", "databricks.labs.gbx.pyrx.tile_chain"),
    ],
)
def test_a_documented_function_of_an_internal_module_has_one_public_path_under_rasterx_helpers(
    name, module
):
    import importlib

    from databricks.labs.gbx.rasterx import helpers

    assert getattr(helpers, name) is getattr(importlib.import_module(module), name)
    assert name in helpers.__all__


def test_the_moved_modules_are_under_the_public_packages_and_gone_from_the_light_ones():
    import importlib

    root = REPO / "python/geobrix/src/databricks/labs/gbx"
    moved = {
        "pyrx": (
            "rasterx",
            ("checkpoint", "mvs", "ortho", "sfm", "imagery", "file_table", "helpers"),
        ),
        "pyvx": ("vectorx", ("file_read", "file_write")),
    }
    for pkg, (new, mods) in moved.items():
        for m in mods:
            assert not (root / pkg / f"{m}.py").exists(), f"{pkg}/{m}.py is back"
            importlib.import_module(f"databricks.labs.gbx.{new}.{m}")
            with pytest.raises(
                ImportError, match=rf"Fix: from databricks\.labs\.gbx\.{new} import {m}"
            ):
                importlib.import_module(f"databricks.labs.gbx.{pkg}.{m}")
    importlib.import_module("databricks.labs.gbx.gridx.helpers")


@pytest.mark.parametrize("helper", MAN.helpers, ids=lambda h: h.name)
def test_every_helper_lives_under_a_public_package(helper):
    assert helper.module.startswith(
        (
            "databricks.labs.gbx.rasterx.",
            "databricks.labs.gbx.gridx.",
            "databricks.labs.gbx.vectorx.",
        )
    ), helper
    assert helper.status in manifest.STATUSES


_REGISTRAR_MODULES = (
    "rasterx",
    "vectorx",
    "gridx.bng",
    "gridx.quadbin",
    "gridx.custom",
    "gridx.h3",
    "pmtiles",
    "tiles",
    "pyrx",
    "pygx",
    "pyvx",
)


@pytest.mark.parametrize("pkg", _REGISTRAR_MODULES)
def test_removed_registrars_name_gbx_register(pkg):
    """The 8 generated modules and the 3 light ones: ``.register`` raises the pointer to the one call, and any other
    unknown attribute gets the plain AttributeError (so ``hasattr`` and ``getattr(..., default)`` keep working).
    """
    import importlib

    mod = importlib.import_module(f"databricks.labs.gbx.{pkg}.functions")
    with pytest.raises(
        AttributeError, match=r"Fix: databricks\.labs\.gbx\.register\(spark\)"
    ):
        mod.register
    with pytest.raises(AttributeError, match="has no attribute 'no_such_name'") as ei:
        mod.no_such_name
    assert "Fix:" not in str(ei.value)
    assert not hasattr(mod, "no_such_name") and getattr(mod, "no_such_name", 1) == 1


def test_register_family_registers_the_prefixes_alone_at_the_level_asked(monkeypatch):
    """The test and bench entry: only the names under the prefixes, forced to one level where it exists."""
    from databricks.labs.gbx import manager

    seen = {}

    def record(spark, **kw):
        seen.update(kw)
        return {}

    monkeypatch.setattr(manager, "register", record)
    manager.register_family(None, ("gbx_bng_",), level="L3")
    names = seen["only"]
    assert names and all(n.startswith("gbx_bng_") for n in names)
    assert all("L3" in MAN.functions[n].levels for n in names)
    assert seen["_levels"] == {n: ("L3", "-") for n in names}
    manager.register_family(None, ("gbx_bng_",), only=["bng_aswkb"])
    assert seen["only"] == ["gbx_bng_aswkb"] and seen["_levels"] is None


def test_register_family_with_a_level_raises_for_names_without_it(monkeypatch):
    """A leg pinned to a level never falls back silently: a name with no row at that level raises and is named,
    with ``only=`` and without it."""
    from databricks.labs.gbx import manager

    monkeypatch.setattr(manager, "register", lambda *a, **k: pytest.fail("registered"))
    no_l1 = [n for n, f in MAN.functions.items() if "L1" not in f.levels]
    name = next(n for n in no_l1 if n.startswith("gbx_h3_"))
    with pytest.raises(ValueError, match=name) as ei:
        manager.register_family(None, ("gbx_h3_",), level="L1")
    assert "no L1 row" in str(ei.value) and "Fix:" in str(ei.value)
    with pytest.raises(ValueError, match=name):
        manager.register_family(None, ("gbx_h3_",), only=[name], level="L1")
    with pytest.raises(ValueError, match="gbx_no_such_fn"):
        manager.register_family(None, ("gbx_h3_",), only=["no_such_fn"], level="L3")


def test_names_at_level_filters_prefix_and_level_and_takes_a_bare_string():
    """The prefix and the level filters; a bare string is one prefix, not its characters."""
    from databricks.labs.gbx import manager

    got = manager.names_at_level(("gbx_h3_",), "L1")
    assert got and all(
        n.startswith("gbx_h3_") and "L1" in MAN.functions[n].levels for n in got
    )
    assert "gbx_h3_geomkring" not in got  # an L3-only name of the family
    assert "gbx_h3_geomkring" in manager.names_at_level(("gbx_h3_",), "L3")
    assert manager.names_at_level("gbx_h3_", "L1") == got
    assert manager.names_at_level("gbx_h3_", "L3") == manager.names_at_level(
        ("gbx_h3_",), "L3"
    )


def test_register_sources_registers_the_named_formats_and_refuses_an_unknown_one():
    from databricks.labs.gbx import manager

    class _Spark:
        class dataSource:
            registered = []

            @classmethod
            def register(cls, source):
                cls.registered.append(source.name())

    assert manager.register_sources(_Spark, only=["raster", "GTIFF_GBX"]) == [
        "raster_gbx",
        "gtiff_gbx",
    ]
    assert _Spark.dataSource.registered == ["raster_gbx", "gtiff_gbx"]
    with pytest.raises(ValueError, match=r"raster_gpx.*did you mean: .*raster_gbx"):
        manager.register_sources(_Spark, only=["raster_gpx"])
    assert manager.register_sources(_Spark, only=[]) == []
    assert {s.name() for s in manifest.datasource_classes()} >= {
        "raster_gbx",
        "gtiff_gbx",
    }


_LIGHT_FORMATS = {
    "raster_gbx", "gtiff_gbx", "netcdf_gbx", "pmtiles_gbx", "file_gbx", "cog_gbx", "vector_gbx",
    "shapefile_gbx", "geojson_gbx", "geojsonl_gbx", "gpkg_gbx", "file_gdb_gbx", "lidar_gbx", "exif_gbx",
    "zarr_gbx", "xyz_gbx",
}  # fmt: skip
PY_SOURCES = [d for d in MAN.datasources if d.impl == "python"]


def test_every_python_data_source_ref_resolves_and_is_available_after_register(spark):
    """The manifest's `datasources` region: one row per light format, its `ref` the class (named as its row), its page a
    docs page; `register(spark)` makes `spark.read.format(name)` resolve for every one of them.
    """
    from databricks.labs.gbx import register

    assert {d.name for d in PY_SOURCES} == _LIGHT_FORMATS
    assert len({d.name for d in MAN.datasources}) == len(MAN.datasources)
    for d in PY_SOURCES:
        assert manifest.resolve_ref(d.ref).name() == d.name, d.name
        assert (
            d.kind in manifest.DATASOURCE_KINDS
            and (REPO / "docs/docs" / f"{d.page}.mdx").is_file()
        ), d.name
    register(spark)
    for d in PY_SOURCES:
        try:
            spark.read.format(d.name).load("/nonexistent/path")
        except (
            Exception
        ) as exc:  # noqa: BLE001 - the probe fails on the path; only the format lookup matters
            assert "DATA_SOURCE_NOT_FOUND" not in str(
                exc
            ), f"{d.name} is not registered"


def test_the_reminder_links_to_an_existing_page():
    from databricks.labs.gbx.manager import messages

    page = (
        REPO / "docs/docs" / (messages.MIGRATION_PATH.removeprefix("/docs/") + ".mdx")
    )
    assert page.exists() and messages.MIGRATION_PATH in messages.REMINDER


# --- private routines and procedures ---------------------------------------------------------------------------------
WHEEL_URI = "file:///Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl"


@pytest.mark.parametrize("name", sorted(MAN.private))
def test_uc_private_routine_ddl_contract(name):
    pf = MAN.private[name]
    stmt = ddl.private_ddl(pf, "cat", "sch", WHEEL_URI, MAN.uc_dependencies, "0.6.1")
    assert stmt.startswith(f"CREATE OR REPLACE FUNCTION `cat`.`sch`.{name}(")
    assert "LANGUAGE PYTHON" in stmt and "environment_version = '6'" in stmt
    assert f"COMMENT {ddl.quote_str('geobrix 0.6.1: ' + pf.summary)}" in stmt
    assert "DEFAULT" not in stmt  # a Python function cannot declare one
    assert all(
        (
            f"{d}=={MAN.uc_dependencies[d]}" in stmt
            if d in MAN.uc_dependencies
            else f'"{d}==' not in stmt
        )
        for d in pf.deps
    )
    mod, _, attr = pf.handler.partition(":")
    assert callable(getattr(importlib.import_module(mod), attr))
    names = {f.sql_name for f in FNS}
    assert name.startswith("gbx__") and name not in names
    assert name not in {
        f"gbx__{f.sql_name[4:]}" for f in FNS if any(p.default for p in f.params)
    }


def _built_procedures():
    from databricks.labs.gbx.uc import procedures

    built, _skipped = procedures.build_all("cat", "sch")
    return built


PROCEDURES = _built_procedures()


def test_every_recipe_is_built_or_skipped_with_a_reason():
    from databricks.labs.gbx.uc import procedures

    built, skipped = procedures.build_all("cat", "sch")
    assert sorted([n for n, _ in built] + list(skipped)) == sorted(procedures.RECIPES)
    assert all(skipped.values())  # one line each
    assert len(built) >= 8


@pytest.mark.parametrize("name,text", PROCEDURES, ids=[n for n, _ in PROCEDURES])
def test_uc_procedure_ddl_contract(name, text):
    from databricks.labs.gbx.uc import procedures

    assert text.startswith(f"CREATE OR REPLACE PROCEDURE `cat`.`sch`.{name}(")
    assert "LANGUAGE SQL\nSQL SECURITY INVOKER\n" in text
    assert "\nAS BEGIN\n" in text and text.endswith("\nEND")
    # every call of a gbx_ routine is 3-level qualified
    for before, called in re.findall(r"(.{0,12})(gbx_[a-z0-9_]+)\(", text):
        assert before.endswith("`cat`.`sch`."), (name, called)
    names = {f.sql_name for f in FNS} | set(MAN.private)
    implicit = {
        f"gbx__{f.sql_name[4:]}" for f in FNS if any(p.default for p in f.params)
    }
    assert (
        name not in names | implicit
    )  # no collision with a function, private or public
    assert name.startswith("gbx_") and not name.startswith("gbx__")
    for called in procedures.CALLS.get(name, ()):
        assert called in names, called
        assert f"`cat`.`sch`.{called}(" in text, (name, called)
    assert (
        "'" not in text.split("\n")[0]
    )  # the catalog and schema are quoted identifiers


def test_no_procedure_makes_a_table_column_of_an_unspecified_srid():
    # A UC function returns GEOMETRY(ANY): Delta refuses a column of that type (DELTA_GEOSPATIAL_SRID_NOT_SUPPORTED)
    # and no assignment casts it to GEOMETRY(<srid>). So a procedure that writes a geometry reads the one SRID of its
    # source, builds the statement with it as a literal (st_geomfromwkb(..., <srid>) is GEOMETRY(<srid>)), and
    # passes its table names as parameters.
    from databricks.labs.gbx.uc import procedures

    clean = procedures.clean_geometries("cat", "sch")
    assert (
        "CREATE TABLE IF NOT EXISTS IDENTIFIER(target_table) AS\n"
        "SELECT id, geom FROM IDENTIFIER(source_table) WHERE false;" in clean
    )
    assert "st_geomfromwkb(wkb, ', CAST(v_srid AS STRING), ')" in clean
    migrate = procedures.migrate_mosaic_geometry("cat", "sch")
    assert "CAST(NULL AS GEOMETRY(', CAST(v_srid AS STRING), ')) AS geom" in migrate
    assert "st_geomfromwkb(st_asbinary(`cat`.`sch`.gbx_st_legacyaswkb(geom))" in migrate
    for text, source in ((clean, "v_scratch"), (migrate, "source_table")):
        assert "more than one SRID" in text
        # the dynamic statements name their tables by parameter marker, never by text
        assert f"USING target_table AS t, {source} AS s" in text
        assert re.search(r"EXECUTE IMMEDIATE concat\('[^']*IDENTIFIER\(:t\)", text)
    # a function that takes GEOMETRY(ANY) is given the source column cast to it
    assert "gbx_st_makevalid(CAST(geom AS GEOMETRY(ANY))" in clean
    assert "gbx_st_explainvalidity(CAST(geom AS GEOMETRY(ANY)))" in clean


def test_a_procedure_name_is_quoted_and_validated_before_any_text_is_built():
    from databricks.labs.gbx.uc import procedures

    with pytest.raises(ValueError, match="Unity Catalog name"):
        procedures.build_all("ca`t", "sch")
    with pytest.raises(ValueError, match="Unity Catalog name"):
        procedures.polygons_to_bng("cat", "x' OR '1'='1")


def test_uc_install_with_procedures_creates_them_after_the_functions_they_call(
    volume, monkeypatch
):
    from databricks.labs.gbx import uc

    monkeypatch.delenv("DATABRICKS_ENV_VERSION", raising=False)
    plain = uc.install("cat", "sch", VOLUME_DIR, dry_run=True)
    with_procs = uc.install("cat", "sch", VOLUME_DIR, dry_run=True, procedures=True)
    assert with_procs[: len(plain)] == plain  # the functions first, unchanged
    tail = with_procs[len(plain) :]
    assert all(
        "CREATE OR REPLACE PROCEDURE" in s or "gbx__" in s.split("(")[0] for s in tail
    )
    procs = [i for i, s in enumerate(tail) if "PROCEDURE" in s.split("(")[0]]
    private = [i for i, s in enumerate(tail) if "FUNCTION" in s.split("(")[0]]
    assert (
        procs and private and max(private) < min(procs)
    )  # the private routines before the procedures
    assert len(procs) == len(PROCEDURES)


def test_collision_gate_fires_on_a_procedure_named_like_a_function_and_on_a_bad_private_name(
    monkeypatch,
):
    """A procedure name equal to a function name, public or private, and a private routine named like a public
    one, are findings; the manifest as it stands has none."""
    from types import SimpleNamespace

    from databricks.labs.gbx.uc import procedures

    gates = _gates()
    public = {f.sql_name for f in FNS}
    assert gates.procedure_findings(MAN, public) == []
    assert gates.private_findings(MAN, public) == []
    clash = {"gbx_bng_kring": procedures.RECIPES["gbx_zonal_stats"]}
    monkeypatch.setattr(procedures, "RECIPES", clash)
    assert any("is a function name" in f for f in gates.procedure_findings(MAN, public))
    private = dataclasses.replace(
        next(iter(MAN.private.values())), name="gbx_rst_slope"
    )
    man = SimpleNamespace(functions=MAN.functions, private={private.name: private})
    found = gates.private_findings(man, public)
    assert any("must start gbx__" in f for f in found)
    assert any("is a function name" in f for f in found)
    monkeypatch.setattr(procedures, "CALLS", {"gbx_bng_kring": ("gbx_nope",)})
    assert any("calls gbx_nope" in f for f in gates.procedure_findings(MAN, public))


def _procedure(name):
    return dict(PROCEDURES)[name]


def test_zarr_tag_version_refuses_an_existing_tag_in_its_merge_and_a_null_name():
    text = _procedure("gbx_zarr_tag_version")
    # one statement reads the manifest (rows to copy, the version they copy, the tag that may exist): one snapshot
    merge = text.index("MERGE INTO IDENTIFIER(manifest_table)")
    assert text.index("IF tag_name IS NULL OR NOT regexp_like(tag_name") < merge
    assert "already exists. Fix:" in text[merge:]
    # the commit row records the version it copied, as the Python tag does
    assert (
        "'write_id', v_write_id, 'from', (SELECT max(_metadata.row_commit_version)"
        in text
    )


def test_the_zarr_procedures_check_the_tag_name_and_untag_checks_the_tag_exists():
    for name in ("gbx_zarr_tag_version", "gbx_zarr_untag_version"):
        text = _procedure(name)
        assert "IF tag_name IS NULL OR NOT regexp_like(tag_name" in text, name
        assert "is not valid. Fix: use 1-128 characters" in text, name
    untag = _procedure("gbx_zarr_untag_version")
    assert (
        "IF NOT EXISTS (SELECT 1 FROM IDENTIFIER(manifest_table) WHERE tag = tag_name)"
        in untag
    )
    assert "does not exist. Fix: pass an existing tag name." in untag


def test_the_merge_only_procedures_say_they_upsert_and_which_key_must_be_unique():
    for name in (
        "gbx_polygons_to_bng",
        "gbx_clean_geometries",
        "gbx_migrate_mosaic_geometry",
        "gbx_points_to_h3_surface",
        "gbx_features_to_mvt",
        "gbx_mosaic_by_key",
        "gbx_combine_by_key",
        "gbx_zonal_stats",
    ):
        comment = re.search(r"\nCOMMENT '(.*)'\nAS BEGIN", _procedure(name)).group(1)
        assert "stay" in comment, name
    for name in (
        "gbx_polygons_to_bng",
        "gbx_clean_geometries",
        "gbx_migrate_mosaic_geometry",
    ):
        assert "id must be unique in the source" in _procedure(name), name
    assert "zone_id must be unique" in _procedure("gbx_zonal_stats")


def test_clean_geometries_leaves_each_id_in_one_table_per_call():
    text = _procedure("gbx_clean_geometries")
    # the repair is staged once; a valid id is merged into the target and leaves the rejects; an invalid one is
    # merged into the rejects and leaves the target
    stage = text.index("CREATE TABLE IDENTIFIER(v_scratch)")
    merge_target = text.index("EXECUTE IMMEDIATE")
    delete_target = text.index("DELETE FROM IDENTIFIER(target_table)")
    merge_rejects = text.index("MERGE INTO IDENTIFIER(rejects_table)")
    delete_rejects = text.index("DELETE FROM IDENTIFIER(rejects_table)")
    assert stage < merge_target < delete_target < merge_rejects < delete_rejects
    assert (
        "INSERT INTO IDENTIFIER(rejects_table)" not in text
    )  # no wholesale rewrite of the rejects
    assert "ON t.id <=> s.id WHEN MATCHED THEN UPDATE SET *" in text[merge_rejects:]


def test_a_key_that_can_be_null_matches_with_a_null_safe_equality():
    assert "ON t.tile_key <=> s.tile_key" in _procedure("gbx_mosaic_by_key")
    assert "ON t.surface <=> s.surface" in _procedure("gbx_points_to_h3_surface")


def test_install_with_only_skips_a_procedure_whose_functions_are_not_installed(
    volume, monkeypatch, capsys
):
    from databricks.labs.gbx import uc

    monkeypatch.delenv("DATABRICKS_ENV_VERSION", raising=False)
    got = uc.install(
        "cat",
        "sch",
        VOLUME_DIR,
        dry_run=True,
        procedures=True,
        only=["gbx_bng_tessellateexplode"],
    )
    procs = [s for s in got if "CREATE OR REPLACE PROCEDURE" in s.split("(")[0]]
    called = " ".join(procs)
    assert "gbx_polygons_to_bng(" in called  # its one function is installed
    assert "gbx_features_to_mvt(" not in called and "gbx_zonal_stats(" not in called
    assert (
        "gbx_zarr_tag_version(" in called
    )  # a recipe that calls no function is unaffected
    # the private routines of the skipped recipes are not created either
    assert not [s for s in got if "gbx__h3_cellfill_cells(" in s.split("\n")[0]]
    out = capsys.readouterr().out
    assert "procedure gbx_features_to_mvt skipped: needs gbx_st_asmvt_pyramid" in out


@pytest.mark.integration
def test_describe_function_shows_the_usage_args_of_every_l1_row(jvm_spark):
    """For every row with an L1 companion, `DESCRIBE FUNCTION EXTENDED` of the Catalyst function shows
    `name(<usage_args>)` as the row gives it (optional parameters in brackets). A tile function sits behind a SQL
    dispatch wrapper under its SQL name, so its Catalyst function is read under the private `gbx__l1_` name.
    """
    from databricks.labs.gbx import register

    def describe(name):
        rows = jvm_spark.sql(f"DESCRIBE FUNCTION EXTENDED {name}").collect()
        return "\n".join(str(r[0]) for r in rows)

    wrong = []
    for fn in FNS:
        companion = fn.levels.get("L1", {}).get("companion")
        if companion is None:
            continue
        register(jvm_spark, only=[fn.sql_name], _levels={fn.sql_name: ("L1", "-")})
        text = describe(fn.sql_name)
        if companion not in text:  # behind the dispatch wrapper
            text = describe(f"gbx__l1_{fn.sql_name[len('gbx_'):]}")
        want = f"{fn.sql_name}({manifest.usage_args(fn)})"
        if want not in text:
            wrong.append(f"{fn.sql_name}: want {want!r}")
    assert not wrong, "\n".join(wrong)
