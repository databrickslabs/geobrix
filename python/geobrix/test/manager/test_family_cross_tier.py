"""Every family oracle table at every implementation level the manifest declares and this environment
offers: L3 forms on the host (through SQL and the Python API), the JVM levels and the GDAL spec engine's
forms in the container with the staged JAR and the native payload. One harness for every manifest row.

Select tables with GBX_ORACLE_TABLES=<TABLE>[,<TABLE2>] (the container commands forward it), or names with
-k "gbx_bng_" (the ids are <sql_name>-<level><variant>-<api>)."""

import os

import pytest

from databricks.labs.gbx import _rs, manifest, register
from databricks.labs.gbx.bench import oracle_native, oracles, product_stand_ins
from databricks.labs.gbx.bench.oracle_tables.raster_constructor import (
    FILE_ACCESS_REFUSED,
)
from databricks.labs.gbx.ds.file_gbx import READ_CAP_KEY
from databricks.labs.gbx.engine import run as engine_run
from databricks.labs.gbx.manager import capabilities, levels
from databricks.labs.gbx.manifest import TILE_SQL

_ONLY = {t for t in os.environ.get("GBX_ORACLE_TABLES", "").split(",") if t}
_IMPL_KEYS = ("variants", "factory", "callable", "udtf")


def _tables_of(fn, only=None) -> list:
    """The oracle tables whose rows run for `fn` under the table selection (`only`, else GBX_ORACLE_TABLES): its own, and
    (a row with a `gdal` block runs on the GDAL spec engine) SPEC_SE's, where the engine's input, bytes-rule and read-cap
    rows live.
    """
    only = _ONLY if only is None else only
    tables = [fn.oracle] + (["SPEC_SE"] if fn.gdal is not None else [])
    return [t for t in dict.fromkeys(tables) if not only or t in only]


def _cases(fn, api, only=None, raw=False) -> list:
    """The rows of `fn` a test of the API leg `api` runs: a SQL leg the session rows, the Python leg those and its own
    (`raw`, the Catalyst function by its private name, the error-tile rows only)."""
    surfaces = ("session",) if api == "sql" else ("session", "python")
    return [
        c
        for table in _tables_of(fn, only)
        for c in oracles.TABLES[table]
        if c.fn == fn.sql_name
        and any(s in c.surfaces for s in surfaces)
        and (not raw or c.kind == "error_tile")
    ]


def _own_item(case) -> bool:
    """Whether a row is a test item of its own: a row that must raise, which the harness runs as its own query (it would
    end a batch). On Serverless each such query after the first two of a test took 26-63 s (2026-11-12), so a test that
    held several passed the per-test cap; alone, each is one query. A row under a lowered read cap stays with its form:
    the harness sets the cap around it."""
    return case.kind in oracles._ALONE_KINDS and case.cid not in oracles.READ_CAP_ROWS


def _with_own_items(fn, level, variant, api, only, marks=(), raw=False):
    """The form's item (its id `<sql_name>-<level><variant>-<api>`), less the rows that are items of their own, and one item
    per such row (`...-raises-<cid>`). A form whose every row is its own item has no form item.
    """
    base = f"{fn.sql_name}-{level}{variant}-{api}"
    cases = _cases(fn, api, only, raw)
    own = [c for c in cases if _own_item(c)]
    if not cases or len(own) < len(cases):
        yield pytest.param(fn.sql_name, level, variant, api, "", marks=marks, id=base)
    for c in own:
        yield pytest.param(
            fn.sql_name,
            level,
            variant,
            api,
            c.cid,
            marks=marks,
            id=f"{base}-raises-{c.cid}",
        )


def _l3_forms(l3) -> list:
    forms = list(l3.get("variants") or ())
    if not forms and any(k in l3 for k in _IMPL_KEYS):
        forms = ["-"]
    if l3.get("engine"):
        forms += ["engine-c0", "engine-c1"]
    return forms


def _rows(only=None):
    only = _ONLY if only is None else only
    for fn in sorted(manifest.load().functions.values(), key=lambda f: f.sql_name):
        if fn.status != "stable" or not _tables_of(fn, only):
            continue
        for variant in _l3_forms(fn.levels.get("L3", {})):
            # the Python API leg needs a Python entry: a Column function, or for a generator the DataFrame-first
            # function (`_api.table`), run over the same frame as the SQL leg
            apis = ("sql",) if fn.python is None else ("sql", "python")
            for api in apis:
                yield from _with_own_items(fn, "L3", variant, api, only)
        if "L0" in fn.levels and "wkb" in levels.l0_modes(
            fn
        ):  # the session's SQL kernel, a temporary SQL function: no JVM, no import (one for native mode only is the native leg's)
            yield from _with_own_items(fn, "L0", "-", "sql", only)
        l1 = fn.levels.get("L1", {})
        if "companion" in l1:
            yield from _with_own_items(
                fn, "L1", "-", "sql", only, marks=pytest.mark.integration
            )
        if (
            "companion" in l1
            and fn.accepts_virtual_tile
            and fn.kind == "scalar"
            and any(
                c.fn == fn.sql_name and c.kind == "error_tile"
                for t in _tables_of(fn, only)
                for c in oracles.TABLES[t]
            )
        ):
            # The Catalyst function itself, without the dispatch wrapper in front of it: the error-tile rows must
            # hold for a RasterX function that receives an error tile directly.
            yield pytest.param(
                fn.sql_name,
                "L1",
                "raw",
                "sql",
                "",
                marks=pytest.mark.integration,
                id=f"{fn.sql_name}-L1-raw-sql",
            )


def _run(spark, fn, cases, tmpdir, column_of=None):
    # the cases that can share a query run in one (GBX_ORACLE_BATCH=0 runs each alone; see oracles._run_batched)
    batch = oracles.batching()
    if oracles.has_groups(
        fn
    ):  # an aggregate, or a table function over TABLE(...) PARTITION BY
        return oracles.run_groups(
            spark, cases, tmpdir=tmpdir, column_of=column_of, batch=batch
        )
    if fn.kind == "generator":
        return oracles.run_rows(
            spark, cases, tmpdir=tmpdir, table_of=column_of, batch=batch
        )
    empty = [c for c in cases if c.kind == "no_rows"]
    if fn.kind == "scalar" and empty:
        # a scalar that returns an array of chips: the rows that expect no chip are judged on the exploded array
        # (SQL only: the Column API has no exploded form)
        ran = oracles.run_session(
            spark,
            [c for c in cases if c not in empty],
            tmpdir=tmpdir,
            column_of=column_of,
            batch=batch,
        )
        if column_of is None:
            ran += oracles.run_rows(
                spark,
                empty,
                shape_sql="SELECT inline({fn}({args})) FROM _gbx_oracle",
                tmpdir=tmpdir,
            )
        return ran
    return oracles.run_session(
        spark, cases, tmpdir=tmpdir, column_of=column_of, batch=batch
    )


ROWS = list(_rows())


def _serverless_refusal(fn, level) -> str:
    """Why an L3 row cannot run on Serverless by design ("" when it can): its table function over TABLE(...) PARTITION BY
    refuses there (`pyrx.functions._refuse_serverless_partition_by`, the `refusal` gate of `_compat/classic_only.toml`) and
    names its aggregate as the Serverless route. Elsewhere it runs as usual."""
    import inspect

    l3 = fn.levels.get("L3", {})
    if level != "L3" or not l3.get("udtf") or not capabilities.is_serverless():
        return ""
    cls = manifest.resolve_ref(l3["udtf"])
    cls = getattr(cls, "func", cls)  # the class behind pyspark's @udtf wrapper
    try:
        src = inspect.getsource(cls.__init__)
    except (OSError, TypeError):
        return ""
    if "_refuse_serverless_partition_by" not in src:
        return ""
    return (
        f"{fn.sql_name} refuses Serverless by design (TABLE(...) PARTITION BY; its aggregate is the Serverless form): "
        "the refusal gate in _compat/classic_only.toml"
    )


@pytest.mark.parametrize("sql_name,level,variant,api,cid", ROWS)
def test_family_oracle(request, tmp_path, sql_name, level, variant, api, cid):
    if (level, variant) == ("L3", "d") and _rs.unavailable_reason():
        pytest.skip(_rs.unavailable_reason())
    fn = manifest.load().functions[sql_name]
    if _serverless_refusal(fn, level):
        pytest.skip(_serverless_refusal(fn, level))
    # an engine row, or a row that calls the engine inside its own UDF (rst_chm needs osgeo)
    if level == "L3" and (
        variant.startswith("engine") or "osgeo" in fn.levels["L3"].get("needs", ())
    ):
        from databricks.labs.gbx.engine import run

        if run.unavailable_reason():
            pytest.skip(run.unavailable_reason())
    spark = request.getfixturevalue("jvm_spark" if level == "L1" else "spark")
    if level == "L0" and sql_name in product_stand_ins.WORKSPACE_ONLY:
        pytest.skip(
            f"{sql_name} {product_stand_ins.WORKSPACE_ONLY[sql_name]}: judged on the workspace"
        )
    if (
        level == "L0"
    ):  # a body that calls a product built-in the local engine lacks runs against its stand-in
        with product_stand_ins.l0_stand_in(fn):
            _test_family_oracle(
                spark, request, tmp_path, fn, sql_name, level, variant, api, cid
            )
        return
    _test_family_oracle(
        spark, request, tmp_path, fn, sql_name, level, variant, api, cid
    )


def _takes_gbx_conf(spark) -> bool:
    """Whether the session lets a test set a GeoBrix conf: Serverless refuses any (CONFIG_NOT_AVAILABLE)."""
    try:
        prior = spark.conf.get(READ_CAP_KEY, None)
        spark.conf.set(READ_CAP_KEY, prior or "0")
        if prior is None:
            spark.conf.unset(READ_CAP_KEY)
        return True
    except Exception as exc:  # noqa: BLE001
        if "CONFIG_NOT_AVAILABLE" in str(exc):
            return False
        raise


def _test_family_oracle(
    spark, request, tmp_path, fn, sql_name, level, variant, api, cid
):
    raw = variant == "raw"
    register(
        spark, only=[sql_name], _levels={sql_name: (level, "-" if raw else variant)}
    )
    cases = [
        c
        for c in _cases(fn, api, raw=raw)
        if (c.cid == cid if cid else not _own_item(c))
    ]
    assert not cid or len(cases) == 1, f"{cid}: {len(cases)} rows of that id"
    if (
        raw
    ):  # the Catalyst function by its private name: only the error-tile rows apply to it
        ran = oracles.run_session(
            spark,
            cases,
            name_of=lambda f: f"gbx__l1_{f[len('gbx_'):]}",
            tmpdir=str(tmp_path),
            batch=oracles.batching(),
        )
        assert [m for _, m in ran if m] == []
        return
    column_of = (
        (lambda f: manifest.resolve_ref(manifest.load().functions[f].python.ref))
        if api == "python"
        else None
    )
    capped = [c for c in cases if c.cid in oracles.READ_CAP_ROWS]
    ran = _run(
        spark, fn, [c for c in cases if c not in capped], str(tmp_path), column_of
    )
    # the decoded-size gate, with the session's read cap lowered for the row: the JVM reads the key per query, a
    # light function carries it from its registration. A session that takes no conf of ours (Serverless:
    # CONFIG_NOT_AVAILABLE) has no such key to lower, so it runs the other rows only.
    for c in capped:
        if not _takes_gbx_conf(spark):
            break
        spark.conf.set(READ_CAP_KEY, str(oracles.READ_CAP_ROWS[c.cid]))
        try:
            register(spark, only=[sql_name], _levels={sql_name: (level, variant)})
            ran += _run(spark, fn, [c], str(tmp_path), column_of)
        finally:
            spark.conf.unset(READ_CAP_KEY)
            register(spark, only=[sql_name], _levels={sql_name: (level, variant)})
    red = {c.cid: m for c, m in ran if m}
    pending = {
        cid
        for cid, lv in oracles.HEAVY_PENDING.items()
        if level in lv and cid in {c.cid for c in cases}
    }
    bad = [m for k, m in red.items() if k not in pending]
    assert not bad, "\n".join(
        m[-500:] for m in bad
    )  # every red row, not pytest's cut-down list
    assert pending <= set(red), f"{level} now passes {sorted(pending - set(red))}"
    # an item of one row judged it: a runner that leaves it out would pass it unrun
    assert not cid or [c.cid for c, _ in ran] == [cid], f"{cid} did not run: {ran}"


# --- The native leg ------------------------------------------------------------------------------------------------
# Every row of a function that takes or returns a geometry, again in `geometry="native"` mode on the L3 forms, judged
# against the same rows in `wkb` mode (bench/oracle_native.py: per row, in Python, the WKB parts byte-equal and the SRID by
# the function's `geometry_srid` rule). Needs PySpark 4.2 with spark.sql.geospatial.enabled: where PySpark lacks the
# types the leg is one skipped item (the host venv and the container are PySpark 4.0); `gbx:test:pyrx --spatial-types`
# runs it, and so does the `spatial types` CI shard.
_NATIVE = oracle_native.has_native_types()
_NATIVE_SKIP = "PySpark has no GEOMETRY type (needs 4.2 or later): the native leg runs in the spatial-types environment"
# What the local 4.2 session cannot run, named so a skip says why: Databricks (and the CI shard, which has the payload)
# run them.
_NATIVE_LIMITS = {
    "osgeo": "the GDAL spec engine needs osgeo, which the PySpark 4.2 venv lacks (the CI shard has the native payload)",
}


def _native_rows():
    """The L3 SQL items of the functions whose rows hold a geometry (an input or a `geometry_srid` rule)."""
    if not _NATIVE:
        return [
            pytest.param(
                "",
                "",
                "",
                "",
                "",
                marks=pytest.mark.skip(reason=_NATIVE_SKIP),
                id="native-leg",
            )
        ]
    out = []
    for p in ROWS:
        sql_name, level, variant, api, cid = p.values
        fn = manifest.load().functions[sql_name]
        if level != "L3" or api != "sql" or not (fn.takes_geometry or fn.geometry_srid):
            continue
        out.append(
            pytest.param(
                sql_name,
                level,
                variant,
                api,
                cid,
                marks=pytest.mark.spatial_types,
                id=p.id.replace("-sql", "-native", 1),
            )
        )
    # the SQL kernels (L0) that serve native mode only: the rows run at that kernel in `native` mode, judged against the
    # same rows at the Python level in `wkb` mode (the kernel takes a native GEOMETRY and nothing else)
    for fn in sorted(manifest.load().functions.values(), key=lambda f: f.sql_name):
        if levels.l0_modes(fn) != ("native",) or not _tables_of(fn):
            continue
        for cid in _l0_items(fn):
            out.append(
                pytest.param(
                    fn.sql_name,
                    "L0",
                    "-",
                    "sql",
                    cid,
                    marks=pytest.mark.spatial_types,
                    id=f"{fn.sql_name}-L0-native" + (f"-raises-{cid}" if cid else ""),
                )
            )
    return out


def _l0_items(fn):
    """The item cids of a native kernel's rows: one for the form (``""``). A row that must raise is not an item here: the
    kernel is judged by what it returns, and what it refuses is `test/spatial_types/test_native_l0.py`'s.
    """
    return [""]


NATIVE_ROWS = _native_rows()


@pytest.mark.parametrize("sql_name,level,variant,api,cid", NATIVE_ROWS)
def test_family_oracle_native(request, tmp_path, sql_name, level, variant, api, cid):
    """The rows of `sql_name` at its L3 form in `wkb` mode and in `native` mode: native inputs where a row's input is a
    geometry, and per row the native result equals the `wkb` result (WKB bytes, the SRID by the function's rule).
    """
    fn = manifest.load().functions[sql_name]
    # The Rust kernel form (variant `d`) has no function with a geometry in or out today, so no native item reaches this line;
    # the skip mirrors the wkb leg for the day one does (an unavailable form is the environment's, as it is there).
    if (level, variant) == ("L3", "d") and _rs.unavailable_reason():
        pytest.skip(_rs.unavailable_reason())
    if level == "L3" and (
        variant.startswith("engine") or "osgeo" in fn.levels["L3"].get("needs", ())
    ):
        if engine_run.unavailable_reason():
            pytest.skip(f"{_NATIVE_LIMITS['osgeo']}: {engine_run.unavailable_reason()}")
    spark = request.getfixturevalue("spark")
    spark.conf.set("spark.sql.geospatial.enabled", "true")
    native_levels = {sql_name: (level, variant)}
    wkb_levels = native_levels
    cases = [
        c for c in _cases(fn, "sql") if (c.cid == cid if cid else not _own_item(c))
    ]
    kernel = level == "L0"
    if kernel:
        # the SQL kernel runs in native mode only, against the Python level in wkb mode
        why = oracle_native.NATIVE_KERNEL_WORKSPACE_ONLY.get(sql_name)
        if why:
            pytest.skip(f"{sql_name}: {why}")
        wkb_levels = {sql_name: ("L3", "-")}
        cases = oracle_native.kernel_cases(
            fn, cases, lambda c: oracles.argument_rows(c, str(tmp_path))
        )
    wkb_tap, native_tap = oracle_native.Tap(judge=False), oracle_native.Tap(
        judge=False, refusals=True
    )
    # a case with a non-finite coordinate cannot be a native input value (the type validates it): it runs in native mode
    # with its WKB input, the rest with native inputs. (A kernel takes the native value only: every one of its cases is
    # built native.)
    native_in, wkb_in = oracle_native.partition_cases(
        fn,
        cases,
        lambda c: oracles.argument_rows(c, str(tmp_path)),
        keep_forms=not kernel,
    )
    try:
        register(spark, only=[sql_name], _levels=wkb_levels, geometry="wkb")
        with wkb_tap.installed():
            ran_wkb = _run(spark, fn, cases, str(tmp_path))
        register(spark, only=[sql_name], _levels=native_levels, geometry="native")
        with native_tap.installed():
            with oracle_native.native_inputs(spark, fn) as native_views:
                ran_native = (
                    _run(spark, fn, native_in, str(tmp_path)) if native_in else []
                )
            ran_native += _run(spark, fn, wkb_in, str(tmp_path)) if wkb_in else []
            # a native value the type refuses (an SRID it does not know, a ring of too few points): the case runs again with
            # its original input, and is red only if that fails too (then it is the result the type refuses)
            refused_in = [
                c
                for c, m in ran_native
                if m
                and oracle_native.is_input_refusal(m)
                and c.cid in oracle_native.INPUT_REFUSAL_CASES
            ]
            if refused_in:
                ran_native = [(c, m) for c, m in ran_native if c not in refused_in]
                ran_native += _run(spark, fn, refused_in, str(tmp_path))
    finally:
        register(spark, only=[sql_name], _levels=wkb_levels, geometry="wkb")
    # the wkb leg's own verdicts are test_family_oracle's; here a case that failed to run at all is red
    red = [("wkb", c.cid, m) for c, m in ran_wkb if m] + [
        ("native", c.cid, m) for c, m in ran_native if m
    ]
    assert not red, "\n".join(f"[{leg}] {m[-500:]}" for leg, _, m in red)
    differ = []
    # native inputs are really native: a runner that stopped building the argument views would leave every row on bytes
    if (
        sql_name not in oracle_native.NO_NATIVE_VIEW
        and oracle_native.expects_native_views(
            fn, native_in, lambda c: oracles.argument_rows(c, str(tmp_path))
        )
    ):
        assert native_views, (
            f"{sql_name}: {len(native_in)} case(s) hold a geometry value for a native column, but no argument view was built "
            "native (the runner no longer builds its views with spark.createDataFrame?)"
        )
    for c in cases:
        if c.kind in ("raises", "uc_refused"):
            continue
        if c.cid in native_tap.refused:
            why = oracle_native.refusal_flaw(
                fn,
                oracles.argument_rows(c, str(tmp_path)),
                native_tap.refused[c.cid],
                wkb_tap.records.get(c.cid),
            )
            if why:
                differ.append(f"{c.cid}: {why}")
            continue
        w, n = wkb_tap.records.get(c.cid), native_tap.records.get(c.cid)
        if w is None or n is None:
            differ.append(
                f"{c.cid}: not recorded in the {'wkb' if w is None else 'native'} leg"
            )
            continue
        why = oracle_native.compare(fn, w, n)
        if why:
            differ.append(f"{c.cid}: {why}")
    assert not differ, "\n".join(m[-500:] for m in differ)
    # one line per item (pytest -rP): the counts the per-table report is made of
    print(
        f"NATIVE-LEG {fn.oracle} {sql_name} {variant or '-'} cases={len(cases)} "
        f"compared={sum(c.cid in native_tap.records for c in cases)} refused={len(native_tap.refused)} "
        f"buildable={len(native_in)} original_form={len(wkb_in)} native_views={len(native_views)} "
        f"input_refused={[c.cid for c in refused_in]} refused_cids={sorted(native_tap.refused)}"
    )


# --- The native default leg ----------------------------------------------------------------------------------------------
# A function whose native default is a SQL kernel (L0) takes a GEOMETRY in each geometry parameter; one whose default is a JVM
# form (L1) takes every form. This leg runs the rows of each such function in a native session with NO level forced, and holds
# the session to the default it names. A row that is native input is judged as the native leg judges it (against the same row at
# the Python level in `wkb` mode). A row that keeps its WKB or WKT form (a value a native value cannot be, and one row in three) is
# refused at analysis with the type mismatch by a kernel, and answered like the `wkb` leg by a JVM form, so every row of the
# table is either compared or refused by name: nothing is skipped by blanket. An L1 default needs the staged JAR in a PySpark 4.2
# session, so it is one skipped item where there is none.
def _native_default_rows():
    if not _NATIVE:
        return [
            pytest.param(
                "",
                "",
                marks=pytest.mark.skip(reason=_NATIVE_SKIP),
                id="native-default-leg",
            )
        ]
    out = []
    for name, order in sorted(levels.NATIVE_PREFERENCE.items()):
        fn = manifest.load().functions[name]
        if order[0] not in ("L0", "L1") or not (
            fn.takes_geometry or any(p.geometry_fields for p in fn.params)
        ):
            continue
        if not _tables_of(fn):
            continue
        marks = [pytest.mark.spatial_types] + (
            [pytest.mark.integration] if order[0] == "L1" else []
        )
        out.append(
            pytest.param(
                name, order[0], marks=marks, id=f"{name}-{order[0]}-native-default"
            )
        )
    return out


NATIVE_DEFAULT_ROWS = _native_default_rows()


@pytest.mark.parametrize("sql_name,default", NATIVE_DEFAULT_ROWS)
def test_family_oracle_native_default(request, tmp_path, sql_name, default):
    """A native session with no level forced runs `sql_name` at its native default (`default`, L0 or L1). Rows with native inputs
    give what the Python level gives in `wkb` mode. Rows that keep a WKB or WKT input are refused at analysis with the GEOMETRY type
    mismatch by an L0 kernel, and answered as the `wkb` leg answers them by an L1 JVM form, which takes every form.
    """
    fn = manifest.load().functions[sql_name]
    if default == "L0":
        why = oracle_native.NATIVE_KERNEL_WORKSPACE_ONLY.get(sql_name)
        if why:
            pytest.skip(f"{sql_name}: {why}")
    spark = request.getfixturevalue("jvm_spark" if default == "L1" else "spark")
    spark.conf.set("spark.sql.geospatial.enabled", "true")
    arguments = lambda c: oracles.argument_rows(c, str(tmp_path))  # noqa: E731
    cases = [c for c in _cases(fn, "sql") if not _own_item(c)]
    typed, forms = oracle_native.default_cases(fn, cases, arguments)
    assert (
        typed
    ), f"{sql_name}: no row has a native input; the default would be judged on nothing"
    wkb_levels = {sql_name: ("L3", "-")}
    wkb_tap = oracle_native.Tap(judge=False)
    native_tap = oracle_native.Tap(judge=False, refusals=True, type_errors=True)
    try:
        register(spark, only=[sql_name], _levels=wkb_levels, geometry="wkb")
        with wkb_tap.installed():
            ran_wkb = _run(spark, fn, typed, str(tmp_path))
            # a JVM form takes every form, so the rows that keep their WKB or WKT input are the wkb leg's too
            ran_wkb += (
                _run(spark, fn, forms, str(tmp_path))
                if forms and default == "L1"
                else []
            )
        chosen = register(spark, only=[sql_name], geometry="native")
        assert chosen[sql_name].level == default, (
            f"{sql_name}: a native session chose {chosen[sql_name].level}, not its default {default}: "
            f"{chosen[sql_name].reasons}"
        )
        with native_tap.installed():
            with oracle_native.native_inputs(spark, fn) as native_views:
                ran_native = _run(spark, fn, typed, str(tmp_path))
            ran_forms = _run(spark, fn, forms, str(tmp_path)) if forms else []
    finally:
        register(spark, only=[sql_name], _levels=wkb_levels, geometry="wkb")
    red = [("wkb", c.cid, m) for c, m in ran_wkb if m] + [
        ("native", c.cid, m) for c, m in ran_native + ran_forms if m
    ]
    assert not red, "\n".join(f"[{leg}] {m[-500:]}" for leg, _, m in red)
    assert native_views, f"{sql_name}: no argument view was built native"
    if default == "L0":
        # a kernel takes a GEOMETRY alone: a row that kept its WKB or WKT form is refused at analysis, and names the GEOMETRY
        # type; no other row is
        assert sorted(native_tap.type_refused) == sorted(
            c.cid for c in forms
        ), f"{sql_name}: rows with a WKB or WKT input must be refused with the type mismatch, and no other row may be"
        for cid, text in native_tap.type_refused.items():
            assert "GEOMETRY" in text.upper(), (cid, text[-300:])
        judged = typed
    else:
        # a JVM form takes every form: no row is refused for its type, and the rows that kept their WKB or WKT input are judged
        # against the `wkb` leg like the rest
        assert (
            not native_tap.type_refused
        ), f"{sql_name}: a JVM form takes every form, but refused {sorted(native_tap.type_refused)} for its type"
        judged = typed + forms
    differ = []
    for c in judged:
        if c.cid in native_tap.refused:
            continue  # a result the type refuses with its own Fix: judged in the native leg
        w, n = wkb_tap.records.get(c.cid), native_tap.records.get(c.cid)
        if w is None or n is None:
            differ.append(
                f"{c.cid}: not recorded in the {'wkb' if w is None else 'native'} leg"
            )
            continue
        why = oracle_native.compare(fn, w, n)
        if why:
            differ.append(f"{c.cid}: {why}")
    assert not differ, "\n".join(m[-500:] for m in differ)
    print(
        f"NATIVE-DEFAULT {fn.oracle} {sql_name} {default} typed={len(typed)} "
        f"compared={sum(c.cid in native_tap.records for c in judged)} refused_at_analysis={len(native_tap.type_refused)}"
    )


# A table module opts its scalars in with `L3_CALLABLE = True` (see oracles.l3_opted_in), once its rows pass there.
def _callable_scalars():
    return [
        pytest.param(fn.oracle, fn.sql_name, id=f"{fn.sql_name}-L3-callable")
        for fn in sorted(manifest.load().functions.values(), key=lambda f: f.sql_name)
        if oracles.l3_opted_in(fn)
        and fn.kind == "scalar"
        and fn.status == "stable"
        and (not _ONLY or fn.oracle in _ONLY)
        and oracles.l3_callable(fn) is not None
    ]


@pytest.mark.parametrize("table,sql_name", _callable_scalars())
def test_family_oracle_l3_callables(tmp_path, table, sql_name):
    """The session rows of a scalar, on the Python function its registration wraps: no Spark, no worker. The same
    rows run through SQL and the Column API in test_family_oracle; this leg is the fast host loop and the one a
    mutation run can use."""
    cases = [c for c in oracles.TABLES[table] if c.fn == sql_name]
    ran = oracles.run_l3_callables(cases, tmpdir=str(tmp_path))
    assert ran
    assert [m for _, m in ran if m] == []


@pytest.mark.integration
def test_l1_arity_contract_for_every_companion(jvm_spark):
    installer = jvm_spark._jvm.com.databricks.labs.gbx.kernels.L1Installer
    for fn in manifest.load().functions.values():
        if "companion" in fn.levels.get("L1", {}):
            want = ",".join(str(n) for n in range(fn.min_args, fn.max_args + 1))
            got = installer.acceptedArities(
                fn.levels["L1"]["companion"], fn.min_args, fn.max_args
            )
            assert str(got) == want, fn.sql_name


@pytest.mark.integration
def test_detect_sees_the_jar_and_gdal(jvm_spark):
    caps = capabilities.detect(jvm_spark, need_jvm=True)
    assert caps.jar is not None, caps
    assert caps.jar_reason == "" and caps.gdal_reason == "", caps


# --- The GDAL spec engine's level-specific rows (folded in from the spike's own file) -----------------------------
# The rows of SPEC_SE (and the engine rows of SPEC_DEM and MVP_S) run above, at every level, in `test_family_oracle`.
# These are what a table row cannot say: the two light forms on one input, the read cap, and the bytes rule. The
# engine has no JVM level; it needs the env wheel payload's osgeo (the container with GBX_NATIVE_ROOT).
MAN = manifest.load()
LEVELS = [("L3", "engine-c0"), ("L3", "engine-c1")]


def _engine_session(request):
    why = engine_run.unavailable_reason()
    if why:
        pytest.skip(why)
    return request.getfixturevalue("spark")


# One success row per function: the same input through every engine level.
SAME_PIXELS = [
    "se_slope_deg",
    "se_slope_scales",
    "tcrs_epsg",
    "tcrs_esri102003",
    "tcrs_proj4",
    "tcrs_wkt",
    "se_ma_nd_two_tiles",
    "se_slope_png",
    "se_tcrs_projjson",
]


@pytest.mark.integration
def test_the_light_forms_give_the_same_pixels(request, tmp_path):
    """c1 equals c0 pixel for pixel, NoData included; the bytes are equal too (same argv, same GDAL)."""
    import numpy as np

    spark = _engine_session(request)
    cases = [c for c in oracles.SPEC_SE + oracles.MVP_S if c.cid in SAME_PIXELS]
    outs = {}
    for level, variant in LEVELS:
        for case in cases:
            register(spark, only=[case.fn], _levels={case.fn: (level, variant)})
            rows = oracles._argument_rows(case, str(tmp_path))
            fn = MAN.functions[case.fn]
            schema = ", ".join(
                f"c{i} {oracles._ddl_type(v, fn.params[i])}"
                for i, v in enumerate(rows[0])
            )
            df = spark.createDataFrame([tuple(rows[0])], schema)
            cols = ", ".join(f"c{i}" for i in range(len(rows[0])))
            df.createOrReplaceTempView("_gbx_same")
            (r,) = spark.sql(
                f"SELECT {case.fn}({cols}) AS out FROM _gbx_same"
            ).collect()
            outs[(case.cid, level, variant)] = r["out"]
    differ = []
    for case in cases:
        base = outs[(case.cid, *LEVELS[0])]
        for level, variant in LEVELS[1:]:
            other = outs[(case.cid, level, variant)]
            a = oracles._masked_band(base["raster"])
            b = oracles._masked_band(other["raster"])
            same_px = (
                a.shape == b.shape
                and np.array_equal(np.ma.getmaskarray(a), np.ma.getmaskarray(b))
                and np.array_equal(a.filled(0), b.filled(0))
            )
            if not same_px:
                differ.append(f"{case.cid}: pixels differ at {level} {variant}")
            elif bytes(base["raster"]) != bytes(other["raster"]):
                differ.append(
                    f"{case.cid}: same pixels, different bytes at {level} {variant}"
                )
            if dict(base["metadata"]) != dict(other["metadata"]):
                differ.append(
                    f"{case.cid}: metadata {dict(base['metadata'])} vs {dict(other['metadata'])}"
                )
    assert differ == []


def test_a_virtual_tile_over_the_read_cap_is_refused_from_its_header(request, tmp_path):
    """The read cap (the driver's, captured when the engine registers and carried to the workers) is applied to a
    virtual tile's decoded window from its header, before its pixels are read: over it, an error tile with a Fix, not a
    failed query.
    """
    from databricks.labs.gbx.pyrx.core.budget import READ_CAP_KEY

    spark = _engine_session(request)
    if not _takes_gbx_conf(spark):
        pytest.skip("this session takes no GeoBrix conf (Serverless): no read cap key")
    spark.conf.set(READ_CAP_KEY, "1024")  # the 64 x 64 Float32 DEM is 16 KiB decoded
    try:
        register(
            spark,
            only=["gbx_rst_slope"],
            _levels={"gbx_rst_slope": ("L3", "engine-c0")},
        )
    finally:
        spark.conf.unset(READ_CAP_KEY)
    tile = oracles._build("dem_vrt", str(tmp_path))
    df = spark.createDataFrame([(tile,)], f"tile {manifest.TILE_SQL}")
    (r,) = df.selectExpr("gbx_rst_slope(tile) AS s").collect()
    reason = r["s"]["metadata"]["last_error"]
    assert r["s"]["raster"] is None and "read cap" in reason and "Fix:" in reason


def test_a_tile_in_another_driver_is_translated_under_the_decoded_budget(monkeypatch):
    """A materialized PNG runs on its GeoTIFF translation and leaves /vsimem/gbx-spec empty; over the decoded
    budget (judged from its header) it is refused before any translation, with a Fix."""
    why = engine_run.unavailable_reason()
    if why:
        pytest.skip(why)
    fn = MAN.functions["gbx_rst_slope"]
    png = oracles._build("dem_png_bytes", "")["raster"]
    vals = {"unit": "degrees", "xscale": None, "yscale": None}
    res = engine_run.run(fn, [png], vals)
    assert res.error is None and res.raster[:4] in engine_run._TIFF_MAGIC
    translations = []
    real = engine_run._to_gtiff
    monkeypatch.setattr(
        engine_run, "_to_gtiff", lambda *a: translations.append(a) or real(*a)
    )
    monkeypatch.setattr(
        engine_run, "decoded_budget", lambda: 1024
    )  # the 64 x 64 Byte PNG is 4 KiB decoded
    over = engine_run.run(fn, [png], vals)
    assert over.raster is None and "Fix: retile" in over.error and translations == []
    assert not engine_run._gdal().ReadDirRecursive(engine_run.PREFIX)


def _opened(gdal, call):
    """The files GDAL opened (its CPL_DEBUG "GDALOpen(<name>" lines) while `call()` ran, and its result."""
    lines = []
    gdal.PushErrorHandler(lambda _cls, _no, msg: lines.append(msg))
    try:
        with gdal.config_options({"CPL_DEBUG": "ON"}, thread_local=True):
            res = call()
    finally:
        gdal.PopErrorHandler()
    return [
        m.split("GDALOpen(", 1)[1].split(",", 1)[0] for m in lines if "GDALOpen(" in m
    ], res


# what the refusal says per source: the header check names the VRT driver; the tile index driver is deregistered,
# so no driver identifies its bytes
REFUSAL = {
    "local": "is a VRT raster",
    "vsicurl": "is a VRT raster",
    "gti": "is not a raster GeoBrix reads from tile bytes",
}


@pytest.mark.parametrize("source", ["local", "vsicurl", "gti"])
def test_tile_bytes_that_name_other_files_are_refused_before_any_open(tmp_path, source):
    """The bytes of a VRT (its source a local file, or a URL) and of a tile index are an error tile with a Fix: a
    driver outside the manifest's self-contained bytes class is named from the header, never opened, so nothing they
    name is read, and the call's /vsimem prefix is left empty."""
    from databricks.labs.gbx.bench.oracles import _vrt

    why = engine_run.unavailable_reason()
    if why:
        pytest.skip(why)
    gdal = engine_run._gdal()
    sentinel = tmp_path / "gbx_sentinel.tif"
    sentinel.write_bytes(oracles._se_build("dem_3857")["raster"])
    if source == "gti":
        data = f"<GDALTileIndexDataset><IndexDataset>{sentinel}</IndexDataset></GDALTileIndexDataset>"
    else:
        src = (
            str(sentinel)
            if source == "local"
            else "/vsicurl/https://example.invalid/gbx_sentinel.tif"
        )
        data = _vrt(src)
    if (
        source == "local"
    ):  # the detector sees the sentinel when GDAL opens the VRT itself
        name = f"/vsimem/gbx-probe-{tmp_path.name}.vrt"
        gdal.FileFromMemBuffer(name, data.encode())

        def read_it():
            ds = gdal.Open(name)
            ds.GetRasterBand(1).Checksum()

        try:
            assert str(sentinel) in _opened(gdal, read_it)[0]
        finally:
            gdal.Unlink(name)
    fn = MAN.functions["gbx_rst_slope"]
    vals = {"unit": "degrees", "xscale": None, "yscale": None}
    opened, res = _opened(gdal, lambda: engine_run.run(fn, [data.encode()], vals))
    assert (
        res.raster is None and "Fix:" in res.error and "tile bytes" in res.error
    ), res.error
    # A failed open logs no GDALOpen line, so for vsicurl (the host never resolves) and gti (the driver is
    # deregistered) `opened` proves nothing: the refusal message is the proof that the header check, not an
    # open attempt, ended the call.
    assert REFUSAL[source] in res.error, res.error
    assert not [o for o in opened if not o.startswith(engine_run.PREFIX)], opened
    assert not gdal.ReadDirRecursive(engine_run.PREFIX)


def test_unreadable_tile_bytes_are_an_error_tile_and_leave_nothing():
    """Bytes no driver reads, and a PNG whose pixels are cut short (the translation fails), are error tiles."""
    why = engine_run.unavailable_reason()
    if why:
        pytest.skip(why)
    fn = MAN.functions["gbx_rst_slope"]
    vals = {"unit": "degrees", "xscale": None, "yscale": None}
    png = oracles._build("dem_png_bytes", "")["raster"]
    for data in (b"\x01\x02\x03\x04\x05", png[: len(png) // 2]):
        res = engine_run.run(fn, [data], vals)
        assert res.raster is None and res.error, res
    assert not engine_run._gdal().ReadDirRecursive(engine_run.PREFIX)


# --- Unity Catalog: the handler behind every UC row of the slice tables, on Python values (no Spark) ---------------
# The warehouse statements of the same rows are run by bench.probes.run_uc_slice; a function that has a Scala handler
# is answered by the same rows in KernelFacadesSmokeTest (the JAR, in the container).
_UC_TABLES = (
    "GRID_SCALAR",
    "GRID_ARRAY",
    "GRID_GENERATOR",
    "VECTOR_SCALAR",
    "RASTER_ACCESSOR",
    "RASTER_STAT",
    "SPEC_ANALYSIS",
    "RASTER_TILE_OP",
    "SPEC_WARP",
    "SPEC_CALC",
    "SPEC_DEM",
    "RASTER_ARRAY_OP",
    "SPEC_SE",
    "RASTER_RASTERIZE",
    "RASTER_VECTORIZE",
    "RASTER_CONSTRUCTOR",
    "WEB_TILES",
    "RASTER_AGGREGATE",
    "VECTOR_GENERATOR",
    "CELL_AGGREGATE",
    "RASTER_TO_GRID",
    "RASTER_GENERATOR",
    "VECTOR_AGGREGATE",
    "RASTER_FILE_OP",
)


def _uc_fns(table):
    man = manifest.load()
    return sorted(
        {
            c.fn
            for c in oracles.TABLES[table]
            if "uc" in c.surfaces
            and "L4" in man.functions[c.fn].levels
            and "sql"
            not in man.functions[c.fn].levels[
                "L4"
            ]  # a SQL kernel is judged by run_sql_kernels
        }
    )


UC_ROWS = [
    pytest.param(t, fn, id=f"{fn}-L4")
    for t in _UC_TABLES
    if not _ONLY or t in _ONLY
    for fn in _uc_fns(t)
]


@pytest.mark.parametrize("table,sql_name", UC_ROWS)
def test_family_oracle_uc_handlers(tmp_path, table, sql_name):
    why = oracles.engine_missing(sql_name)
    if why:
        pytest.skip(f"{sql_name} runs the GDAL spec engine on UC: {why}")
    cases = [c for c in oracles.TABLES[table] if c.fn == sql_name]
    fn = manifest.load().functions[sql_name]
    run = (
        oracles.run_handlers_rows
        if "tvf_over" in fn.levels["L4"]
        else oracles.run_handlers
    )
    ran = run(cases, tmpdir=str(tmp_path))
    # a recipe row is a statement for the workspace (and the session runs it): no handler runs it
    assert ran and sum("uc" in c.surfaces and c.sql is None for c in cases) == len(ran)
    assert [m for _, m in ran if m] == []


SQL_KERNEL_ROWS = [
    pytest.param(t, fn, id=f"{fn}-L4-sql")
    for t in _UC_TABLES
    if not _ONLY or t in _ONLY
    for fn in sorted(
        {
            c.fn
            for c in oracles.TABLES[t]
            if "uc" in c.surfaces
            and "sql" in manifest.load().functions[c.fn].levels.get("L4", {})
        }
    )
]


@pytest.mark.parametrize("table,sql_name", SQL_KERNEL_ROWS)
def test_family_oracle_uc_sql_kernels(spark, tmp_path, table, sql_name):
    """The UC rows of a function whose UC form is a SQL kernel, on the local Spark: the kernel is created as a temporary
    function with the UC signature (the warehouse runs the same text in bench.probes.run_uc_slice).
    """
    if sql_name in product_stand_ins.WORKSPACE_ONLY:
        pytest.skip(
            f"{sql_name} {product_stand_ins.WORKSPACE_ONLY[sql_name]}: judged on the workspace"
        )
    cases = [c for c in oracles.TABLES[table] if c.fn == sql_name]
    ran = oracles.run_sql_kernels(spark, cases, tmpdir=str(tmp_path))
    assert ran and sum("uc" in c.surfaces for c in cases) == len(ran)
    assert [m for _, m in ran if m] == []


def test_every_uc_function_of_the_slice_has_its_uc_rows():
    """Each L4 function of the grid and vector tables has UC rows: a value, a NULL, and (for a geometry argument) a
    refusal or SRID row; the refusal of a BINARY for a GEOMETRY and the SRID of the BNG cell geometry are named rows.
    """
    man = manifest.load()
    for t in _UC_TABLES:
        for name in _uc_fns(t) + [
            p.values[1] for p in SQL_KERNEL_ROWS if p.values[0] == t
        ]:
            rows = [c for c in oracles.TABLES[t] if c.fn == name and "uc" in c.surfaces]
            kinds = {c.kind for c in rows}
            # The platform refuses a catalog object that reads a FILE's bytes, so no UC row of such a function can run
            # to a value or a NULL: its rows judge that refusal (the canary), and the refusal is the row.
            file_refused = any(
                c.kind == "raises" and c.expect == FILE_ACCESS_REFUSED for c in rows
            )
            assert (
                "null" in kinds
                or any(c.kind in ("no_rows",) for c in rows)
                or file_refused
            ), name
            if any(
                p.uc == "GEOMETRY" for p in man.functions[name].params
            ) and name.split("_")[1] in ("bng", "h3", "quadbin", "custom"):
                assert "uc_refused" in kinds, name
    ids = {c.cid for c in oracles.TABLES["GRID_SCALAR"] if "uc" in c.surfaces}
    assert {"uc_wkb_into_geometry_refused", "uc_bng_aswkb_srid"} <= ids


# The bytes of gbx_bng_aswkb / gbx_bng_centroid for TQ3080 (little-endian EWKB, SRID 27700, the ring from the south-west
# corner): the UC Python handler here, the UC Scala handler in KernelFacadesSmokeTest, one expected hex.
TQ3080_ASWKB_HEX = (
    "0103000020346c0000010000000500000000000000a02c20410000000000f9054100000000703420410000000000f9054100"
    "00000070342041000000004018064100000000a02c2041000000004018064100000000a02c20410000000000f90541"
)
TQ3080_CENTROID_HEX = "0101000020346c0000000000008830204100000000a0080641"


def test_the_uc_python_handlers_write_the_bytes_the_uc_scala_handlers_write():
    from databricks.labs.gbx.uc import handlers

    assert handlers.bng_aswkb("TQ3080").hex() == TQ3080_ASWKB_HEX
    assert handlers.bng_centroid("TQ3080").hex() == TQ3080_CENTROID_HEX


SLICE = {
    "gbx_bng_pointascell", "gbx_bng_polyfill", "gbx_bng_aswkb", "gbx_bng_centroid", "gbx_bng_kring",
    "gbx_bng_geomkring", "gbx_bng_cellarea", "gbx_quadbin_pointascell", "gbx_quadbin_polyfill",
    "gbx_h3_geomkring", "gbx_st_explainvalidity", "gbx_st_legacyaswkb", "gbx_st_wrapx",
}  # fmt: skip
TVFS = {"gbx_bng_kringexplode", "gbx_bng_geomkringexplode", "gbx_h3_geomkringexplode"}


def test_the_uc_slice_probe_runs_every_slice_function_and_its_table_functions():
    """bench.probes.run_uc_slice (run on the warehouse and Serverless env 6 in Task 28) takes these rows."""
    from databricks.labs.gbx.bench import probes

    cases = probes.uc_slice_cases()
    assert SLICE | TVFS <= {c.fn for c in cases}
    # statements it would send: every scalar row once, with 3-level names
    sql = oracles.uc_sql([c for c in cases if c.fn in SLICE], "cat", "sch", "/tmp")
    assert len(sql) == len([c for c in cases if c.fn in SLICE])
    assert all("`cat`.`sch`.gbx_" in stmt for _, stmt in sql)
    refused = dict(sql)["uc_wkb_into_geometry_refused"]
    assert (
        "X'" in refused and "st_geomfromwkt" not in refused
    )  # a BINARY goes in as BINARY
    legacy = dict(sql)["leg_polygon_hole"]
    assert "named_struct('typeId', 5, 'srid', 0" in legacy and "st_asewkb(" in legacy


# --- The DataFrame helpers (`rasterx.helpers`): rows of the MVP_H table, which no manifest function owns -------------
_HELPERS = pytest.mark.skipif(
    bool(_ONLY) and "MVP_H" not in _ONLY, reason="GBX_ORACLE_TABLES leaves out MVP_H"
)


# One test item per row: each runs alone (its own DataFrame and query), so a test of all of them added up past the
# per-test cap on Serverless (2026-11-12). The id leads with the table, which the timings read the item's table from.
HELPER_ROWS = [
    pytest.param(c.cid, id=f"MVP_H-{c.cid}")
    for c in oracles.MVP_H
    if "session" in c.surfaces
]


def _helper_red(spark, tmp_path, cid):
    (case,) = [c for c in oracles.MVP_H if c.cid == cid]
    ran = oracles.run_helpers(spark, [case], tmpdir=str(tmp_path))
    assert [c.cid for c, _ in ran] == [cid]
    return [m for _, m in ran if m]


@_HELPERS
@pytest.mark.parametrize("cid", HELPER_ROWS)
def test_helpers_oracle_session(spark, tmp_path, cid):
    assert _helper_red(spark, tmp_path, cid) == []


@_HELPERS
@pytest.mark.parametrize("cid", HELPER_ROWS)
def test_helpers_oracle_connect(spark_connect_local, tmp_path, cid):
    """The same rows through a Spark Connect client: the helpers touch no JVM-only API."""
    assert _helper_red(spark_connect_local, tmp_path, cid) == []


@_HELPERS
def test_a_virtual_member_is_not_decoded_into_a_row(spark, tmp_path, monkeypatch):
    """A virtual member goes to the merge by reference, never decoded into a row: only the result is bounded by the cap
    for bytes in a row, and the error says what to do with a result that does not fit.
    """
    from databricks.labs.gbx.rasterx import helpers

    monkeypatch.setenv("GBX_STREAM_MAX_BYTES", "1000")  # the cap is read on the driver
    tile = oracles.resolve_arg(oracles.Build("tile_virtual"), str(tmp_path))
    df = spark.createDataFrame([("a", tile)], f"key string, tile {TILE_SQL}")
    with pytest.raises(Exception, match="cap for the bytes of one row"):
        helpers.merge_by_key(df, ["key"], method="fold").collect()


def _frame(spark, tmp_path, name):
    tiles = oracles.resolve_arg(oracles.Build(name), str(tmp_path))
    return spark.createDataFrame(
        [("a", t) for t in tiles], f"key string, tile {TILE_SQL}"
    )


@_HELPERS
def test_a_group_over_the_materialize_cap_is_merged_not_held(
    spark, tmp_path, monkeypatch
):
    """A key's members are not held: their encoded bytes (2.2 KB here) pass the cap for bytes in a row (1.5 KB), and the
    merge still runs, its result (0.8 KB) being what the cap bounds. The group had a cap of its own once.
    """
    from databricks.labs.gbx.rasterx import helpers

    monkeypatch.setenv("GBX_STREAM_MAX_BYTES", "1500")  # the cap is read on the driver
    for frame in ("quad_tiles", "quad_paths"):
        rows = helpers.merge_by_key(_frame(spark, tmp_path, frame), ["key"]).collect()
        assert len(rows) == 1 and 0 < len(rows[0]["raster"]) < 1500


@_HELPERS
def test_a_result_over_the_cap_is_refused_with_the_mosaic_route(
    spark, tmp_path, monkeypatch
):
    """The merged result (0.8 KB here) is bounded by the cap for bytes in a row (0.5 KB), for tiles with bytes and for
    paths, and the Fix names the files route: `merge_by_key` is bounded by the same cap.
    """
    from databricks.labs.gbx.rasterx import helpers

    monkeypatch.setenv("GBX_STREAM_MAX_BYTES", "500")
    for frame in ("quad_tiles", "quad_paths"):
        with pytest.raises(Exception, match=r"mint_vrt|cog_gbx writer") as err:
            helpers.merge_by_key(_frame(spark, tmp_path, frame), ["key"]).collect()
        assert "cap" in str(err.value)


@_HELPERS
def test_towers_to_crs_adds_the_counts_of_the_reprojected_viewshed(spark, tmp_path):
    """`to_crs` reprojects each tower's viewshed and counts it again: both counts are there and, on flat ground
    at the equator, within a few percent of the counts before the reprojection."""
    from databricks.labs.gbx.rasterx.helpers import rst_viewshed_towers

    manifest, towers, radius, height = (
        oracles.resolve_arg(oracles.Build("dsm_tiles_edge"), str(tmp_path)),
        (("t1", 100.0, 100.0),),
        80.0,
        20.0,
    )
    tiles = spark.createDataFrame(manifest, "tx int, ty int, path string")
    sites = spark.createDataFrame(
        list(towers), "tower_cellid string, x double, y double"
    )
    row = rst_viewshed_towers(
        sites,
        tiles,
        radius,
        height,
        x0=0.0,
        y0=0.0,
        tile_m=oracles.DSM_TILE_M,
        to_crs=4326,
    ).collect()[0]
    assert row["total_px_reproj"] > 0 and row["visible_px_reproj"] > 0
    assert row["visible_px_reproj"] <= row["total_px_reproj"]
    for after, before in (
        ("total_px_reproj", "total_px"),
        ("visible_px_reproj", "visible_px"),
    ):
        assert abs(row[after] - row[before]) <= 0.05 * row[before], (
            after,
            dict(row.asDict()),
        )


def test_each_raising_case_is_a_test_item_of_its_own():
    """A case that must raise runs as its own query; on Serverless each one after the first two of a test took 26-63 s
    (2026-11-12, gbx_rst_color_relief-L3engine-c1-python: only_nv 27.2, bad_line 27.3, unknown_name 27.3), so a test that
    held several passed the 120 s per-test cap. Each is now a test item of its own, and the form's item keeps the rest.
    """
    only = {"SPEC_DEM"}
    rows = {p.id: tuple(p.values) for p in _rows(only)}
    fn = manifest.load().functions["gbx_rst_color_relief"]
    base = "gbx_rst_color_relief-L3engine-c1-python"
    raising = [c.cid for c in _cases(fn, "python", only) if _own_item(c)]
    assert len(raising) >= 3, raising
    assert rows[base] == ("gbx_rst_color_relief", "L3", "engine-c1", "python", "")
    for cid in raising:
        assert rows[f"{base}-raises-{cid}"] == (*rows[base][:4], cid)
    for sql_name, level, variant, api, cid in rows.values():
        if level == "L3":
            mine = [
                c
                for c in _cases(manifest.load().functions[sql_name], api, only)
                if _own_item(c)
            ]
            assert cid == "" or cid in {c.cid for c in mine}, (sql_name, cid)
    # a case that runs under a lowered read cap stays with its form: the harness sets the cap around it
    assert not any(
        _own_item(c)
        for t in oracles.TABLES.values()
        for c in t
        if c.cid in oracles.READ_CAP_ROWS
    )
    # every helper case is an item of its own (each runs alone), its id led by its table for the timings
    assert [p.id for p in HELPER_ROWS] == [
        f"MVP_H-{c.cid}" for c in oracles.MVP_H if "session" in c.surfaces
    ]


def test_a_table_function_that_refuses_serverless_is_skipped_there_only(monkeypatch):
    """gbx_rst_merge_tvf and gbx_rst_bng_rasterize_tvf refuse Serverless by design; their rows ran there anyway and
    failed on the refusal (2026-11-12, tst-sls-b6: bng_rasterize_tvf bt_dup_max, bt_nan_beside_numbers, bt_empty).
    """
    fns = manifest.load().functions
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "client.6.0")
    for name in ("gbx_rst_merge_tvf", "gbx_rst_bng_rasterize_tvf"):
        assert "refuses Serverless by design" in _serverless_refusal(fns[name], "L3")
    assert (
        _serverless_refusal(fns["gbx_rst_retile"], "L3") == ""
    ), "a table function with no refusal runs on Serverless"
    assert _serverless_refusal(fns["gbx_rst_merge_agg"], "L3") == ""
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "19.0")
    assert (
        _serverless_refusal(fns["gbx_rst_merge_tvf"], "L3") == ""
    ), "a cluster runs it"
