---
paths:
  - "src/main/scala/com/databricks/labs/gbx/**"
  - "python/geobrix/src/databricks/labs/gbx/**/functions.py"
  - "docs/docs/api/*.mdx"
  - "src/main/resources/com/databricks/labs/gbx/function-info.json"
  - "docs/scripts/*.py"
  - "docs/tests/python/api/*_functions_sql.py"
  - "python/geobrix/src/databricks/labs/gbx/manifest/**"
  - "scripts/manifest/**"
---

# Adding or changing a GeoBrix function

## The rule: one manifest row + one oracle row, then generate

A function is ONE row in `python/geobrix/src/databricks/labs/gbx/manifest/functions.json` (the source of
truth: SQL name, parameters with session and UC types, defaults, returns, levels, docs text, Python entry,
since) plus at least ONE row in its family's oracle table
(`python/geobrix/src/databricks/labs/gbx/bench/oracle_tables/<family>.py`). Then run
`bash scripts/commands/gbx-manifest-gen.sh --write`, which writes every other surface:

- the Python API entry in `databricks.labs.gbx.<module>.functions` (a thin call of the registered SQL name);
- the docs Signature/parameter block under the function's `### <name>` heading;
- the `function-info.json` entry (DESCRIBE metadata; L1 reads it; UC's COMMENT comes from the same row);
- the availability matrix row (`docs/docs/api/availability.mdx`);
- the doc-test example from the oracle row (`docs/tests/python/api/generated_examples.py`);
- the function-count badges.

`bash scripts/commands/gbx-manifest-gen.sh --check` is the gate (CI runs it in the light pytest job; QC runs
it before a push). Never edit a GENERATED region by hand. The Python manager is the only registrar: no Scala
code registers SQL, and no per-name Scala wrapper is added. Prose, hand-written examples and the page
structure stay hand-written.

SQL binds positionally, so an arity change is a manifest change, and a level whose implementation cannot
honour the signature is not selected (the manager says why). Per-surface names and signatures may differ:
Python-only keywords (the force-output trio) are declared in the row's `python` block.

A function or data source added in a release carries that release's `since`. A user-visible behaviour change of an
existing one adds a `changed` entry (`{"in": "<release>", "note": "<one sentence>"}`) and a release-notes line. Both stay
off `main` until the release PR bumps `__version__`: the `Release gate (main)` CI job (`scripts/ci/check_unreleased.py`)
refuses them. The docs show `since` from 0.6.1 on and each `changed` note; older rows are "0.6.0 or earlier".

## SQL kernels, stubs and shared deps (UC forms)

- A function that needs no Python gets a SQL body in the manifest: L4 `sql` (the text after `RETURN`) plus `sql_helpers`
  (private `gbx__<x>` SQL functions, called as `{q}gbx__<x>(...)` in a body). `gbx.uc.install` makes it a
  `LANGUAGE SQL DETERMINISTIC` function ahead of a Scala or Python handler. The row keeps its `handler` as the oracle twin.
- The session uses the same text as an L0 level (a temporary SQL function): put the body in `levels.L0.sql` and set
  L4 `sql` to `"L0"`. L0 is never a default: add the name to `manager/levels.py` `PREFERENCE` only after a measurement. A level that is a default of a `native` session only goes in `NATIVE_PREFERENCE`, and only after the native A/B measured it at least 1.2x faster than the Python level. A kernel default (L0) with a geometry input takes a GEOMETRY alone, so the docs list it as one that needs a convert first. A JVM-form default (L1) takes every geometry form: `jvm.install_l1` installs a builder under the SQL name (`L1Installer.installNative`), never a SQL function, because Spark refuses a SQL function inside `explode`. `native_default_gap` allows a kernel marked for native mode, or a JVM form a builder can wrap, and no array of geometries. The builder (`NativeForm`) binds an argument that is more than a column or a constant once with Catalyst's `With` when the template names it more than once, or when it is not deterministic: one evaluation per row, however many places read it (a copy would parse a geometry once per place, and common subexpression elimination does not reach the Python level's separate node). Spark inlines a `With` that sits inside a user's `coalesce`, `IF` or `CASE`, so there it reads per use again. A template must not name a parameter inside a lambda body: `L1Installer.installNative` refuses it at install, and a JAR with no `installNative` makes the row fall back to the Python level with a plain reason.
- A session L0 that calls the product's built-in `st_*` / `h3_*` functions takes a native GEOMETRY: give it `modes: ["native"]`.
  `levels.select` then skips it in a `wkb` session, a forced L0 there is refused with the reason, and the kernel is created with
  GEOMETRY parameters (and a GEOMETRY result where the row has a `geometry_srid`). Its UC row stays what it is (UC is native
  already; no L4 `sql`). A kernel that serves only some arguments routes the rest to the row's Python level with `{l3}` in the body:
  `CASE WHEN <served> THEN <built-in> ELSE {l3}(IF(<served>, NULL, geom), ...) END`. Spark runs a Python UDF of a CASE on every
  row, so the call gets NULL for the argument of a row the built-in serves. Keep the served test free of a lambda (a helper
  that reads a computed argument twice binds it in `transform(array(..))`, which neither the optimizer's constant folding nor
  a column-free literal CRS can fold) and of anything that needs a built-in OSS Spark 4.2 lacks where a local test can do
  without. The native leg of `test_family_cross_tier.py` runs such a row at the kernel in `native` mode against the Python level
  in `wkb` mode; the ones that call a built-in 4.2 lacks are `oracle_native.NATIVE_KERNEL_WORKSPACE_ONLY` and are judged in
  `docs/tests-dbr/` (`gbx:test:python-dbr`). The A/B forms are the `NK` set (`bench/levels_native.py`).
- A table function over a SQL kernel inlines the body (UC refuses a SQL function inside a generator). A body must not
  use a parameter name as a lambda variable or alias: inlining renames identifiers outside quotes.
- Inlining puts an argument a helper reads twice or more in once (`transform(array(arg), __gbx<n>_<p> -> body)[0]`),
  unless it is a column, a literal or a CAST of one. Copying it multiplied down helper chains (eastnorthasbng was 28x,
  80 KB, uncompilable, ~2 s a query on DBR 19); `test_no_sql_kernel_grows_by_copying_an_argument_when_inlined` holds
  every kernel to 4x its text. Such a helper body runs in a lambda: no Python UDF (a host stand-in) inside it.
- A session-only scalar gets a stub with an L4 spec holding only `stub` (the Fix sentence, without a `Fix:` prefix).
  The row has no UC level; `gbx.uc.install(..., stubs=True)` creates the raising function. Aggregates and generators get none.
- `_array`, `_partial` and `_finalize` names are scalars; a `_finalize` needs its `_partial`. The collision gate
  (`scripts/manifest/check_surfaces.py` `form_findings`) enforces this and the helper names.
- A UC form with another name or shape than its session row takes `twin()` rows (`bench/oracle_tables/_uc_tile.py`),
  not `share()`.
- A SQL body that may beat a Scala or Python handler but is not yet measured goes in `uc/candidates.py`, not on the row
  (a row with a `sql` key installs as a SQL function at once). The M2 probe builds its `sql` leg from it; move the body
  onto the row only after the numbers and the oracle rows agree, and delete the candidate.
- Run a SQL kernel's UC rows on the host with `oracles.run_sql_kernels(spark, cases)` (the kernel becomes a temporary
  function with the UC signature; `sources={name: (body, helpers)}` judges a candidate the same way). The host has no
  `h3_*` or `st_*`, so a body that calls one is judged on the workspace, not there. A statement a user writes (not one
  function call) is a recipe row: `_uc_tile.recipe(cid, fn, "SELECT ... AS out", kind, expect)`, `{q}` the schema qualifier.
- Spark refuses a call to a SQL function whose argument is a lambda variable, inside a lambda (`transform(.., i -> f(i))`).
  A kernel that builds arrays spells the helper's expression inline in the lambda (see the quadbin ring kernels), and
  calls a helper only on the function's own parameters. Spark also shifts a BIGINT by the count modulo 64: guard a shift
  of 64 or more, and cast a count to BIGINT before `shiftleft(.., 52)`. Write a refusal text's semicolon as `chr(59)`.
- Keep `;` out of a probe function's text (a candidate body, helper summary or message): the warehouse statement file
  splits on it.
- A body can call Python: L4 `private` lists `uc_private` routines, called as `{q}gbx__<name>(...)`. `install` creates
  them before the function. Use it only with a literal L4 `sql` (not `"L0"`). Spark refuses a Python call anywhere in a
  lambda body, so call one only at the top level or as a helper argument (see `gbx_rst_fromfile`).
- A catalog object may not read a FILE's contents unless the FILE is FILE MANAGED (Databricks SQL 2026.49:
  `FILE_ACCESS_IN_CATALOG_OBJECT`, raised when the function runs, never at `CREATE`). A new L4 body that casts a FILE
  to BINARY needs a canary row like `uc_fromfile_external_file_canary` in the oracle table. Session-scoped forms
  (a temporary function in a SQL script, a procedure, an ad hoc statement) are not catalog objects. Until a FILE
  MANAGED whole-file body exists, no UC object reads FILE contents: the ranged cast of `gbx_rst_fromfile` is refused
  for a managed FILE too.
- Known limits (documented, not fixed): `install` does not check that a form the caller forces is one the row can be
  (the DDL builder raises instead); a kernel rename of a parameter reaches a helper's body only through inlining, so a
  helper that spells the same name for another purpose is rewritten too; code that reads `functions.json` directly sees
  an L4 `stub` row as a UC function (use `manifest.load()`); and an unforced L0 that fails falls back to L3 only, not
  to L1. Parameter matching in a body is case-sensitive: spell it exactly as declared.

## A function that returns a geometry

A row whose result is a geometry (or holds one in a struct, an array or a table column) carries `geometry_srid`, the rule a
`geometry="native"` session uses to return `GEOMETRY(ANY)` with the right SRID (`_native_out.py`): `input` (the SRID of the
input, written by the kernel), `target` (the CRS the call asks for; a result with no integer SRID is refused with a Fix),
`fixed:<n>` (BNG cells 27700, quadbin 4326), `grid` or `arg:<param>` (the SRID the grid spec, struct, integer or geometry
argument carries), or `format` (`*_aswkb`, `*_aswkt`: the same in both modes). A struct, array or table result also lists
`geometry_fields`, the binary fields that hold the geometry. The kernel keeps writing EWKB (or plain WKB where it wrote that
before): write it with `_geom.write_ewkb`, never a local `_finish`. A raster kernel writes plain WKB in the raster's CRS in
`wkb` mode and stamps the raster's SRID (EWKB) only while `_native_out.stamping()` is true, which only a native adapter sets.
`gbx:manifest:gen --check` (`geometry_findings` in `scripts/manifest/check_surfaces.py`) fails a row whose result is or holds
BINARY and has neither a rule nor an entry in its `NOT_GEOMETRY_RESULT` with the reason.

Its oracle rows (and those of a function that takes a geometry) also run in the native leg of `test_family_cross_tier.py`
(`bench/oracle_native.py`; `gbx:test:pyrx --spatial-types --path python/geobrix/test/manager/test_family_cross_tier.py`, a
PySpark 4.2 venv from `gbx:venv:sync --spatial`; `GBX_ORACLE_TABLES=<TABLE>` picks tables; the CI shard `spatial types` runs it).
Each row runs in `wkb` mode and in `native` mode, and per row the native WKB bytes equal the `wkb` leg's and the SRID is the rule's.
A new geometry row needs no leg code. A refusal by design (a `target` CRS with no integer SRID) passes there as the refusal.

## Naming

- SQL keeps the `gbx_` prefix; the Python entry has the same name without it (`gbx_bng_eastnorthasbng` is
  `bng_eastnorthasbng`). One canonical name per function: there are no aliases.
- Use `_geom` not `_geometry` (`bng_geomkring`). Keep the `_agg` suffix for aggregators.
- Parameter names are snake_case, matching SQL (`geom`, `resolution`, `size_in_mb`). Bare cell-id parameters
  use the single token `cellid` (`cellid1`, `cellid2`), not `cell_id`; chip parameters stay `left_chip`,
  `right_chip`, `input_chip`. `out_srid`, `*_col` and chip versus `cellid` are deliberate distinctions:
  do not "normalize" them.
- An argument is optional exactly when the row gives it a default (`min_args` is the count of required ones);
  `DESCRIBE FUNCTION` shows `name(a, b, [c])` (brackets around the name only, the comma outside).
- Cross-tier arity: when the lightweight function takes more arguments than the heavyweight one, the heavyweight
  signature is an identical PREFIX and the extras trail AFTER (never interleaved).

## What the gate checks

`gbx-manifest-gen.sh --check` (`scripts/manifest/check_surfaces.py`) is the one gate for a function: each
surface a row names exists in its implementation, the session and UC forms agree, parameter names are the
row's on every surface, a row has `since` and an oracle row, and the docs tabs match the availability matrix.
A signature change is a manifest change: edit the row, then `--write`. To change what `DESCRIBE FUNCTION
EXTENDED` prints, edit the row (usage args, summary) or its oracle example, then run `gbx:docs:function-info`
(in Docker, so the file names no host path); never edit `function-info.json` by hand. The DESCRIBE contract row
(`gbx:test:function-info`) checks that every row with an L1 companion shows its usage args.

## Light tier vs heavy tier

- **DESCRIBE FUNCTION is heavy-only** — accepted asymmetry; one canonical heavy signature.
- **Light tier may exceed heavy**: if there's no heavy equivalent, document it and use common
  defaults; diverge only if costly. Light-Python tile functions carry force-output kwargs
  (`virtualize_dir`/`prefix`/`materialize`) absent from SQL + heavy.
- Justify a function by **user utility, not Mosaic parity** (Mosaic is the algorithm reference).
