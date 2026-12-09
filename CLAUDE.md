> This is the maintainer guide for changing this repo. To use GeoBrix, see the [docs site](https://databrickslabs.github.io/geobrix/) and the "Using GeoBrix" section of `AGENTS.md`.

# CLAUDE.md

Entry point for any Claude (or Cursor) session in this repo. User-global preferences live at
`~/.claude/CLAUDE.md`; this file adds geobrix-specific facts and translates those patterns into
what they mean *here*. **Deep, task-specific conventions are split into `.claude/rules/*.md`**
(path-scoped — they load automatically when you touch matching files); this file is the always-on
core. The index of those rules is at the bottom.

## Project

**GeoBrix** is a high-performance spatial processing library — a modern successor to [DBLabs Mosaic](https://databrickslabs.github.io/mosaic/), targeting Databricks Runtime (DBR 17.3, 18, or 19). Current version **0.6.1**. APIs may break to stabilize, and there are **no function aliases** — one canonical name per function. See `docs/docs/release-notes.mdx` for breaking changes.

Every function runs at the Python level from the env wheel (Python UDFs, some with a Rust kernel). The JAR (Scala/Spark) is a performance add-on that adds a JVM level where measured faster, on dedicated compute only. Vocabulary: a **surface** is what you call (SQL, the Python API, Unity Catalog SQL, Scala); a **level** is what runs it — SQL expression (L0), JVM (L1), Python (L3), Unity Catalog function (L4). *Lightweight* = the Python level and *heavyweight* = the JVM level are shorthand only, defined in `api/execution-tiers`, installation and performance.

Current branch: `streamline/0.6.0`, the 0.6.0 release branch, checked out in the main checkout (container `geobrix-dev`). `beta/0.6.0` is fully merged into it and takes no new work; `beta/0.5.2` = the v0.5.2 release line, kept for hotfixes only — 0.5.2 is the last 0.5.x. Repo: `databrickslabs/geobrix`. The user merges to `main` (docs deploy is main-only). A `branch/*` name is a red flag — confirm `streamline/*` or `beta/*`.

## Working patterns in this repo

Geobrix-specific translations of user-global preferences:

- **Survey before you design — this is a large, mature codebase.** Before designing or building ANY non-trivial capability (especially raster/vector memory, scale, or out-of-core work), FIRST survey what GeoBrix already provides, or you WILL reinvent a maintained mechanism and ship something worse. (1) Read the relevant **`docs/docs/**.mdx`** — they are the authoritative *architecture* reference (e.g. `serverless-and-memory`, `large-rasters`, `virtual-tiles`, `vrt-mosaic`); `grep -ril "<concept>" docs/docs/` finds them. (2) grep `python/geobrix/src` (and Scala) for the concept + existing functions; an `Explore` subagent ("how does GeoBrix already handle <X>?") is cheap. (3) Design only the **delta** — if a documented mechanism covers it (virtual tiles, `mint_vrt`, VRT mosaics, FILE-column tables, the connect-aware memory cap), USE it; if you believe you must build new, first state which existing mechanism is insufficient and why. Reading one function is NOT architecture-level understanding. Only then invoke brainstorming/writing-plans. See the memory `survey-codebase-before-designing`.
- **`gbx:*` commands are authoritative.** Canonical entry points for tests, coverage, docs, lint, Docker, data, CI, security. If a `gbx:*` command doesn't do what you need, **fix the command** — don't work around it with ad-hoc shell or extra inline logic. See `.claude/rules/gbx-commands.md`.
- **Orchestrator-master + per-task subagents** — Never run a `gbx:*` command inline if it touches the Docker container, Maven, or the doc-test suite. Dispatch a Task subagent with the full task text. Test suites take minutes; inline blocks the main session. **Orient every subagent** with the "Subagent orientation" section below.
- **Check Databricks auth BEFORE dispatching, not after a browser tab appears.** The main agent owns auth readiness. Run `bash ~/.claude/hooks/databricks-auth-status.sh PreDispatch </dev/null` (read-only, never opens a browser; the `</dev/null` matters — the hook drains stdin and otherwise can block forever) before each dispatch block, and confirm the profiles the work needs are `VALID`. Most geobrix work is local (Docker/Maven/pytest/docs/git) and needs **no** profile. Subagents must never fix auth; `databricks auth login` is hook-blocked and only the user can run it.
- **Skills first** — For adjacent work: `databricks-query` (SQL against the workspace), `databricks-workspace-files` (notebooks), `databricks-lakeview-dashboard`, `databricks-authentication`. The Field Engineering skills (`fevm`, `sage-context-catalog`) are unrelated to geobrix.
- **Runtime judge** — Has learned the common `gbx:*` scripts. New patterns pay a 10-20s warmup; learned patterns are instant. Don't disable.
- **QC judge** — Project config at `.claude/qc-judge/config.json`. Gates `git push`. When it blocks, read `~/.claude/qc-judge/reports/<latest>.md` and address findings — don't reflexively `QC_OVERRIDE=1` (and if you do, it must be *exported*, not an inline prefix). It runs binding-parity, doc-coverage, internals-leak (wave-number regex), python lint, secrets, and commit-message hygiene (subjects ≤72 chars + a WHY body).
- **gh account switch** — `gh auth switch --user mjohns-databricks` before **any** push, PR creation, PR comment, or `gh api` write to `databrickslabs/geobrix`. The default `mjohns_data` returns 403 for writes.
- **Progress feedback on long-running ops** — Scala suites, Maven builds, full doc tests, and coverage runs take 1-10+ min. Give a one-line progress update (tail the log) roughly every 30 seconds. Don't go silent for minutes.
- **Verify before reporting; hold pushes and batch.** Push on the user's go or at a clear stopping point, not per commit. Before pushing, `git status` for user hand-edits and commit them.

## Architecture

Three API packages, each with its own SQL prefix:

| Package | Scala root | Python | SQL prefix | Purpose |
|---|---|---|---|---|
| **RasterX** | `com.databricks.labs.gbx.rasterx` | `databricks.labs.gbx.rasterx` | `gbx_rst_*` | Raster ops (ported from Mosaic raster). Gap-filling — product has no built-in raster. |
| **GridX** | `com.databricks.labs.gbx.gridx.{bng,grid,h3}` | `databricks.labs.gbx.gridx.<grid>` (`bng`, `h3`, `quadbin`, `custom`) | `gbx_bng_*` | Discrete global grids, primarily BNG (ported — preserve baseline behavior). |
| **VectorX** | `com.databricks.labs.gbx.vectorx` | `databricks.labs.gbx.vectorx` | `gbx_st_*` | Augments product built-in ST functions: vector-tile (MVT) encoding, TIN surface modeling, and legacy-geometry migration. |

`databricks.labs.gbx.register(spark)` is the only registrar: it registers every SQL function (from the manifest, `python/geobrix/src/databricks/labs/gbx/manifest/functions.json`) and every data source. Python callers use the per-package modules (`databricks.labs.gbx.rasterx`, `gridx.<grid>`, `vectorx`, `pmtiles`). The JAR registers no SQL functions and no data sources; it is a performance tier (Scala packages under `com.databricks.labs.gbx`: `expressions`, `kernels`, `operations`, `util`, plus the three API packages and `pmtiles`).

**Readers** are all pure-Python DataSource V2 classes named `<format>_gbx` (no JAR; the Scala `gdal`/`ogr` readers were retired in 065bf3f12): raster `raster_gbx`, `gtiff_gbx`, `cog_gbx`, `netcdf_gbx`, `zarr_gbx`, `pmtiles_gbx`; vector `vector_gbx`, `shapefile_gbx`, `geojson_gbx`, `geojsonl_gbx`, `gpkg_gbx`, `file_gdb_gbx`; other `file_gbx`, `lidar_gbx`, `exif_gbx`. Named readers extend the generic ones (`raster_gbx`, `vector_gbx`) and preset driver options; the generic ones stay clean. Writers use the same `*_gbx` names (see `docs/docs/writers/overview.mdx`). Reader and writer registration is `databricks.labs.gbx.register(spark)` (or `manager.register_sources(spark, only=...)`), driven by the manifest's `datasources` rows with `impl: python`.

Scala 2.13.16, Spark 4.0.0, Java 17. Python 3.12+. A **single wheel + single JAR** runs on DBR 17.3/18/19.

## Development environment

All Maven/test/doc/coverage work runs inside the **`geobrix-dev` Docker container** (project root at `/root/geobrix`, `sample-data/Volumes` at `/Volumes`, persistent Maven repo at `scripts/docker/m2/`, `MAVEN_OPTS=-Xmx4G -XX:+UseG1GC`).

- **`gbx:docker:start` is the canonical (re)create path** — it runs `start_docker.sh` *and then* `docker_maven_setup.sh`, which copies the `db-maven-proxy` settings into the container's Maven conf. Recreating by calling `start_docker.sh` directly skips that step, so the first build dies on plugin resolution (Maven Central blocked). If you recreate by hand, run `docker_maven_setup.sh` inside the container afterward.
- `start_docker.sh` resolves the bind mount from `git rev-parse --show-toplevel` and refuses to mount a `.claude/worktrees/*` path — those dangle the mount and make every `docker exec` fail with "current working directory is outside of container mount namespace root".
- Use `gbx:docker:start` / `gbx:docker:exec` rather than `docker run` directly.
- Default Maven profile is **`skipScoverage`** for fast compile/test (`mvn clean package -DskipTests`). Coverage commands explicitly trigger the `standard` profile.
- Corpus/doc tests skip unless the container was started with the sample-data mounts; heavy needs a built JAR.

## Commands (the `gbx:*` palette)

**103 `gbx:*` commands** in `scripts/commands/` (each a `.md` registration + a `.sh` implementation). They handle Docker setup, env vars, log paths (`--log filename` → `test-logs/filename`; relative → under `test-logs/`; absolute → as-is), and profile selection. **If a command fails, fix the command** — don't work around it (procedure in `.claude/rules/gbx-commands.md`).

- **Tests**: `gbx:test:scala`, `gbx:test:python`, `gbx:test:scala-docs`, `gbx:test:python-docs`, `gbx:test:sql-docs`, `gbx:test:docs`, `gbx:test:function-info` (the DESCRIBE contract row), `gbx:test:notebooks`, `gbx:test:mutation-gate` (Tier-0 mutation gate for a test fold)
  - Single Scala suite: `gbx:test:scala --suite 'com.databricks.labs.gbx.gridx.*'` or `--suites 'A,B'`
  - Single Python path: `gbx:test:python --path python/geobrix/test/rasterx/`
  - Cross-tier parity tests SKIP on plain `gbx:test:python` — re-run `--with-integration` after a JAR change.
- **Manifest**: `gbx:manifest:gen --write` / `--check` (generated surfaces vs the manifest; the check replaces the old binding-parity scripts). `GBX_ORACLE_TABLES=<tables>` selects family oracle tables on the host and in the container (`MVP_S`, `MVP_G`, `MVP_H` run in the same harness).
- **Coverage**: `gbx:coverage:scala-package <pkg>` (1–3 min), `gbx:coverage:gaps` (fast), `gbx:coverage:baseline` (~10 min). Full `gbx:coverage:scala` ~10 min — use `--parallel` or `--report-only`.
- **Docs**: `gbx:docs:dev` (hot reload, port 3000 — reserved for the user; agents use `--port 3001`), `gbx:docs:start` / `gbx:docs:stop`, `gbx:docs:function-info` (regenerate `function-info.json` — in Docker, or it leaks host paths).
- **Lint**: `gbx:lint:scalastyle` (matches CI — run before push), `gbx:lint:python` (isort/black/flake8; `--fix` on host). Pre-push includes `gbx:lint:python --check`, not just scalastyle.
- **Data**: `gbx:data:download --bundle {essential|complete}`, `gbx:data:generate-minimal-bundle`, `gbx:data:stage-wheel`, `gbx:data:stage-jar`, `gbx:data:stage-sample --profile <name>` (one bundle dataset dir to a Volume; default the Zarr ERA5-like cube — generate it first with `gbx:data:generate-minimal-bundle --zarr-only`)
- **CI**: `gbx:ci:push`, `gbx:ci:status`, `gbx:ci:watch`, `gbx:ci:logs`, `gbx:ci:docs`. Dev-branch CI is **not a gate** — batch and push; don't chase red→green on it.
- **Docker**: `gbx:docker:start`, `gbx:docker:exec "<cmd>"`, `gbx:docker:attach`
- **DCS image**: `gbx:dcs:build` (local build + in-image checks, tags `<ver>-env6-<arm|x86>-rc`), `gbx:dcs:publish` (`--candidate` / `--release`; run by the release owner only — agents never push or log in)
- **Review / Security**: `gbx:review:round` (Isaac — scope it; a full branch-vs-main run silently exits 0/0 findings), `gbx:security:codeql`

## Subagent orientation (paste the relevant parts into every dispatch)

A subagent starts with no repo knowledge. Left un-oriented it rediscovers basics, works around a
`gbx:*` command, or — worst — reports a **repo invariant as a finding**. Hand it the slice; don't
say "go read CLAUDE.md." The deep conventions in `.claude/rules/*.md` load for a subagent when it
edits matching files, but paste the relevant rule into the dispatch when the work needs it up front.

**Facts that are NOT findings** (each has been reported as a "discovery"):

- **The JVM level (L1) needs a built, staged JAR.** `mvn ... -DskipTests` leaves `target/classes/` but **no `*.jar`** unless `package` ran. No JAR ⇒ JVM-level SQL registration can't work ⇒ mass `UNRESOLVED_ROUTINE`. That's a missing artifact, **not** a code defect — build/stage first.
- **The Python level (L3) needs no JAR.** `pyrx`/`pyvx`/`pygx` never require it; the env wheels carry the JAR only for the JVM (L1) level.
- **The JVM level opens no data paths.** JVM functions take tile bytes (opened in `/vsimem`); a virtual tile is refused by the JVM and routed to the Python level by the dispatch wrapper.
- **`databricks.labs.gbx.register(spark)` is the only registrar.** It registers each `gbx_*` name once, at the level the manifest's level table picks (the JVM level only where it is measured faster), and prints why it fell back. One geobrix JAR per cluster.
- **SQL binds positionally** — an extra wrapper argument is silently dropped, not errored.
- **Doc tests only run in Docker** (full env + sample data under `/Volumes`).
- **`.superpowers/` is gitignored** scratch — all internal planning. The public representation of decisions lives in `docs/docs/`.
- Non-EPSG / authority-less CRS may render as different-but-equivalent strings across levels. Parity means CRS-equivalence, not string equality.

**Standing instructions for any implementation subagent:**

1. Use `gbx:*` commands, never ad-hoc `docker`/`mvn`/`pytest`. If a command is broken, **fix the command** and say how it broke.
2. Run **only the affected suites**; a full run is the orchestrator's call.
3. Never run `databricks auth login` (hook-blocked) and never try to fix auth.
4. Don't commit unless explicitly told to.
5. **Verify before reporting.** Read the source behind every claim; mark findings CONFIRMED vs SUSPECTED and quote real source. Regex sweeps over Scala produce false positives — a fabricated parameter list is worse than no report.
6. If a precondition for a scoped check is missing (no JAR, no sample data, stale artifact), emit **one line** — `PRECONDITION MISSING: <what>; <check> not run` — and stop that check. Don't report the consequence as a defect.
7. Exclude build artifacts from every search: `docs/build-static-zip/`, `docs/tests/coverage-report/`, `docs/tests/.pytest_cache/`, `target/`, `scripts/docker/m2/`, `*.pyc`.

**Lead-agent responsibility (do NOT push onto the subagent):** decide the tier/JAR strategy *before* dispatching and state it in the prompt. Check `ls target/*.jar` yourself. Say explicitly which tiers to exercise, whether a staged JAR exists, and what to do if a precondition is absent. When heavy verification is wanted but no fresh JAR is staged, either (a) build+stage first, or (b) hand a JAR-free isolation path (register the pyrx UDF directly via `spark.udf.register`; do NOT call `rasterx.register()` — it loads the JAR). If neither is possible, tell the subagent heavy is out of scope.

## Databricks authentication

Work that touches a workspace (staging to a Volume, Serverless jobs, `databricks-query`) needs a valid profile. **Never auto-select one** — pass `--profile <name>` and let the user choose. Each Bash call is a separate shell, so `export DATABRICKS_CONFIG_PROFILE=…` on its own line does NOT carry forward; use `--profile` or chain with `&&`.

| Profile | Workspace | Use for |
|---|---|---|
| `oauth-fe` | `e2-demo-field-eng` | The usual one for geobrix — Volumes, jobs, warehouses |
| `logfood` | `adb-2548836972759138` (Azure) | Internal metrics/logfood queries |
| `oauth` | `fevm-serverless-stable-vqr02h` | FEVM serverless workspace |
| `genie-map-env` | `fevm-serverless-stable-genie-map` | Genie Map app workspace |
| `DEFAULT` | `e2-demo-field-eng` | PAT-based; prefer `oauth-fe` |

- The `oauth*` profiles use U2M OAuth: access tokens last ~1 h but the CLI refreshes silently, so an expired access token is normal and not by itself a reason to re-login. Repeated browser prompts mean the *refresh* token expired (`databricks auth login --host <url> --profile <name>` for that ONE profile), a `DATABRICKS_HOST`/`DATABRICKS_TOKEN` env var is shadowing the profile, or genuinely idle-aged creds.
- **Do not diagnose from `~/.databricks/token-cache.json`** — on macOS CLI v1.10+ tokens live in the keychain; that JSON is stale. Trust `databricks auth profiles` (the `Valid` column) and a real `databricks current-user me --profile <name>`.
- A `Valid NO` on a profile you aren't using is harmless — don't fix it preemptively. Don't auto-run CLI/SDK/MCP on OAuth profiles unless asked (fires browser tabs).
- For unattended/CI, use an OAuth **M2M service principal** (its own UC grants; secret in a manager, never in `~/.databrickscfg`). Don't use PATs.

## Session artifacts

All internal planning lives under the **gitignored `.superpowers/` tree** (this **overrides** the brainstorming/writing-plans skills' default `docs/superpowers/` location):

- **Design specs** → `.superpowers/specs/YYYY-MM-DD-<kebab-topic>-design.md`
- **Implementation plans** → `.superpowers/plans/YYYY-MM-DD-<kebab-topic>.md`
- **Everything else** (summaries, analyses, notes) → `.superpowers/prompts/<category>/YYYY-MM-DD-<kebab-topic>.md` (`features/`, `documentation/`, `refactoring/`, `testing/`, `bugfixes/`)
- **Scoping drafts / raw input** → `.superpowers/input/`. **SDD ledgers** → `.superpowers/sdd/<plan-basename>/`.

The project was originally driven through Cursor; that tree is retired. `.cursor/commands/` → **moved to `scripts/commands/`** (same path math via `$SCRIPT_DIR/../..`); `.cursor/rules|agents|skills` → **removed**, surviving content folded into this file and `.claude/rules/`. Old references to `.cursor/commands/...` are historical — substitute `scripts/commands/...`.

## Deep-dive rules (`.claude/rules/`)

Path-scoped — each loads automatically when you edit a matching file. Read the relevant one before doing that class of work; paste it into a subagent dispatch when the work needs it up front.

| Rule file | Loads when you touch | Covers |
|---|---|---|
| `functions-authoring.md` | Scala expressions, `functions.py`, `docs/docs/api/*.mdx`, `function-info.json` | A function = one manifest row + one oracle row; run `gbx:manifest:gen`. Cross-language naming, the signature change across surfaces, function-info/DESCRIBE generation, `usageArgs` style, param-name distinctions |
| `gdal-resources.md` | rasterx/ds Scala, `ds`/`pyrx` Python | GDAL/OGR `GDALManager` guards, resource release, materialize policy, pyrx Serverless constraints |
| `bng-resolution.md` | gridx Scala/Python | BNG resolution indices, `bng_pointascell` CRS, grid tessellation & geom-aware kring/kloop |
| `uc-volumes.md` | package Python, examples | UC Volume FUSE semantics, bare-path heavy reads, Serverless parallelism; source-file listing & path normalization via `ds/_listing` (readers, writers, functions, bench, `preparer.py`) |
| `crs-resolution.md` | `python/geobrix/src/databricks/labs/gbx/**`, `examples/**` | Canonical `resolve_crs`/`crs_to_canonical`/`authority_srid_of`; avoid bare `ProjCRS.from_*/CRS.from_*/parse_crs().to_wkt()` outside `crs.py` |
| `compression.md` | `python/geobrix/src/databricks/labs/gbx/**` | Canonical `creation_opts`/`predictor_for`; avoid bespoke GTiff profile dicts and duplicate helpers outside `compression.py` |
| `memory-budget.md` | `python/geobrix/src/databricks/labs/gbx/ds/**`, `python/geobrix/src/databricks/labs/gbx/pyrx/**` | Canonical `budget_for`/`materialize_decision`; avoid raw `/proc/meminfo`, `SPARK_*_MEMORY` env sniffing, hardcoded caps outside `budget.py`/`file_gbx.py`/`mvs.py` |
| `writer-scaffolding.md` | `python/geobrix/src/databricks/labs/gbx/ds/**` | Reuse `_publish_merged`/`_glob_merge_inputs`/`_safe_name`/`assert_write_schema` + `new_scratch_dir`/`remove_scratch_dir`; avoid `tempfile.mkdtemp` in writers |
| `docs-and-doctests.md` | `docs/**` | Doc-tests-as-source, user-facing voice (no wave numbers), MDX/sidebar/deploy gotchas |
| `notebooks-on-databricks.md` | `examples/**`, notebook runner commands | Staging on dogfood, `%pip` wheel-install incantations, canonical runners, viz |
| `gbx-commands.md` | `scripts/commands/**` | How to add or fix a `gbx:*` command |
| `cluster-work.md` | `bench/**`, the cluster launcher, `gbx-bench-*`, `gbx-test-notebooks*`, `gbx-uc-tests*`, `gbx-data-stage-*` | Any work on Databricks compute: fail fast, split and size parts, prepare inputs once, a DBR 19 pool only when a fixed cluster is needed (60-min idle), isolated staging + sha check, env6 first, isolated timing, an at-a-glance header per run, cleanup |
| `rust-assessment.md` | `python/geobrix/src/**`, `rust/**`, `.superpowers/specs/**`, `.superpowers/plans/**` | Standing: every design or hot path where Python touches rows gets a Rust assessment (rows touched, kernel vs boundary share, batch first, ratio + confidence, a register row tagged `RUST-REVISIT`); the bars (no firm 2x; track all) and the 0.6.0 priors |
