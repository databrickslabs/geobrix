---
paths:
  - "docs/docs/**"
  - "docs/tests/**"
  - "docs/scripts/**"
---

# Docs & doc-tests conventions

## Doc tests are the documentation source (single source of truth)

Tests ARE the documentation source, not validators of it. Docs import code from tests via webpack raw-loader.

- Code lives in `docs/tests/python/` and `docs/tests/scala/`.
- MDX imports via: `import code from '!!raw-loader!../../tests/python/module/file.py';` (from `docs/docs/<subdir>/`).
- Tests **must execute real code with real assertions** — not just check structure or compilation. Use real sample data from `/Volumes/main/geobrix_samples/geobrix-examples/{nyc,london}/`.
- Run doc tests in Docker via `gbx:test:*-docs` commands. Doc tests **only run in Docker** (need full env + sample data).
- Do not mock Spark, GeoBrix, or file I/O. Mock only external APIs / very expensive ops / flaky deps.
- Doc-test iteration: **run per-package with its own log, narrow to failing test node IDs, rerun only those until green** — don't retest passing packages.
- Package-source changes need the unit suite, not just doc-tests: a change to `.../{pyrx,pyvx,pygx}/functions.py` must be verified with `gbx:test:pyrx` (etc.) on the affected `python/geobrix/test/**` files.

## User-facing docs voice (no internal vocabulary)

Anything under `docs/docs/` is read by end users. Never leak internal release-planning vocabulary.

| ❌ Don't write | ✅ Write instead |
|---|---|
| "Composes with `gbx_pmtiles_agg` (Wave N)" | "Composes with `gbx_pmtiles_agg`" |
| "the Wave N aggregator" | "the aggregator" or `gbx_st_asmvt` |
| references to internal subagents or dispatch sequencing | reference behavior, not the process |

**Wave numbers** are legitimate only in: `.superpowers/prompts/features/*.md`, dispatch prompts, git commit messages, `.superpowers/input/` (all internal/gitignored).

Quick check before merging: `grep -rn -iE "wave [0-9]+|wave-[0-9]+" docs/docs/ 2>/dev/null` should print nothing. The QC judge enforces this via the `internals-leak` check.

## Concise, clear prose (STE-lite)

Docs stay in user narrative voice. Apply these writing rules from ASD-STE100 (Simplified
Technical English). They are the rules only, not its controlled dictionary.

- **Sentence length.** A procedure step has at most 20 words; a description has at most 25. Split
  longer sentences. A table cell or a code comment is not a sentence.
  The QC check `prose-sentence-length` warns on added sentences over 25 words.
- **One instruction per sentence.** Write procedures in the imperative: "Install the env wheel."
  Do not write "You will want to install".
- **Active voice.** Name who or what acts: "The reader skips the file", not "The file is skipped".
- **One topic per paragraph,** at most 6 sentences. Use a list for 3 or more parallel items.
- **Say the result first, then the reason.** Cut how it was found, review history and internal
  mechanics that do not change what the user does.
- **One term per concept.** Use the term list below; do not alternate synonyms for variety.
- **Keep every fact a user acts on:** a breaking change, a changed default, a new parameter, a
  refusal and its fix, a version pin. Concise means fewer words, not fewer facts.

Term list (start; extend it when you settle a term):

| Use | Not |
|---|---|
| surface (what you call: SQL, the Python API, Unity Catalog SQL, Scala) | tier, API (for "where you call it") |
| level (what runs it): SQL expression (L0), JVM (L1), Python (L3), Unity Catalog function (L4) | light tier, heavy tier, light-tier, bare "SQL" for L0 |
| lightweight = the Python level; heavyweight = the JVM level (needs the JAR). Shorthand only: define it in `api/execution-tiers`, installation and performance; elsewhere use the level name or link the shorthand to `/docs/api/execution-tiers#the-levels` | lightweight/heavyweight as a tier, an install or a reader kind |
| the JAR (a performance add-on that dedicated compute can load) | the heavyweight tier, the heavy install |
| env wheel (`+env5`, `+env6`) | runtime wheel, flavor wheel |
| tile (the GeoBrix struct) | chip, raster struct (except where the API name says "chip") |
| Volume (UC Volume) | volume, UC volume path |
| Serverless | serverless compute, SL |
| dedicated / standard (access mode) | single user, shared, USER_ISOLATION (except in a quoted setting) |

## Release notes layout

- `release-notes.mdx` is the **summary** page: the current-version banner (`gbx:versions:bump`
  edits its "Current version:" string) and, per release, three groups in this order: **New**,
  **Changes**, **Breaking** (omit an empty one). Short user-facing bullets that link to the detail.
- From 0.6.0 on, each release's **detail** is a sidebar category with no page of its own, holding
  `release-notes/<ver>/new.mdx`, `changes.mdx` (behavior a user notices, by `## Area {#anchor}`) and
  `breaking.mdx` (each item: what changed + what to do). 0.6.0 = `release-notes/0-6/`, 0.6.1 =
  `release-notes/0-6-1/`. The newest category is on top and expanded; older ones collapse.
  The summary holds 3-5 one-line highlights per group, each linking to its detail anchor.
  `release-notes-0-5-and-earlier.mdx` holds v0.5.2 and every earlier release.
- Lead with capabilities; the tone is matter-of-fact, not a list of what broke. No minutiae:
  implementation notes, bench ratios (the Performance page holds them), per-commit fixes.
- A new change goes on the page for its group. Add a summary bullet only for a key item.
- A new series gets its own `release-notes/<series>/` pages, wired into `sidebars.js`. The
  release-notes function check reads every page under `docs/docs/release-notes/`, and
  `scripts/commands/gbx-versions-bump.sh` excludes that tree.

## MDX gotchas

- **Bare angle-bracket types** in MDX PROSE (`STRUCT<…>`, `Array<…>`) are parsed as JSX and CRASH the build — backtick them.
- `onBrokenLinks=warn` LIES (build succeeds with broken links). Grep the build output for `broken links found`; use `--strict` to FAIL.
- **New `docs/docs/**.mdx` pages MUST be added to `sidebars.js` in the same stroke.**
- Reserve port 3000 for the user; agents use `--port 3001`. It's OK to stop `gbx:docs:dev` for a build, but ALWAYS restart it.
- Function-count badges (README) + `intro.mdx` counts are HARDCODED — refresh on function add/remove + release.
- Docs example guards (QC) check ASCII output tables + tab completeness; bindings are auto-derived.

## Docs deploy

Docs deploy is **main-only**. `npm ci` ECONNRESET usually = stray npm-proxy hosts in `package-lock.json`.
