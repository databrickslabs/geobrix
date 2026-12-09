# Agent instructions

This file has two parts. Read the first part if you want to use GeoBrix. Read the second part only if you are changing this repository.

## Using GeoBrix (you are not changing this repo)

The docs site is the source of truth: https://databrickslabs.github.io/geobrix/. It describes the latest release, which is the release on the `main` branch. A machine-readable index is at https://databrickslabs.github.io/geobrix/llms.txt, and a function index is at https://databrickslabs.github.io/geobrix/llms-full.txt.

### Versions

| Line | Status | Notes |
|---|---|---|
| 0.6.x | Current | One env wheel per runtime. `gbx.register(spark)` is the only registrar. |
| 0.5.2 | The last 0.5 release, hotfixes only | Read the [migration guide](https://databrickslabs.github.io/geobrix/docs/migration-0-6) to move to 0.6. |
| DBLabs Mosaic | Retired | The predecessor. Its last version targets DBR 13.3. See the [introduction](https://databrickslabs.github.io/geobrix/docs/intro#why-geobrix). |

Branches: `main` is the latest release. A `streamline/*` branch is the next release in development, and its features are not released. `beta/0.5.2` takes 0.5.x hotfixes only. See [Versions and names](https://databrickslabs.github.io/geobrix/docs/versions).

### Names

- GeoBrix SQL functions start with `gbx_`, for example `gbx_rst_clip`. Python names drop the prefix, as in `rasterx.functions.rst_clip`.
- Databricks built-in functions, such as `st_intersects` and `h3_longlatash3`, have no `gbx_` prefix. GeoBrix adds to them. Prefer the built-in when it fits.
- DBLabs Mosaic functions, such as `grid_tessellateexplode`, also have no prefix. Do not mix them with GeoBrix names.

### Where to look

- The function list: the [API pages](https://databrickslabs.github.io/geobrix/docs/api/overview) and the [availability matrix](https://databrickslabs.github.io/geobrix/docs/api/availability).
- Install: [Installation](https://databrickslabs.github.io/geobrix/docs/installation).
- Do not learn usage from tests, `.claude/`, `scripts/`, `CLAUDE.md`, `.superpowers/` or any branch other than `main`. They describe how to change the repo, and they can describe unreleased work.

### Check the installed version

```python
from databricks.labs import gbx

print(gbx.__version__)
```

## Changing this repo

This repository's agent conventions live in plain markdown. Any coding agent working here reads them first:

1. **`CLAUDE.md`** (repo root): the always-on project guide. It covers the architecture, the `gbx:*` command palette (`scripts/commands/`), the development container, the subagent orientation, and the facts that are not findings. Most of it is tool-neutral. Where it names Claude Code features (subagents, hooks, skills), apply the intent with your own tool.
2. **`.claude/rules/*.md`**: path-scoped rules. Before you touch matching files, read the rule that covers them: functions authoring, GDAL resources, CRS resolution, compression, memory budgets, writer scaffolding, UC Volumes, docs and doc tests, notebooks, and `gbx:*` commands.
3. **The current handoff** (internal, gitignored): `.superpowers/prompts/handoff/` in the main checkout. Start from the newest file there; it names the decision record, the ledgers, and the open questions.
4. **`RELEASING.md`**: the release checklist.

Standing basics:
- Use the `gbx:*` commands; if one is broken, fix the command.
- Run only the tests that exercise the code you changed.
- Never push, open a pull request, or publish without the maintainer's explicit go.
