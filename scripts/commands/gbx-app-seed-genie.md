# gbx:app:seed-genie

Seed the Genie Map app's Genie Space with its curated **instructions** and
**example SQL queries**.
The tracked source of truth is `examples/apps/genie_map/docs/GENIE-SPACE.md` (Paste blocks A and B).
The command writes them through the Genie spaces update API, so no manual UI pasting is needed. It uses the SDK
`WorkspaceClient` via `databricks.labs.gbx.genie.space`, and keeps the space's tables and version.

The DAB `genie_space` resource re-applies only the **table set**
(`genie_space.geniespace.json`) on every `gbx:app:deploy`, which **wipes** any
instructions/examples curated in the space. Run this command after each deploy
to restore them. It is idempotent (each instruction/example gets a
content-derived id, so re-runs converge and satisfy the API's sorted-by-id
requirement).

## Usage

```bash
bash scripts/commands/gbx-app-seed-genie.sh --profile <p> [OPTIONS]
```

## Prerequisites

The script needs `databricks-sdk` and the geobrix package (`databricks.labs.gbx`). The command picks the
interpreter the other workspace launchers use (`gbx_python_with_sdk`: the repo `.venv-pyrx` when it has the SDK,
else `uv run --with databricks-sdk` over it). To run the script by hand, use that venv with the SDK.
Or install the geobrix wheel and `databricks-sdk`. Without them, the script exits with a message saying so. After writing, it checks
that the text-instruction and example ids the space returns are exactly the ids it sent.

## Options

- `--profile <p>` — CLI profile of the workspace you deployed to (**required** unless `--dry-run`)
- `--app <name>` — app folder under `examples/apps` (default `genie_map`). It must have `docs/GENIE-SPACE.md`.
- `--target <t>` — bundle target to read the space from (default: the bundle's default target)
- `--space-id <id>` — Genie Space id (default: resolved from `databricks bundle summary`)
- `--warehouse <id>` — SQL warehouse id (default: resolved from `databricks bundle summary`)
- `--dry-run` — parse and print the payload that would be written (when applied, the merge keeps the space's tables and version); never writes. Alone it makes no workspace call. With `--profile` and `--space-id` it does one read-only GET and prints the text/example ids that would be added and removed.
- `--log <path>` — tee output to `test-logs/<path>`
- `--help`, `-h` — show help

By default the Genie Space id and warehouse come from `databricks bundle
summary` for the given profile. That is the space this bundle deployed to that
workspace, so the command follows your deploy target.

## Examples

```bash
# Re-seed after a deploy (resolves the space from the bundle)
bash scripts/commands/gbx-app-seed-genie.sh --profile <profile>

# Preview the payload (no workspace call, no profile needed)
bash scripts/commands/gbx-app-seed-genie.sh --dry-run

# Preview against the live space: one read-only GET, prints ids added/removed
bash scripts/commands/gbx-app-seed-genie.sh --profile <profile> --space-id <id> --dry-run
```
