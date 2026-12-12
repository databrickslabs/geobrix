# gbx:app:setup

One-time, idempotent setup for the pieces of an app from `examples/apps` (default `genie_map`) that the DAB bundle
cannot declare. It grants the app's service principal access to the gold
catalog/schema and checks that the required Unity Catalog secrets exist.

Run **after** `gbx:app:deploy` has created the app.

## Usage

```bash
bash scripts/commands/gbx-app-setup.sh [OPTIONS]
```

## Options

- `--profile <p>` — CLI profile of the app's workspace (required)
- `--app <name>` — app folder under `examples/apps` (default `genie_map`). A name that is not a folder is read as `--name`.
- `--name <name>` — the deployed app name (default: the folder name, with `-` for `_`)
- `--warehouse <id>` — SQL warehouse id (default: `DATABRICKS_WAREHOUSE_ID` in `databricks.env`)
- `--catalog <c>` — gold catalog (default: `VITE_GOLD_CATALOG` in `databricks.env`)
- `--schema <s>` — gold schema (default: `VITE_GOLD_SCHEMA` in `databricks.env`, else `vapor_eyes_lf` for `genie_map` and the folder name for any other app)
- `--help` — show help and exit

## Example

```bash
bash scripts/commands/gbx-app-setup.sh --profile <profile>
```

## What it does / doesn't

Automates: the app-SP UC grants (`USE CATALOG` / `USE SCHEMA` / `SELECT`) and a
secret-existence check (`genie_map` only). Does **not** automate: creating the UC secret values,
the pipeline run, or the Genie-Space instructions/example SQL (written by
`gbx:app:seed-genie`, which `gbx:app:deploy` runs after each deploy). Full sequence in
`examples/apps/genie_map/docs/SETUP.md`.
