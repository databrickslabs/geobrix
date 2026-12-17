# gbx:app:setup

One-time, idempotent setup for the pieces of an app from `examples/apps` (default `strata`) that the DAB bundle
cannot declare. It grants the app's service principal access to the gold
catalog/schema.

Run **after** `gbx:app:deploy` has created the app.

## Usage

```bash
bash scripts/commands/gbx-app-setup.sh [OPTIONS]
```

## Options

- `--profile <p>` — CLI profile of the app's workspace (required)
- `--app <name>` — app folder under `examples/apps` (default `strata`). A name that is not a folder is read as `--name`.
- `--name <name>` — the deployed app name (default: the folder name, with `-` for `_`)
- `--warehouse <id>` — SQL warehouse id (default: `DATABRICKS_WAREHOUSE_ID` in `databricks.env`)
- `--catalog <c>` — gold catalog (default: `VITE_GOLD_CATALOG` in `databricks.env`)
- `--schema <s>` — gold schema (default: `VITE_GOLD_SCHEMA` in `databricks.env`, else the folder name)
- `--help` — show help and exit

## Example

```bash
bash scripts/commands/gbx-app-setup.sh --profile <profile>
```

## What it does / doesn't

Automates: the app-SP UC grants (`USE CATALOG` / `USE SCHEMA` / `SELECT`). Does **not** automate creating
the pipeline run or any Unity Catalog secret.
