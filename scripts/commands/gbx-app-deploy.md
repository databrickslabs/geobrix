# Deploy an app

Build an app from `examples/apps` (default `genie_map`) (`pnpm build`) and deploy to Databricks Apps via the DAB bundle.

## Usage

```bash
bash scripts/commands/gbx-app-deploy.sh [OPTIONS]
```

## Options

- `--profile <p>` - Databricks CLI profile of the target workspace (required)
- `--app <name>` - App folder under `examples/apps` (default `genie_map`).
- `--target <t>` - Bundle target to deploy and run (for `strata`: `dev` rehearses and writes recordings, `run` is the talk). Without it the bundle's default target is used, as before.
- `--log <path>` - Tee output to a log file (filename → `test-logs/<name>`)
- `--help`, `-h` - Display help message

## Examples

```bash
# Build + deploy to the workspace of a profile
bash scripts/commands/gbx-app-deploy.sh --profile <profile>

# With a log
bash scripts/commands/gbx-app-deploy.sh --profile <profile> --log deploy.log

# Another app
bash scripts/commands/gbx-app-deploy.sh --app strata --profile <profile> --target run
```

## Notes

- Requires `examples/apps/<app>/databricks.env` (copy from `databricks.env.example` and fill it in).
- The env file is sourced into the shell so the build picks up the vars.
- Runs `pnpm install` automatically if `node_modules` is missing.
- Deploys the bundle at `examples/apps/<app>/databricks.yml` (app root), then runs the app. The bundle resource key is the folder name.
- Re-seeds the Genie Space only for an app that has `docs/GENIE-SPACE.md`.
