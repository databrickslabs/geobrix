# Clear an app's cache

Empties every cache the deployed app keeps on its server. It sends `POST /api/admin/cache/clear` with the profile's OAuth token and prints the JSON the app answers. The default app is `strata`.

## Usage

```bash
bash scripts/commands/gbx-app-clear-cache.sh --profile <name> [OPTIONS]
```

## Options

- `--profile <name>` - Databricks config profile of the app's workspace (required; never chosen for you).
- `--app <name>` - App folder under `examples/apps` (default `strata`).
- `--target <t>` - Bundle target the app was deployed with, `dev` or `run` (default: the bundle's default target).
- `--name <name>` - The deployed app name (default: the bundle's name for the target).
- `--log <path>` - Write output to a log file (filename goes to `test-logs/<name>`).
- `--help`, `-h` - Show the help.

## Examples

```bash
# Clear the Strata app on the workspace of a profile
bash scripts/commands/gbx-app-clear-cache.sh --app strata --profile <profile>

# Clear the app that the run target deployed
bash scripts/commands/gbx-app-clear-cache.sh --app strata --profile <profile> --target run
```

## How it works

- It reads the app name from `databricks bundle summary` for the target, and from `databricks.yml` when there is no summary.
- It reads the app URL from `databricks apps get <name>`.
- It reads a token from `databricks auth token`. It never signs in: a profile with no valid token fails.
- It prints each cache and the entries it dropped, then one line with the total.

## Limits

- It clears the server only. The Clear cache button in the app's header menu also clears the browser's copy.
- Exit 1 means the app refused, did not answer, or a cache failed. A redirect means the token was not accepted.
- A deployed app without the route answers 404. Deploy a build that has it with `gbx:app:deploy`.
- Its tests are `scripts/ci/test_gbx_app_clear_cache.py`.
