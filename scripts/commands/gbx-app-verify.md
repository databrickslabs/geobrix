# Verify an app

Checks that an app from `examples/apps` (default `strata`) runs and answers. It waits until the app is RUNNING on ACTIVE compute, then sends one GET to its root with the profile's OAuth token. A 2xx answer passes.

## Usage

```bash
bash scripts/commands/gbx-app-verify.sh --profile <name> [OPTIONS]
```

## Options

- `--profile <name>` – Databricks config profile of the app's workspace (required; never chosen for you).
- `--app <name>` – App folder under `examples/apps` (default `strata`). A name that is not a folder is read as `--name`.
- `--name <name>` – The deployed app name (default: the bundle's).
- `--target <t>` – Bundle target for `--deploy` (default: the bundle's default target).
- `--deploy` – Run `gbx:app:deploy --app <app> --profile <name>` first: build, `bundle deploy`, run.
- `--local-checks` – Run `pnpm lint` and `pnpm test --run` in `examples/apps/<app>` first (host).
- `--path <path>` – The URL path to GET (default `/`).
- `--wait-min N` – How long to wait for RUNNING, in minutes (default 10).
- `--poll-secs N` – Poll interval in seconds (default 15).
- `--log <path>` – Write output to a log file (filename → `test-logs/<name>`).
- `--help`, `-h` – Show the help.

## Examples

```bash
# Lint, test, deploy, then check the app answers
bash scripts/commands/gbx-app-verify.sh --profile <profile> --local-checks --deploy --log app.log

# Check an app that is already deployed
bash scripts/commands/gbx-app-verify.sh --profile <profile>
```

## Limits

- CRASHED, a compute state of ERROR or STOPPED, or a FAILED active deployment fails at once.
- A redirect fails the check: it is the login page, so the token was not accepted.
- `strata` reads the tables of the Strata Lakeflow bundle. Run the bundle's `strata_lf_setup` job before it, so they hold rows.
- The runner is `examples/tests/verify_app.py`; its tests are `scripts/ci/test_gbx_app_verify.py`.
