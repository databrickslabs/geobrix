# Run a Lakeflow SDP example bundle

Validates, plans, deploys and runs a Lakeflow SDP example bundle with the staged GeoBrix wheel. Then it checks that every table its pipeline owns exists and holds rows. It deletes and drops nothing.

## Usage

```bash
bash scripts/commands/gbx-test-sdp.sh --bundle <name|dir> --profile <name> [OPTIONS]
```

## Options

- `--bundle <name|dir>` – `vapor_eyes_lf`, `wireless_coverage_lf`, `h3_pixels_crop_yield_lf`, `raster_genie_lf`, or a folder with a `databricks.yml` (required).
- `--profile <name>` – Databricks config profile (required; never chosen for you).
- `--target <t>` – Bundle target (default: the bundle's default target).
- `--wheel <volpath>` – The env wheel, passed as `--var gbx_wheel`. Default: the versioned staged env6 wheel, `sample-data/geobrix/<version>/env6/`. The bundles run the pipeline on the `PREVIEW` channel (DBR 19); for the `CURRENT` channel pass `--var pipeline_channel=CURRENT` and an env5 wheel (and set the job `environment_version` to 5).
- `--var NAME=VALUE` – A bundle variable, for example `full_aoi=false` (repeatable). A value may hold commas (`--var land_sources=dem,naip`): the command quotes the pair for the CLI, which reads `--var` as a CSV list.
- `--job <key>` – The job to run (default: the bundle's only job).
- `--only <tasks>` – Comma list of the job's task keys to run, for example `land,pipeline`.
- `--pipeline-only` – Start one update of the bundle's pipeline instead of the job.
- `--pipeline <key>` – With `--pipeline-only`: the bundle pipeline to update (and whose tables are checked), for a bundle with more than one, for example `strata_lf_telemetry`.
- `--full-refresh` – Run the pipeline as a full refresh.
- `--validate-only` – Validate and plan; deploy and run nothing.
- `--no-run` – Validate, plan and deploy; run nothing.
- `--no-deploy` – Run the job as it is deployed now, with no validate, plan or deploy. A deploy from another tree that shares the bundle stays live; the check that the deployed bundle did not change before the start still applies.
- `--warehouse-id ID` – SQL warehouse for the row counts. Default: the profile's key in `examples/tests/databricks_cluster_config.env` (`GBX_UC_GATE_WAREHOUSE_ID__<profile>`, then `GBX_UC_GATE_WAREHOUSE_ID`, then `GBX_UC_WAREHOUSE_ID`).
- `--no-table-check` – Skip the table check.
- `--allow-empty TABLE` – A table that may be empty (repeatable).
- `--timeout-min N` – The run's limit in minutes (default 30). The run is cancelled after it.
- `--poll-secs N` – Poll interval in seconds (default 30).
- `--max-wait-min N` – How long to wait for a busy job (default 10). After it the command exits 1 and starts no run. `0` looks once and does not wait.
- `--log <path>` – Write output to a log file (filename → `test-logs/<name>`).
- `--help`, `-h` – Show the help.

## Examples

```bash
# The wireless-coverage demo window, the whole job (land, pipeline, siting, validate)
bash scripts/commands/gbx-test-sdp.sh --bundle wireless_coverage_lf --profile oauth-fe \
  --var full_aoi=false --timeout-min 20 --log wc-sdp.log

# Only check that the vapor-eyes bundle validates and plans without a delete
bash scripts/commands/gbx-test-sdp.sh --bundle vapor_eyes_lf --profile oauth-fe --validate-only
```

## Steps

1. `databricks bundle validate` with `--var gbx_wheel=<wheel>` and every `--var`. The wheel's environment must match the bundle's job `environment_version` (both example bundles: 6).
2. `databricks bundle plan`. A plan that deletes or recreates a resource stops here, with one `DESTRUCTIVE PLAN:` line. Deleting a pipeline drops its tables.
3. The SQL warehouse is looked up. A deleted warehouse stops the command before the deploy.
4. `databricks bundle deploy` (no `--auto-approve`), then `bundle summary` for the job and pipeline ids.
5. The run guards, then the start:
   - The job must have no active run. If it is busy, the command waits up to `--max-wait-min`. After that it exits 1 with `gave up waiting for <job>: still busy after N min (active run <id>)`. It never calls `run_now` then.
   - The deployment is stamped after the deploy and checked again just before the start. If it moved, the command exits 1 with `the deployed bundle changed since this run was prepared` and starts nothing. See "Deployment stamp".
   - Then `run_now` of the job (one idempotency token), or one pipeline update with `--pipeline-only`.
   - It prints one line for the start: `started job run <id>: <url path>`. The path has no host and no query, so a log can be committed.
6. The poll prints a line on each change of the job tasks and the pipeline update.
   - An ERROR event of this update (a failed flow) cancels the run at once.
   - At `--timeout-min` the run is cancelled.
   - A pipeline whose update failed is stopped. Outside development mode, Lakeflow retries a failed update by itself.
7. The table check: each Unity Catalog table whose `pipeline_id` is the bundle's pipeline is counted with `SELECT count(*)`. An empty table fails, unless `--allow-empty` names it.

## Deployment stamp

- The stamp is the bundle's `deployment.json` in the workspace (`seq` and `timestamp`) plus a hash of each deployed job and pipeline definition.
- `seq` and `timestamp` move on every deploy by anyone, even of identical content.
- The job definition holds the wheel path and every task, so a changed wheel or task moves its hash. It still shows when the state file cannot be read.
- If `deployment.json` is missing or unreadable, the command prints one `note:` line and checks the definitions only. A missing state file never blocks a run.
- Another agent's redeploy between your deploy and the start therefore stops the run.

## Limits

- Edit-safe: the script body is one `{ ...; exit; }` block, so bash parses it all before it runs. Editing the file during a run cannot make a running copy read shifted lines and start the runner a second time.

- The command drops nothing. A failure that only a DROP fixes prints one `DROP NEEDED: DROP <kind> <table>` line for the orchestrator. Example: `wc_lidar_pts`, a materialized view in an older deployment, is a streaming table now.
- A bundle's own validation runs inside its job: wireless coverage has a `validate` task (`validate/validate_wc_lf.ipynb`). The vapor-eyes `tests/validate/*.sql` queries are not run; the table check covers existence and rows.
- The runner is `examples/tests/run_sdp_bundle.py`; its tests are `scripts/ci/test_gbx_test_sdp.py`.
