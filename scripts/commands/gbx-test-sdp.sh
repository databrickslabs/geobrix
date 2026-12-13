#!/bin/bash
# gbx:test:sdp - Validate, deploy and run a Lakeflow SDP example bundle, then check the tables its pipeline published
# Edit-safe: bash reads a script as it runs, so an edit during a run shifts what it reads next and can start the
# launcher twice. The body is one block that bash parses whole first; it ends in exit and nothing follows it.
{
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

source "$SCRIPT_DIR/common.sh"

show_help() {
    show_banner "GeoBrix: Lakeflow SDP bundle run"
    cat <<'HELP'
Validate, plan, deploy and run a Lakeflow SDP example bundle with the staged GeoBrix wheel, then check
that every table its pipeline owns exists and holds rows. It deletes and drops nothing: a plan that
deletes or recreates a resource stops the command, and a failure that needs a DROP prints one
"DROP NEEDED:" line.

Usage: bash scripts/commands/gbx-test-sdp.sh --bundle <name|dir> --profile <name> [options]

Options:
  --bundle <name|dir>    vapor_eyes_lf, wireless_coverage_lf, h3_pixels_crop_yield_lf, raster_genie_lf, or a folder with a databricks.yml (required)
  --profile <name>       Databricks config profile (required; never chosen for you)
  --target <t>           Bundle target (default: the bundle's default target)
  --wheel <volpath>      The env wheel passed as --var gbx_wheel (default: the versioned staged env6
                         wheel, sample-data/geobrix/<version>/env6/); it must match the job environments
  --var NAME=VALUE       A bundle variable, e.g. full_aoi=false (repeatable); a value may hold commas
  --job <key>            The job to run (default: the bundle's only job)
  --only <tasks>         Comma list of the job's task keys to run (e.g. land,pipeline)
  --pipeline-only        Start one update of the bundle's pipeline instead of the job
  --pipeline <key>       With --pipeline-only: the pipeline to update, for a bundle with more than one
  --full-refresh         Run the pipeline as a full refresh
  --validate-only        Validate and plan; deploy and run nothing
  --no-run               Validate, plan and deploy; run nothing
  --no-deploy            Run the job as it is deployed now: no validate, plan or deploy, so a deploy from
                         another tree that shares the bundle stays live (the bundle check still guards the start)
  --warehouse-id ID      SQL warehouse for the row counts (default: GBX_UC_GATE_WAREHOUSE_ID__<profile>,
                         then GBX_UC_GATE_WAREHOUSE_ID, then GBX_UC_WAREHOUSE_ID in
                         examples/tests/databricks_cluster_config.env)
  --no-table-check       Skip the table check
  --allow-empty TABLE    A table that may be empty (repeatable)
  --timeout-min N        The run's limit in minutes (default 30); the run is cancelled after it
  --poll-secs N          Poll interval (default 30)
  --max-wait-min N       Wait this long for a busy job, then exit 1 without starting a run (default 10; 0 = do not wait)
  --log <path>           Write output to a log file (filename -> test-logs/<name>)
  --help, -h             Show this help

Before it starts the job it checks that the job is idle and that the deployed bundle is still the one it
deployed; if either fails it exits 1 and starts nothing.

Exit code: 0 when the run succeeded and every table holds rows, 1 on a failure, 2 for bad options.

Example:
  bash scripts/commands/gbx-test-sdp.sh --bundle wireless_coverage_lf --profile oauth-fe \
    --var full_aoi=false --timeout-min 20 --log wc-sdp.log
HELP
}

LOG_PATH=""
ARGS=()
while [[ $# -gt 0 ]]; do case $1 in
    --help|-h) show_help; exit 0 ;;
    --log) [[ $# -ge 2 ]] || { echo "Option --log needs a value" >&2; exit 2; }
        LOG_PATH=$(resolve_log_path "$2"); shift 2 ;;
    --warehouse-id) [[ $# -ge 2 ]] || { echo "Option --warehouse-id needs a value" >&2; exit 2; }
        ARGS+=("$1" "$2"); shift 2 ;;
    --bundle|--profile|--target|--wheel|--var|--job|--only|--pipeline|--allow-empty|--timeout-min|--poll-secs|--max-wait-min)
        [[ $# -ge 2 ]] || { echo "Option $1 needs a value" >&2; exit 2; }
        ARGS+=("$1" "$2"); shift 2 ;;
    --validate-only|--no-run|--no-deploy|--no-table-check) ARGS+=("$1"); shift ;;
    --pipeline-only|--full-refresh) ARGS+=("$1"); shift ;;
    *) echo "Unknown option: $1" >&2; echo "Use --help for usage" >&2; exit 2 ;;
esac; done

cd "$PROJECT_ROOT" || exit 1
show_banner "GeoBrix: Lakeflow SDP bundle run"
setup_log_file "$LOG_PATH"
# A detached worktree has no untracked config: the main checkout's is used (GBX_CLUSTER_CONFIG_ENV).
gbx_export_cluster_config
# Without --warehouse-id the runner reads the profile's warehouse from the cluster config
# (GBX_UC_GATE_WAREHOUSE_ID__<profile>, then GBX_UC_GATE_WAREHOUSE_ID, then GBX_UC_WAREHOUSE_ID).
# The runner needs databricks-sdk and Python >= 3.11: see gbx_python_with_sdk in common.sh.
gbx_python_with_sdk || exit 1
# Unbuffered: through the --log tee, a buffered Python prints its poll lines only when the run ends.
PYTHONUNBUFFERED=1 "${GBX_SDK_PYTHON[@]}" examples/tests/run_sdp_bundle.py "${ARGS[@]}"
exit $?
exit $?
}
