#!/bin/bash
# gbx:test:bundle-databricks - Push runner notebook to Databricks and run Essential bundle ON the cluster (default). Use --local to run on host.

# Edit-safe: bash reads a script as it runs, so an edit during a run shifts what it reads next and can start the
# launcher twice. The body is one block that bash parses whole first; it ends in exit and nothing follows it.
{
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

source "$SCRIPT_DIR/common.sh"

show_help() {
    show_banner "📦 GeoBrix: Test bundle on Databricks"
    echo -e "${CYAN}Usage:${NC}"
    echo -e "  ${GREEN}gbx:test:bundle-databricks${NC} ${YELLOW}[--local] [--no-wait] [--debug] [--help]${NC}"
    echo ""
    echo -e "${CYAN}Default (push and run on cluster):${NC}"
    echo -e "  Uploads the runner notebook (${YELLOW}GBX_BUNDLE_RUNNER_NOTEBOOK_PATH${NC}) and runs it as a one-off job on ${YELLOW}CLUSTER_ID${NC}."
    echo -e "  The bundle executes ${GREEN}on the cluster${NC}; Volume paths work without token/Volume API from your machine."
    echo ""
    echo -e "${CYAN}Options:${NC}"
    echo -e "  ${GREEN}--local${NC}    Run the bundle on this machine instead (requires token with UC volume access)."
    echo -e "  ${GREEN}--no-wait${NC}  Submit the job and exit without waiting (default: wait for completion)."
    echo -e "  ${GREEN}--debug${NC}    With --local: enable GBX_BUNDLE_DEBUG."
    echo ""
    echo -e "${CYAN}Config:${NC}"
    echo -e "  Copy ${YELLOW}examples/tests/databricks_cluster_config.example.env${NC} to ${YELLOW}examples/tests/databricks_cluster_config.env${NC}"
    echo -e "  Set: ${GREEN}DATABRICKS_CONFIG_PROFILE${NC} (preferred, e.g. oauth-fe), CLUSTER_ID, GBX_BUNDLE_VOLUME_*"
    echo -e "  ${YELLOW}DATABRICKS_HOST + DATABRICKS_TOKEN also work, but they are global and override${NC}"
    echo -e "  ${YELLOW}any --profile for every SDK/CLI call in the shell — prefer the profile.${NC}"
    echo -e "  Optional: GBX_BUNDLE_RUNNER_NOTEBOOK_PATH, GBX_BUNDLE_WHEEL_VOLUME_PATH"
    echo ""
}

MODE="cluster"
NO_WAIT=""
DEBUG=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --local)
            MODE="local"
            shift
            ;;
        --no-wait)
            NO_WAIT="--no-wait"
            shift
            ;;
        --debug)
            DEBUG=1
            shift
            ;;
        --help|-h)
            show_help
            exit 0
            ;;
        *)
            echo "Unknown option: $1" >&2
            show_help
            exit 1
            ;;
    esac
done

cd "$PROJECT_ROOT" || exit 1
# A detached worktree has no untracked config: the main checkout's is used (the launcher reads GBX_CLUSTER_CONFIG_ENV).
gbx_export_cluster_config

# Needs databricks-sdk and Python >= 3.11: see gbx_python_with_sdk in common.sh (bare `python`
# was whatever the shell had, often without the SDK). Chosen after --help so help works anywhere.
if [[ "$MODE" == "cluster" ]]; then
    gbx_python_with_sdk || exit 1
    "${GBX_SDK_PYTHON[@]}" examples/tests/push_and_run_bundle_on_cluster.py $NO_WAIT
    exit $?
fi

# --local runs the bundle under pytest: the SDK layer of a checkout without .venv-pyrx has none.
gbx_python_with_sdk pytest || exit 1

export GBX_NOTEBOOK_TESTS_ALLOW_HOST=1
[[ -n "$DEBUG" ]] && export GBX_BUNDLE_DEBUG=1
PYTEST_OPTS="-s -v"
[[ -n "$DEBUG" ]] && PYTEST_OPTS="-s -vv"
"${GBX_SDK_PYTHON[@]}" -m pytest examples/tests/test_bundle_on_databricks.py $PYTEST_OPTS
exit $?
exit $?
}
