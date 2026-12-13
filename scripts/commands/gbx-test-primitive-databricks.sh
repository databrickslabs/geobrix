#!/bin/bash
# gbx:test:primitive-databricks - Push primitive Volume-test notebook to Databricks and run it on the cluster.

# Edit-safe: bash reads a script as it runs, so an edit during a run shifts what it reads next and can start the
# launcher twice. The body is one block that bash parses whole first; it ends in exit and nothing follows it.
{
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

source "$SCRIPT_DIR/common.sh"

show_help() {
    show_banner "GeoBrix: Primitive Volume tests on Databricks"
    echo "Usage: gbx:test:primitive-databricks [--no-wait] [--help]"
    echo "Uploads the primitive runner notebook and runs it on CLUSTER_ID."
    echo "Options: --no-wait  Submit and exit without waiting."
    echo "Config: examples/tests/databricks_cluster_config.env (CLUSTER_ID, GBX_BUNDLE_VOLUME_*, optional GBX_RUNNER_DIR, GBX_PRIMITIVE_RUNNER_NOTEBOOK)"
}

NO_WAIT=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --no-wait) NO_WAIT="--no-wait"; shift ;;
        --help|-h) show_help; exit 0 ;;
        *) echo "Unknown option: $1" >&2; show_help; exit 1 ;;
    esac
done

cd "$PROJECT_ROOT" || exit 1
# A detached worktree has no untracked config: the main checkout's is used (the launcher reads GBX_CLUSTER_CONFIG_ENV).
gbx_export_cluster_config
# Needs databricks-sdk and Python >= 3.11: see gbx_python_with_sdk in common.sh.
gbx_python_with_sdk || exit 1
"${GBX_SDK_PYTHON[@]}" examples/tests/push_and_run_primitive_on_cluster.py $NO_WAIT
exit $?
exit $?
}
