#!/bin/bash
# gbx:test:notebooks-serverless - Run Helios example notebooks on Databricks Serverless
#
# Imports local .ipynb files into the workspace (stripping %pip/%restart_python cells),
# submits each as a one-time Serverless notebook job via jobs.submit, polls to terminal,
# and stops on the first failure.
#
# Default run (no --notebook or --dir): runs all four Helios notebooks
# (examples/notebooks/helios/0*.ipynb) on the env6 wheel with --extras stac,vizx and
# --extra-deps rich and the overturemaps CLI.

# Edit-safe: bash reads a script as it runs, so an edit during a run shifts what it reads next and can start the
# launcher twice. The body is one block that bash parses whole first; it ends in exit and nothing follows it.
{
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

source "$SCRIPT_DIR/common.sh"
gbx_snapshot_exec "${BASH_SOURCE[0]}" "$@"   # run from a copy: an edit during the run cannot change it
# In the snapshot's run the code is the snapshot's, the state (venv, logs, notebooks) the source tree's.
SNAP_ROOT="$PROJECT_ROOT"
PROJECT_ROOT="${GBX_SOURCE_ROOT:-$PROJECT_ROOT}"

RUNNER_SCRIPT="$SNAP_ROOT/examples/tests/run_notebooks_serverless.py"

show_help() {
    show_banner "GeoBrix: Serverless Notebook Tests"
    echo -e "${CYAN}Usage:${NC}"
    echo -e "  ${GREEN}gbx:test:notebooks-serverless${NC} ${YELLOW}[options]${NC}"
    echo ""
    echo -e "${CYAN}Options:${NC}"
    echo -e "  ${GREEN}--notebook PATH${NC}       Local .ipynb to run (repeatable; or use --dir)."
    echo -e "  ${GREEN}--dir DIR${NC}             Directory of .ipynb files to run (all *.ipynb, sorted)."
    echo -e "  ${GREEN}--dep-notebook PATH${NC}   Local .ipynb to import but NOT submit (e.g. config_nb.ipynb"
    echo -e "                        referenced via %%run; repeatable)."
    echo -e "  ${GREEN}--dep-dir PATH${NC}        Local folder imported as workspace files at the same relative path as PATH has to the"
    echo -e "                        notebooks' directory (e.g. lakeflow/land, modules a notebook imports). Skips __pycache__,"
    echo -e "                        *.pyc, hidden files and tests folders. PATH must lie under the first --notebook's"
    echo -e "                        directory (repeatable)."
    echo -e "  ${GREEN}--param NAME=VALUE${NC}    Pass NAME=VALUE to each notebook task as the widget NAME (dbutils.widgets.get),"
    echo -e "                        for a notebook whose widget default derives other names in the same cell, where"
    echo -e "                        --set-var comes too late. The committed notebook keeps its defaults (repeatable)."
    echo -e "  ${GREEN}--set-var NAME=VALUE${NC}  Inject a Python assignment into the uploaded copy so a validation run"
    echo -e "                        forces compute the committed notebook skips (e.g. --set-var FORCE_REBUILD=True);"
    echo -e "                        the committed notebook keeps its defaults. It goes right after the last cell"
    echo -e "                        that assigns NAME (or the %%run cell, if later), but BEFORE the first cell that reads"
    echo -e "                        NAME = globals().get(\"NAME\", ...), because that cell takes an outside value and"
    echo -e "                        derives other names from it. Also applied to each --dep-notebook copy that"
    echo -e "                        assigns NAME, by the same rule. A name only read (not assigned) is injected"
    echo -e "                        after the %%run cell, with a warning. A name no notebook mentions fails"
    echo -e "                        before any upload. Repeatable."
    echo -e "  ${GREEN}--ws-dir WSPATH${NC}       Workspace folder to import notebooks into."
    echo -e "                        (default: /Users/<current-user>/jobs/geobrix/serverless-run/<launch id>, a new"
    echo -e "                        folder for each launch; launches that share a folder overwrite each other's"
    echo -e "                        same-named notebooks)"
    echo -e "  ${GREEN}--run-name LABEL${NC}      Label added to each job run's name (gbx-nb:<notebook> [LABEL]), to tell"
    echo -e "                        overlapping runs of one notebook apart in the Jobs UI."
    echo -e "  ${GREEN}--keep-notebooks${NC}      Do not record the imports for gbx:workspace:sweep. By default each stays 60 min"
    echo -e "                        after its run ends (24 h after a failure), then the sweep removes it."
    echo -e "  ${GREEN}--extras CSV${NC}          Geobrix extras whose deps to install (default: stac,vizx). With an"
    echo -e "                        env wheel, that wheel's extras (envs/env<N>/extra-*.txt); no light_*."
    echo -e "  ${GREEN}--extra-deps CSV${NC}      Additional pip requirements (comma-separated; a specifier keeps"
    echo -e "                        its own commas, e.g. 'rich,overturemaps>=2,<3')."
    echo -e "  ${GREEN}--wheel VOLPATH${NC}       Volume path to the geobrix wheel (default: the versioned staged env wheel,"
    echo -e "                        /Volumes/geospatial_docs/geobrix/sample-data/geobrix/<version>/env<N>/geobrix-<version>+env<N>-py3-none-any.whl:"
    echo -e "                        env6 for --env-version 6 and DBR 19, env5 for --env-version 5 and DBR 17.3/18)."
    echo -e "                        An env wheel (+env5 / +env6) must match --env-version."
    echo -e "  ${GREEN}--no-wheel${NC}            Install no geobrix wheel and no --extras, only --extra-deps: for a probe"
    echo -e "                        notebook that uses plain pyspark. Exclusive with --wheel."
    echo -e "  ${GREEN}--no-wheel-guard${NC}      Do not add the wheel guard. By default every notebook gets a guard cell after its install that FAILS the"
    echo -e "                        run when the driver or a Python worker imports another geobrix build than the staged wheel (the"
    echo -e "                        notebook's own %pip Volume wheel, else --wheel; a GitHub release URL there names no wheel, so --wheel),"
    echo -e "                        and on a classic cluster a forced install"
    echo -e "                        (--force-reinstall --no-deps, geobrix only) goes before each geobrix %pip line, so a same-version"
    echo -e "                        cluster library cannot stand in for the staged wheel. On an existing cluster with no --wheel and no"
    echo -e "                        geobrix %pip cell the guard only reports what is imported."
    echo -e "  ${GREEN}--env-version VER${NC}     Serverless environment version (default: 6)."
    echo -e "  ${GREEN}--hardware-accelerator VALUE${NC} Serverless GPU AI Runtime accelerator"
    echo -e "                        (e.g. GPU_1xA10, GPU_1xH100). Omit for CPU Serverless"
    echo -e "                        (default). Pair with a GPU wheel extra via --extras."
    echo -e "  ${GREEN}--warehouse-id ID${NC}     Run each SQL notebook on the SQL warehouse ID: no environment spec, no wheel, no guard."
    echo -e "                        A SQL notebook reads its parameters from --param. Refused with every cluster, wheel, dependency and environment option (see the .md)."
    echo -e "  ${GREEN}--existing-cluster-id ID${NC} Run on a warm classic cluster (%%pip cells kept)."
    echo -e "  ${GREEN}--pool NAME${NC}           Run on an idle cluster leased from the pool NAME (gbx:bench:pool); --jar is made its jar. --pool-volume VOLROOT sets the lease Volume."
    echo -e "  ${GREEN}--new-cluster [VER]${NC}   Run on a classic job cluster made for each run and"
    echo -e "                        terminated when it ends (%%pip cells kept; prints its id)."
    echo -e "  ${GREEN}--jar VOLPATH${NC}         --new-cluster library: the JAR, for heavyweight notebooks (also the --jar-task JAR)."
    echo -e "  ${GREEN}--access-mode MODE${NC}    --new-cluster access: dedicated (default) or standard."
    echo -e "  ${GREEN}--spark-version VER${NC}   --new-cluster runtime (default: 19.x-scala2.13)."
    echo -e "  ${GREEN}--node-type TYPE${NC}      --new-cluster node type (default: m5d.xlarge)."
    echo -e "  ${GREEN}--num-workers N${NC}       --new-cluster workers (default: 1)."
    echo -e "  ${GREEN}--profile PROFILE${NC}     Databricks config profile (required; DATABRICKS_CONFIG_PROFILE counts as given)."
    echo -e "  ${GREEN}--poll-secs N${NC}         Polling interval in seconds (default: 20)."
    echo -e "  ${GREEN}--timeout-min N${NC}       Time limit of each run in minutes (default: 60); the Jobs service ends a run that"
    echo -e "                        outlives it. The launcher runs from a snapshot of its files and notebooks."
    echo -e "  ${GREEN}--no-pip-deps${NC}         Do NOT add the requirements of a notebook's own %%pip lines (GeoBrix excluded) to the"
    echo -e "                        environment. By default the stripped %%pip cell's packages still install."
    echo -e "  ${GREEN}--no-strip-pip${NC}        Do NOT strip %%pip/%%restart_python cells."
    echo -e "  ${GREEN}--jar-task MAIN${NC}       Run ONE Serverless JAR task with this main class instead of notebooks"
    echo -e "                        (with --jar VOLPATH, the JAR, and --jar-args CSV, its parameters;"
    echo -e "                        --env-version 4 or later)."
    echo -e "  ${GREEN}--python-task PY${NC}      Run ONE spark_python_task (a local .py file) on a new job cluster instead of"
    echo -e "                        notebooks (needs --new-cluster; --python-args CSV are its parameters). The cluster"
    echo -e "                        installs --wheel, --jar and each --extra-jar VOLPATH as libraries."
    echo -e "  ${GREEN}--harvest-outputs${NC}     After each SUCCESS, write THIS run's outputs into the local .ipynb: every covered"
    echo -e "                        code cell gets exactly its outputs or none; the install cell one line (version, build,"
    echo -e "                        wheel sha256, runtime); metadata.geobrix_run the provenance; a %%run cell what its"
    echo -e "                        notebook printed. An unconvertible output writes nothing; a failed harvest exits 1."
    echo -e "  ${GREEN}--harvest-run-id ID${NC}   Harvest an earlier run of the ONE --notebook instead of running it."
    echo -e "  ${GREEN}--cells A:B${NC}           Run cells A to B only (from 1, all cells counted, both included; repeat for"
    echo -e "                        more pieces, each its own run). The setup cells before A run too; a piece that"
    echo -e "                        needs a skipped cell's name is refused. Harvest writes only the piece's cells."
    echo -e "  ${GREEN}--prelude LIST${NC}        With --cells: more cells to run before each piece (e.g. 5 or 5,8:9)."
    echo -e "  ${GREEN}--log <path>${NC}          Write output to log (filename → test-logs/<name>)."
    echo -e "  ${GREEN}--help${NC}                This help."
    echo ""
    echo -e "${CYAN}Environment:${NC}"
    echo -e "  ${YELLOW}GBX_PYRX_VENV=<dir>${NC}  Run the launcher on this venv instead of .venv-pyrx (Python 3.11+;"
    echo -e "                      databricks-sdk is added on top when the venv lacks it)"
    echo ""
    echo -e "${CYAN}Default behavior (no --notebook or --dir):${NC}"
    echo -e "  Runs all four Helios notebooks (examples/notebooks/helios/0*.ipynb) on the env6 wheel"
    echo -e "  with extras=stac,vizx and --extra-deps rich,overturemaps (the Overture CLI fast path)."
    echo ""
    echo -e "${CYAN}Examples:${NC}"
    echo -e "  ${YELLOW}bash scripts/commands/gbx-test-notebooks-serverless.sh --profile oauth-fe${NC}"
    echo -e "  ${YELLOW}bash scripts/commands/gbx-test-notebooks-serverless.sh --profile oauth-fe --log helios.log${NC}"
    echo -e "  ${YELLOW}bash scripts/commands/gbx-test-notebooks-serverless.sh --profile oauth-fe \\${NC}"
    echo -e "    ${YELLOW}--notebook 'examples/notebooks/helios/01. Vector Engine (MVT).ipynb' \\${NC}"
    echo -e "    ${YELLOW}--extras vizx${NC}"
    echo -e "  ${YELLOW}bash scripts/commands/gbx-test-notebooks-serverless.sh --profile oauth-fe \\${NC}"
    echo -e "    ${YELLOW}--notebook examples/notebooks/orthomosaic/03_segment.ipynb \\${NC}"
    echo -e "    ${YELLOW}--wheel /Volumes/geospatial_docs/geobrix/sample-data/geobrix/0.6.0/env6/geobrix-0.6.0+env6-py3-none-any.whl \\${NC}"
    echo -e "    ${YELLOW}--env-version 6 --extras vizx --hardware-accelerator GPU_1xA10 \\${NC}"
    echo -e "    ${YELLOW}--extra-deps 'torch==2.9.0,torchvision==0.24.0,segment-geospatial,opencv-python-headless==4.11.0.86'${NC}"
    echo -e "  ${YELLOW}bash scripts/commands/gbx-test-notebooks-serverless.sh --profile oauth-fe \\${NC}"
    echo -e "    ${YELLOW}--notebook examples/notebooks/raster-genie/02_statewide_standard.ipynb \\${NC}"
    echo -e "    ${YELLOW}--dep-notebook examples/notebooks/raster-genie/config_nb.ipynb \\${NC}"
    echo -e "    ${YELLOW}--dep-dir examples/notebooks/raster-genie/lakeflow/land${NC}"
    echo -e "  ${YELLOW}bash scripts/commands/gbx-test-notebooks-serverless.sh --profile oauth-fe --harvest-outputs \\${NC}"
    echo -e "    ${YELLOW}--notebook 'examples/notebooks/eo-series/03. Gridded EO Data.ipynb' --cells 1:20 --cells 21:${NC}"
    echo ""
}

# ---------------------------------------------------------------------------
# Parse args: consume --help and --log here; forward everything else.
# ---------------------------------------------------------------------------
LOG_PATH=""
RUNNER_ARGS=()
HAS_NOTEBOOK_OR_DIR=false

while [[ $# -gt 0 ]]; do
    case $1 in
        --help|-h)
            show_help
            exit 0
            ;;
        --log)
            LOG_PATH=$(resolve_log_path "$2")
            shift 2
            ;;
        --notebook|--dir|--jar-task|--python-task)
            HAS_NOTEBOOK_OR_DIR=true
            RUNNER_ARGS+=("$1" "$2")
            shift 2
            ;;
        --hardware-accelerator)
            RUNNER_ARGS+=("$1" "$2")
            shift 2
            ;;
        --harvest-outputs)
            RUNNER_ARGS+=("$1")
            shift
            ;;
        *)
            RUNNER_ARGS+=("$1")
            shift
            ;;
    esac
done

# ---------------------------------------------------------------------------
# If no --notebook or --dir supplied, default to the four Helios notebooks.
# ---------------------------------------------------------------------------
if [[ "$HAS_NOTEBOOK_OR_DIR" == false ]]; then
    HELIOS_DIR="$PROJECT_ROOT/examples/notebooks/helios"
    for nb in "$HELIOS_DIR"/0*.ipynb; do
        RUNNER_ARGS+=("--notebook" "$nb")
    done
    RUNNER_ARGS+=("--extra-deps" "rich,overturemaps>=2,<3")
fi

# ---------------------------------------------------------------------------
# Banner + log setup (no check_docker — this hits Databricks, not Docker).
# ---------------------------------------------------------------------------
show_banner "GeoBrix: Serverless Notebook Tests"
setup_log_file "$LOG_PATH"

# The runner needs databricks-sdk and Python >= 3.11 (tomllib): see gbx_python_with_sdk in common.sh.
# Chosen here, after --help, so help works on a machine with no SDK.
gbx_python_with_sdk || exit 1
PYTHON_CMD=("${GBX_SDK_PYTHON[@]}")

echo -e "${CYAN}Runner : ${YELLOW}$RUNNER_SCRIPT${NC}"
echo -e "${CYAN}Python : ${YELLOW}${PYTHON_CMD[*]}${NC}"
echo ""

# ---------------------------------------------------------------------------
# Execute
# ---------------------------------------------------------------------------
"${PYTHON_CMD[@]}" "$RUNNER_SCRIPT" "${RUNNER_ARGS[@]}"
EXIT_CODE=$?

echo ""
show_separator
if [ $EXIT_CODE -eq 0 ]; then
    echo -e "${GREEN}All Serverless notebook runs succeeded.${NC}"
else
    echo -e "${RED}Serverless notebook run failed (exit code: $EXIT_CODE).${NC}"
fi
show_separator

exit $EXIT_CODE
exit $?
}
