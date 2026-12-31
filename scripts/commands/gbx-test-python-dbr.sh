#!/bin/bash

# ============================================================================
# GeoBrix: Python Databricks Runtime (DBR) Integration Tests
# ============================================================================
# 
# Runs Databricks-specific integration tests that require DBR SQL functions.
# These tests are ISOLATED from regular unit tests and excluded from coverage.
#
# Requirements:
# - Databricks Runtime environment (st_* SQL functions, spatial types)
# - GeoBrix JAR with all dependencies
# - Sample data mounted at /Volumes/
#
# Note: These tests are NOT run in CI/CD pipelines automatically.
# ============================================================================

set -e  # Exit on error

# Source common utilities
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/common.sh"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Default values
TEST_PATH=""
VERBOSE=false
LOG_FILE=""
MARKERS=""
CLUSTER_ID=""
PROFILE=""
TIMEOUT_MIN=60
NEW_CLUSTER=""
SERVERLESS=false
ENV_VERSION=6
WHEEL=""
JAR=""
SPARK_CONFS=()
EXTRAS=""
EXTRA_DEPS=""
RUN_ENV=()
WS_DIR=""
RUN_NAME=""
DRY_RUN=false

# ============================================================================
# Help Message
# ============================================================================

show_help() {
    cat << EOF
${BLUE}╔═══════════════════════════════════════════════════════╗${NC}
${BLUE}║${NC}  ${CYAN}📚 GeoBrix: Python DBR Integration Tests${NC}
${BLUE}╚═══════════════════════════════════════════════════════╝${NC}

${BOLD}USAGE:${NC}
    gbx:test:python-dbr [OPTIONS]

${BOLD}OPTIONS:${NC}
    --path PATH          Run specific test path (file or directory)
    --markers MARKERS    Run tests matching pytest markers
    --verbose, -v        Show verbose output
    --log FILE           Save output to log file
    --cluster-id ID      Run the tests on this running Databricks cluster (a DBR session) instead of the
                         local container. The cluster needs the geobrix wheel and JAR as libraries.
    --new-cluster [VER]  Run on a new classic job cluster of runtime VER (default 19.x-scala2.13), ended with
                         the run. Pass --wheel: the env5 wheel for DBR 17.3 / 18, the env6 wheel for DBR 19.
    --serverless         Run on Serverless (environment --env-version, default 6) with --wheel.
    --env-version N      Serverless environment version (default 6).
    --wheel VOLPATH      The geobrix env wheel on a Volume (for --new-cluster and --serverless).
    --jar VOLPATH        With --new-cluster: the GeoBrix JAR on a Volume, installed as a cluster library (the JVM level).
    --spark-conf K=V     With --new-cluster: a Spark config set on the cluster before its first session (repeatable),
                         for example spark.sql.session.timeZone=America/New_York.
    --extras CSV         With --serverless: geobrix extras to install (the runner's default is stac,vizx), for example zarr,vizx.
    --extra-deps CSV     More pip requirements. Serverless: added after pytest (which is always installed). A classic
                         cluster (--new-cluster, --cluster-id): a first %pip cell installs them on every node.
    --env K=V            Set an environment variable in the notebook before pytest starts (repeatable), for example
                         GBX_ZARR_E2E_KEEP=<schema> to keep a suite's tables. The value is written as text into the
                         notebook that is uploaded to the workspace: never pass a secret this way.
    --ws-dir WSPATH      Workspace folder of the generated notebook (one per run when runs overlap).
    --run-name LABEL     Label added to the job run's name (gbx-nb:gbx_dbr_docs_tests [LABEL]), to tell runs apart.
    --profile NAME       Databricks CLI profile for a Databricks run (required with it; never chosen for you)
    --timeout-min N      Time limit of the Databricks run in minutes (default: 60)
    --dry-run            Print the runner arguments (RUN_ARGS: ...) and exit 0; nothing runs.
    --help, -h           Show this help message

${BOLD}EXAMPLES:${NC}
    ${CYAN}# Run all DBR tests${NC}
    gbx:test:python-dbr

    ${CYAN}# Run specific test file${NC}
    gbx:test:python-dbr --path readers/test_dbr_examples.py

    ${CYAN}# Run tests with specific marker${NC}
    gbx:test:python-dbr --markers databricks

    ${CYAN}# Save output to log${NC}
    gbx:test:python-dbr --log dbr-tests.log

    ${CYAN}# Run the docs-test SQL on a DBR cluster${NC}
    gbx:test:python-dbr --cluster-id 0123-456789-abcdefgh --profile oauth-fe --path readers/

    ${CYAN}# Run on a new DBR 18 job cluster, then on Serverless environment 6${NC}
    gbx:test:python-dbr --new-cluster 18.x-scala2.13 --wheel /Volumes/<c>/<s>/<v>/<env5 wheel> --profile oauth-fe --path formats/
    gbx:test:python-dbr --serverless --wheel /Volumes/<c>/<s>/<v>/<env6 wheel> --profile oauth-fe --path formats/

${BOLD}IMPORTANT:${NC}
    ${YELLOW}⚠️  These tests require Databricks Runtime environment${NC}
    ${YELLOW}⚠️  They are EXCLUDED from regular unit test runs${NC}
    ${YELLOW}⚠️  They are EXCLUDED from coverage reporting${NC}
    ${YELLOW}⚠️  They are EXCLUDED from CI/CD pipelines${NC}

${BOLD}MARKERS:${NC}
    databricks           Tests requiring DBR SQL functions
    spatial_sql          Tests using DBR spatial SQL functions
    integration          Full integration tests

${BOLD}LOCATION:${NC}
    Tests: docs/tests-dbr/python/
    Config: docs/tests-dbr/pytest.ini

EOF
}

# ============================================================================
# Parse Arguments
# ============================================================================

while [[ $# -gt 0 ]]; do
    case $1 in
        --path)
            TEST_PATH="$2"
            shift 2
            ;;
        --markers)
            MARKERS="$2"
            shift 2
            ;;
        --verbose|-v)
            VERBOSE=true
            shift
            ;;
        --log)
            LOG_FILE="$2"
            shift 2
            ;;
        --cluster-id)
            CLUSTER_ID="$2"
            shift 2
            ;;
        --profile)
            PROFILE="$2"
            shift 2
            ;;
        --new-cluster)
            if [[ $# -ge 2 && "$2" != --* ]]; then NEW_CLUSTER="$2"; shift 2; else NEW_CLUSTER="19.x-scala2.13"; shift; fi
            ;;
        --serverless)
            SERVERLESS=true
            shift
            ;;
        --env-version)
            ENV_VERSION="$2"
            shift 2
            ;;
        --wheel)
            WHEEL="$2"
            shift 2
            ;;
        --jar)
            JAR="$2"
            shift 2
            ;;
        --spark-conf)
            SPARK_CONFS+=("$2")
            shift 2
            ;;
        --extras)
            EXTRAS="$2"
            shift 2
            ;;
        --extra-deps)
            EXTRA_DEPS="$2"
            shift 2
            ;;
        --env)
            if [[ "${2:-}" != ?*=* ]]; then
                echo -e "${RED}❌ --env needs K=V (a name, '=', then the value); got '${2:-}'. Fix: pass --env NAME=value${NC}"
                exit 1
            fi
            RUN_ENV+=("$2")
            shift 2
            ;;
        --ws-dir)
            WS_DIR="$2"
            shift 2
            ;;
        --run-name)
            RUN_NAME="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        --timeout-min)
            TIMEOUT_MIN="$2"
            shift 2
            ;;
        --help|-h)
            show_help
            exit 0
            ;;
        *)
            echo -e "${RED}❌ Unknown option: $1${NC}"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

# ============================================================================
# Main Execution
# ============================================================================

show_banner "GeoBrix: Python DBR Integration Tests"

# ----------------------------------------------------------------------------
# On a Databricks cluster: ship the tests in a generated notebook and run it with the notebook runner
# ----------------------------------------------------------------------------
TARGETS=0
[ -n "$CLUSTER_ID" ] && TARGETS=$((TARGETS + 1))
[ -n "$NEW_CLUSTER" ] && TARGETS=$((TARGETS + 1))
[ "$SERVERLESS" = true ] && TARGETS=$((TARGETS + 1))
if [ "$TARGETS" -gt 1 ]; then
    echo -e "${RED}❌ Pass one of --cluster-id, --new-cluster, --serverless${NC}"
    exit 1
fi
if [ -n "$EXTRAS" ] && [ "$SERVERLESS" != true ]; then
    echo -e "${RED}❌ --extras goes with --serverless (on a classic cluster pass the extra's requirements with --extra-deps: a first %pip cell installs them)${NC}"
    exit 1
fi
if [ -n "$JAR" ] && [ -z "$NEW_CLUSTER" ]; then
    echo -e "${RED}❌ --jar goes with --new-cluster (a running cluster has its libraries; Serverless takes no JAR)${NC}"
    exit 1
fi
if [ "${#SPARK_CONFS[@]}" -gt 0 ] && [ -z "$NEW_CLUSTER" ]; then
    echo -e "${RED}❌ --spark-conf goes with --new-cluster (a running cluster and Serverless have their own config)${NC}"
    exit 1
fi
if [ "$TARGETS" -eq 0 ] && [ "$DRY_RUN" = true ]; then
    echo -e "${RED}❌ --dry-run needs a Databricks target: --cluster-id, --new-cluster or --serverless${NC}"
    exit 1
fi
if [ "$TARGETS" -eq 1 ]; then
    if [ -z "$PROFILE" ]; then
        echo -e "${RED}❌ A Databricks run needs --profile NAME (a profile is never chosen for you)${NC}"
        exit 1
    fi
    GEN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/gbx-dbr-tests.XXXXXX")"
    NOTEBOOK="$GEN_DIR/gbx_dbr_docs_tests.ipynb"
    GBX_RUN_ENV="$(printf '%s\n' ${RUN_ENV[@]+"${RUN_ENV[@]}"})" \
    GBX_CLASSIC_DEPS="$([ "$SERVERLESS" = true ] || echo "$EXTRA_DEPS")" \
    python3 - "$PROJECT_ROOT/docs/tests-dbr" "$NOTEBOOK" "$TEST_PATH" "$MARKERS" "$VERBOSE" "$RUN_NAME" "$TIMEOUT_MIN" <<'PY'
import base64, io, json, sys, zipfile
from pathlib import Path

root, out, test_path, markers, verbose = Path(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5]
run_name, timeout_min = sys.argv[6], sys.argv[7]
buf = io.BytesIO()
with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
    zf.write(root / "pytest.ini", "tests-dbr/pytest.ini")
    for p in sorted((root / "python").rglob("*")):
        if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc":
            zf.write(p, "tests-dbr/" + p.relative_to(root).as_posix())
    # a Databricks test that loads its doc-test twin reads it at tests/python/... beside tests-dbr (parents[3] of the test file)
    twins = [
        t
        for t in ("native_spatial_types_examples.py", "zarr_cube_sql_examples.py")
        if (root.parent / "tests" / "python" / "api" / t).is_file()
    ]
    for t in twins:
        zf.write(root.parent / "tests" / "python" / "api" / t, "tests/python/api/" + t)
    packed = zf.namelist()
print(f"PACKED: {len(packed)} files" + "".join(f"; twin: tests/python/api/{t}" for t in twins))
blob = base64.b64encode(buf.getvalue()).decode()
# --path takes one path, or several separated by commas
args = ["python/" + p for p in test_path.split(",") if p] if test_path else ["python/"]
if markers:
    args += ["-m", markers]
if verbose == "true":
    args.append("-vv")
args.append("--tb=short")
import os, shlex
env_pairs = [kv for kv in os.environ.get("GBX_RUN_ENV", "").splitlines() if "=" in kv]
import re


def split_deps(csv):
    """Split on commas outside brackets: a specifier keeps its commas (a>=1,<2,b is two requirements)
    and so does an extras list (pkg[a,b] is one)."""
    out, depth, cur = [], 0, ""
    for i, ch in enumerate(csv):
        depth += (ch == "[") - (ch == "]" and depth > 0)
        if ch == "," and depth == 0 and re.match(r"\s*(?:[A-Za-z]|--)", csv[i + 1 :]):
            out.append(cur)
            cur = ""
        else:
            cur += ch
    return [d.strip() for d in out + [cur] if d.strip()]


classic_deps = split_deps(os.environ.get("GBX_CLASSIC_DEPS", ""))
src = [
    f"# What: run the Databricks doc tests ({', '.join(args)}{' -m ' + markers if markers else ''}) on this compute. Run: {run_name or 'unnamed'}.\n",
    "# Expected: pytest exits 0; every test passes or skips with its reason (a missing product function skips only off-cluster).\n",
    f"# Expected time: a few minutes; the run is cancelled after {timeout_min} min.\n",
    "# Monitoring: the run's output streams the pytest lines; GPQ-RECORD / *-RESULTS lines name the records the suites write.\n",
    "import base64, io, os, sys, zipfile\n",
    f"BLOB = {blob!r}\n",
    "ROOT = '/tmp/gbx_dbr_tests'\n",
    "zipfile.ZipFile(io.BytesIO(base64.b64decode(BLOB))).extractall(ROOT)\n",
    *[f"os.environ[{k!r}] = {v!r}\n" for k, _, v in (kv.partition("=") for kv in env_pairs)],
    "import subprocess\n",
    "try:\n",
    "    import pytest  # noqa: F401\n",
    "except ImportError:\n",
    "    subprocess.run([sys.executable, '-m', 'pip', 'install', '-q', 'pytest'], check=True)\n",
    "import importlib\n",
    "importlib.invalidate_caches()\n",
    "import pytest\n",
    "# pytest runs in this process: the spark fixture's getOrCreate then returns the notebook's own session\n",
    "os.environ['GBX_DBR_CLUSTER'] = '1'\n",
    "os.chdir(ROOT + '/tests-dbr')\n",
    f"rc = pytest.main({args!r})\n",
    "assert rc == 0, f'pytest exited {int(rc)}'\n",
]
cells = [{"cell_type": "code", "execution_count": None, "metadata": {}, "outputs": [], "source": src}]
if classic_deps:  # a classic cluster keeps %pip cells: they install on every node, which a data source's tasks need
    pip = {"cell_type": "code", "execution_count": None, "metadata": {}, "outputs": [],
           "source": ["%pip install -q " + " ".join(shlex.quote(d) for d in classic_deps) + "\n"]}
    cells.insert(0, pip)
nb = {
    "cells": cells,
    "metadata": {"language_info": {"name": "python"}},
    "nbformat": 4,
    "nbformat_minor": 5,
}
Path(out).write_text(json.dumps(nb, indent=1))
PY
    if [ -n "$CLUSTER_ID" ]; then
        RUN_ARGS=(--existing-cluster-id "$CLUSTER_ID")
    elif [ -n "$NEW_CLUSTER" ]; then
        RUN_ARGS=(--new-cluster "$NEW_CLUSTER")
    else
        RUN_ARGS=(--env-version "$ENV_VERSION" --extra-deps "pytest${EXTRA_DEPS:+,$EXTRA_DEPS}")
        [ -n "$EXTRAS" ] && RUN_ARGS+=(--extras "$EXTRAS")
    fi
    [ -n "$WHEEL" ] && RUN_ARGS+=(--wheel "$WHEEL")
    [ -n "$JAR" ] && RUN_ARGS+=(--jar "$JAR")
    for kv in ${SPARK_CONFS[@]+"${SPARK_CONFS[@]}"}; do RUN_ARGS+=(--spark-conf "$kv"); done
    [ -n "$WS_DIR" ] && RUN_ARGS+=(--ws-dir "$WS_DIR")
    [ -n "$RUN_NAME" ] && RUN_ARGS+=(--run-name "$RUN_NAME")
    RUN_ARGS+=(--notebook "$NOTEBOOK" --profile "$PROFILE" --timeout-min "$TIMEOUT_MIN")
    if [ -n "$LOG_FILE" ]; then
        RUN_ARGS+=(--log "$LOG_FILE")
    fi
    if [ "$DRY_RUN" = true ]; then
        echo "RUN_ARGS: ${RUN_ARGS[*]}"
        rm -rf "$GEN_DIR"
        exit 0
    fi
    echo -e "${CYAN}☁️  Running the DBR tests on Databricks (${RUN_ARGS[*]:0:2}; profile ${PROFILE})${NC}"
    EXIT_CODE=0
    bash "$SCRIPT_DIR/gbx-test-notebooks-serverless.sh" "${RUN_ARGS[@]}" || EXIT_CODE=$?
    rm -rf "$GEN_DIR"
    exit $EXIT_CODE
fi

# Validate environment
if ! command -v docker &> /dev/null; then
    echo -e "${RED}❌ Docker is not installed or not in PATH${NC}"
    exit 1
fi

gbx_require_local_env
if ! docker ps --format '{{.Names}}' | grep -Fxq -- "$GBX_DEV_CONTAINER"; then
    echo -e "${RED}❌ $GBX_DEV_CONTAINER container is not running${NC}"
    echo -e "${YELLOW}ℹ️  Start it with: gbx:docker:start${NC}"
    exit 1
fi

# Build pytest command
PYTEST_CMD="python3 -m pytest /root/geobrix/docs/tests-dbr/python/"

# Add test path if specified
if [ -n "$TEST_PATH" ]; then
    PYTEST_CMD="${PYTEST_CMD}${TEST_PATH}"
    echo -e "${CYAN}📂 Running tests from: ${TEST_PATH}${NC}"
fi

# Add markers if specified
if [ -n "$MARKERS" ]; then
    PYTEST_CMD="${PYTEST_CMD} -m ${MARKERS}"
    echo -e "${CYAN}🏷️  Using markers: ${MARKERS}${NC}"
fi

# Add verbose flag
if [ "$VERBOSE" = true ]; then
    PYTEST_CMD="${PYTEST_CMD} -vv"
fi

# Add standard options
PYTEST_CMD="${PYTEST_CMD} --tb=short"

echo ""
echo -e "${CYAN}Running DBR Integration Tests${NC}"

# Execute tests
if [ -n "$LOG_FILE" ]; then
    LOG_PATH=$(resolve_log_path "$LOG_FILE")
    mkdir -p "$(dirname "$LOG_PATH")"
    : > "$LOG_PATH"
    echo -e "${CYAN}📝 Logging to: ${LOG_PATH}${NC}"
    docker exec "$GBX_DEV_CONTAINER" bash -c "$PYTEST_CMD" 2>&1 | tee "$LOG_PATH"
    EXIT_CODE=${PIPESTATUS[0]}
else
    docker exec "$GBX_DEV_CONTAINER" bash -c "$PYTEST_CMD"
    EXIT_CODE=$?
fi

# Report results
show_separator

if [ $EXIT_CODE -eq 0 ]; then
    echo -e "${GREEN}✅ DBR integration tests passed${NC}"
else
    echo -e "${RED}❌ DBR integration tests failed (exit code: $EXIT_CODE)${NC}"
fi

show_separator

exit $EXIT_CODE
