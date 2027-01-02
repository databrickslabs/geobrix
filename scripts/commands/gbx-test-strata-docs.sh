#!/bin/bash
# gbx:test:strata-docs - Check the Strata docs pages: the docs node tests, the app's docs vitest files, a strict docs build, and the page checks in a browser. Also checks that the docs sidebar follows navigation.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd -P)"

source "$SCRIPT_DIR/common.sh"

LOG_PATH=""
PORT=3001
SHOTS=""

show_help() {
    cat << EOF
$(print_banner "GeoBrix: Strata Docs Checks")

Checks the Strata docs pages in four steps: the docs node tests (npm run test:strata),
the app's docsFacts and docsMedia vitest files (after pnpm extract), a strict docs build, and
docs/scripts/verify-strata-page.mjs against that build served on a port.
The sidebar-follow checks ride along: the node tests (npm run test:sidebar) and
docs/scripts/verify-sidebar-follow.mjs against the same served build.

USAGE:
    bash scripts/commands/gbx-test-strata-docs.sh [OPTIONS]

OPTIONS:
    --port <number>      Port the build is served on (default: 3001; port 3000 is refused)
    --shots <dir>        Also save screenshots of each tab and the app page to <dir>
    --log <path>         Write output to log file (filename -> test-logs/<name>)
    --help               Display this help message

EXAMPLES:
    bash scripts/commands/gbx-test-strata-docs.sh
    bash scripts/commands/gbx-test-strata-docs.sh --shots /tmp/strata-shots

NOTES:
    - Runs on the host: the docs build and the browser need node, not Docker.
    - Needs 'pnpm install' in examples/apps/strata and 'npm ci' in docs.
    - The strict build stops this checkout's docs dev server and starts it again.
    - The served build is stopped at the end, on success or failure.
EOF
    exit 0
}

while [[ $# -gt 0 ]]; do
    case $1 in
        --port)
            if [[ $# -lt 2 || ! "$2" =~ ^[0-9]+$ ]]; then
                echo "--port needs a port number (got: ${2:-nothing})" >&2
                exit 2
            fi
            PORT="$2"
            shift 2
            ;;
        --shots)
            if [[ $# -lt 2 || -z "$2" ]]; then
                echo "--shots needs a folder" >&2
                exit 2
            fi
            SHOTS="$2"
            shift 2
            ;;
        --log)
            LOG_PATH=$(resolve_log_path "$2")
            shift 2
            ;;
        --help|-h)
            show_help
            ;;
        *)
            echo "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

if [ "$PORT" = "3000" ]; then
    echo -e "${RED}Port 3000 is the dev server's. Pick another port.${NC}" >&2
    exit 2
fi

show_banner "GeoBrix: Strata Docs Checks"
setup_log_file "$LOG_PATH"

APP_DIR="$PROJECT_ROOT/examples/apps/strata"
DOCS_DIR="$PROJECT_ROOT/docs"
for d in "$APP_DIR/node_modules" "$DOCS_DIR/node_modules"; do
    if [ ! -d "$d" ]; then
        echo -e "${RED}PRECONDITION MISSING: $d; run pnpm install in examples/apps/strata and npm ci in docs.${NC}"
        exit 1
    fi
done
if lsof -Pi :"$PORT" -sTCP:LISTEN -t >/dev/null 2>&1; then
    echo -e "${RED}Port $PORT is in use. Stop it with gbx:docs:stop --port $PORT, or pass --port.${NC}"
    exit 1
fi

RESULTS=()
FAILED=0
step() {
    local name="$1"
    shift
    show_separator
    echo -e "${CYAN}$name${NC}"
    if "$@"; then
        RESULTS+=("ok    $name")
    else
        RESULTS+=("FAIL  $name")
        FAILED=1
        return 1
    fi
}

docs_node() { (cd "$DOCS_DIR" && npm run test:strata); }
sidebar_node() { (cd "$DOCS_DIR" && npm run test:sidebar); }
sidebar_checks() { (cd "$DOCS_DIR" && node scripts/verify-sidebar-follow.mjs --base "http://localhost:$PORT/geobrix"); }
# client/src/generated/ is gitignored and written by extract_sources.mjs; pnpm test runs it first, so this step does too.
app_vitest() { (cd "$APP_DIR" && pnpm run extract && pnpm exec vitest run client/src/__tests__/docsFacts.test.ts client/src/__tests__/docsMedia.test.ts); }
page_checks() {
    local extra=()
    [ -n "$SHOTS" ] && extra=(--shots "$SHOTS")
    (cd "$DOCS_DIR" && node scripts/verify-strata-page.mjs --base "http://localhost:$PORT/geobrix" ${extra[@]+"${extra[@]}"})
}
serve_build() {
    bash "$SCRIPT_DIR/gbx-docs-serve-local.sh" --skip-build --port "$PORT" || return 1
    local i
    for i in $(seq 1 60); do
        curl -fsS -o /dev/null "http://localhost:$PORT/geobrix/" && return 0
        sleep 1
    done
    echo "The build did not answer on port $PORT." >&2
    return 1
}

step "docs node tests (npm run test:strata)" docs_node
step "sidebar node tests (npm run test:sidebar)" sidebar_node
step "app vitest: docsFacts and docsMedia" app_vitest
if step "strict docs build" bash "$SCRIPT_DIR/gbx-docs-build.sh" --strict; then
    if step "serve the build on port $PORT" serve_build; then
        step "verify-strata-page against port $PORT" page_checks
        step "verify-sidebar-follow against port $PORT" sidebar_checks
    fi
    bash "$SCRIPT_DIR/gbx-docs-stop.sh" --port "$PORT"
fi

show_separator
printf '%s\n' "${RESULTS[@]}"
if [ "$FAILED" -ne 0 ]; then
    echo -e "${RED}Strata docs checks failed.${NC}"
else
    echo -e "${GREEN}Strata docs checks passed.${NC}"
fi
[ -n "$LOG_PATH" ] && echo -e "${CYAN}Log saved to: ${YELLOW}$LOG_PATH${NC}"
exit "$FAILED"
