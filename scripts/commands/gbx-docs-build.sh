#!/bin/bash
# gbx:docs:build - Verify the docs build (MDX compiles, links resolve) WITHOUT
# leaving a running gbx:docs:dev server (port 3000) in a corrupted state.
#
# `docusaurus build` and `docusaurus start` share the same <siteDir>/.docusaurus
# cache (registry.js, client-manifest.json, ...). Running a build while a dev
# server is up rewrites that cache out from under it, so its routes render stale
# or blank until it is restarted. This command detects a running dev server,
# stops it for the build, then restarts it on the same port — so you end on a
# healthy, freshly-cached server instead of a broken one. A server this checkout
# did not start through gbx:docs:dev (no /tmp/docusaurus-<port>.pid), such as a
# `docusaurus start` run in a terminal, is found by its working directory and is
# restarted with the command line it was started with.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd -P)"

source "$SCRIPT_DIR/common.sh"

LOG_PATH=""
RESTART=true
STRICT=false

show_help() {
    cat << EOF
$(print_banner "📚 GeoBrix: Docs Build (Dev-Server-Aware)")

Runs 'npm run build' (docusaurus build) to verify MDX compiles and internal
links resolve. If a gbx:docs:dev server is running, it is stopped for the
build and restarted on the same port afterward, because a build rewrites the
shared docs/.docusaurus/ cache that the dev server relies on.

By default the build is PERMISSIVE: docusaurus.config.js sets
onBrokenLinks='warn', so broken internal links are reported but the build
still exits 0 (this keeps the routine build + dev-server-restart flow from
being blocked by a stray broken link). Pass --strict for a green validation
gate (pre-push / CI): the command then exits non-zero if Docusaurus reports
ANY broken link or broken anchor. Either way, a running dev server is still restarted so
port 3000 is never left down.

USAGE:
    bash scripts/commands/gbx-docs-build.sh [OPTIONS]

OPTIONS:
    --strict             Fail (exit non-zero) if Docusaurus reports broken
                         links. Use for validation gates. Default: permissive
                         (broken links warn but the build still passes).
    --no-restart         Do not restart the dev server after building
                         (still stops it first if running)
    --log <path>         Write output to log file (filename → test-logs/<name>)
    --help               Display this help message

EXAMPLES:
    # Verify docs compile; leave the dev server as it was found (permissive)
    bash scripts/commands/gbx-docs-build.sh

    # Strict validation gate — fail on any broken link (e.g. before a push)
    bash scripts/commands/gbx-docs-build.sh --strict

    # Build for CI-style check without bringing a dev server back up
    bash scripts/commands/gbx-docs-build.sh --strict --no-restart

NOTES:
    - Never run a bare 'npm run build' on the host while a dev server is up —
      it corrupts the server's rendered routes. Use this command instead.
    - Detects a dev server two ways: /tmp/docusaurus-<port>.pid (written by
      gbx:docs:dev), and any listener whose working directory is this
      checkout's docs/ and whose command is 'docusaurus ... start' (a server
      started by hand). If none is running, it just builds.
    - A server started by hand is stopped for the build and relaunched with
      the same command line and working directory (detached, log in
      /tmp/docusaurus-<port>.log). With --no-restart such a server is not
      stopped: the command refuses (exit 2) rather than leave it down.
    - The '✅ ... all links resolve' banner is printed ONLY when Docusaurus
      reported no broken links; otherwise it warns (or fails under --strict).
EOF
    exit 0
}

while [[ $# -gt 0 ]]; do
    case $1 in
        --strict)
            STRICT=true
            shift
            ;;
        --no-restart)
            RESTART=false
            shift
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

show_banner "📚 GeoBrix: Docs Build (Dev-Server-Aware)"
setup_log_file "$LOG_PATH"

# Detect a running dev server (shared helper reads /tmp/docusaurus-<port>.pid).
# Capture the port(s) so we can bring the server back up on the same one.
# Only this checkout's servers share its docs/.docusaurus cache; another checkout's is left running.
RUNNING_PORTS=()
while IFS= read -r port; do
    [ -n "$port" ] || continue
    if gbx_docs_port_is_mine "$port" "$PROJECT_ROOT"; then
        RUNNING_PORTS+=("$port")
    else
        echo -e "${YELLOW}Leaving the server on port $port alone (not started from this checkout).${NC}"
    fi
done < <(detect_docs_dev_servers)

# Servers started outside the gbx commands (no pid file): found by working directory, restarted
# with the command line they were started with.
EXT_PORTS=()
EXT_CWDS=()
EXT_CMDS=()
while IFS=$'\t' read -r port pid cwd cmd; do
    [ -n "$port" ] || continue
    for known in ${RUNNING_PORTS[@]+"${RUNNING_PORTS[@]}"}; do
        [ "$known" = "$port" ] && continue 2
    done
    EXT_PORTS+=("$port")
    EXT_CWDS+=("$cwd")
    EXT_CMDS+=("$cmd")
done < <(gbx_docs_external_servers "$PROJECT_ROOT")

if [ ${#EXT_PORTS[@]} -gt 0 ] && [ "$RESTART" != true ]; then
    echo -e "${RED}❌ A docs server you started by hand is running on port(s): ${EXT_PORTS[*]}.${NC}"
    echo -e "${RED}   --no-restart would leave it down, and a build under it breaks its routes. Nothing was stopped.${NC}"
    echo -e "${YELLOW}   Run without --no-restart (it is relaunched with the same command), or stop it yourself first.${NC}"
    exit 2
fi

if [ ${#EXT_PORTS[@]} -gt 0 ]; then
    echo -e "${CYAN}Dev server started outside gbx on port(s): ${YELLOW}${EXT_PORTS[*]}${NC}"
    echo -e "${CYAN}Stopping it for the build; it is relaunched with the same command afterward.${NC}"
    for port in "${EXT_PORTS[@]}"; do
        bash "$SCRIPT_DIR/gbx-docs-stop.sh" --port "$port"
    done
    sleep 2
fi

if [ ${#RUNNING_PORTS[@]} -gt 0 ]; then
    echo -e "${CYAN}Dev server running on port(s): ${YELLOW}${RUNNING_PORTS[*]}${NC}"
    echo -e "${CYAN}Stopping it so the build doesn't corrupt its .docusaurus cache...${NC}"
    for port in "${RUNNING_PORTS[@]}"; do
        bash "$SCRIPT_DIR/gbx-docs-stop.sh" --port "$port"
    done
    sleep 2
fi

# Relaunch the servers that were stopped, each on the port it was found on.
restart_servers() {
    local port i words
    if [ "$RESTART" = true ] && [ ${#RUNNING_PORTS[@]} -gt 0 ]; then
        for port in "${RUNNING_PORTS[@]}"; do
            echo -e "${CYAN}Restarting dev server on port ${YELLOW}$port${CYAN}...${NC}"
            bash "$SCRIPT_DIR/gbx-docs-dev.sh" --port "$port"
        done
    elif [ ${#RUNNING_PORTS[@]} -gt 0 ]; then
        echo -e "${YELLOW}Dev server was stopped for the build and NOT restarted (--no-restart).${NC}"
        echo -e "${YELLOW}Restart it with: gbx:docs:dev${NC}"
    fi
    for i in "${!EXT_PORTS[@]}"; do
        port="${EXT_PORTS[$i]}"
        echo -e "${CYAN}Relaunching the dev server on port ${YELLOW}$port${CYAN} as it was started:${NC}"
        echo -e "${CYAN}   (cd ${EXT_CWDS[$i]} && ${EXT_CMDS[$i]})${NC}"
        read -r -a words <<< "${EXT_CMDS[$i]}"
        # Detached like gbx-docs-dev: no inherited stdout/stdin/fd 3, so a caller piping this command does not wait on it.
        (
            cd "${EXT_CWDS[$i]}" || exit 1
            nohup "${words[@]}" > "/tmp/docusaurus-$port.log" 2>&1 < /dev/null 3>&- &
            echo $! > "/tmp/docusaurus-$port.pid"
        )
        for _ in $(seq 1 60); do
            [ -n "$(gbx_docs_port_pids "$port")" ] && break
            sleep 0.5
        done
        if [ -n "$(gbx_docs_port_pids "$port")" ]; then
            echo -e "${GREEN}✅ Dev server back on port $port (log: /tmp/docusaurus-$port.log)${NC}"
        else
            echo -e "${RED}❌ Dev server did not come back on port $port. Check /tmp/docusaurus-$port.log${NC}"
            EXIT_CODE=1
        fi
    done
}

if ! cd "$PROJECT_ROOT/docs"; then
    EXIT_CODE=1
    restart_servers
    exit $EXIT_CODE
fi

# docs/node_modules is untracked, so a linked worktree has none. Link the main checkout's when both lock files are
# the same; otherwise say how to install. A link made before is checked on every run: it must still resolve, and the
# lock files must still match.
node_modules_fail() {
    echo -e "${RED}PRECONDITION MISSING: $1; the docs build not run${NC}"
    EXIT_CODE=1
    restart_servers
    exit $EXIT_CODE
}
if [ -L node_modules ] || [ ! -e node_modules ]; then
    if [ ! -L node_modules ]; then
        NM="$(gbx_resolve_untracked docs/node_modules)" || NM=""
        [ -n "$NM" ] || node_modules_fail "docs/node_modules (run 'npm ci' in docs/)"
        cmp -s package-lock.json "$(dirname "$NM")/package-lock.json" \
            || node_modules_fail "docs/node_modules: the main checkout's package-lock.json differs from this one (run 'npm ci' in docs/)"
        ln -s "$NM" node_modules
    fi
    NM="$(readlink node_modules)"
    [ -d node_modules ] \
        || node_modules_fail "docs/node_modules links to $NM, which is gone (remove the link with 'rm docs/node_modules', then run 'npm ci' in docs/ or run again)"
    cmp -s package-lock.json "$(dirname "$NM")/package-lock.json" \
        || node_modules_fail "docs/node_modules links to $NM, whose package-lock.json differs from this one (remove the link with 'rm docs/node_modules', then run 'npm ci' in docs/)"
    # webpack keeps its cache under node_modules/.cache, which is the main checkout's: build without it
    export DOCUSAURUS_NO_PERSISTENT_CACHE=1
    echo -e "${CYAN}docs/node_modules is the main checkout's ($NM); building without the persistent webpack cache.${NC}"
fi

# Clear stale Docusaurus cache + prior build so a corrupt cache can't break a
# subsequent `gbx:docs:dev` (the user's port-3000 server). Both are gitignored.
rm -rf "$PROJECT_ROOT/docs/.docusaurus" "$PROJECT_ROOT/docs/build"

echo -e "${CYAN}Running npm run build...${NC}"
if [ "$STRICT" = true ]; then
    echo -e "${CYAN}(strict mode: broken links and anchors will FAIL the build)${NC}"
fi
show_separator

# Capture the build output so we can detect broken-link warnings. Docusaurus
# runs with onBrokenLinks='warn', so a broken link is reported but does NOT set
# a non-zero exit; the raw exit code alone cannot tell "clean" from "broken".
# tee keeps the live output flowing to the terminal (and the --log FIFO).
BUILD_OUT="$(mktemp "${TMPDIR:-/tmp}/gbx-docs-build.XXXXXX")"
npm run build 2>&1 | tee "$BUILD_OUT"
EXIT_CODE=${PIPESTATUS[0]}

# Docusaurus prints "found broken links!" / "broken links found:" / "Broken
# link on source page ..." when any internal link fails to resolve, and
# "found broken anchors!" / "Broken anchor on source page ..." when a link's
# #fragment names no anchor on its target page (onBrokenAnchors also warns).
BROKEN_LINKS=false
if grep -qiE "broken (link|anchor)" "$BUILD_OUT"; then
    BROKEN_LINKS=true
fi
rm -f "$BUILD_OUT"

echo ""
show_separator
if [ $EXIT_CODE -ne 0 ]; then
    echo -e "${RED}❌ Docs build failed (exit code: $EXIT_CODE).${NC}"
elif [ "$BROKEN_LINKS" = true ]; then
    if [ "$STRICT" = true ]; then
        echo -e "${RED}❌ Docs build (--strict): Docusaurus reported BROKEN LINKS or ANCHORS (listed above).${NC}"
        EXIT_CODE=1
    else
        echo -e "${YELLOW}⚠️  Docs build compiled, but Docusaurus reported BROKEN LINKS or ANCHORS.${NC}"
        echo -e "${YELLOW}    onBrokenLinks='warn' → the build still exits 0. Re-run with --strict to fail on this,${NC}"
        echo -e "${YELLOW}    and grep the output above for 'broken link' / 'broken anchor' to see them.${NC}"
    fi
else
    echo -e "${GREEN}✅ Docs build succeeded (MDX compiles, all links resolve).${NC}"
fi
show_separator

# Restart the dev server on the same port(s) it was found on so the user ends
# on a healthy, freshly-cached server.
restart_servers

if [ -n "$LOG_PATH" ]; then
    echo -e "${CYAN}📝 Log saved to: ${YELLOW}$LOG_PATH${NC}"
fi

exit $EXIT_CODE
