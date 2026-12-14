#!/bin/bash
# gbx:app:dev - Run an app from examples/apps locally (pnpm dev); default genie_map

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Source common utilities
source "$SCRIPT_DIR/common.sh"

APP="genie_map"
CLIENT_ONLY=""
LIVE=""
PROFILE=""
PORT_ARG=""
CLIENT_PORT_ARG=""
ALLOW_WRITES=""

# Ports other work holds: the docs dev server (3000), the Strata fixture server (3101) and the client against it (5173).
RESERVED_PORTS="3000 3101 5173"
LIVE_SERVER_PORT=3102
LIVE_CLIENT_PORT=5174

# Help message
show_help() {
    cat << EOF
$(print_banner "🗺️  GeoBrix: app dev server")

Run an app from examples/apps locally with hot reload (client :5173, server :3000).

Strata has two local levels, and its header names the one you are on:
    local fixtures   pnpm dev:fixtures (:3101), with the client from --client-only (:5173)
    local live       --live --profile <name>: the real server on this laptop against the workspace

USAGE:
    bash scripts/commands/gbx-app-dev.sh [OPTIONS]

OPTIONS:
    --app <name>       App folder under examples/apps (default: genie_map)
    --client-only      Run only the Vite client; needs no workspace and no databricks.env
    --live             Run the server against the workspace as you (your CLI profile), with the client
                       on its own ports. Read-only unless --allow-writes. Needs databricks.env.
    --profile <name>   The Databricks CLI profile --live runs as. Required with --live; never chosen for you.
    --port <n>         The server port (default 3102 with --live)
    --client-port <n>  The Vite client port (default 5174 with --live)
    --allow-writes     With --live: let the server write to the workspace (save an AOI to Lakebase, the replay
                       into Delta, rehearsal recordings to the Volume). Without it each of those answers 403.
    --help, -h         Display this help message

NOTES:
    - --port and --client-port refuse 3000, 3101 and 5173 (in use by other runs), and a port already listening.
    - --live runs as your identity, not the app's service principal: a grant the app lacks only shows deployed.
      Laptop timings include the round trip to the workspace; they are not in-region timings.
    - Requires examples/apps/<app>/databricks.env (copy from databricks.env.example
      and fill it in), unless --client-only. It is sourced into the shell so Vite's loadEnv('') and
      the server pick up the vars.
    - Runs 'pnpm install' automatically if node_modules is missing.
    - Ctrl+C to stop.

EXAMPLES:
    bash scripts/commands/gbx-app-dev.sh
    bash scripts/commands/gbx-app-dev.sh --app strata --client-only
    bash scripts/commands/gbx-app-dev.sh --app strata --live --profile oauth-fe
    bash scripts/commands/gbx-app-dev.sh --app strata --live --profile oauth-fe --port 3110 --client-port 5180
EOF
    exit 0
}

# Parse arguments (before the env check so --help works without databricks.env)
while [[ $# -gt 0 ]]; do
    case $1 in
        --help|-h)
            show_help
            ;;
        --app)
            [ $# -ge 2 ] || { echo "Option --app needs a value" >&2; exit 2; }
            APP="$2"
            shift 2
            ;;
        --client-only)
            CLIENT_ONLY=1
            shift
            ;;
        --live)
            LIVE=1
            shift
            ;;
        --profile)
            [ $# -ge 2 ] || { echo "Option --profile needs a value" >&2; exit 2; }
            PROFILE="$2"
            shift 2
            ;;
        --port)
            [ $# -ge 2 ] || { echo "Option --port needs a value" >&2; exit 2; }
            PORT_ARG="$2"
            shift 2
            ;;
        --client-port)
            [ $# -ge 2 ] || { echo "Option --client-port needs a value" >&2; exit 2; }
            CLIENT_PORT_ARG="$2"
            shift 2
            ;;
        --allow-writes)
            ALLOW_WRITES=1
            shift
            ;;
        *)
            echo "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

# --- the live and port options ---------------------------------------------------------------------
[ -z "$ALLOW_WRITES" ] || [ -n "$LIVE" ] || { echo "❌ --allow-writes only applies with --live" >&2; exit 2; }
[ -z "$LIVE" ] || [ -z "$CLIENT_ONLY" ] || { echo "❌ --live and --client-only are different levels: --client-only needs no server" >&2; exit 2; }
if [ -n "$LIVE" ] && [ -z "$PROFILE" ]; then
    echo "❌ --live needs --profile <name> (the Databricks CLI profile to run as; it is never chosen for you)" >&2
    exit 2
fi
[ -z "$PROFILE" ] || [ -n "$LIVE" ] || { echo "❌ --profile only applies with --live" >&2; exit 2; }

# <flag> <value>: a port number that is not one of the ports in use.
check_port() {
    local flag="$1" value="$2" r
    if ! [[ "$value" =~ ^[0-9]+$ ]] || [ "$value" -lt 1024 ] || [ "$value" -gt 65535 ]; then
        echo "❌ $flag needs a port from 1024 to 65535, got '$value'" >&2
        exit 2
    fi
    for r in $RESERVED_PORTS; do
        [ "$value" != "$r" ] || { echo "❌ $flag $value is in use by other runs (3000 docs dev, 3101 fixture server, 5173 its client); pick another" >&2; exit 2; }
    done
}
port_listening() { lsof -nP -iTCP:"$1" -sTCP:LISTEN >/dev/null 2>&1; }

SERVER_PORT=""
CLIENT_PORT=""
[ -z "$PORT_ARG" ] || { check_port --port "$PORT_ARG"; SERVER_PORT="$PORT_ARG"; }
[ -z "$CLIENT_PORT_ARG" ] || { check_port --client-port "$CLIENT_PORT_ARG"; CLIENT_PORT="$CLIENT_PORT_ARG"; }
if [ -n "$LIVE" ]; then
    SERVER_PORT="${SERVER_PORT:-$LIVE_SERVER_PORT}"
    CLIENT_PORT="${CLIENT_PORT:-$LIVE_CLIENT_PORT}"
    [ "$SERVER_PORT" != "$CLIENT_PORT" ] || { echo "❌ the server and the client need different ports" >&2; exit 2; }
    for p in "$SERVER_PORT" "$CLIENT_PORT"; do
        ! port_listening "$p" || { echo "❌ port $p is already listening; stop that run or pick another port" >&2; exit 2; }
    done
fi

APP_DIR="$PROJECT_ROOT/examples/apps/$APP"
ENV_FILE="$APP_DIR/databricks.env"
[ -d "$APP_DIR" ] || { echo "❌ examples/apps/$APP does not exist"; exit 2; }

cd "$APP_DIR" || exit 1

# Install deps if needed
[ -d node_modules ] || pnpm install

if [ -n "$CLIENT_ONLY" ]; then
    # Only the client: no workspace call, so no env file. The sources the drawers show are built first.
    [ -f scripts/extract_sources.mjs ] && node scripts/extract_sources.mjs --dev
    # --port names the server the client's /api proxy points at; --client-port is the client's own port.
    [ -z "$SERVER_PORT" ] || export PORT="$SERVER_PORT"
    [ -z "$CLIENT_PORT" ] || export STRATA_CLIENT_PORT="$CLIENT_PORT"
    exec pnpm dev:client
fi

# Require + source the populated env file
[ -f "$ENV_FILE" ] || { echo "❌ examples/apps/$APP/databricks.env missing — copy databricks.env.example and fill it, or use --client-only"; exit 1; }
# A shell syntax error (an unfilled <placeholder> value) makes `source` stop at that line
# and silently drop every later var, so check it first.
bash -n "$ENV_FILE" || { echo "❌ examples/apps/$APP/databricks.env is not valid shell (an unfilled <placeholder>? leave unknown values empty)"; exit 1; }
set -a; source "$ENV_FILE"; set +a

if [ -n "$LIVE" ]; then
    # The developer's own identity: the CLI profile, nothing else. A host, token or service-principal secret left in the shell
    # or the env file would shadow the profile (or sign the Zerobus producer as someone else), so they are dropped.
    unset DATABRICKS_HOST DATABRICKS_TOKEN DATABRICKS_CLIENT_ID DATABRICKS_CLIENT_SECRET DATABRICKS_APP_PORT
    export DATABRICKS_CONFIG_PROFILE="$PROFILE"
    # A real call as the profile is the check that it is signed in (stdin closed so nothing waits on a prompt).
    databricks current-user me --profile "$PROFILE" -o json </dev/null >/dev/null 2>&1 || {
        echo "❌ the profile '$PROFILE' is not signed in (or the workspace did not answer). Sign it in yourself, then run this again:" >&2
        echo "   databricks auth login --profile $PROFILE" >&2
        exit 1
    }
    export STRATA_MODE=local-live
    if [ -n "$ALLOW_WRITES" ]; then
        unset STRATA_LOCAL_READONLY
        echo "⚠️  --allow-writes: this server may write to the workspace as $PROFILE (Lakebase saved AOIs, the replay, recordings)"
    else
        export STRATA_LOCAL_READONLY=1
    fi
    export STRATA_CLIENT_PORT="$CLIENT_PORT"
    export PORT="$SERVER_PORT"
    echo "Strata local live: server :$SERVER_PORT, client http://localhost:$CLIENT_PORT, profile $PROFILE, $([ -n "$ALLOW_WRITES" ] && echo 'writes ON' || echo 'read-only')"
else
    # Not live: a port given is the server's or the client's, as it always was.
    [ -z "$SERVER_PORT" ] || export PORT="$SERVER_PORT"
    [ -z "$CLIENT_PORT" ] || export STRATA_CLIENT_PORT="$CLIENT_PORT"
fi

exec pnpm dev
