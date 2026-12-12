#!/bin/bash
# gbx:app:dev - Run an app from examples/apps locally (pnpm dev); default genie_map

# Get the directory where this script is located
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Source common utilities
source "$SCRIPT_DIR/common.sh"

APP="genie_map"
CLIENT_ONLY=""

# Help message
show_help() {
    cat << EOF
$(print_banner "🗺️  GeoBrix: app dev server")

Run an app from examples/apps locally with hot reload (client :5173, server :3000).

USAGE:
    bash scripts/commands/gbx-app-dev.sh [OPTIONS]

OPTIONS:
    --app <name>    App folder under examples/apps (default: genie_map)
    --client-only   Run only the Vite client; needs no workspace and no databricks.env
    --help, -h      Display this help message

NOTES:
    - Requires examples/apps/<app>/databricks.env (copy from databricks.env.example
      and fill it in), unless --client-only. It is sourced into the shell so Vite's loadEnv('') and
      the server pick up the vars.
    - Runs 'pnpm install' automatically if node_modules is missing.
    - Ctrl+C to stop.

EXAMPLES:
    bash scripts/commands/gbx-app-dev.sh
    bash scripts/commands/gbx-app-dev.sh --app strata --client-only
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
        *)
            echo "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

APP_DIR="$PROJECT_ROOT/examples/apps/$APP"
ENV_FILE="$APP_DIR/databricks.env"
[ -d "$APP_DIR" ] || { echo "❌ examples/apps/$APP does not exist"; exit 2; }

cd "$APP_DIR" || exit 1

# Install deps if needed
[ -d node_modules ] || pnpm install

if [ -n "$CLIENT_ONLY" ]; then
    # Only the client: no workspace call, so no env file. The sources the drawers show are built first.
    [ -f scripts/extract_sources.mjs ] && node scripts/extract_sources.mjs --dev
    exec pnpm dev:client
fi

# Require + source the populated env file
[ -f "$ENV_FILE" ] || { echo "❌ examples/apps/$APP/databricks.env missing — copy databricks.env.example and fill it, or use --client-only"; exit 1; }
# A shell syntax error (an unfilled <placeholder> value) makes `source` stop at that line
# and silently drop every later var, so check it first.
bash -n "$ENV_FILE" || { echo "❌ examples/apps/$APP/databricks.env is not valid shell (an unfilled <placeholder>? leave unknown values empty)"; exit 1; }
set -a; source "$ENV_FILE"; set +a

exec pnpm dev
