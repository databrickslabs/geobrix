#!/bin/bash
# gbx:app:deploy - Build + deploy an app from examples/apps to Databricks Apps via DAB (default genie_map)

# Get the directory where this script is located
# Edit-safe: bash reads a script as it runs, so an edit during a run shifts what it reads next and can start the
# launcher twice. The body is one block that bash parses whole first; it ends in exit and nothing follows it.
{
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Source common utilities
source "$SCRIPT_DIR/common.sh"

APP="genie_map"

# --profile is required: no workspace is picked for you.
PROFILE=""
TARGET=""
LOG_ARG=""

# Help message
show_help() {
    cat << EOF
$(print_banner "🚀 GeoBrix: Deploy an app")

Build the app (pnpm build) and deploy to Databricks Apps via the DAB bundle.

USAGE:
    bash scripts/commands/gbx-app-deploy.sh [OPTIONS]

OPTIONS:
    --profile <p>    Databricks CLI profile of the target workspace (required)
    --app <name>     App folder under examples/apps (default: genie_map)
    --target <t>     Bundle target to deploy and run (e.g. dev or run for strata). Without it the bundle's
                     default target is used, as before: genie_map has no targets.
    --log <path>     Tee output to a log file (filename → test-logs/<name>)
    --help, -h       Display this help message

NOTES:
    - Requires examples/apps/<app>/databricks.env (copy from databricks.env.example
      and fill it in). It is sourced into the shell so the build picks up the vars.
    - Runs 'pnpm install' automatically if node_modules is missing.
    - Deploys the bundle at examples/apps/<app> (databricks.yml), then runs the app (the bundle resource key is the folder name).
    - Re-seeds the Genie Space only for an app that has docs/GENIE-SPACE.md (genie_map).

EXAMPLES:
    bash scripts/commands/gbx-app-deploy.sh --profile <profile>
    bash scripts/commands/gbx-app-deploy.sh --profile <profile> --log deploy.log
    bash scripts/commands/gbx-app-deploy.sh --app strata --profile <profile> --target run
EOF
    exit 0
}

# Parse arguments (before the env check so --help works without databricks.env)
while [[ $# -gt 0 ]]; do
    case $1 in
        --help|-h)
            show_help
            ;;
        --profile)
            PROFILE="$2"
            shift 2
            ;;
        --app)
            [ $# -ge 2 ] || { echo "Option --app needs a value" >&2; exit 2; }
            APP="$2"
            shift 2
            ;;
        --target)
            [ $# -ge 2 ] || { echo "Option --target needs a value" >&2; exit 2; }
            TARGET="$2"
            shift 2
            ;;
        --log)
            LOG_ARG="$2"
            shift 2
            ;;
        *)
            echo "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

if [ -z "$PROFILE" ]; then
    echo "❌ --profile is required (the CLI profile of the workspace to deploy to). Use --help for usage." >&2
    exit 2
fi

APP_DIR="$PROJECT_ROOT/examples/apps/$APP"
ENV_FILE="$APP_DIR/databricks.env"
[ -d "$APP_DIR" ] || { echo "❌ examples/apps/$APP does not exist" >&2; exit 2; }

# Optional logging
LOG_PATH="$(resolve_log_path "$LOG_ARG")"
[ -n "$LOG_PATH" ] && setup_log_file "$LOG_PATH"

cd "$APP_DIR" || exit 1

# Require + source the populated env file
[ -f "$ENV_FILE" ] || { echo "❌ examples/apps/$APP/databricks.env missing — copy databricks.env.example and fill it"; exit 1; }
# A shell syntax error (an unfilled <placeholder> value) makes `source` stop at that line
# and silently drop every later var, so check it first.
bash -n "$ENV_FILE" || { echo "❌ examples/apps/$APP/databricks.env is not valid shell (an unfilled <placeholder>? leave unknown values empty)"; exit 1; }
set -a; source "$ENV_FILE"; set +a

# Install deps if needed
[ -d node_modules ] || pnpm install

# Build (fail → abort before deploy)
pnpm build || exit 1

# Deploy + run the bundle (databricks.yml lives at the app root)
cd "$APP_DIR" || exit 1
# --target goes to both the deploy and the run; without it the bundle's default target is used.
TARGET_ARGS=()
[ -n "$TARGET" ] && TARGET_ARGS=(--target "$TARGET")
echo "Bundle target: ${TARGET:-(default)}"
databricks bundle deploy --profile "$PROFILE" ${TARGET_ARGS[@]+"${TARGET_ARGS[@]}"} || exit 1
databricks bundle run "$APP" --profile "$PROFILE" ${TARGET_ARGS[@]+"${TARGET_ARGS[@]}"}
RUN_RC=$?

# Only an app with a Genie-space source of truth has anything to re-seed.
if [ ! -f "$APP_DIR/docs/GENIE-SPACE.md" ]; then
    exit "$RUN_RC"
fi

# Re-seed the Genie Space instructions + example SQLs. The DAB genie_space
# resource re-applies only the table set on deploy, wiping any curated
# instructions/examples — gbx:app:seed-genie restores them from GENIE-SPACE.md.
# It resolves the space id + warehouse from 'bundle summary' for THIS profile,
# so it targets whatever workspace we just deployed to (no profile assumptions).
echo ""
echo "Re-seeding Genie Space instructions + examples (DAB wipes these on deploy)..."
bash "$SCRIPT_DIR/gbx-app-seed-genie.sh" --app "$APP" --profile "$PROFILE" ${TARGET_ARGS[@]+"${TARGET_ARGS[@]}"} \
    || echo "⚠️  Genie-space seed failed — run 'gbx:app:seed-genie --profile $PROFILE' manually (see docs/GENIE-SPACE.md)."
exit $?
}
