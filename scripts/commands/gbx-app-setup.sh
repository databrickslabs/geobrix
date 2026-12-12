#!/bin/bash
# gbx:app:setup - One-time, idempotent setup for an app in examples/apps (default genie_map) that the DAB
# bundle can't express: grant the app's service principal access to the gold
# catalog/schema and verify the required UC secrets exist. Run AFTER `gbx:app:deploy` has created the app.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/common.sh"

APP="genie_map"

# --profile is required (no workspace is picked for you). The warehouse, catalog and schema
# default to the app's own local env file (databricks.env, gitignored), else flags are required.
PROFILE=""
APP_NAME=""
WAREHOUSE_ID=""
CATALOG=""
SCHEMA=""
# Read one KEY from databricks.env without sourcing it.
env_value() { [ -f "$ENV_FILE" ] && grep -E "^$1=" "$ENV_FILE" | tail -1 | cut -d= -f2- | tr -d '[:space:]"'"'"; }

show_help() {
  cat <<EOF
$(print_banner "🛠️  GeoBrix: Genie Map setup")

Idempotent setup for the parts of Genie Map that the DAB bundle cannot declare:
  - grants the app's service principal USE CATALOG / USE SCHEMA / SELECT on the
    gold schema (without these the viewport queries + Genie return 403/insufficient
    privileges)
  - verifies the Earthdata + Carbon Mapper UC secrets exist (pipeline needs them)
  - points at gbx:app:seed-genie for the Genie-Space instructions

USAGE:
    bash scripts/commands/gbx-app-setup.sh [OPTIONS]

OPTIONS:
    --profile <p>       CLI profile of the app's workspace (required)
    --app <name>        App folder under examples/apps (default: genie_map). A name that is not a folder
                        is read as --name, as before.
    --name <name>       The deployed app name (default: the folder name with - for _)
    --warehouse <id>    SQL warehouse id (default: DATABRICKS_WAREHOUSE_ID in databricks.env)
    --catalog <c>       Gold catalog (default: VITE_GOLD_CATALOG in databricks.env)
    --schema <s>        Gold schema (default: VITE_GOLD_SCHEMA in databricks.env, else vapor_eyes_lf)
    --help              Show this help

EXAMPLE:
    bash scripts/commands/gbx-app-setup.sh --profile <profile>
EOF
  exit 0
}

while [ $# -gt 0 ]; do
  case "$1" in
    --help|-h) show_help ;;
    --profile) PROFILE="$2"; shift 2 ;;
    --app) [ $# -ge 2 ] || { echo "Option --app needs a value" >&2; exit 2; }
           if [ -d "$PROJECT_ROOT/examples/apps/$2" ]; then APP="$2"; else APP_NAME="$2"; fi; shift 2 ;;
    --name) APP_NAME="$2"; shift 2 ;;
    --warehouse) WAREHOUSE_ID="$2"; shift 2 ;;
    --catalog) CATALOG="$2"; shift 2 ;;
    --schema) SCHEMA="$2"; shift 2 ;;
    *) echo "Unknown option: $1"; exit 1 ;;
  esac
done

APP_DIR="$PROJECT_ROOT/examples/apps/$APP"
ENV_FILE="$APP_DIR/databricks.env"
[ -d "$APP_DIR" ] || { echo "❌ examples/apps/$APP does not exist" >&2; exit 2; }
[ -n "$APP_NAME" ] || APP_NAME="${APP//_/-}"
[ -n "$WAREHOUSE_ID" ] || WAREHOUSE_ID="$(env_value DATABRICKS_WAREHOUSE_ID)"
[ -n "$CATALOG" ] || CATALOG="$(env_value VITE_GOLD_CATALOG)"
[ -n "$SCHEMA" ] || SCHEMA="$(env_value VITE_GOLD_SCHEMA)"
if [ -z "$SCHEMA" ]; then
  if [ "$APP" = "genie_map" ]; then SCHEMA="vapor_eyes_lf"; else SCHEMA="$APP"; fi
fi
if [ -z "$PROFILE" ]; then
  echo "❌ --profile is required (the CLI profile of the app's workspace). Use --help for usage." >&2
  exit 2
fi
if [ -z "$WAREHOUSE_ID" ] || [ -z "$CATALOG" ]; then
  echo "❌ --warehouse and --catalog are required unless databricks.env sets DATABRICKS_WAREHOUSE_ID and VITE_GOLD_CATALOG." >&2
  exit 2
fi

set -e
print_banner "🛠️  $APP setup (profile=$PROFILE, ${CATALOG}.${SCHEMA})"

# --- 1. Resolve the app's service principal ---------------------------------
echo "→ Resolving app service principal for '$APP_NAME'..."
SP=$(databricks apps get "$APP_NAME" -p "$PROFILE" -o json \
  | python3 -c "import sys,json; d=json.load(sys.stdin); print(d.get('service_principal_client_id') or d.get('service_principal_id') or '')")
if [ -z "$SP" ]; then
  echo "❌ Could not resolve the app SP. Has the app been deployed (gbx:app:deploy)?"
  exit 1
fi
echo "   app SP = $SP"

# --- 2. Grant the SP access to the gold catalog/schema ----------------------
run_sql() {
  databricks api post /api/2.0/sql/statements -p "$PROFILE" \
    --json "{\"warehouse_id\":\"$WAREHOUSE_ID\",\"wait_timeout\":\"30s\",\"statement\":\"$1\"}" \
    | python3 -c "import sys,json; d=json.load(sys.stdin); s=d.get('status',{}); e=s.get('error'); print('   '+('OK' if not e else 'ERR: '+e.get('message','')[:120]))"
}
echo "→ Granting the app SP access to $CATALOG.$SCHEMA (idempotent)..."
run_sql "GRANT USE CATALOG ON CATALOG $CATALOG TO \`$SP\`"
run_sql "GRANT USE SCHEMA ON SCHEMA $CATALOG.$SCHEMA TO \`$SP\`"
run_sql "GRANT SELECT ON SCHEMA $CATALOG.$SCHEMA TO \`$SP\`"

# --- 3. Verify the UC secrets exist -----------------------------------------
if [ "$APP" = "genie_map" ]; then
echo "→ Checking UC secrets in $CATALOG.$SCHEMA..."
SECRETS=$(databricks secrets-uc list-secrets --catalog-name "$CATALOG" --schema-name "$SCHEMA" -p "$PROFILE" -o json 2>/dev/null \
  | python3 -c "import sys,json;
try:
  d=json.load(sys.stdin); s=d if isinstance(d,list) else d.get('secrets',[]); print(' '.join(sorted(x.get('name','') for x in s)))
except: print('')" )
for want in earthdata_token carbon_mapper_token; do
  if echo "$SECRETS" | grep -qw "$want"; then echo "   ✓ $want present"; else
    echo "   ⚠ $want MISSING — create it with:"
    echo "     databricks secrets-uc create-secret $want $CATALOG $SCHEMA \"<TOKEN>\" -p $PROFILE"
  fi
done
fi

set +e
# --- 4. Point at the Genie-space seeding step ------------------------------
if [ -f "$APP_DIR/docs/GENIE-SPACE.md" ]; then
cat <<EOF

Next: the Genie Space instructions + example SQL are written by
  bash scripts/commands/gbx-app-seed-genie.sh --app $APP --profile $PROFILE
(gbx:app:deploy runs it after every deploy; source: examples/apps/$APP/docs/GENIE-SPACE.md).
See docs/SETUP.md for the full runbook.
EOF
fi
echo "✅ Setup complete."
