#!/bin/bash
# gbx:app:clear-cache - Empty the caches of a deployed app (POST /api/admin/cache/clear, with the profile's OAuth token)

# Edit-safe: bash reads a script as it runs, so an edit during a run shifts what it reads next. The body is one block that bash
# parses whole first; it ends in exit and nothing follows it.
{
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

source "$SCRIPT_DIR/common.sh"

APP="strata"
# --profile is required: no workspace is picked for you.
PROFILE=""
TARGET=""
NAME=""
LOG_ARG=""
ROUTE="/api/admin/cache/clear"

show_help() {
    cat <<EOF
$(print_banner "GeoBrix: Clear an app's cache")

Empty every cache the deployed app keeps on its server. It finds the app's URL, takes an OAuth token from the
profile, sends POST $ROUTE and prints the JSON the app answers: each cache, and how many entries it dropped.
It never signs in: a profile with no valid token fails and says so.

USAGE:
    bash scripts/commands/gbx-app-clear-cache.sh --profile <p> [OPTIONS]

OPTIONS:
    --profile <p>    Databricks CLI profile of the app's workspace (required; never chosen for you)
    --app <name>     App folder under examples/apps (default: strata)
    --target <t>     Bundle target the app was deployed with, dev or run (default: the bundle's default target)
    --name <name>    The deployed app name (default: the bundle's, for the target)
    --log <path>     Tee output to a log file (filename -> test-logs/<name>)
    --help, -h       Display this help message

NOTES:
    - The app name comes from 'databricks bundle summary' for the target, else from databricks.yml.
    - The URL comes from 'databricks apps get <name>'; the token from 'databricks auth token'.
    - This clears the server. The page's own caches (the browser's tiles, the map's sources) are cleared by the
      app's Clear cache button, in the header's more menu.
    - Exit 0 when every cache was emptied, 1 when the app refused, did not answer or a cache failed, 2 for bad options.

EXAMPLES:
    bash scripts/commands/gbx-app-clear-cache.sh --app strata --profile <profile>
    bash scripts/commands/gbx-app-clear-cache.sh --app strata --profile <profile> --target run
EOF
    exit 0
}

while [[ $# -gt 0 ]]; do
    case $1 in
        --help|-h) show_help ;;
        --profile) [ $# -ge 2 ] || { echo "Option --profile needs a value" >&2; exit 2; }; PROFILE="$2"; shift 2 ;;
        --app) [ $# -ge 2 ] || { echo "Option --app needs a value" >&2; exit 2; }; APP="$2"; shift 2 ;;
        --target) [ $# -ge 2 ] || { echo "Option --target needs a value" >&2; exit 2; }; TARGET="$2"; shift 2 ;;
        --name) [ $# -ge 2 ] || { echo "Option --name needs a value" >&2; exit 2; }; NAME="$2"; shift 2 ;;
        --log) [ $# -ge 2 ] || { echo "Option --log needs a value" >&2; exit 2; }; LOG_ARG="$2"; shift 2 ;;
        *) echo "Unknown option: $1" >&2; echo "Use --help for usage information" >&2; exit 2 ;;
    esac
done

if [ -z "$PROFILE" ]; then
    echo "--profile is required (the CLI profile of the app's workspace). Use --help for usage." >&2
    exit 2
fi
if [[ -n "$TARGET" && ! "$TARGET" =~ ^[A-Za-z0-9_-]+$ ]]; then
    echo "--target must be a bundle target name such as dev or run (got '$TARGET')" >&2
    exit 2
fi
APP_DIR="$PROJECT_ROOT/examples/apps/$APP"
[ -d "$APP_DIR" ] || { echo "examples/apps/$APP does not exist" >&2; exit 2; }
command -v python3 >/dev/null 2>&1 || { echo "python3 is needed to read the CLI's JSON" >&2; exit 1; }
command -v curl >/dev/null 2>&1 || { echo "curl is needed to call the app" >&2; exit 1; }

LOG_PATH="$(resolve_log_path "$LOG_ARG")"
[ -n "$LOG_PATH" ] && setup_log_file "$LOG_PATH"

WORK="$(mktemp -d "${TMPDIR:-/tmp}/gbx-clear-cache.XXXXXX")" || exit 1
trap 'rm -rf "$WORK"' EXIT

# One field of the JSON on stdin, by a dotted path; empty when it is not there.
json_get() {
    python3 -c '
import json, sys
try:
    v = json.load(sys.stdin)
except ValueError:
    sys.exit(0)
for k in sys.argv[1].split("."):
    v = v.get(k) if isinstance(v, dict) else None
print("" if v is None else v)
' "$1"
}

TARGET_ARGS=()
[ -n "$TARGET" ] && TARGET_ARGS=(--target "$TARGET")

# 1. The deployed app's name: the bundle's, for the target.
if [ -z "$NAME" ]; then
    SUMMARY="$(cd "$APP_DIR" && databricks bundle summary --profile "$PROFILE" ${TARGET_ARGS[@]+"${TARGET_ARGS[@]}"} -o json 2>/dev/null)"
    [ -n "$SUMMARY" ] && NAME="$(printf '%s' "$SUMMARY" | json_get "resources.apps.$APP.name")"
fi
if [ -z "$NAME" ]; then
    # No summary (the bundle needs its override file filled): the name in databricks.yml.
    NAME="$(python3 -c '
import re, sys
text = open(sys.argv[1], encoding="utf-8").read()
m = re.search(r"^\s+apps:\s*\n(?:\s*#.*\n)*\s+[\w-]+:\s*\n(?:\s*#.*\n)*\s+name:\s*[\"\x27]?([\w-]+)", text, re.M)
print(m.group(1) if m else "")
' "$APP_DIR/databricks.yml")"
fi
[ -n "$NAME" ] || { echo "Could not find the deployed app name: pass --name" >&2; exit 1; }
echo "App: $NAME  (profile $PROFILE, target ${TARGET:-default})"

# 2. Its URL.
APP_JSON="$(databricks apps get "$NAME" --profile "$PROFILE" -o json 2>"$WORK/apps.err")" || {
    echo "databricks apps get $NAME failed for profile $PROFILE:" >&2
    sed 's/^/  /' "$WORK/apps.err" >&2
    exit 1
}
URL="$(printf '%s' "$APP_JSON" | json_get url)"
URL="${URL%/}"
[ -n "$URL" ] || { echo "The app $NAME has no URL (is it deployed and running?)" >&2; exit 1; }
echo "URL: $URL"

# 3. A token from the profile. This never signs in; a profile without a valid token fails here.
TOKEN_JSON="$(databricks auth token --profile "$PROFILE" --timeout 30s -o json </dev/null 2>"$WORK/token.err")" || {
    echo "No token for profile $PROFILE:" >&2
    sed 's/^/  /' "$WORK/token.err" >&2
    echo "Sign in to the profile yourself, then run this again. This command does not sign in." >&2
    exit 1
}
TOKEN="$(printf '%s' "$TOKEN_JSON" | json_get access_token)"
[ -n "$TOKEN" ] || { echo "The CLI gave no access token for profile $PROFILE" >&2; exit 1; }

# 4. The call. The token goes in on stdin (curl -K -), so it is never in a process listing. A redirect is the login page: it is reported, not followed.
CODE="$(printf 'header = "Authorization: Bearer %s"\n' "$TOKEN" | curl -sS -K - --max-time 60 -o "$WORK/body" -w '%{http_code}' \
    -X POST -H 'Content-Type: application/json' -d '{}' "$URL$ROUTE")" || { echo "The call to $URL$ROUTE failed" >&2; exit 1; }

case "$CODE" in
    2??) ;;
    3??) echo "HTTP $CODE: the app sent the call to its login page, so the token was not accepted." >&2; exit 1 ;;
    401|403) echo "HTTP $CODE: the app refused the token of profile $PROFILE." >&2; exit 1 ;;
    404) echo "HTTP 404: the deployed app has no $ROUTE. Deploy a build that has it (gbx:app:deploy)." >&2; exit 1 ;;
    *) echo "HTTP $CODE from $URL$ROUTE:" >&2; head -c 600 "$WORK/body" >&2; echo >&2; exit 1 ;;
esac

# 5. What the app says: the JSON, and one line.
python3 -c '
import json, sys
body = open(sys.argv[1], encoding="utf-8").read()
try:
    d = json.loads(body)
except ValueError:
    print(body)
    sys.exit(1)
print(json.dumps(d, indent=2))
caches = d.get("caches", [])
failed = [c["name"] for c in caches if c.get("error")]
print("Cleared %s entries in %s caches on %s." % (d.get("total", 0), len(caches), sys.argv[2]))
if failed or d.get("ok") is False:
    print("These caches failed: %s" % ", ".join(failed or ["(not named)"]), file=sys.stderr)
    sys.exit(1)
' "$WORK/body" "$NAME"
exit $?
}
