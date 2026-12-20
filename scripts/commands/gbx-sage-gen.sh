#!/bin/bash
# gbx:sage:gen - write or check the example blocks, the skill resources, the catalog manifest and the catalog listing reports (host, curated venv)
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/common.sh"

show_help() {
    show_banner "GeoBrix: catalog listings, catalog manifest, example blocks and skill resources"
    echo "Usage: bash scripts/commands/gbx-sage-gen.sh [--write | --check] [--out <dir>] [--log <path>]"
    echo ""
    echo "  --write        Write the example blocks, the skill resources of skills/geobrix and the catalog manifest resources/catalog/sage/assets.yaml (the default without --out)"
    echo "  --check        Exit 1 when a block, a skill resource or the manifest is missing or out of date; with --out, also when the files in <dir> differ"
    echo "  --out <dir>    Write listings/<id>.md and <id>.json for the 37 listings, and README.md, to <dir>"
    echo "                 (a folder outside this repository)"
    echo "  --log <path>   Write output to a log file (filename -> test-logs/<name>)"
    echo "  --help         Show this help"
    echo ""
    echo "Runs on the host in the curated venv (gbx:venv:sync); no Docker."
}

ARGS=(); LOG_PATH=""
while [[ $# -gt 0 ]]; do
    case $1 in
        --write|--check) ARGS+=("$1"); shift ;;
        --out) [[ $# -ge 2 ]] || { echo "Option --out needs a folder" >&2; exit 2; }; ARGS+=("--out" "$2"); shift 2 ;;
        --log) [[ $# -ge 2 ]] || { echo "Option --log needs a value" >&2; exit 2; }; LOG_PATH=$(resolve_log_path "$2"); shift 2 ;;
        --help|-h) show_help; exit 0 ;;
        *) echo "Unknown option: $1" >&2; show_help; exit 2 ;;
    esac
done
setup_log_file "$LOG_PATH"
QUOTED=""
for a in "${ARGS[@]}"; do QUOTED+=" $(printf '%q' "$a")"; done
run_in_pyrx_venv "cd '$PROJECT_ROOT' && python scripts/sage/gen.py$QUOTED"
