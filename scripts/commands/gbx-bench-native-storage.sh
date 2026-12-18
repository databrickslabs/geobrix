#!/bin/bash
# gbx:bench:native-storage — time a native GEOMETRY column against WKB for file skipping and a spatial join, on one SQL warehouse.
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/common.sh"

ARGS=()
LOG_PATH=""

show_help() {
    show_banner "gbx:bench:native-storage"
    cat <<'EOF'
Compare a native GEOMETRY(4326) Delta column with WKB (and WKB plus bounding-box columns) on one SQL warehouse: files read, bytes read
and execution time of a selective st_intersects filter at three sizes and of a spatial join. The numbers come from the warehouse's
query history. Run it on a warehouse you own; it creates and drops tables in the schema you name.

Usage: bash scripts/commands/gbx-bench-native-storage.sh <prepare|detail|run|drop> --profile <name> --warehouse <id> --schema <catalog.schema> [options]
Options:
  --profile <name>     Databricks CLI profile (required)
  --warehouse <id>     SQL warehouse id (required)
  --schema <c.s>       catalog.schema of the tables (required)
  --prefix <name>      table name prefix (default nb_storage)
  --source <table>     source table with WKT in `geometry`, `longitude`, `latitude`, `area_in_meters`, `confidence`
  --files <n>          files per table (default 64)
  --copies <n>         repeat the source n times, each copy moved east (default 1)
  --rounds <n>         rounds of `run`; the median of rounds 2 to n is reported (default 5)
  --queries <csv>      queries of `run` (filter-tiny, filter-small, filter-medium, join; default all)
  --out <file>         write the raw rows of `run` as JSON
  --log <path>         Tee output under test-logs/
  --help, -h           Show help
EOF
}

while [[ $# -gt 0 ]]; do case $1 in
    --log) LOG_PATH=$(resolve_log_path "$2"); shift 2 ;;
    --help|-h) show_help; exit 0 ;;
    *) ARGS+=("$1"); shift ;;
esac; done

cd "$PROJECT_ROOT"
show_banner "gbx:bench:native-storage"
setup_log_file "$LOG_PATH"
run_in_pyrx_venv "python -m databricks.labs.gbx.bench.native_storage ${ARGS[*]}"
exit $?
