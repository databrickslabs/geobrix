# gbx:bench:native-storage

Time a native `GEOMETRY(4326)` Delta column against WKB on one SQL warehouse: files read, bytes read and execution time.

It builds three tables of the same rows in the same files: `GEOMETRY(4326)`, WKB, and WKB with four bounding-box columns. It runs a selective `st_intersects` filter at three sizes and a spatial join, in rotated order over several rounds. The numbers come from the warehouse's query history, not from a timer. See [the performance page](../../docs/docs/api/performance.mdx).

**Usage:** `bash scripts/commands/gbx-bench-native-storage.sh <prepare|detail|run|drop> --profile <name> --warehouse <id> --schema <catalog.schema> [options]`

**Options:**
- `--profile <name>`: the Databricks CLI profile. Required.
- `--warehouse <id>`: the SQL warehouse. Required. Use one you own.
- `--schema <catalog.schema>`: where the tables go. Required.
- `--prefix <name>`: the table name prefix. Default `nb_storage`.
- `--source <table>`: the source rows: WKT in `geometry`, plus `longitude`, `latitude`, `area_in_meters` and `confidence`.
- `--files <n>`: files per table. Default 64.
- `--copies <n>`: repeat the source `n` times, each copy moved 4 degrees east. Default 1. The filters meet copy 0 only.
- `--rounds <n>`: rounds of `run`. The median of rounds 2 to `n` is reported. Default 5.
- `--queries <csv>`: `filter-tiny`, `filter-small`, `filter-medium`, `join`. Default all.
- `--out <file>`: write the raw rows of `run` as JSON.
- `--log <path>`: write the output to a log (a filename goes to `test-logs/<name>`).
- `--help`, `-h`: show the help.

**Actions:**
- `prepare`: build the tables. Run it once per size.
- `detail`: print the file count and size of each table.
- `run`: time the queries.
- `drop`: remove the tables.

**Examples:**
- `bash scripts/commands/gbx-bench-native-storage.sh prepare --profile P --warehouse W --schema main.scratch`
- `bash scripts/commands/gbx-bench-native-storage.sh run --profile P --warehouse W --schema main.scratch --rounds 6`
- `bash scripts/commands/gbx-bench-native-storage.sh prepare --profile P --warehouse W --schema main.scratch --copies 12 --files 768 --prefix nb_storage_x12`

**Limits:**
- A query avoids the warehouse's result cache because a literal changes each round. Round 1 warms the disk cache and is not reported.
- Query history lags a statement by seconds to a minute. `run` waits up to five minutes for the rows.
