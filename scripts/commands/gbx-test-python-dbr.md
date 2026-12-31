# gbx:test:python-dbr

Run Python Databricks Runtime (DBR) integration tests.

## Purpose

Executes Databricks-specific integration tests that require DBR SQL functions (`st_*` spatial functions, Databricks GEOMETRY types, etc.). These tests are **completely isolated** from regular unit tests and are **excluded** from:

- Regular CI/CD pipelines
- Coverage reporting  
- Automated test runs
- GitHub workflow triggers

## Usage

```bash
# Run all DBR tests
gbx:test:python-dbr

# Run specific test file
gbx:test:python-dbr --path readers/test_dbr_examples.py

# Run tests with specific marker
gbx:test:python-dbr --markers databricks

# Run with verbose output
gbx:test:python-dbr --verbose

# Save output to log file
gbx:test:python-dbr --log dbr-tests.log

# Run on a running DBR cluster instead of the local container
gbx:test:python-dbr --cluster-id <id> --profile oauth-fe --path readers/

# Run on a new DBR 18 job cluster, or on Serverless environment 6
gbx:test:python-dbr --new-cluster 18.x-scala2.13 --wheel <env5 wheel> --profile oauth-fe --path formats/
gbx:test:python-dbr --serverless --wheel <env6 wheel> --profile oauth-fe --path formats/
```

## Options

| Option | Description |
|--------|-------------|
| `--path PATH` | Run specific test path (file or directory). With a Databricks run, several paths may be given, separated by commas |
| `--markers MARKERS` | Run tests matching pytest markers |
| `--verbose, -v` | Show verbose output |
| `--log FILE` | Save output to log file |
| `--cluster-id ID` | Run the tests on this running Databricks cluster. The cluster needs the geobrix wheel and JAR as libraries. |
| `--new-cluster [VER]` | Run on a new classic job cluster of runtime VER (default `19.x-scala2.13`), ended with the run. Pass `--wheel`: the env5 wheel for DBR 17.3 and 18, the env6 wheel for DBR 19. |
| `--serverless` | Run on Serverless (environment `--env-version`, default 6) with `--wheel`. |
| `--env-version N` | Serverless environment version (default 6). |
| `--jar VOLPATH` | With `--new-cluster`: the GeoBrix JAR on a Volume, installed as a cluster library. Without it a classic run has no JVM level, and the forced JVM forms skip. Refused with `--cluster-id` or `--serverless`. |
| `--extras CSV` | With `--serverless`: the geobrix extras to install. Default: the runner's `stac,vizx`. Pass `zarr,vizx` for a test that needs obstore. Refused without `--serverless`. |
| `--extra-deps CSV` | More pip requirements. With `--serverless`: added after `pytest`, which is always installed. On a classic cluster (`--new-cluster`, `--cluster-id`): a first `%pip` cell installs them on every node. A specifier keeps its commas (`a>=1,<2,b` is two requirements) and so does an extras list (`pkg[a,b]` is one). |
| `--env K=V` | Set an environment variable in the notebook before pytest starts. Repeatable. A bare `K` with no `=` is refused. The value is stored as text in the notebook uploaded to the workspace, so never pass a secret this way. |
| `--spark-conf KEY=VALUE` | With `--new-cluster`: a Spark config set on the cluster before its first session. Repeatable. Refused without `--new-cluster`. |
| `--wheel VOLPATH` | The geobrix env wheel on a Volume (for `--new-cluster` and `--serverless`). |
| `--ws-dir WSPATH` | Workspace folder of the generated notebook (one per run when runs overlap). |
| `--run-name LABEL` | Label added to the job run's name (`gbx-nb:gbx_dbr_docs_tests [LABEL]`), so overlapping runs can be told apart in the Jobs UI. |
| `--profile NAME` | Databricks CLI profile for a Databricks run. Required with it. |
| `--timeout-min N` | Time limit of the Databricks run in minutes (default 60). |
| `--dry-run` | Print the runner arguments (`RUN_ARGS: ...`) and exit 0. Nothing runs. |
| `--help, -h` | Show help message |

## Running on a cluster

- The command packs `docs/tests-dbr/python` into a generated notebook and runs it with `gbx:test:notebooks-serverless`.
- The notebook unpacks the tests on the driver and runs pytest there, in the notebook process, with `GBX_DBR_CLUSTER=1`.
- With that variable the `spark` fixture uses the cluster session. It does not build a local session or look for the JAR.
- `--path` and `--markers` apply as in a local run. A failing test fails the run.
- Pass exactly one of `--cluster-id`, `--new-cluster` and `--serverless`.
- `--new-cluster [VER]` runs on a classic job cluster made for the run (default `19.x-scala2.13`). It installs `--wheel` as a cluster library and ends with the run.
- `--serverless` runs on Serverless environment `--env-version` (default 6), with `--wheel` and pytest in the environment.
- Pass the env wheel that fits the runtime: env5 for DBR 17.3 and 18, env6 for DBR 19 and environment 6.
- Runs launched at the same time need their own `--ws-dir`.
- `--dry-run` prints the runner arguments and exits. Nothing runs, and nothing is uploaded.
- Every Databricks run prints a `PACKED:` line: the number of files in the notebook, and the doc-test twin when it is packed.
- The command never logs in. Use a profile that is valid. It starts a cluster only for `--new-cluster`.

## Requirements

⚠️ **These tests require a Databricks Runtime environment:**

- Databricks SQL functions (`st_geomfromwkb`, `st_transform`, `st_area`, etc.)
- Databricks GEOMETRY types
- GeoBrix JAR with all dependencies
- Sample data mounted at `/Volumes/`

**These tests will NOT work in:**
- Standard Apache Spark (open-source)
- Local development environments
- CI/CD pipelines (GitHub Actions, etc.)

## Test Markers

Tests are organized with pytest markers:

- `@pytest.mark.databricks` - Requires DBR SQL functions
- `@pytest.mark.spatial_sql` - Uses DBR spatial SQL functions  
- `@pytest.mark.integration` - Full integration tests

## Test Location

- **Tests**: `docs/tests-dbr/python/`
- **Config**: `docs/tests-dbr/pytest.ini`
- **Examples**: `docs/tests-dbr/python/*/dbr_*.py`

## Isolation Details

### What is Excluded

1. **GitHub Workflows**: `.github/workflows/doc-tests.yml` explicitly excludes `docs/tests-dbr/**`
2. **Pytest Discovery**: `docs/tests/pytest.ini` uses `testpaths = python` (not `tests-dbr`)
3. **Coverage Reporting**: `docs/tests/pytest.ini` omits `../tests-dbr/*` from coverage
4. **Separate Config**: `docs/tests-dbr/pytest.ini` has its own configuration (no coverage enabled)

### How to Run

DBR tests can ONLY be run:

1. **Manually** via `gbx:test:python-dbr` command
2. **In Databricks workspace** with DBR environment
3. **Via Databricks Asset Bundles (DAB)** (see `DATABRICKS-INTEGRATION-TESTING.md`)

## Examples

### Run All DBR Tests

```bash
gbx:test:python-dbr
```

### Run Specific Module

```bash
# Run all reader DBR tests
gbx:test:python-dbr --path readers/

# Run specific test file
gbx:test:python-dbr --path api/test_dbr_gridx_functions_sql.py
```

### Run by Marker

```bash
# Run only spatial SQL tests
gbx:test:python-dbr --markers spatial_sql

# Run all databricks tests
gbx:test:python-dbr --markers databricks
```

### Save Results

```bash
# Save to log file
gbx:test:python-dbr --log test-logs/dbr-$(date +%Y%m%d).log

# With verbose output
gbx:test:python-dbr --verbose --log dbr-detailed.log
```

## Related Commands

- `gbx:test:python-docs` - Run regular Python unit tests (excludes DBR)
- `gbx:coverage:python-docs` - Coverage for unit tests (excludes DBR)
- `gbx:docker:exec` - Execute commands in Docker container

## Documentation

For more information on DBR integration testing strategy, see:
- `docs/tests-dbr/README.md` - DBR test organization
- `docs/tests/DATABRICKS-INTEGRATION-TESTING.md` - Full DBR testing guide

## Notes

- ✅ **Isolated**: DBR tests never run with unit tests
- ✅ **No Coverage**: DBR tests excluded from coverage reporting
- ✅ **No CI/CD**: GitHub workflows ignore `docs/tests-dbr/`
- ✅ **Manual Only**: Must be explicitly invoked
- ⚠️ **Requires DBR**: Will fail in standard Spark environments
