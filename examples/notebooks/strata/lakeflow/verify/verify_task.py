"""Check the workspace for what Strata needs and write the result: the `verify` task of the strata_lf job.

It prints a fixed-width table (RT warehouse, FILE type, Lakebase project, Zerobus endpoint, Genie, managed MCP, data
freshness) and writes `<catalog>.<schema>.verify_report`. It exits 0 unless `--strict` is given and a check is `missing`.

    python verify/verify_task.py --catalog geospatial_docs --schema strata [--strict]
"""

import argparse
import os
import sys
from pathlib import Path


def _add_bundle_dirs():
    """Put the bundle folder on sys.path. A job task may have no `__file__`, so sys.path and the cwd are tried too."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "verify" / "probes.py").is_file():
            if str(spot) not in sys.path:
                sys.path.insert(0, str(spot))
            return
    raise ImportError("verify/probes.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
from verify import probes  # noqa: E402


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--catalog", default="geospatial_docs")
    ap.add_argument("--schema", default="strata")
    ap.add_argument("--volume", default="data")
    ap.add_argument("--warehouse-id", dest="warehouse_id", default="", help="SQL warehouse; empty runs SQL on the task")
    ap.add_argument("--rt-warehouse-id", dest="rt_warehouse_id", default="")
    ap.add_argument("--lakebase-project", dest="lakebase_project", default="")
    ap.add_argument("--genie-space-id", dest="genie_space_id", default="")
    ap.add_argument("--region", default="", help="cloud region for the Zerobus endpoint; empty uses the metastore's")
    ap.add_argument("--zerobus-endpoint", dest="zerobus_endpoint", default="")
    ap.add_argument("--strict", action="store_true", help="exit non-zero when a check is missing")
    return ap.parse_args(argv)


def main(argv=None):
    from databricks.sdk import WorkspaceClient
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    cfg = vars(args)
    w = WorkspaceClient()
    spark = SparkSession.builder.getOrCreate()

    fq = f"{args.catalog}.{args.schema}"
    checks = probes.ensure_objects(spark, cfg) + probes.run_all(w, spark, cfg)
    print(probes.format_table(checks))

    try:
        spark.sql(probes.REPORT_DDL.format(fq=f"{fq}.verify_report"))
        spark.createDataFrame(
            probes.report_rows(checks), "name STRING, status STRING, detail STRING, checked_at TIMESTAMP"
        ).write.mode("overwrite").saveAsTable(f"{fq}.verify_report")
    except Exception as exc:  # noqa: BLE001 - the printed table is still the answer
        print(f"\ncould not write {fq}.verify_report: {probes._err(exc)}")

    missing = [c.name for c in checks if c.status == "missing"]
    if missing:
        print(f"\nmissing: {', '.join(missing)}")
    return 1 if (args.strict and missing) else 0


if __name__ == "__main__":
    # A Serverless task runs under IPython, where sys.exit(0) raises SystemExit and fails the task: exit only on failure.
    _rc = main()
    if _rc:
        sys.exit(_rc)
