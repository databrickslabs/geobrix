"""The Zerobus target `telemetry_raw` and the grants the app's service principal needs.

Zerobus writes into a Delta table that already exists, so this table is made once, here, and is not a dataset of the pipeline.
The table has no column default: Zerobus refuses a table with one ("column default values are not supported for ingestion").
The producer sends `gauge_id`, `ts` and `payload`, so `ingested_at` stays null. The silver `telemetry` fills it with the
time the Delta file landed (`_metadata.file_modification_time`), which is the time the arrival latency is measured from.
A table made earlier with a default must be dropped and made again: `CREATE TABLE IF NOT EXISTS` does not change it.

    python ingest/raw_table.py --catalog <catalog> --schema <schema>                  # create the table
    python ingest/raw_table.py --catalog <catalog> --schema <schema> --grant-app <app name>
    python ingest/raw_table.py --catalog <catalog> --schema <schema> --grant-to <application id>

The grant step runs after the app is deployed: the application id of the app's service principal is asked of the app
(`--grant-app`), and is not written into the bundle.
"""

import argparse
import os
import re
import sys
from pathlib import Path

RAW = "telemetry_raw"
_APPLICATION_ID = re.compile(r"^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$")


def fq(catalog, schema, name):
    return f"{catalog}.{schema}.{name}"


def create_sql(catalog, schema):
    """The DDL of `telemetry_raw`: a VARIANT payload, and no column default (Zerobus refuses one)."""
    return (
        f"CREATE TABLE IF NOT EXISTS {fq(catalog, schema, RAW)} (\n"
        "  gauge_id STRING COMMENT 'The gauge: a USGS monitoring location id',\n"
        "  ts TIMESTAMP COMMENT 'When the producer sent the reading',\n"
        "  payload VARIANT COMMENT 'The reading as sent: value, unit, parameter, lon, lat, site_name, source_ts',\n"
        "  ingested_at TIMESTAMP COMMENT 'Not sent by the producer: null here; telemetry.ingested_at is the time the row landed'\n"
        ")\n"
        "COMMENT 'Zerobus target: one row for each reading the app sends'"
    )


def grant_sql(catalog, schema, application_id):
    """The grants of the app's service principal, which Zerobus signs in as: write and read `telemetry_raw`, read the rest."""
    if not _APPLICATION_ID.match(application_id or ""):
        raise ValueError(f"not an application id (a UUID): {application_id!r}")
    to = f"`{application_id}`"
    return [
        f"GRANT USE CATALOG ON CATALOG {catalog} TO {to}",
        f"GRANT USE SCHEMA ON SCHEMA {catalog}.{schema} TO {to}",
        f"GRANT MODIFY, SELECT ON TABLE {fq(catalog, schema, RAW)} TO {to}",
        f"GRANT SELECT ON TABLE {fq(catalog, schema, 'gauges_latest')} TO {to}",
        f"GRANT SELECT ON TABLE {fq(catalog, schema, 'telemetry')} TO {to}",
    ]


def app_application_id(name):
    """The application id of the service principal behind a Databricks App."""
    from databricks.sdk import WorkspaceClient

    app = WorkspaceClient().apps.get(name)
    if not app.service_principal_client_id:
        raise RuntimeError(f"app {name!r} has no service principal yet; deploy it first")
    return app.service_principal_client_id


def _run(spark, statement):
    spark.sql(statement)
    print(f"ok: {statement.splitlines()[0]}", flush=True)


def _add_bundle_dirs():
    """Put the bundle folder on sys.path. A job task may have no `__file__`, so sys.path and the cwd are tried too."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "transformations" / "_config.py").is_file():
            if str(spot) not in sys.path:
                sys.path.insert(0, str(spot))
            return
    raise ImportError("transformations/_config.py not found. Fix: deploy the bundle with its sync paths.")


def main(argv=None):
    _add_bundle_dirs()
    from transformations import _config

    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--grant-app", default="", help="grant the service principal of this Databricks App")
    ap.add_argument("--grant-to", default="", help="grant this application id (a UUID)")
    ns = ap.parse_args(argv)
    c = _config.cfg_from_args(ns)

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    _run(spark, create_sql(c["catalog"], c["schema"]))
    target = ns.grant_to or (app_application_id(ns.grant_app) if ns.grant_app else "")
    if not target:
        return
    missing = []
    for statement in grant_sql(c["catalog"], c["schema"], target):
        try:
            _run(spark, statement)
        except Exception as exc:  # noqa: BLE001 - a table the pipeline has not made yet is reported, not fatal
            if "TABLE_OR_VIEW_NOT_FOUND" not in str(exc):
                raise
            missing.append(statement.split(" ON TABLE ")[1].split(" TO ")[0])
    if missing:
        print(f"not granted yet (run the pipeline, then this step again): {', '.join(missing)}", flush=True)


if __name__ == "__main__":
    main()
