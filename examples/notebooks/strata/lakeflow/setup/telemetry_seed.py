"""Give a fresh workspace its gauge history: the `seed` task of strata_lf_setup.

On the workspace the talk was rehearsed on, `gauges_latest` (the newest reading and the trend of each gauge) holds the readings of
earlier replays. A fresh workspace has none, so the screening's `gauges_falling` and the agent's answer would be empty until someone
replayed the file. This task writes the replay file's readings into `telemetry_raw` once, at the time each was recorded
(`ts = source_ts`) and with `ingested_at` NULL, which marks a row the app did not send. The live act is unchanged: the app's dots read
the last hour of `telemetry_raw` by `ts`, so these older rows stay dark, and the reset job deletes only the rows the app sent
(`ingested_at IS NOT NULL`). A table that already holds seed rows is left as it is.

    python setup/telemetry_seed.py --catalog <c> --schema <s> --volume <v>
"""

import argparse
import os
import sys
from pathlib import Path


def say(msg):
    print(msg, flush=True)


def newest_replay(names):
    """The replay file the app sends: the newest `usgs_<date>.jsonl` by name (the date sorts as text), or None."""
    files = sorted(n for n in names if n.startswith("usgs_") and n.endswith(".jsonl"))
    return files[-1] if files else None


def seeded_sql(table):
    return f"SELECT count(*) AS n FROM {table} WHERE ingested_at IS NULL"


def seed_sql(table, path):
    """One INSERT of the replay file's lines into `telemetry_raw`, as the gauges recorded them."""
    return (
        f"INSERT INTO {table} (gauge_id, ts, payload, ingested_at)\n"
        "SELECT gauge_id, to_timestamp(ts) AS ts,\n"
        "  parse_json(to_json(named_struct('value', value, 'unit', unit, 'parameter', parameter, 'lon', lon, 'lat', lat,\n"
        "    'site_name', site_name, 'source_ts', ts))) AS payload,\n"
        "  CAST(NULL AS TIMESTAMP) AS ingested_at\n"
        f"FROM json.`{path}`\n"
        "WHERE gauge_id IS NOT NULL AND ts IS NOT NULL"
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", default="strata")
    ap.add_argument("--volume", default="data")
    ns = ap.parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    table = f"{ns.catalog}.{ns.schema}.telemetry_raw"
    folder = f"/Volumes/{ns.catalog}/{ns.schema}/{ns.volume}/replay"
    have = spark.sql(seeded_sql(table)).collect()[0]["n"]
    if have:
        say(f"SEED {table}: {have} seed rows already, left as they are")
        return
    name = newest_replay(os.listdir(folder) if os.path.isdir(folder) else [])
    if not name:
        raise SystemExit(f"no replay file usgs_<date>.jsonl in {folder}. Fix: run the replay_fixture task of strata_lf_job first.")
    spark.sql(seed_sql(table, f"{folder}/{name}"))
    n = spark.sql(seeded_sql(table)).collect()[0]["n"]
    say(f"SEED {table}: {n} readings of {name}, at the times they were recorded")


if __name__ == "__main__":
    _here = globals().get("__file__")
    if _here:
        sys.path.insert(0, str(Path(_here).resolve().parent.parent))
    main()
