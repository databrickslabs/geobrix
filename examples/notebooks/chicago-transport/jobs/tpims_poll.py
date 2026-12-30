"""Poll the public TPIMS truck-parking feeds and append one batch of snapshots to Delta (a scheduled job).

Run it as a Serverless Python-file task every 5 minutes for as long a history as you want; the series notebook
fits its occupancy profile from a short sample of this table and from your longer one when you have it.

Tables (in `--catalog`.`--schema`): `tpims_snapshots` (one row per site per fetch, plus an error row per failed
feed), `tpims_fetches` (one row per feed fetch with the raw payload), `tpims_sites` (the static sites, merged on
`site_id`, refreshed hourly).

The parsers are `chicago.tpims`, the same module the notebook uses. A Python-file task does not see the `chicago`
package unless you point it there: upload the whole `chicago-transport` folder (or just `chicago/` next to
`jobs/`) and either keep the two together, or pass `--package-dir <folder that holds chicago/>`, for example a
UC Volume path.

Parameters: `--catalog`, `--schema`, `--package-dir` (optional), `--force-static` (also refresh the sites now).
"""

import argparse
import importlib
import sys
from pathlib import Path


def _tpims(package_dir=None):
    """Import `chicago.tpims`: from `--package-dir`, else from the folder above this file, else as installed."""
    candidates = [package_dir] if package_dir else []
    try:
        candidates.append(str(Path(__file__).resolve().parent.parent))
    except NameError:  # no __file__ when the source is pasted into a notebook cell
        pass
    for c in candidates:
        if c and str(c) not in sys.path:
            sys.path.insert(0, str(c))
    try:
        return importlib.import_module("chicago.tpims")
    except ImportError as e:
        raise SystemExit(
            f"cannot import chicago.tpims ({e}). Upload the chicago/ folder beside jobs/ or pass --package-dir."
        ) from None


def run(spark, catalog, schema, force_static=False, package_dir=None, _get=None):
    """One poll into `catalog`.`schema`. Returns the number of snapshot rows written."""
    tpims = _tpims(package_dir)
    fq = f"`{catalog}`.`{schema}`"
    return tpims.poll_once(
        spark,
        f"{fq}.tpims_snapshots",
        f"{fq}.tpims_sites",
        fetches_table=f"{fq}.tpims_fetches",
        force_static=force_static,
        _get=_get,
    )


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--catalog", required=True)
    ap.add_argument("--schema", required=True)
    ap.add_argument("--package-dir", default=None)
    ap.add_argument("--force-static", action="store_true")
    a = ap.parse_args(argv)
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    run(spark, a.catalog, a.schema, a.force_static, a.package_dir)


if __name__ == "__main__":
    main()
