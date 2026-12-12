"""Stage every Strata source on the Volume in its published format: the `land` task of the strata_lf job.

Each source is fetched into a scratch folder under `raw/.tmp`, checked, and only then moved into `raw/<source>/`. A good
copy is never removed before its replacement is valid: a failed source keeps its last good copy, marked `stale` in
`<catalog>.<schema>.inventory`. The task exits 0 unless a source is `missing` (no copy at all).

    python land/land_task.py --catalog geospatial_docs --schema strata [--sources dem,naip]
"""

import argparse
import os
import shutil
import sys
import time
import uuid
from pathlib import Path


def _add_bundle_dirs():
    """Put the bundle folder on sys.path. A job task may have no `__file__`, so sys.path and the cwd are tried too."""
    here = globals().get("__file__")
    spots = [Path(here).resolve().parent.parent] if here else []
    for p in [*sys.path, os.getcwd()]:
        if p:
            spots += [Path(p), Path(p).parent]
    for spot in spots:
        if (spot / "land" / "sources.py").is_file():
            if str(spot) not in sys.path:
                sys.path.insert(0, str(spot))
            return
    raise ImportError("land/sources.py not found. Fix: deploy the bundle with its sync paths.")


_add_bundle_dirs()
from land import inventory, sources  # noqa: E402
from transformations import _config  # noqa: E402


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--sources", default="", help="comma list of sources to fetch; empty fetches all")
    return ap.parse_args(argv)


def _retry_io(fn, tries=10, wait=3):
    """A Volume read or rename can fail for a moment after a write (eventual consistency): try again."""
    for attempt in range(tries):
        try:
            return fn()
        except (FileNotFoundError, OSError):
            if attempt == tries - 1:
                raise
            time.sleep(wait)


def _walk(folder):
    for root, _dirs, names in os.walk(folder):
        for n in sorted(names):
            yield os.path.join(root, n)


def publish(spec, files, tmp_dir, dest_dir):
    """Check the fetched `files`, move them into `dest_dir` and drop what the new set replaces; return the file rows.

    Every file is validated first. Nothing in `dest_dir` changes unless all of them are valid. Each file moves with
    one rename on the same Volume, so a reader sees the old file or the new one.
    """
    check = sources.validator_for(spec)
    for f in files:
        if not _retry_io(lambda f=f: check(f)):
            raise ValueError(f"{os.path.basename(f)} is not a valid {spec.fmt} file")
    placed = []
    for f in files:
        rel = os.path.relpath(f, tmp_dir)
        target = os.path.join(dest_dir, rel)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        _retry_io(lambda f=f, target=target: os.replace(f, target))
        placed.append(
            {
                "path": target,
                "sha256": _retry_io(lambda t=target: inventory.sha256_of(t)),
                "bytes": os.path.getsize(target),
            }
        )
    keep = {p["path"] for p in placed}
    for old in list(_walk(dest_dir)):
        if old not in keep:
            os.remove(old)
    return placed


def stage_source(spec, raw_dir):
    """Fetch one source into `raw_dir/<name>/` and return its file rows."""
    tmp = os.path.join(raw_dir, ".tmp", f"{spec.name}-{uuid.uuid4().hex[:8]}")
    os.makedirs(tmp, exist_ok=True)
    try:
        files = spec.fetch(tmp)
        files = [os.path.abspath(f) for f in files]
        return publish(spec, files, tmp, os.path.join(raw_dir, spec.name))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def report_line(row, spec, facts):
    mb = (row["bytes"] or 0) / 1e6
    return f"{row['source']:<11} {row['status']:<8} {spec.fmt:<9} {mb:>9.1f} MB  {facts}"


def read_prev(spark, fq):
    try:
        rows = spark.table(fq).collect()
    except Exception:  # noqa: BLE001 - no inventory yet
        return {}
    return {r["source"]: r.asDict() for r in rows}


def write_inventory(spark, fq, rows):
    from pyspark.sql import Row

    data = [Row(**{k: r.get(k) for k in inventory.COLUMNS}) for r in rows]
    spark.createDataFrame(data, inventory.INVENTORY_DDL).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(fq)


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    cfg = _config.cfg_from_args(args)
    p = _config.paths_from(cfg)
    spark = SparkSession.builder.getOrCreate()
    fq = f"{p['catalog']}.{p['schema']}"
    for ddl in (
        f"CREATE SCHEMA IF NOT EXISTS {fq}",
        f"CREATE VOLUME IF NOT EXISTS {fq}.{p['volume']}",
    ):
        try:
            spark.sql(ddl)
        except Exception as exc:  # noqa: BLE001 - it may exist and the grant be narrower
            print(f"could not run `{ddl}`: {exc}")

    wanted = [s.strip() for s in args.sources.split(",") if s.strip()] or list(sources.SOURCES)
    unknown = [s for s in wanted if s not in sources.SOURCES]
    if unknown:
        raise SystemExit(f"unknown source(s): {', '.join(unknown)}. Fix: use one of {', '.join(sources.SOURCES)}.")

    prev = read_prev(spark, f"{fq}.inventory")
    os.makedirs(p["raw_dir"], exist_ok=True)
    results, secs = {}, {}
    for i, name in enumerate(wanted, start=1):
        spec = sources.SOURCES[name]
        t0 = time.monotonic()
        print(f"=== source {i} of {len(wanted)}: {name} ({spec.fmt}) ===", flush=True)
        try:
            results[name] = stage_source(spec, p["raw_dir"])
        except Exception as exc:  # noqa: BLE001 - one source failing must not stop the others
            print(f"=== {name} FAILED: {type(exc).__name__}: {exc}", flush=True)
            results[name] = exc
        secs[name] = time.monotonic() - t0

    formats = {n: s.fmt for n, s in sources.SOURCES.items()}
    planned = inventory.plan_rows(prev, results, formats=formats)
    facts = {}
    for name, row in planned.items():
        if row["status"] == "fresh":
            facts[name] = sources.describe(row["files"][0]["path"], sources.SOURCES[name])
            summary = sources.summarize(facts[name])
            extra = ""
            if name == "padus_nm":
                try:
                    extra = sources.blm_surface_stats(row["files"][0]["path"])
                    print(extra, flush=True)
                except Exception as exc:  # noqa: BLE001 - a report line, not a gate
                    extra = f"BLM stats failed: {type(exc).__name__}: {exc}"
            row["note"] = "; ".join(x for x in (summary, sources.NOTES.get(name), extra, row["note"]) if x)
    kept = [dict(v) for k, v in prev.items() if k not in planned]
    rows = kept + list(planned.values())

    print("\nsource      status   format          size  facts")
    for name in wanted:
        print(
            report_line(planned[name], sources.SOURCES[name], facts.get(name) or planned[name]["note"] or "")
            + f"  ({secs[name]:.0f} s)"
        )
    try:
        write_inventory(spark, f"{fq}.inventory", rows)
    except Exception as exc:  # noqa: BLE001 - the printed table is still the answer
        print(f"\ncould not write {fq}.inventory: {exc}")

    missing = [r["source"] for r in rows if r["status"] == "missing"]
    if missing:
        print(f"\nmissing: {', '.join(missing)}")
    return 1 if missing else 0


if __name__ == "__main__":
    # A Serverless task runs under IPython, where sys.exit(0) raises SystemExit and fails the task: exit only on failure.
    _rc = main()
    if _rc:
        sys.exit(_rc)
