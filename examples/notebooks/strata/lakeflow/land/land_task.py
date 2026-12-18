"""Stage every Strata source on the Volume in its published format: the `land` task of the strata_lf job.

Each source is fetched into a scratch folder under `raw/.tmp`, checked as a whole, and only then swapped into
`raw/<source>/` as one folder. The old folder stays until the swap has worked, so a failed source keeps its last good
copy, marked `stale` in `<catalog>.<schema>.inventory`. A source whose current copy is valid and younger than
`--max-age-days` is kept, not fetched again, unless `--force` is given. The task exits 0 unless a source is `missing`
(no copy at all) or the inventory could not be written.

    python land/land_task.py --catalog <catalog> --schema <schema> [--sources dem,naip] [--force] [--max-age-days 7]
"""

import argparse
import os
import shutil
import sys
import time
import uuid
from datetime import datetime, timezone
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
from land import emit_secret, inventory, sources  # noqa: E402
from transformations import _config  # noqa: E402

TMP_DIR = ".tmp"
TMP_MAX_AGE_S = 6 * 3600  # a scratch folder older than this is left over from a run that died
OLD_SUFFIX = ".old"
# A source that may fail without failing the task: the methane layer is a raster extra, and the talk runs without it.
OPTIONAL = ("emit",)


def _truthy(value):
    return str(value).strip().lower() in ("1", "true", "yes", "y")


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    _config.add_cfg_args(ap)
    ap.add_argument("--sources", default="", help="comma list of sources to fetch; empty fetches all")
    ap.add_argument("--force", nargs="?", const="true", default="false", help="fetch even a young, valid copy")
    ap.add_argument("--max-age-days", type=float, default=7.0, help="a valid copy younger than this is kept")
    ap.add_argument("--usgs-api-key-secret", default="strata/usgs-api-key", help="the secret scope/key of the USGS Water Data API key; empty: anonymous")
    ap.add_argument("--emit-secret-scope", default="", help="the secret scope (or <catalog>.<schema>) of the Earthdata token; empty skips EMIT")
    ap.add_argument("--emit-secret-key", default="", help="the key of the Earthdata token in that scope; empty skips EMIT")
    return ap.parse_args(argv)


# --- the Volume -----------------------------------------------------------------------------------------------------


def _walk(folder):
    for root, _dirs, names in os.walk(folder):
        for n in sorted(names):
            yield os.path.join(root, n)


def _retry_io(fn, tries=10, wait=3.0):
    """A Volume read can fail for a moment after a write (eventual consistency): try again."""
    for attempt in range(tries):
        try:
            return fn()
        except OSError:
            if attempt == tries - 1:
                raise
            time.sleep(wait)


def rmtree_retry(path, tries=5, wait=2.0):
    """Remove a folder, trying again while the Volume refuses; return whether it is gone."""
    for attempt in range(tries):
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.exists(path):
            return True
        if attempt < tries - 1:
            time.sleep(wait)
    print(f"... could not remove {path}; a later run will sweep it", flush=True)
    return False


def sweep_tmp(raw_dir, now=None, max_age_s=TMP_MAX_AGE_S, specs=None):
    """Tidy `raw/.tmp` at the start of a run; return `(restored, removed)` names.

    A `<source>-<run>.old` folder is a copy a swap set aside. It goes back, whatever its age, when `raw/<source>` is missing
    (the run died between the two renames) or, with `specs`, does not validate: the bad folder is set aside as
    `<source>-<run>.bad`. It is dropped only when the current folder is there and valid. Any other entry older than
    `max_age_s` is left over from a run that died.
    """
    root = os.path.join(raw_dir, TMP_DIR)
    restored, removed = [], []
    if not os.path.isdir(root):
        return restored, removed
    now = time.time() if now is None else now
    for name in sorted(os.listdir(root)):
        path = os.path.join(root, name)
        if name.endswith(OLD_SUFFIX):
            source = name[: -len(OLD_SUFFIX)].rsplit("-", 1)[0]
            dest = os.path.join(raw_dir, source)
            spec = (specs or {}).get(source)
            good = os.path.exists(dest) and (spec is None or scan_volume(spec, raw_dir, hash_files=False) is not None)
            if not good:
                if os.path.exists(dest):
                    os.replace(dest, os.path.join(root, f"{source}-{uuid.uuid4().hex[:8]}.bad"))
                os.replace(path, dest)
                restored.append(name)
                print(f"... restored {dest} from {name}", flush=True)
                continue
        if now - os.path.getmtime(path) > max_age_s:
            if rmtree_retry(path) if os.path.isdir(path) else _remove_file(path):
                removed.append(name)
    return restored, removed


def _remove_file(path):
    try:
        os.remove(path)
        return True
    except OSError:
        return False


def swap_in(stage, dest, old):
    """Make `stage` the folder `dest`. The folder it replaces is set aside at `old` and removed only after the swap."""
    had_old = os.path.isdir(dest)
    if had_old:
        os.replace(dest, old)
    try:
        os.replace(stage, dest)
    except BaseException:
        if had_old:
            os.replace(old, dest)  # put the last good copy back
        raise
    if had_old:
        rmtree_retry(old)


def publish(spec, files, stage, dest, old):
    """Check the fetched `files` as a whole, then swap their folder `stage` in as `dest`; return the file rows.

    Every file must pass the source's validator before anything changes under `dest`. The rows (path, sha256, bytes) name
    the files at their final place.
    """
    if not files:
        raise ValueError(f"{spec.name}: the fetch returned no files, so the copy on the Volume is left as it is")
    check = sources.validator_for(spec)
    wanted = {os.path.abspath(f) for f in files}
    for f in sorted(wanted):
        if not check(f):
            raise ValueError(f"{os.path.basename(f)} is not a valid {spec.fmt} file")
    for f in list(_walk(stage)):
        if os.path.abspath(f) not in wanted:
            os.remove(f)  # a stray file of the fetch is not part of the source
    rows = [
        {
            "path": os.path.join(dest, os.path.relpath(f, stage)),
            "sha256": _retry_io(lambda f=f: inventory.sha256_of(f)),
            "bytes": os.path.getsize(f),
        }
        for f in sorted(wanted)
    ]
    swap_in(stage, dest, old)
    return rows


def stage_source(spec, raw_dir):
    """Fetch one source into `raw_dir/.tmp/<name>-<run>/new`, publish it as `raw_dir/<name>/`, return its file rows."""
    run = uuid.uuid4().hex[:8]
    tmp_root = os.path.join(raw_dir, TMP_DIR)
    run_dir = os.path.join(tmp_root, f"{spec.name}-{run}")
    stage = os.path.join(run_dir, "new")
    old = os.path.join(tmp_root, f"{spec.name}-{run}{OLD_SUFFIX}")
    os.makedirs(stage, exist_ok=True)
    try:
        files = [os.path.abspath(f) for f in spec.fetch(stage)]
        return publish(spec, files, stage, os.path.join(raw_dir, spec.name), old)
    finally:
        rmtree_retry(run_dir)


def scan_volume(spec, raw_dir, hash_files=True):
    """What `raw/<source>/` holds, if it is a valid copy: `(file rows, fetched_at from the newest mtime)` or None."""
    dest = os.path.join(raw_dir, spec.name)
    if not os.path.isdir(dest):
        return None
    files = list(_walk(dest))
    if not files:
        return None
    check = sources.validator_for(spec)
    if not all(check(f) for f in files):
        return None
    rows = [
        {
            "path": f,
            "sha256": _retry_io(lambda f=f: inventory.sha256_of(f)) if hash_files else None,
            "bytes": os.path.getsize(f),
        }
        for f in files
    ]
    newest = max(os.path.getmtime(f) for f in files)
    return rows, datetime.fromtimestamp(newest, tz=timezone.utc)


# --- the inventory --------------------------------------------------------------------------------------------------


def _is_not_found(exc):
    text = str(exc)
    cond = getattr(exc, "getCondition", None) or getattr(exc, "getErrorClass", None)
    try:
        text += " " + str(cond()) if cond else ""
    except Exception:  # noqa: BLE001
        pass
    return "TABLE_OR_VIEW_NOT_FOUND" in text or "table or view not found" in text.lower()


def read_prev(spark, fq):
    """The last inventory, `{source: row}`. A table that does not exist yet is `{}`; any other error stops the task."""
    try:
        rows = spark.table(fq).collect()
    except Exception as exc:  # noqa: BLE001
        if _is_not_found(exc):
            return {}
        raise RuntimeError(
            f"could not read {fq}: {type(exc).__name__}: {str(exc)[:300]}. Fix: run the task again; "
            "it will not replace the inventory it cannot read."
        ) from exc
    return {r["source"]: r.asDict() for r in rows}


def write_inventory(spark, fq, rows):
    from pyspark.sql import Row

    data = [Row(**{k: r.get(k) for k in inventory.COLUMNS}) for r in rows]
    spark.createDataFrame(data, inventory.INVENTORY_DDL).write.mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(fq)


def _disk_bytes(path):
    """The bytes under `path` (a file or a folder)."""
    if os.path.isdir(path):
        return sum(os.path.getsize(f) for f in _walk(path))
    return os.path.getsize(path)


def reconcile(prev, specs, raw_dir):
    """`prev` with a row rebuilt from the Volume for each source whose row is missing or points at nothing.

    The Volume is the truth and the inventory is a report of it: files from a run that died before it wrote the table,
    or a table that is empty or gone, still make the last good copy. A row whose path holds a different number of bytes
    than the row says (a run that swapped and died before it wrote the table) is rebuilt too.
    """
    out = dict(prev)
    for spec in specs:
        row = out.get(spec.name) or {}
        if row.get("path") and row.get("status") in ("fresh", "stale") and os.path.exists(row["path"]):
            if row.get("bytes") is None or _disk_bytes(row["path"]) == row["bytes"]:
                continue
            print(
                f"... {spec.name}: the files differ from the inventory row; rebuilding it from the Volume", flush=True
            )
            out.pop(spec.name)
        found = scan_volume(spec, raw_dir)
        if found is None:
            continue
        files, mtime = found
        path, sha, size = inventory.combine(files)
        out[spec.name] = {
            "source": spec.name,
            "path": path,
            "format": spec.fmt,
            "bytes": size,
            "sha256": sha,
            "status": "fresh",
            "fetched_at": mtime,
            "note": "rebuilt from the files on the Volume",
        }
        print(f"... {spec.name}: no usable inventory row; rebuilt one from the Volume", flush=True)
    return out


def keep_decision(spec, prev_row, raw_dir, max_age_days, now):
    """A `Kept` result when the current copy is valid and younger than `max_age_days`, else None."""
    if not prev_row or prev_row.get("status") != "fresh" or not prev_row.get("path"):
        return None
    age = inventory.age_days(prev_row.get("fetched_at"), now)
    if age is None or age > max_age_days:
        return None
    found = scan_volume(spec, raw_dir, hash_files=False)
    if found is None:
        return None
    files, _ = found
    if sum(f["bytes"] for f in files) != prev_row.get("bytes"):
        return None  # not the copy the inventory describes
    if spec.current is not None and not spec.current(os.path.join(raw_dir, spec.name)):
        return None  # a copy cut to what the code no longer asks for (a window that moved)
    return inventory.Kept(
        prev_row["path"],
        prev_row.get("sha256"),
        prev_row.get("bytes"),
        prev_row["fetched_at"],
        prev_row.get("note"),
        age,
        max_age_days,
    )


def finalize(prev, results, formats, order, annotate=None, now=None):
    """`(rows, exit_code)` for the inventory after a run.

    `results` maps each source of the run to its files, a `Kept`, or the exception that stopped it. Rows of sources not in
    the run stay as they were. The exit code is 1 when any row of the table is `missing`, a source outside this run
    included: the table is the contract, so a subset run cannot hide a gap.
    """
    planned = inventory.plan_rows(prev, results, formats=formats, now=now)
    if annotate:
        annotate(planned)
    kept = {k: dict(v) for k, v in prev.items() if k not in planned}
    merged = {**kept, **planned}
    rank = {name: i for i, name in enumerate(order)}
    rows = sorted(merged.values(), key=lambda r: (rank.get(r["source"], len(rank)), r["source"]))
    return rows, (1 if any(r["status"] == "missing" and r["source"] not in OPTIONAL for r in rows) else 0)


def _annotate(planned, specs):
    """Put what the staged files are (CRS, rows, the fetch's own note) into each fresh row's note."""
    for name, row in planned.items():
        if row["status"] != "fresh" or not row["files"]:
            continue
        extra = ""
        try:
            facts = sources.describe(row["files"][0]["path"], specs[name])
            summary = sources.summarize(facts)
            if name == "padus_nm":
                extra = sources.blm_surface_stats(row["files"][0]["path"])
                print(extra, flush=True)
        except Exception as exc:  # noqa: BLE001 - a report line, not a gate: the row still gets written
            facts = {"error": f"{type(exc).__name__}: {exc}"}
            summary = f"describe failed: {facts['error']}"
        row["facts"] = facts
        row["note"] = "; ".join(x for x in (summary, sources.NOTES.get(name), extra, row["note"]) if x)


def report_line(row, fmt, facts):
    mb = (row["bytes"] or 0) / 1e6
    return f"{row['source']:<14} {row['status']:<8} {fmt:<10} {mb:>9.1f} MB  {facts}"


def run_land(spark, fq, raw_dir, wanted, specs, force=False, max_age_days=7.0, now=None):
    """Stage `wanted` sources, write the inventory, print the report; return the exit code."""
    now = now or datetime.now(timezone.utc)
    os.makedirs(raw_dir, exist_ok=True)
    sweep_tmp(raw_dir, specs=specs)
    prev = read_prev(spark, f"{fq}.inventory")
    prev = reconcile(prev, [specs[n] for n in wanted], raw_dir)

    results, secs = {}, {}
    for i, name in enumerate(wanted, start=1):
        spec = specs[name]
        t0 = time.monotonic()
        print(f"=== source {i} of {len(wanted)}: {name} ({spec.fmt}) ===", flush=True)
        kept = None if force else keep_decision(spec, prev.get(name), raw_dir, max_age_days, now)
        if kept is not None:
            print(f"... {name}: {kept.text()}", flush=True)
            results[name] = kept
        else:
            try:
                results[name] = stage_source(spec, raw_dir)
            except Exception as exc:  # noqa: BLE001 - one source failing must not stop the others
                print(f"=== {name} FAILED: {type(exc).__name__}: {exc}", flush=True)
                results[name] = exc
        secs[name] = time.monotonic() - t0

    formats = {n: s.fmt for n, s in specs.items()}
    planned_view = {}

    def annotate(planned):
        _annotate(planned, specs)
        planned_view.update(planned)

    rows, rc = finalize(prev, results, formats, list(specs), annotate=annotate, now=now)

    print("\nsource         status   format          size  facts")
    for name in wanted:
        row = planned_view.get(name) or next(r for r in rows if r["source"] == name)
        print(report_line(row, specs[name].fmt, row.get("facts") or row.get("note") or "") + f"  ({secs[name]:.0f} s)")
    try:
        write_inventory(spark, f"{fq}.inventory", rows)
    except Exception as exc:  # noqa: BLE001 - reported, and it fails the task: the table is this task's product
        print(f"\ncould not write {fq}.inventory: {type(exc).__name__}: {exc}")
        rc = 1

    missing = [r["source"] for r in rows if r["status"] == "missing"]
    if missing:
        print(f"\nmissing: {', '.join(missing)}")
    return rc


def _with_emit_token(spark, wanted, scope, key):
    """`wanted` without `emit` when there is no token to fetch it with: the reason and the Fix are printed, and the task goes on.

    With a token it is exported as `EARTHDATA_TOKEN` for the downloader; the value is never printed.
    """
    if "emit" not in wanted:
        return wanted
    token, reason = emit_secret.read_token(spark, scope, key)
    if token is None:
        print(f"=== emit SKIPPED: {reason}", flush=True)
        return [n for n in wanted if n != "emit"]
    emit_secret.export_token(token)
    print(f"... emit: the Earthdata token is read from the secret {scope}/{key}", flush=True)
    return wanted


def main(argv=None):
    from pyspark.sql import SparkSession

    args = parse_args(argv)
    sources.USGS_KEY_SECRET = args.usgs_api_key_secret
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

    wanted = [s.strip() for s in args.sources.split(",") if s.strip()] or [s for s in sources.SOURCES if s not in sources.SEPARATE]
    unknown = [s for s in wanted if s not in sources.SOURCES]
    if unknown:
        raise SystemExit(f"unknown source(s): {', '.join(unknown)}. Fix: use one of {', '.join(sources.SOURCES)}.")
    wanted = _with_emit_token(spark, wanted, args.emit_secret_scope, args.emit_secret_key)
    if not wanted:
        return 0
    return run_land(
        spark,
        fq,
        p["raw_dir"],
        wanted,
        sources.SOURCES,
        force=_truthy(args.force),
        max_age_days=args.max_age_days,
    )


if __name__ == "__main__":
    # A Serverless task runs under IPython, where sys.exit(0) raises SystemExit and fails the task: exit only on failure.
    _rc = main()
    if _rc:
        sys.exit(_rc)
