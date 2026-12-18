"""Shared mechanics of the sample downloaders that fetch plain HTTP files.

Each asset is fetched on the driver with ``core._http.download`` (the host is checked against the downloader's
allow-list on every redirect) into local scratch, validated there, then written whole to the Volume by
``_volume_io.publish_file`` (sizes checked, retried with a backoff, never a write at an offset): a failed or truncated
fetch never leaves a partial file under the final name. A file already present and valid is kept unless ``force``, and
a ``RunManifest`` beside the files records each one, so a re-run fetches only what is missing or fails its check. The
result is the six-column contract of ``EarthdataClient`` and ``StacClient``.
"""

import os
import re
import shutil
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Callable, Iterable, Mapping, Optional, Sequence, Tuple

from databricks.labs.gbx import progress
from databricks.labs.gbx.core import _http
from databricks.labs.gbx.core._retry import _retry_transient
from databricks.labs.gbx.ds._listing import to_local_path
from databricks.labs.gbx.ds._scratch import gc_stale_scratch
from databricks.labs.gbx.progress import format_elapsed
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir
from databricks.labs.gbx.sample import _volume_io as V

RESULT_DDL = (
    "item_id string, asset_name string, out_file_path string, out_file_sz long, "
    "is_out_file_valid boolean, last_update timestamp"
)
FLOOR_BYTES = 1024
SCRATCH_TTL_S = 6 * 3600  # a scratch folder this old was left by a run that was killed
Asset = Tuple[
    str, str, str, str
]  # (item_id, asset_name, href, file name under out_dir)


def _spark(spark):
    if spark is not None:
        return spark
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession()


def asset_row(item_id: str, asset_name: str, path: Optional[str], valid: bool) -> tuple:
    exists = bool(path) and os.path.exists(path)
    return (
        item_id,
        asset_name,
        path if exists else None,
        os.path.getsize(path) if exists else 0,
        bool(valid and exists),
        datetime.now(),
    )


def netcdf_valid(variable: Optional[str] = None) -> Callable[[str], bool]:
    """A validator: the file opens as NetCDF and (when given) holds ``variable``."""

    def check(path: str) -> bool:
        if not os.path.exists(path) or os.path.getsize(path) <= FLOOR_BYTES:
            return False
        try:
            import netCDF4

            with netCDF4.Dataset(path) as ds:
                return variable is None or variable in ds.variables
        except Exception:  # noqa: BLE001 - an unreadable file is invalid
            return False

    return check


def parquet_valid(columns: Sequence[str] = ()) -> Callable[[str], bool]:
    """A validator: the file opens from its Parquet footer, holds a row and (when given) every column in ``columns``.

    A cut-short file has no footer, so it is invalid and fetched again."""
    required = set(columns)

    def check(path: str) -> bool:
        if not os.path.exists(path) or os.path.getsize(path) <= FLOOR_BYTES:
            return False
        try:
            import pyarrow.parquet as pq

            pf = pq.ParquetFile(path)
            return required <= set(pf.schema_arrow.names) and pf.metadata.num_rows > 0
        except Exception:  # noqa: BLE001 - an unreadable file is invalid
            return False

    return check


def raster_valid(path: str) -> bool:
    """A raster (a GeoTIFF or COG) that opens and decodes a window."""
    if not os.path.exists(path) or os.path.getsize(path) <= FLOOR_BYTES:
        return False
    from databricks.labs.gbx.stac._download import read_validate

    return read_validate(path)


def _sleep(seconds: float) -> None:
    time.sleep(seconds)  # looked up at call time, so a test can replace it


def _fetch_to_local(
    href, tmp, allowed_hosts, fetch, expected_size, probe, attempts, backoff, sleep
) -> Optional[BaseException]:
    """Fetch ``href`` to the local file ``tmp``, trying again on a transient error. Returns None when it landed, else
    the last error. A full local disk raises ``LocalDiskFull`` at once."""
    error: Optional[BaseException] = None
    resigned = False
    for attempt in range(1, attempts + 1):
        try:
            url = href() if callable(href) else href
            size = expected_size
            if probe and size is None:
                size = (getattr(fetch, "probe", None) or _http.probe_range)(
                    url, allowed_hosts=allowed_hosts
                ).size
            V.wait_for_space(V.space_needed(size), sleep=sleep)
            kw = {"expected_size": size} if size is not None else {}
            (fetch or _http.download)(url, tmp, allowed_hosts=allowed_hosts, **kw)
            if size is not None and os.path.getsize(tmp) != size:
                raise OSError(
                    f"{_label(url)}: {os.path.getsize(tmp)} bytes, expected {size}"
                )
            return None
        except (
            OSError,
            ValueError,
        ) as exc:  # an HTTP error, a refused host or a short read
            if V.is_disk_full(
                exc
            ):  # a full disk stays full: stop the run, do not retry
                if isinstance(exc, V.LocalDiskFull):
                    raise
                raise V.LocalDiskFull(
                    f"{_label(href)}: the local disk is full ({exc.__class__.__name__}). "
                    "Fix: lower workers, free local disk, or set GBX_LOCAL_TEMP_DIR to a bigger disk."
                ) from None
            error = exc
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if callable(href) and status in (401, 403) and not resigned:
                resigned = True  # a signed href that expired: sign it again, once
                continue
            if attempt == attempts or not V.is_transient(exc):
                break
            sleep(max(backoff * 2 ** (attempt - 1), _retry_after(exc)))
    return error


def fetch_asset(
    href,
    dest: str,
    validate: Callable[[str], bool],
    allowed_hosts: Sequence[str],
    force: bool = False,
    fetch=None,
    expected_size: Optional[int] = None,
    expected_sha256: Optional[str] = None,
    ledger: Optional[V.RunManifest] = None,
    attempts: int = 3,
    backoff: float = 2.0,
    sleep=None,
    probe: bool = False,
) -> bool:
    """Make ``dest`` a valid copy of ``href``; return whether ``dest`` is valid. An error a downloader raises on
    purpose (not an ``OSError`` or ``ValueError``, for example a day missing from an archive) propagates.

    The href is fetched whole to local disk, checked there with ``validate``, then written whole to ``dest`` by
    ``_volume_io.publish_file`` (a Volume is never written at an offset). A transient fetch error is tried again, up
    to ``attempts`` times with a backoff; ``href`` may be a function that returns the href, called on each try, for an
    href that expires. ``probe`` asks the server for the file's size first, so a short read is caught and tried again.
    A write that does not land whole raises ``VolumeWriteError``. A file the ``ledger`` (a ``RunManifest``) holds as
    current is kept without a read.
    """
    sleep = sleep or _sleep
    if not force:
        if ledger is not None and ledger.is_current(dest):
            ledger.touch(dest)
            return True
        recorded = ledger is not None and ledger.key(dest) in ledger.entries
        if not recorded and validate(
            dest
        ):  # a file the manifest holds that fails its check is fetched again
            if ledger is not None:
                ledger.record(
                    dest, "ok", os.path.getsize(dest), None, source=_label(href)
                )
            return True
    local_dir = new_local_temp_dir("gbx_fetch_")
    try:
        tmp = os.path.join(local_dir, os.path.basename(dest))
        error = _fetch_to_local(
            href,
            tmp,
            allowed_hosts,
            fetch,
            expected_size,
            probe,
            attempts,
            backoff,
            sleep,
        )
        if error is not None:
            print(
                f"... {_label(href)}: not fetched ({type(error).__name__}: {_http.redact_urls(error)})"
            )
            ok = validate(dest)
            if ledger is not None and not ok:
                ledger.record(
                    dest, "failed", source=_label(href), error=_http.redact_urls(error)
                )
            return ok
        if not validate(tmp):
            print(f"... {_label(href)}: fetched file is not valid; kept out of {dest}")
            ok = validate(dest)
            if ledger is not None and not ok:
                ledger.record(
                    dest, "failed", source=_label(href), error="not valid after fetch"
                )
            return ok
        try:
            size, sha = V.publish_file(
                tmp,
                dest,
                expected_size=expected_size,
                expected_sha256=expected_sha256,
                sleep=sleep,
                backoff=backoff,
            )
        except V.VolumeWriteError as exc:
            if ledger is not None:
                ledger.record(dest, "failed", source=_label(href), error=str(exc))
            raise
        if ledger is not None:
            ledger.record(dest, "ok", size, sha, source=_label(href))
        return True
    finally:
        shutil.rmtree(local_dir, ignore_errors=True)


def part_name(part: Optional[Tuple[int, int]]) -> Optional[str]:
    """``(k, n)`` (the k-th of n parts, from 0) as the name of its manifest file, or None."""
    if part is None:
        return None
    k, n = part
    if not (isinstance(k, int) and isinstance(n, int) and 0 <= k < n):
        raise ValueError(f"part must be (k, n) with 0 <= k < n, got {part!r}")
    return f"part-{k}-of-{n}"


def select_part(items: Sequence, part: Optional[Tuple[int, int]], key=None) -> list:
    """The items of part ``(k, n)``: sorted by ``key`` and dealt out round robin, so n parts together are every item
    once, whatever order the caller built the list in."""
    items = sorted(items, key=key) if key else sorted(items)
    seen = set()
    items = [  # a duplicate would land in two parts and be fetched twice at once
        i
        for i in items
        if (k := (key(i) if key else i)) not in seen and not seen.add(k)
    ]
    if part is None:
        return items
    part_name(part)  # validates
    k, n = part
    return items[k::n]


def aoi_box_and_shape(aoi):
    """``(bbox, shape)`` of an AOI that is a bbox ``(minx, miny, maxx, maxy)``, a GeoJSON polygon string or a GeoJSON
    dict (a Feature too). ``shape`` is a shapely geometry, or None for a bbox."""
    import json

    if isinstance(aoi, (list, tuple)):
        return tuple(float(v) for v in aoi), None
    from shapely.geometry import shape as _shape

    doc = json.loads(aoi) if isinstance(aoi, str) else aoi
    geom = doc.get("geometry", doc) if isinstance(doc, dict) else doc
    shp = _shape(geom)
    return tuple(shp.bounds), shp


def _retry_after(exc) -> float:
    """The seconds a server asked to wait (``Retry-After``, at most 2 minutes), or 0."""
    try:
        return min(120.0, float(exc.response.headers.get("Retry-After")))
    except (AttributeError, TypeError, ValueError):
        return 0.0


def _label(href) -> str:
    """The href for a message or a manifest entry: a function href is named by its ``source`` attribute. Never a query
    string or a fragment, which can hold a signed token."""
    text = (
        str(getattr(href, "source", "<signed href>")) if callable(href) else str(href)
    )
    return _http.redact_urls(text).split("?", 1)[0].split("#", 1)[0]


def _check_landed(done: dict, n: int, ledger, sleep) -> dict:
    """``{path: problem}`` for each file of the run that is claimed valid and is not whole on the Volume, by ``stat``."""
    landed: dict = {}
    problems: dict = {}
    for i in range(n):
        if not done[i][3]:
            continue
        path = done[i][2]
        entry = ledger.entries.get(ledger.key(path)) if ledger else None
        if entry and entry.get("status") == "ok" and isinstance(entry.get("size"), int):
            landed[path] = entry["size"]
        else:  # a file with no entry: its size is what one retried stat reads
            try:
                landed[path] = _retry_transient(
                    lambda p=path: os.stat(p).st_size, path=path
                )
            except OSError:
                problems[path] = "missing"
    problems.update(V.verify_landed(landed, sleep=sleep or _sleep))
    return problems


def fetch_rows(
    assets: Iterable[Asset],
    out_dir: str,
    validate,
    allowed_hosts,
    force: bool = False,
    fetch=None,
    label: str = "download",
    workers: int = 1,
    manifest=True,
    sizes: Optional[Mapping[str, int]] = None,
    sha256s: Optional[Mapping[str, str]] = None,
    probe: bool = False,
    strict: bool = False,
    attempts: int = 3,
    backoff: float = 2.0,
    sleep=None,
    part: Optional[str] = None,
) -> list:
    """Fetch every asset into ``out_dir`` and return one result tuple each (the rows of ``RESULT_DDL``).

    ``workers`` files are fetched at once (default 1, in order). ``manifest`` is True for the default, one file in
    ``<out_dir>/_gbx_manifest/`` (named by ``part`` when given, so parts that run at once in one folder each keep
    their own), a path, a ``RunManifest``, or False for none: a file it holds as current is not fetched again. Scratch
    folders older than ``SCRATCH_TTL_S`` that an earlier, killed run left beside the files are removed first. ``sizes`` and ``sha256s`` map a file name to what the source says it is. After the run every file is
    checked by ``stat`` with a retry. A file whose write did not land raises ``VolumeWriteError`` once the others have
    been tried and the manifest written; ``strict`` also raises ``FetchFailed`` for a file that could not be fetched.
    """
    out_dir = to_local_path(out_dir)
    assets = list(assets)
    for a in assets:  # a name comes from a caller's rows: it stays inside the folder
        if not V.safe_key(a[3]):
            raise ValueError(
                f"{a[3]!r} is not a path inside {out_dir}. Fix: a file name is relative and has no '..'."
            )
    sizes, sha256s = sizes or {}, sha256s or {}
    ledger = _ledger(manifest, out_dir, part)
    for parent in {os.path.dirname(os.path.join(out_dir, a[3])) for a in assets}:
        gc_stale_scratch(parent, ttl_seconds=SCRATCH_TTL_S)
    n = len(assets)
    t0 = time.monotonic()
    done: dict = {}
    write_errors: list = []

    def one(i: int) -> None:
        item_id, asset_name, href, name = assets[i]
        dest = os.path.join(out_dir, name)
        try:
            with progress.step(f"{label}: file {i + 1} of {n} ({name})") as st:
                ok = fetch_asset(
                    href,
                    dest,
                    validate,
                    allowed_hosts,
                    force=force,
                    fetch=fetch,
                    expected_size=sizes.get(name),
                    expected_sha256=sha256s.get(name),
                    ledger=ledger,
                    attempts=attempts,
                    backoff=backoff,
                    sleep=sleep,
                    probe=probe,
                )
                st.note(
                    f"{os.path.getsize(dest) / 1e6:.1f} MB"
                    if os.path.isfile(dest)
                    else "not fetched"
                )
            done[i] = (item_id, asset_name, dest, ok)
        except V.VolumeWriteError as exc:
            write_errors.append((name, str(exc)))
            done[i] = (item_id, asset_name, dest, False)

    try:
        if workers > 1 and n > 1:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                list(pool.map(one, range(n)))
        else:  # driver-side, sequential Volume I/O
            for i in range(n):
                one(i)
        # a listing can lag a write, so every file of the run is checked by its own path
        problems = _check_landed(done, n, ledger, sleep)
        for path, problem in problems.items():
            write_errors.append((os.path.basename(path), f"after the write: {problem}"))
            if ledger is not None:
                ledger.record(path, "failed", error=problem)
        for i in range(n):
            if done[i][2] in problems:
                done[i] = done[i][:3] + (False,)
    finally:
        if ledger is not None:
            if ledger.flush(
                finished=True
            ):  # only once this run's file is on the Volume
                ledger.prune_redundant()
    rows = [asset_row(*done[i]) for i in range(n)]
    if n:
        print(
            f"... {label}: {n} file(s) done in {format_elapsed(time.monotonic() - t0)}",
            flush=True,
        )
    if write_errors:
        err = V.VolumeWriteError(
            f"{len(write_errors)} file(s) did not land whole on the Volume: "
            + "; ".join(f"{a}: {b}" for a, b in write_errors[:3])
            + ". Fix: run it again; the manifest keeps what landed, so only these are fetched."
        )
        err.rows = rows  # the result of every file of the run, for a caller that goes on with the next batch
        raise err
    if strict:
        V.raise_if_failed(
            (assets[i][3], "not valid or not fetched")
            for i in range(n)
            if not done[i][3]
        )
    return rows


def _ledger(manifest, out_dir: str, part: Optional[str] = None):
    if manifest is False or manifest is None:
        return None
    if isinstance(manifest, V.RunManifest):
        return manifest
    return V.RunManifest(
        out_dir, None if manifest is True else str(manifest), part=part
    )


def fetch_all(
    assets: Iterable[Asset],
    out_dir: str,
    validate,
    allowed_hosts,
    force: bool = False,
    fetch=None,
    spark=None,
    label: str = "download",
    **kw,
):
    """Fetch every asset into ``out_dir`` and return one result row each. Prints ``... <label>: file i of n
    (<name>)`` when a file starts, a heartbeat while it downloads, and ``done in ..., <size>`` at its end.
    ``kw`` is ``fetch_rows``'s: ``workers``, ``manifest``, ``sizes``, ``sha256s``, ``probe``, ``strict`` ...
    """
    rows = fetch_rows(
        assets,
        out_dir,
        validate,
        allowed_hosts,
        force=force,
        fetch=fetch,
        label=label,
        **kw,
    )
    return _spark(spark).createDataFrame(rows, RESULT_DDL)


def discover_frame(assets: Iterable[Asset], spark=None):
    return _spark(spark).createDataFrame(
        [(i, a, h) for i, a, h, _ in assets],
        "item_id string, asset_name string, href string",
    )


def _quote_table(name: str) -> str:
    """A table name with each dot-separated part in backticks. A part already quoted keeps its text, an escaped
    (doubled) backtick and a dot inside it included; a bare part has any backtick in it doubled.
    """
    out = []
    for part in re.findall(r"`(?:[^`]|``)*`|[^.]+", name):
        if len(part) > 1 and part[0] == part[-1] == "`":
            out.append(part)
        else:
            out.append("`" + part.replace("`", "``") + "`")
    return ".".join(out)


def repair_rows(
    target,
    assets: Iterable[Asset],
    out_dir: str,
    validate,
    allowed_hosts,
    where: str = "is_out_file_valid = false",
    fetch=None,
    spark=None,
):
    """Re-fetch the rows of ``target`` (a table name or a DataFrame) that match ``where``. A table is updated in
    place by ``(item_id, asset_name)``; the repaired rows are returned either way."""
    spark = _spark(spark)
    df = spark.table(target) if isinstance(target, str) else target
    want = {
        (r["item_id"], r["asset_name"])
        for r in df.where(where).select("item_id", "asset_name").collect()
    }
    todo = [a for a in assets if (a[0], a[1]) in want]
    fixed = fetch_all(
        todo,
        out_dir,
        validate,
        allowed_hosts,
        force=True,
        fetch=fetch,
        spark=spark,
        label="repair",
    )
    if isinstance(target, str) and todo:
        view = f"_gbx_repaired_{uuid.uuid4().hex}"  # one per call: two repairs in a session never share a view
        fixed.createOrReplaceTempView(view)
        try:
            spark.sql(
                f"MERGE INTO {_quote_table(target)} t USING {view} u "
                "ON t.item_id = u.item_id AND t.asset_name = u.asset_name WHEN MATCHED THEN UPDATE SET "
                "out_file_path = u.out_file_path, out_file_sz = u.out_file_sz, "
                "is_out_file_valid = u.is_out_file_valid, last_update = u.last_update"
            )
        finally:
            spark.catalog.dropTempView(view)
    return fixed
