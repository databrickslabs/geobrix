"""Recursive file listing with a regex filter (mirrors HadoopUtils.listAllHadoopFiles).

Local-filesystem only — fits FUSE-mounted UC Volumes (/Volumes/...). Returns
sorted absolute paths so partition ordering is deterministic.
"""

from __future__ import annotations

import os
import re
import time  # noqa: F401  # tests patch ``_listing.time.sleep``
from typing import Callable, Iterator, List, Optional

# the retry guard lives in the light core; callers keep importing it from here
from databricks.labs.gbx.core._retry import _retry_transient

# Schemes Hadoop already understands; leave their qualified form untouched.
_KNOWN_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.\-]*://?")


def is_empty_plan(partition) -> bool:
    """True for the placeholder Spark passes to ``read`` when ``partitions()`` planned nothing.

    It is ``None`` on OSS Spark and a bare ``InputPartition`` (no fields) on the Databricks runtime.
    A reader that gets it emits no rows.
    """
    from pyspark.sql.datasource import InputPartition

    return partition is None or type(partition) is InputPartition


def to_spark_uri(path: str) -> str:
    """Scheme-qualify a listed path to the form Hadoop's FileSystem produces on Databricks.

    ``binaryFile`` qualifies paths via the Hadoop FileSystem, so a Volume file comes
    back as ``dbfs:/Volumes/...``. The light reader lists bare FUSE paths
    (``os.path.abspath`` -> ``/Volumes/...``), which then fail to join (0 rows)
    against a binaryFile ``path`` column. This maps to the OUTPUT form (what
    ``listFiles`` returns), so the light ``source`` column matches.

    The bare path is still what we hand to rasterio for the actual read — only the
    emitted ``source`` column is qualified.

        /Volumes/...        -> dbfs:/Volumes/...   (UC Volumes; the xView case)
        /dbfs/...           -> dbfs:/...           (DBFS FUSE)
        dbfs:/...           -> unchanged
        file:/...           -> unchanged
        <scheme>://...      -> unchanged           (s3, abfss, gs, wasbs, http(s), ...)
        /<other local abs>  -> unchanged           (local dev/test paths not mangled)
        relative/no-slash   -> unchanged
    """
    if path.startswith("/Volumes/"):
        return f"dbfs:{path}"
    if path.startswith("/dbfs/"):
        return "dbfs:/" + path[len("/dbfs/") :]
    if path.startswith("dbfs:/") or path.startswith("file:/"):
        return path
    if _KNOWN_SCHEME.match(path):
        return path
    # Bare local absolute paths and relative paths are left as-is so local
    # dev/test reads (and their joins) are never mangled.
    return path


def to_local_path(path: str) -> str:
    """Strip a Spark/Hadoop scheme back to the bare FUSE path for a native open.

    Inverse of :func:`to_spark_uri`. Columns store the ``dbfs:``-qualified form
    (so light ``source`` columns join against binaryFile / heavy ``gdal``); but
    rasterio / pyogrio / ``os`` / GDAL open a *filesystem* path, and on Databricks
    a UC Volume is FUSE-mounted at ``/Volumes/...`` (no ``dbfs:`` scheme). So every
    light path-CONSUMPTION site strips the scheme right before the native open.

    ``to_local_path(to_spark_uri(p)) == p`` holds exactly for the ``/Volumes``
    case (the operational one). For ``/dbfs`` the round trip lands on the
    equivalent FUSE location but not the identical string, because ``dbfs:/x`` and
    ``/dbfs/x`` denote the same DBFS path (``dbfs:/x`` is FUSE-mounted at
    ``/dbfs/x``). Object-store / remote schemes are GDAL/rasterio-native and are
    left untouched — stripping them would break the open.

        dbfs:/Volumes/...   -> /Volumes/...   (UC Volumes FUSE; the xView case)
        dbfs:/foo           -> /foo           (DBFS FUSE)
        file:/tmp/x         -> /tmp/x         (local filesystem)
        <scheme>://...      -> unchanged      (s3, s3a, abfss, gs, wasbs, http(s), ...)
        /vsi.../...         -> unchanged      (GDAL virtual filesystem, incl. /vsimem/)
        /<other local abs>  -> unchanged      (local dev/test paths not mangled)
        relative/no-slash   -> unchanged
    """
    if path.startswith("dbfs:/"):
        return path[len("dbfs:") :]
    if path.startswith("file:/"):
        return path[len("file:") :]
    # Object-store / remote schemes (s3, abfss, gs, wasbs, http(s), ...) and GDAL
    # /vsi... virtual paths are read natively by GDAL/rasterio — leave them as-is.
    return path


def _hidden(name: str) -> bool:
    """Spark's file sources skip names starting with ``.`` or ``_``."""
    return name.startswith((".", "_"))


def _walk_parallel(
    root: str,
    skip: Optional[Callable[[str], bool]],
    pattern: "re.Pattern",
    threads: int,
) -> List[str]:
    """The files under ``root`` (as ``os.walk`` finds them: a link to a folder is not entered) whose full path
    matches ``pattern``, with the folders read on a pool, each read guarded by :func:`_retry_transient`.
    """
    from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait

    def scan(folder: str):
        """The folder's files and subfolders; a ``PermissionError`` is returned, not raised, so it is not retried."""
        try:
            return _scan(folder)
        except PermissionError as exc:
            return exc

    def _scan(folder: str):
        files, folders = [], []
        with os.scandir(folder) as entries:
            for entry in entries:
                if skip is not None and skip(entry.name):
                    continue
                if entry.is_dir():
                    if not entry.is_symlink():
                        folders.append(entry.path)
                else:
                    files.append(entry.path)
        return files, folders

    if not os.path.isdir(root):
        return []
    out: List[str] = []
    with ThreadPoolExecutor(max_workers=threads) as pool:
        pending = {pool.submit(_retry_transient, lambda: scan(root))}
        while pending:
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            for fut in done:
                result = fut.result()
                if isinstance(result, PermissionError):
                    raise result
                files, folders = result
                out += [f for f in files if pattern.match(f)]
                pending |= {
                    pool.submit(_retry_transient, lambda d=d: scan(d)) for d in folders
                }
    return out


def list_files(
    path: str,
    filter_regex: str = ".*",
    recursive: bool = True,
    raise_on_empty: bool = True,
    skip_hidden: bool = False,
    skip: Optional[Callable[[str], bool]] = None,
    threads: int = 1,
) -> List[str]:
    """Return sorted absolute file paths under ``path`` whose full path matches ``filter_regex``.

    Args:
        path:           Root directory or single file; accepts ``dbfs:``/``file:`` schemes.
        filter_regex:   Full-path regex applied via ``re.match`` (anchored at start; use
                        ``$`` to anchor at end, e.g. ``r".*\\.tif$"``). Default ``".*"``
                        matches everything.
        recursive:      When True (default) descend into subdirectories via ``os.walk``.
                        When False, enumerate only the top-level entries of *path* via
                        ``os.listdir``.
        raise_on_empty: When True (default) raise :class:`FileNotFoundError` if no files
                        match.  When False return an empty list instead (callers that want
                        to check emptiness themselves, e.g. existence checks).
        skip_hidden:    When True, skip files and folders whose name starts with ``.`` or
                        ``_``, and never descend into such folders (Spark's file-source
                        convention, which :func:`first_file` always follows). A ``path``
                        that names a file is returned as is.

        skip:           A predicate on a file or folder name that replaces the ``skip_hidden``
                        rule, in every traversal (serial, parallel and flat): a name it accepts
                        is left out, and a folder it accepts is never entered (so
                        ``lambda n: n.startswith(".")`` skips dotted names only).
        threads:        With ``recursive`` and more than 1, the folders are listed on that many
                        threads (a breadth-first walk, each folder one task). A UC Volume answers
                        a folder read in about 25 ms, so a tree of hundreds of folders is
                        seconds long when listed one after the other. The result is the same
                        sorted list. A folder that cannot be read raises (after the retries of
                        :func:`_retry_transient`; a ``PermissionError`` at once, never retried)
                        where the serial ``os.walk`` leaves it out: a listing that silently lacks
                        a folder is wrong for a caller that must see every file.

    Both the recursive and non-recursive traversal paths are wrapped in
    :func:`_retry_transient` so UC Volume FUSE eventual-consistency
    ``FileNotFoundError``/``OSError`` transients are retried automatically.

    Returns:
        Sorted list of absolute local paths whose full path matches *filter_regex*.
    """
    pattern = re.compile(filter_regex)
    # Input may arrive scheme-qualified (a column stores dbfs:/Volumes/...); strip
    # back to the bare FUSE path before any os.* listing call resolves it.
    abspath = os.path.abspath(to_local_path(path))
    skipper = skip or (
        _hidden if skip_hidden else None
    )  # one rule, in every branch below

    if os.path.isfile(abspath):
        candidates = [abspath] if pattern.match(abspath) else []
    elif recursive and threads > 1:
        candidates = _walk_parallel(abspath, skipper, pattern, threads)
    elif recursive:

        def _walk() -> List[str]:
            result: List[str] = []
            for root, dirs, names in os.walk(abspath):
                if skipper:
                    dirs[:] = [d for d in dirs if not skipper(d)]
                for name in names:
                    if skipper and skipper(name):
                        continue
                    full = os.path.join(root, name)
                    if pattern.match(full):
                        result.append(full)
            return result

        candidates = _retry_transient(_walk)
    else:
        # Short-circuit before _retry_transient: a *genuinely* missing directory should
        # not burn 22 s of linear backoff retries (those are for transient FUSE misses on
        # an *existing* dir).  Checking isdir() once here costs an OS call, but it is
        # equivalent to what os.walk does implicitly (yields nothing for a missing path).
        # A missing dir yields no candidates; the existing empty-check + raise_on_empty
        # logic below applies uniformly, so raise_on_empty=False returns [] immediately.
        if not os.path.isdir(abspath):
            candidates = []
        else:

            def _listdir() -> List[str]:
                result: List[str] = []
                # scandir reads the entry type with the listing: one stat per file on a FUSE mount would take
                # minutes for a folder of tens of thousands of files
                with os.scandir(abspath) as entries:
                    for entry in entries:
                        if skipper and skipper(entry.name):
                            continue
                        full = os.path.join(abspath, entry.name)
                        if entry.is_file() and pattern.match(full):
                            result.append(full)
                return result

            candidates = _retry_transient(_listdir)

    if not candidates:
        if raise_on_empty:
            raise FileNotFoundError(
                f"No files under {path!r} matched filterRegex {filter_regex!r}"
            )
        return []
    return sorted(candidates)


def first_file(
    path: str,
    accept: Callable[[str], bool],
    accept_dir: Optional[Callable[[str], bool]] = None,
) -> Optional[str]:
    """First file under ``path`` (recursive, sorted full-path order) whose base name
    passes ``accept``; ``None`` if there is none.

    A directory whose base name passes ``accept_dir`` (e.g. a ``.gdb`` dataset
    folder) is a candidate itself, at its place in that order, and is not walked
    into.

    Stops at the first match: each directory is still read in full (to sort its
    entries), but the subtrees after the match are never read. Entries whose name
    starts with ``.`` or ``_`` (and everything under such a directory) are skipped,
    as Spark's file sources do. Each directory read is wrapped in
    :func:`_retry_transient`.
    """
    root = os.path.abspath(to_local_path(path))
    if os.path.isfile(root):
        return root if accept(os.path.basename(root)) else None

    def _entries(d: str) -> list:
        with os.scandir(d) as it:
            # A directory sorts as "<name>/", so a depth-first walk over sorted
            # entries visits files in exactly sorted(full path) order.
            return sorted(
                ((e.name + "/" if e.is_dir() else e.name), e.path, e.is_dir())
                for e in it
                if not _hidden(e.name)
            )

    def _matches(d: str) -> Iterator[str]:
        for _key, full, is_dir in _retry_transient(lambda: _entries(d)):
            name = os.path.basename(full)
            if not is_dir:
                if accept(name):
                    yield full
            elif accept_dir is not None and accept_dir(name):
                yield full
            else:
                yield from _matches(full)

    if not os.path.isdir(root):
        return None
    return next(_matches(root), None)
