"""Robust writes of whole files to a Unity Catalog Volume, shared by every sample downloader.

A Volume is a FUSE mount. A write at an offset can fail with ``EIO``, a file just written can be missing from a listing
or a ``stat`` for a moment, and a copy can end short. So a file is written whole, and a failed write is not left under
its final name (by default; ``in_place=True`` gives up the first guarantee, see below):

1. the source is a finished file on local disk (never a stream into the Volume);
2. it is copied front to back, in one pass with no ``seek``, to a scratch folder beside its destination; with
   ``in_place=True`` (``publish_file``) it is copied to its final name instead, with no scratch folder and no rename;
3. the copy is checked there (size, and a sha256 for a small file or a source that publishes one), then moved to its
   final name (in place: it is already there) and checked again with ``stat``;
4. a transient error repeats steps 2 and 3 after a backoff; when the tries run out, ``VolumeWriteError`` is raised.

In place saves the folder and the rename, two slow Volume operations for each file. It gives up three things, so use it
only in a folder that a stamp (or marker), written after every file, marks whole, and keep a file only by that stamp:

- a reader can see a part-written file during the copy;
- an existing good file at the name is overwritten without atomicity, so a reader of the old one can see a torn file;
- when the last try fails, the file is removed, so nothing short or corrupt stays at the final name; the old good
  file, if there was one, is gone with it.

``RunManifest`` records path, size, sha256 and status for each file of a run, in a JSON file of its own (one per part)
in a folder next to the files, so parts that run at once never overwrite each other and a
re-run fetches only a file that is missing or that fails the check. ``verify_landed`` checks files by path ``stat`` with
a retry instead of trusting a directory listing, which can lag behind a write.
"""

from __future__ import annotations

import contextlib
import errno
import hashlib
import json
import os
import re
import shutil
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Callable, Dict, Iterable, Mapping, Optional, Tuple

from databricks.labs.gbx.core._http import redact_urls
from databricks.labs.gbx.core._retry import _retry_transient
from databricks.labs.gbx.ds._scratch import new_scratch_dir, remove_scratch_dir
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

CHUNK_BYTES = 8 * 1024 * 1024
HASH_READBACK_MAX_BYTES = (
    64 * 1024 * 1024
)  # a file this small has its Volume copy read back and hashed
MANIFEST_NAME = (
    "_gbx_manifest.json"  # the single-file manifest of an earlier build: still read
)
MANIFEST_DIR = "_gbx_manifest"  # one file per part (or run) inside, read as a union
_MANIFEST_RUNS_KEPT = 20
_RECENT_S = 600  # a file written this recently may not show on the mount yet: its stat is retried
LOCAL_MARGIN_BYTES = 512 * 1024 * 1024
UNKNOWN_SIZE_BYTES = 1024 * 1024 * 1024


class VolumeWriteError(OSError):
    """A file did not land whole on the Volume after every try. When it comes from a run of several files, ``rows``
    holds the result row of every file of that run."""

    rows: list = []


class FetchFailed(OSError):
    """One or more files of a strict run were not fetched."""


class LocalDiskFull(OSError):
    """The local disk that holds a download has too little room, or filled up. Retrying does not help."""


# ---------------------------------------------------------------------------
# hashing and the whole-file copy
# ---------------------------------------------------------------------------


def sha256_of(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(CHUNK_BYTES), b""):
            h.update(chunk)
    return h.hexdigest()


def copy_whole(src: str, dst: str) -> None:
    """Copy ``src`` to ``dst`` front to back in one pass: no ``seek``, so no write at an offset."""
    with open(src, "rb") as fi, open(dst, "wb") as fo:
        for chunk in iter(lambda: fi.read(CHUNK_BYTES), b""):
            fo.write(chunk)
        fo.flush()
        try:
            os.fsync(fo.fileno())
        except OSError:  # a mount that cannot sync still holds the bytes
            pass


def is_transient(exc: BaseException) -> bool:
    """Whether a fetch error is worth another try: a dropped connection, a timeout, a short read, a 408, 429 or 5xx.

    A refused href (``ValueError``) and any other 4xx are not: the same request fails the same way.
    """
    if isinstance(exc, (ValueError, LocalDiskFull)):
        return False
    if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
        return False  # a full disk stays full
    if isinstance(exc, FileNotFoundError):
        return False  # a local path that is not there
    resp = getattr(exc, "response", None)
    status = getattr(resp, "status_code", None)
    if isinstance(status, int):
        return status in (408, 425, 429) or status >= 500
    return isinstance(exc, OSError)


# ---------------------------------------------------------------------------
# local disk
# ---------------------------------------------------------------------------


def is_disk_full(exc: BaseException) -> bool:
    return isinstance(exc, LocalDiskFull) or (
        isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT)
    )


def wait_for_space(
    need_bytes: int,
    wait_s: float = 120.0,
    sleep: Callable[[float], None] = time.sleep,
    root: Optional[str] = None,
) -> None:
    """Return when the local temp disk has ``need_bytes`` free. Other downloads give their room back when they end, so
    it polls for up to ``wait_s``; then it raises ``LocalDiskFull`` with a Fix."""
    from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root

    where = root or local_temp_root()
    waited = 0.0
    while True:
        free = shutil.disk_usage(where).free
        if free >= need_bytes:
            return
        if waited >= wait_s:
            raise LocalDiskFull(
                f"{where}: {free / 1e9:.1f} GB free, a download needs {need_bytes / 1e9:.1f} GB. "
                "Fix: lower workers, free local disk, or set GBX_LOCAL_TEMP_DIR to a bigger disk."
            )
        sleep(5.0)
        waited += 5.0


def space_needed(size: Optional[int]) -> int:
    """Free bytes a download of ``size`` needs on the local temp disk: the file, a tenth over, and a margin for the other
    writers. The margin is ``LOCAL_MARGIN_BYTES``, or an eighth of the disk where that is less: a 1 GiB /tmp (a
    Serverless worker) could never keep 512 MiB free beside a 500 MB quad."""
    from databricks.labs.gbx.pyrx.core.local_temp import local_temp_root

    margin = min(LOCAL_MARGIN_BYTES, shutil.disk_usage(local_temp_root()).total // 8)
    return int((size if size else UNKNOWN_SIZE_BYTES) * 1.1) + margin


# ---------------------------------------------------------------------------
# publishing one file
# ---------------------------------------------------------------------------


def publish_file(
    src: str,
    dest: str,
    expected_size: Optional[int] = None,
    expected_sha256: Optional[str] = None,
    hash_max_bytes: int = HASH_READBACK_MAX_BYTES,
    attempts: int = 4,
    backoff: float = 2.0,
    sleep: Callable[[float], None] = time.sleep,
    copy: Optional[Callable[[str, str], None]] = None,
    in_place: bool = False,
) -> Tuple[int, str]:
    """Write the local file ``src`` whole to ``dest``; return ``(size, sha256)`` of what landed.

    The copy goes to a scratch folder beside ``dest`` and is renamed over it, so ``dest`` is never seen half written.
    ``in_place=True`` writes ``dest`` itself: for a file inside a folder whose own marker says whether it is whole (a
    stamp written after every file). A scratch folder and a rename are each a slow metadata step on a Volume, about
    0.15 s a file on Serverless, so a folder of many small files costs far less in place. In place gives up three
    things:

    1. a reader can see a part-written file while it is copied;
    2. a good file already at ``dest`` is overwritten without atomicity (the rename path replaces it in one step);
    3. when every try fails, or an interrupt (``KeyboardInterrupt``, any ``BaseException``) stops a copy, ``dest`` is
       removed (best effort), so no short or corrupt file is left under the final name, and a good file that was
       there is gone too. If the removal itself fails, the bad file stays: that is why
       the caller's stamp, written after every file, is the only gate; never keep an in-place file by its name, its
       presence or its size alone.

    ``expected_size`` and ``expected_sha256`` are what the source says the file is. The local file must match them
    before any copy (a mismatch is a bad download, raised at once, never retried here). The Volume copy must have the
    size of ``src``; its sha256 is read back and compared when the source published one or the file is at most
    ``hash_max_bytes``. ``copy`` and ``sleep`` are test seams.
    """
    size = os.path.getsize(src)
    sha = sha256_of(src)
    if expected_size is not None and size != expected_size:
        raise VolumeWriteError(
            f"{src}: {size} bytes, the source says {expected_size}. Fix: the download was cut short; fetch it again."
        )
    if expected_sha256 is not None and sha != expected_sha256.lower():
        raise VolumeWriteError(
            f"{src}: sha256 {sha}, the source publishes {expected_sha256}. Fix: the download is corrupt; fetch it again."
        )
    read_back_hash = expected_sha256 is not None or size <= hash_max_bytes
    parent = os.path.dirname(dest)
    last: Optional[BaseException] = None
    for attempt in range(1, attempts + 1):
        if in_place:
            try:
                (copy or copy_whole)(src, dest)
                _check_volume_file(dest, size, sha if read_back_hash else None)
                return size, sha
            except (OSError, VolumeWriteError) as exc:
                last = exc
                if attempt < attempts:
                    sleep(backoff * 2 ** (attempt - 1))
                continue
            except BaseException:
                # an interrupt (KeyboardInterrupt, SystemExit) part way through the copy: the part written must not
                # stay under the final name either, and the interrupt goes on as it came, with no retry
                with contextlib.suppress(OSError):
                    os.remove(dest)
                raise
        scratch = new_scratch_dir(parent)
        try:
            os.makedirs(scratch, exist_ok=True)
            staged = os.path.join(scratch, os.path.basename(dest))
            (copy or copy_whole)(src, staged)
            _check_volume_file(staged, size, sha if read_back_hash else None)
            os.replace(staged, dest)
            _check_volume_file(dest, size, None)
            return size, sha
        except (OSError, VolumeWriteError) as exc:
            last = exc
            if attempt < attempts:
                sleep(backoff * 2 ** (attempt - 1))
        finally:
            remove_scratch_dir(scratch)
    if in_place:
        try:
            os.remove(
                dest
            )  # a short or corrupt file must not stay under the final name
        except OSError:
            pass  # not there, or not removable: the stamp still says it is not whole
    raise VolumeWriteError(
        f"{dest}: not written whole after {attempts} tries (last error: {type(last).__name__}: {last}). "
        "Fix: check the Volume path and your access to it, then run it again."
    ) from last


def _check_volume_file(path: str, size: int, sha: Optional[str]) -> None:
    got = _retry_transient(lambda: os.stat(path).st_size, path=path)
    if got != size:
        raise VolumeWriteError(f"{path}: {got} bytes on the Volume, expected {size}")
    if sha is not None:
        got_sha = _retry_transient(lambda: sha256_of(path), path=path)
        if got_sha != sha:
            raise VolumeWriteError(
                f"{path}: sha256 {got_sha} on the Volume, expected {sha}"
            )


def verify_landed(
    expected: Mapping[str, int],
    attempts: int = 10,
    backoff: float = 0.5,
    stat: Callable[[str], os.stat_result] = os.stat,
    sleep: Callable[[float], None] = time.sleep,
) -> Dict[str, str]:
    """Check ``{path: size}`` by ``stat`` on each path, never by a listing: a listing of a Volume can miss a file that
    was just written. A path that is missing or short is tried again with a backoff. Returns ``{path: problem}`` for
    the paths still wrong after ``attempts`` tries; an empty result means every file landed whole.
    """
    problems: Dict[str, str] = {}
    for path, size in expected.items():
        problem = "missing"
        for attempt in range(1, attempts + 1):
            try:
                got = stat(path).st_size
                problem = "" if got == size else f"{got} bytes, expected {size}"
            except OSError:
                problem = "missing"
            if not problem:
                break
            if attempt < attempts:
                sleep(backoff * attempt)
        if problem:
            problems[path] = problem
    return problems


# ---------------------------------------------------------------------------
# the run manifest
# ---------------------------------------------------------------------------


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _read_json(path: str) -> Optional[dict]:
    try:
        with open(path) as fh:
            doc = json.load(fh)
        return doc if isinstance(doc, dict) else None
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as exc:  # an unreadable manifest holds nothing
        print(
            f"... manifest {path}: not read ({type(exc).__name__}: {redact_urls(exc)}); skipped"
        )
        return None


def _upd(entry: dict) -> str:
    u = entry.get("updated")
    return u if isinstance(u, str) else ""


def safe_key(key: object) -> bool:
    """A manifest key is a path under the output folder: relative, with no ``..`` and no empty or drive part. A key that
    is not (a corrupt or a tampered manifest) is dropped on load, so nothing built from a key leaves the folder.
    """
    if (
        not isinstance(key, str)
        or not key
        or key.startswith(("/", "\\"))
        or ":" in key.split("/")[0]
    ):
        return False
    return ".." not in re.split(r"[/\\]", key)


def _safe_entries(doc: Optional[dict]) -> Dict[str, dict]:
    return {
        k: e
        for k, e in ((doc or {}).get("entries") or {}).items()
        if safe_key(k) and isinstance(e, dict)
    }


def load_entries(out_dir: str) -> Dict[str, dict]:
    """The union of every manifest file of ``out_dir`` (``_gbx_manifest/*.json`` and an earlier single
    ``_gbx_manifest.json``): for a file named twice, the newest entry wins."""
    docs = [os.path.join(out_dir, MANIFEST_NAME)]
    try:
        docs += [
            os.path.join(out_dir, MANIFEST_DIR, n)
            for n in sorted(os.listdir(os.path.join(out_dir, MANIFEST_DIR)))
            if n.endswith(".json")
        ]
    except OSError:
        pass
    out: Dict[str, dict] = {}
    for path in docs:
        doc = _read_json(path)
        for k, e in _safe_entries(doc).items():
            if k not in out or _upd(e) >= _upd(out[k]):
                out[k] = e
    return out


class RunManifest:
    """The record of what a run wrote: one entry per file (path, size, sha256, status, source) and one per run.

    Each run, or each ``part``, writes its own file ``<out_dir>/_gbx_manifest/<part or run id>.json``, and a manifest
    is read as the union of every file in that folder, so parts that run at once in one folder never overwrite each
    other. Name a part with a stable ``part`` (for example ``"part-3-of-8"``) and a re-run of it updates the same
    file. ``path`` names one file instead, for a single writer. The file is JSON, written whole through
    ``publish_file``. It is flushed every ``flush_every`` entries and at the end of a run; a file with no entry is
    judged by the validator. An entry is *current* when its status is ``ok`` and the file on the Volume still has the
    recorded size, by ``stat``."""

    def __init__(
        self,
        out_dir: str,
        path: Optional[str] = None,
        flush_every: int = 25,
        sleep: Callable[[float], None] = time.sleep,
        part: Optional[str] = None,
    ):
        self.out_dir = out_dir
        self.run_id = uuid.uuid4().hex[:12]
        stem = re.sub(r"[^A-Za-z0-9_.-]+", "_", part) if part else self.run_id
        self.path = path or os.path.join(out_dir, MANIFEST_DIR, f"{stem}.json")
        self.flush_every = flush_every
        self._sleep = sleep
        self._lock = threading.Lock()
        self._publish_lock = threading.Lock()  # two flushes never land out of order
        self._dirty = 0
        own = _read_json(self.path) or {}
        self._own: Dict[str, dict] = _safe_entries(own)
        self.runs: Dict[str, dict] = dict(own.get("runs") or {})
        self.entries: Dict[str, dict] = (
            dict(self._own) if path else load_entries(out_dir)
        )
        self.runs[self.run_id] = {"started": _now(), "finished": None}

    def key(self, dest: str) -> str:
        return os.path.relpath(dest, self.out_dir)

    def is_current(self, dest: str) -> bool:
        entry = self.entries.get(self.key(dest))
        if (
            not entry
            or entry.get("status") != "ok"
            or not isinstance(
                entry.get("size"), int
            )  # an entry with no size cannot be checked
        ):
            return False
        try:
            try:
                got = os.stat(
                    dest
                ).st_size  # a file that is not there is not waited for ...
            except FileNotFoundError:
                if _upd(entry) < _ago(_RECENT_S):
                    return False
                got = _retry_transient(
                    lambda: os.stat(dest).st_size, path=dest
                )  # ... unless it landed minutes ago and the mount may lag
            return got == entry["size"]
        except OSError:
            return False

    def record(
        self,
        dest: str,
        status: str,
        size: int = 0,
        sha256: Optional[str] = None,
        source: Optional[str] = None,
        error: Optional[str] = None,
    ) -> None:
        entry = {
            "path": dest,
            "size": size,
            "sha256": sha256,
            "status": status,
            "source": redact_urls(source) if source else source,
            "run_id": self.run_id,
            "updated": _now(),
        }
        if error:  # a URL in an error text can carry a signed token
            entry["error"] = redact_urls(error)[:500]
        with self._lock:
            self.entries[self.key(dest)] = entry
            self._own[self.key(dest)] = entry
            self._dirty += 1
            due = self._dirty >= self.flush_every
        if due:
            self.flush()

    def touch(self, dest: str) -> None:
        """Keep a file that this run found current in this run's own file, with its entry as it was. A run (or part) then
        holds the entry of every file it handles, so ``prune_redundant`` can drop the files of earlier runs.
        """
        e = self.entries.get(self.key(dest))
        if e is None:
            return
        with self._lock:
            if self.key(dest) in self._own:
                return
            self._own[self.key(dest)] = e
            self._dirty += 1

    def owned(self) -> Dict[str, dict]:
        """The entries of this run's (or part's) own file: what it, or an earlier run of the same part, wrote."""
        with self._lock:
            return dict(self._own)

    _RUN_FILE = re.compile(r"^[0-9a-f]{12}\.json$")

    def prune_redundant(self) -> int:
        """For a run with no ``part``: delete the files of earlier runs (named by their run id) in which every entry is
        also in this run's file, as new or newer. Returns how many files went. A part's file is never deleted.
        """
        if os.path.dirname(self.path) != os.path.join(
            self.out_dir, MANIFEST_DIR
        ) or not self._RUN_FILE.match(os.path.basename(self.path)):
            return 0
        gone = 0
        folder = os.path.dirname(self.path)
        try:
            names = sorted(os.listdir(folder))
        except OSError:
            return 0
        with self._lock:
            mine = dict(self._own)
        for n in names:
            path = os.path.join(folder, n)
            if path == self.path or not self._RUN_FILE.match(n):
                continue
            theirs = _safe_entries(_read_json(path))
            if theirs and all(
                k in mine and _upd(mine[k]) >= _upd(e) for k, e in theirs.items()
            ):
                try:
                    os.remove(path)
                    gone += 1
                except OSError:
                    pass
        return gone

    def flush(self, finished: bool = False) -> bool:
        """Write the manifest; True when it landed. A failure to write it is printed, not raised: the files are already
        safe."""
        with self._publish_lock:
            with self._lock:
                if finished:
                    self.runs[self.run_id]["finished"] = _now()
                    self.runs[self.run_id].update(self._counts())
                kept = sorted(self.runs, key=lambda k: self.runs[k].get("started", ""))[
                    -_MANIFEST_RUNS_KEPT:
                ]
                if self.run_id not in kept:  # the current run is never pruned
                    kept = kept[1:] + [self.run_id]
                doc = {
                    "version": 2,
                    "runs": {k: self.runs[k] for k in kept},
                    "entries": dict(self._own),
                }
                self._dirty = 0
            local_dir = new_local_temp_dir("gbx_manifest_")
            try:
                local = os.path.join(local_dir, "manifest.json")
                with open(local, "w") as fh:
                    json.dump(doc, fh, indent=1, sort_keys=True)
                os.makedirs(os.path.dirname(self.path), exist_ok=True)
                publish_file(local, self.path, sleep=self._sleep)
                return True
            except OSError as exc:
                print(
                    f"... manifest {self.path}: not written ({type(exc).__name__}: {redact_urls(exc)})"
                )
                return False
            finally:
                shutil.rmtree(local_dir, ignore_errors=True)

    def _counts(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        for e in self._own.values():
            if e.get("run_id") == self.run_id:
                out[e["status"]] = out.get(e["status"], 0) + 1
        return out


def _ago(seconds: float) -> str:
    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).strftime(
        "%Y-%m-%dT%H:%M:%S.%fZ"
    )


def raise_if_failed(failed: Iterable[Tuple[str, str]]) -> None:
    failed = list(failed)
    if failed:
        head = "; ".join(f"{n} ({why})" for n, why in failed[:5])
        more = f" and {len(failed) - 5} more" if len(failed) > 5 else ""
        raise FetchFailed(
            f"{len(failed)} file(s) not fetched: {head}{more}. "
            "Fix: run it again; the manifest keeps what landed, so only these are fetched."
        )
