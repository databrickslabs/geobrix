"""Robust writes of whole files to a Unity Catalog Volume, shared by every sample downloader.

A Volume is a FUSE mount. A write at an offset can fail with ``EIO``, a file just written can be missing from a listing
or a ``stat`` for a moment, and a copy can end short. So a file is always written whole:

1. the source is a finished file on local disk (never a stream into the Volume);
2. it is copied front to back, in one pass with no ``seek``, to a scratch folder beside its destination;
3. the copy is checked there (size, and a sha256 for a small file or a source that publishes one), then moved to its
   final name and checked again with ``stat``;
4. a transient error repeats steps 2 and 3 after a backoff; when the tries run out, ``VolumeWriteError`` is raised.

``RunManifest`` records path, size, sha256 and status for each file of a run, in a JSON file next to the files, so a
re-run fetches only a file that is missing or that fails the check. ``verify_landed`` checks files by path ``stat`` with
a retry instead of trusting a directory listing, which can lag behind a write.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Callable, Dict, Iterable, Mapping, Optional, Tuple

from databricks.labs.gbx.core._http import redact_urls
from databricks.labs.gbx.core._retry import _retry_transient
from databricks.labs.gbx.ds._scratch import new_scratch_dir, remove_scratch_dir
from databricks.labs.gbx.pyrx.core.local_temp import new_local_temp_dir

CHUNK_BYTES = 8 * 1024 * 1024
HASH_READBACK_MAX_BYTES = (
    64 * 1024 * 1024
)  # a file this small has its Volume copy read back and hashed
MANIFEST_NAME = "_gbx_manifest.json"
_MANIFEST_RUNS_KEPT = 20


class VolumeWriteError(OSError):
    """A file did not land whole on the Volume after every try."""


class FetchFailed(OSError):
    """One or more files of a strict run were not fetched."""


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
    if isinstance(exc, ValueError):
        return False
    resp = getattr(exc, "response", None)
    status = getattr(resp, "status_code", None)
    if isinstance(status, int):
        return status in (408, 425, 429) or status >= 500
    return isinstance(exc, OSError)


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
) -> Tuple[int, str]:
    """Write the local file ``src`` whole to ``dest``; return ``(size, sha256)`` of what landed.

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
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class RunManifest:
    """The record of what a run wrote: one entry per file (path, size, sha256, status, source) and one per run.

    The file is JSON, written whole through ``publish_file`` like any other file. It is flushed every ``flush_every``
    entries and at the end of a run, so a run that dies keeps most of what it learned; a file with no entry is judged
    by the validator, as before. An entry is *current* when its status is ``ok`` and the file on the Volume still has
    the recorded size, by ``stat``."""

    def __init__(
        self,
        out_dir: str,
        path: Optional[str] = None,
        flush_every: int = 25,
        sleep: Callable[[float], None] = time.sleep,
    ):
        self.out_dir = out_dir
        self.path = path or os.path.join(out_dir, MANIFEST_NAME)
        self.run_id = uuid.uuid4().hex[:12]
        self.flush_every = flush_every
        self._sleep = sleep
        self._lock = threading.Lock()
        self._dirty = 0
        self.entries: Dict[str, dict] = {}
        self.runs: Dict[str, dict] = {}
        self._load()
        self.runs[self.run_id] = {"started": _now(), "finished": None}

    def _load(self) -> None:
        try:
            with open(self.path) as fh:
                doc = json.load(fh)
            self.entries = dict(doc.get("entries", {}))
            self.runs = dict(doc.get("runs", {}))
        except FileNotFoundError:
            pass
        except (
            OSError,
            ValueError,
        ) as exc:  # an unreadable manifest is a manifest with nothing in it
            print(
                f"... manifest {self.path}: not read ({type(exc).__name__}: {exc}); starting a new one"
            )

    def key(self, dest: str) -> str:
        return os.path.relpath(dest, self.out_dir)

    def is_current(self, dest: str) -> bool:
        entry = self.entries.get(self.key(dest))
        if not entry or entry.get("status") != "ok":
            return False
        try:
            return (
                _retry_transient(lambda: os.stat(dest).st_size, path=dest)
                == entry["size"]
            )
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
            self._dirty += 1
            due = self._dirty >= self.flush_every
        if due:
            self.flush()

    def flush(self, finished: bool = False) -> None:
        """Write the manifest. A failure to write it is printed, not raised: the files are already safe."""
        with self._lock:
            if finished:
                self.runs[self.run_id]["finished"] = _now()
                self.runs[self.run_id].update(self._counts())
            kept = sorted(self.runs)[-_MANIFEST_RUNS_KEPT:]
            doc = {
                "version": 1,
                "runs": {k: self.runs[k] for k in kept},
                "entries": dict(self.entries),
            }
            self._dirty = 0
        local_dir = new_local_temp_dir("gbx_manifest_")
        try:
            local = os.path.join(local_dir, MANIFEST_NAME)
            with open(local, "w") as fh:
                json.dump(doc, fh, indent=1, sort_keys=True)
            os.makedirs(os.path.dirname(self.path), exist_ok=True)
            publish_file(local, self.path, sleep=self._sleep)
        except OSError as exc:
            print(
                f"... manifest {self.path}: not written ({type(exc).__name__}: {exc})"
            )
        finally:
            shutil.rmtree(local_dir, ignore_errors=True)

    def _counts(self) -> Dict[str, int]:
        out: Dict[str, int] = {}
        for e in self.entries.values():
            if e.get("run_id") == self.run_id:
                out[e["status"]] = out.get(e["status"], 0) + 1
        return out


def raise_if_failed(failed: Iterable[Tuple[str, str]]) -> None:
    failed = list(failed)
    if failed:
        head = "; ".join(f"{n} ({why})" for n, why in failed[:5])
        more = f" and {len(failed) - 5} more" if len(failed) > 5 else ""
        raise FetchFailed(
            f"{len(failed)} file(s) not fetched: {head}{more}. "
            "Fix: run it again; the manifest keeps what landed, so only these are fetched."
        )
