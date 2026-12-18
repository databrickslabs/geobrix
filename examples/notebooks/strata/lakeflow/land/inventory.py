"""The inventory of staged sources: what each source's last fetch left on the Volume.

`plan_rows` turns the last inventory and the results of a fetch into the next one. A source that fetched is `fresh`.
A source that failed keeps its last good copy and is `stale`, with the error in `note`. A source that failed and has no
earlier copy is `missing`. One row per source: a source of many files gets the folder as its path, the sum of the
bytes and one sha256 over the files' names and hashes.
"""

import hashlib
import os
import re
from datetime import datetime, timezone

INVENTORY_DDL = (
    "source STRING, path STRING, format STRING, bytes BIGINT, sha256 STRING, "
    "status STRING, fetched_at TIMESTAMP, note STRING"
)
COLUMNS = ["source", "path", "format", "bytes", "sha256", "status", "fetched_at", "note"]


def sha256_of(path, chunk=8 << 20):
    """The sha256 of a file, read in chunks."""
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def _combine(files):
    """(path, sha256, bytes) of one row for a list of `{path, sha256, bytes}` files."""
    if len(files) == 1:
        f = files[0]
        return f["path"], f["sha256"], int(f["bytes"])
    paths = [f["path"] for f in files]
    root = os.path.commonpath(paths)
    if root in paths:  # one file is the whole prefix: use its folder
        root = os.path.dirname(root)
    digest = hashlib.sha256()
    for f in sorted(files, key=lambda f: f["path"]):
        digest.update(f"{os.path.relpath(f['path'], root)}:{f['sha256']}\n".encode())
    return root, digest.hexdigest(), sum(int(f["bytes"]) for f in files)


combine = _combine


class Kept:
    """The result for a source whose current copy was valid and young enough, so it was not fetched again.

    `path`, `sha256` and `bytes` are the copy's inventory values, `fetched_at` is when it was fetched, `note` is the
    earlier note.
    """

    def __init__(self, path, sha256, bytes, fetched_at, note=None, age_days=None, max_age_days=None):
        self.path = path
        self.sha256 = sha256
        self.bytes = bytes
        self.fetched_at = fetched_at
        self.note = note
        self.age_days = age_days
        self.max_age_days = max_age_days

    def text(self):
        base = re.sub(r"; kept: .*$", "", self.note or "")
        kept = f"kept: copy is {self.age_days:.1f} days old, under the {self.max_age_days} day limit"
        return "; ".join(x for x in (base, kept) if x)


def age_days(fetched_at, now):
    """Days from `fetched_at` to `now`; a time with no zone is UTC."""
    if fetched_at is None:
        return None
    if fetched_at.tzinfo is None:
        fetched_at = fetched_at.replace(tzinfo=timezone.utc)
    return (now - fetched_at).total_seconds() / 86400.0


def _message(exc):
    text = (str(exc).splitlines() or [""])[0]
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__


def plan_rows(prev, results, formats=None, now=None):
    """The next inventory rows, `{source: row}`, for the sources in `results`.

    `prev` is the last inventory, `{source: {path, sha256, status, ...}}`. `results` maps a source to the list of files
    it fetched (`{path, sha256, bytes}`) or to the exception that stopped it. `formats` maps a source to its format.
    """
    now = now or datetime.now(timezone.utc)
    formats = formats or {}
    rows = {}
    for source, result in results.items():
        before = prev.get(source) or {}
        row = {
            "source": source,
            "path": None,
            "format": formats.get(source) or before.get("format"),
            "bytes": None,
            "sha256": None,
            "status": "missing",
            "fetched_at": None,
            "note": None,
            "files": [],
        }
        if isinstance(result, Kept):
            row.update(
                path=result.path,
                bytes=result.bytes,
                sha256=result.sha256,
                status="fresh",
                fetched_at=result.fetched_at,
                note=result.text(),
            )
        elif isinstance(result, BaseException) or not result:
            error = _message(result) if isinstance(result, BaseException) else "no files fetched"
            if before.get("path") and before.get("status") in ("fresh", "stale"):
                row.update(
                    path=before["path"],
                    bytes=before.get("bytes"),
                    sha256=before.get("sha256"),
                    status="stale",
                    fetched_at=before.get("fetched_at"),
                    note=f"kept the last good copy; fetch failed: {error}",
                )
            else:
                row["note"] = f"no copy yet; fetch failed: {error}"
        else:
            path, sha, size = _combine(list(result))
            row.update(
                path=path,
                bytes=size,
                sha256=sha,
                status="fresh",
                fetched_at=now,
                note=f"{len(result)} files" if len(result) > 1 else None,
                files=list(result),
            )
        rows[source] = row
    return rows
