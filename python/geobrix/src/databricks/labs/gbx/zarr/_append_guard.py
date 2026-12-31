"""What keeps an append to a pyramid whole: one append at a time, and a way back from one that stopped.

An append writes the new steps' objects, then changes the documents that say what the pyramid holds. Two things can
go wrong with that, and this module answers both for ``gbx_zarr_pyramid(mode="append")``:

- **Two appends at once** can mix the source versions they read. An append holds a *lease* for its whole run: the file
  ``.gbx-append.lease`` at the pyramid, made with an exclusive create. A second append that finds it refuses and names
  the file. The lease is not broken by age or by a guess that its holder is gone: a person who knows no append is
  running removes it. On a Unity Catalog Volume an exclusive create is atomic on one node only (two nodes can both
  create the same file, measured on a cluster, see ``_register._claim_marker``), so the lease keeps appends from one
  driver, or from nodes whose mount creates exclusively, apart and does not make two drivers on two nodes safe.
- **An append that stops part way** (an error, or the driver killed) would leave documents and coordinates that
  disagree. Before its first write an append saves a *journal*, ``.gbx-append.journal``: the root, level and array
  documents and the chunks of the coordinates it is about to change, in one file made through a temp name and a
  rename, so it is there whole or not at all. An append that fails restores from it and removes it. An append that
  finds one (the earlier driver was killed, so it could not restore) restores from it first, and only then goes on:
  it never saves the enlarged documents as its own restore point.

The journal is restored documents first (the root's last), then the coordinate chunks, then it is removed; every step
is a whole-file replacement and can be done again, so a restore that is itself killed is redone by the next append.
Objects the stopped append wrote past the pyramid's shape stay (nothing reads them: the shape says where the
pyramid ends) and the next append over those steps replaces them.
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import uuid

from databricks.labs.gbx.zarr.errors import ZarrError

__all__ = [
    "Lease",
    "LeaseLost",
    "JOURNAL",
    "LEASE",
    "acquire",
    "clear",
    "recover",
    "restore",
    "rollback",
    "save",
]

LEASE = ".gbx-append.lease"
JOURNAL = ".gbx-append.journal"


class LeaseLost(ZarrError):
    """The lease file of a running append was removed or replaced."""


class Lease:
    """A held append lease at ``root``: ``check`` that it is still ours, ``release`` it."""

    def __init__(self, root: str, token: str):
        self.root = root
        self.token = token
        self.path = os.path.join(root, LEASE)

    def held(self) -> bool:
        try:
            with open(self.path) as f:
                return json.load(f).get("token") == self.token
        except (OSError, ValueError):
            return False

    def check(self) -> None:
        """Raise ``ZarrError`` when the lease file is gone or another's: someone removed it, and another append may have
        started."""
        if not self.held():
            raise LeaseLost(
                f"the append lease {self.path} was removed or replaced while this append ran, so another append may "
                "be writing to the pyramid",
                fix="do not remove the lease of a running append; check the pyramid, then run the append again",
            )

    def release(self) -> None:
        if self.held():
            with contextlib.suppress(OSError):
                os.unlink(self.path)


def acquire(root: str, *, source: str) -> Lease:
    """Take the append lease of the pyramid at ``root``, or raise ``ZarrError`` naming the lease file that is held."""
    path = os.path.join(root, LEASE)
    token = uuid.uuid4().hex
    body = json.dumps(
        {"token": token, "pid": os.getpid(), "source": source}, sort_keys=True
    ).encode()
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except FileExistsError:
        raise ZarrError(
            f"another append holds the lease of {root} ({path})",
            fix=f"wait for it to finish; if no append to this pyramid is running (a driver was killed), remove {path} "
            "and run the append again: it restores the pyramid to its state before the stopped append first",
        ) from None
    try:
        view = memoryview(body)
        while len(view):
            view = view[os.write(fd, view) :]
    finally:
        os.close(fd)
    return Lease(root, token)


def _b64(raw: bytes) -> str:
    return base64.b64encode(raw).decode("ascii")


def save(root: str, documents, coordinate_dirs, write_id: str) -> None:
    """Save the restore point of the pyramid at ``root`` in the journal: each of ``documents`` (paths relative to
    ``root``, all there) and every file of each of ``coordinate_dirs`` (relative; the directories of the coordinate
    arrays an append changes, whose chunks are saved with them). The one journal file is written whole or not at
    all."""
    from databricks.labs.gbx.zarr._sync import _atomic_write

    files = {}
    for rel in documents:
        with open(os.path.join(root, *rel.split("/")), "rb") as f:
            files[rel] = _b64(f.read())
    for d in coordinate_dirs:
        for dirpath, _, names in sorted(os.walk(os.path.join(root, *d.split("/")))):
            for n in sorted(names):
                p = os.path.join(dirpath, n)
                rel = os.path.relpath(p, root).replace(os.sep, "/")
                if rel not in files and not n.startswith("."):
                    with open(p, "rb") as f:
                        files[rel] = _b64(f.read())
    doc = {
        "write_id": write_id,
        "files": files,
        "documents": sorted(documents),
        "coordinate_dirs": sorted(coordinate_dirs),
    }
    _atomic_write(os.path.join(root, JOURNAL), [json.dumps(doc).encode()], write_id)


def _load(root: str):
    try:
        with open(os.path.join(root, JOURNAL)) as f:
            return json.load(f)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        raise ZarrError(
            f"the append journal of {root} cannot be read ({e}), so the pyramid cannot be restored from it",
            fix=f"restore the pyramid from a copy, or remove {os.path.join(root, JOURNAL)} if you have checked that its "
            "documents and coordinates are consistent",
        ) from e


def restore(root: str) -> bool:
    """Restore the pyramid at ``root`` from its journal and remove the journal; ``False`` when there is none."""
    from databricks.labs.gbx.zarr._sync import _atomic_write

    doc = _load(root)
    if doc is None:
        return False
    write_id = doc.get("write_id") or uuid.uuid4().hex
    files = {k: base64.b64decode(v) for k, v in doc["files"].items()}
    docs = set(doc["documents"])
    # documents first, the root's last; then the coordinate chunks, and the ones the append added go
    ordered = sorted(docs, key=lambda k: (k == "zarr.json", k))
    for rel in ordered:
        _atomic_write(os.path.join(root, *rel.split("/")), [files[rel]], write_id)
    for rel in sorted(set(files) - docs):
        _atomic_write(os.path.join(root, *rel.split("/")), [files[rel]], write_id)
    for d in doc["coordinate_dirs"]:
        folder = os.path.join(root, *d.split("/"))
        for dirpath, _, names in os.walk(folder):
            for n in names:
                p = os.path.join(dirpath, n)
                rel = os.path.relpath(p, root).replace(os.sep, "/")
                if rel not in files and not n.startswith("."):
                    with contextlib.suppress(OSError):
                        os.unlink(p)
    clear(root)
    return True


def rollback(root: str) -> bool:
    """The restore of an append that failed: the same as ``restore``, under its own name."""
    return restore(root)


def clear(root: str) -> None:
    """Remove the journal (and any temp file of one that was being written when a driver was killed)."""
    for name in os.listdir(root) if os.path.isdir(root) else ():
        if name == JOURNAL or (
            name.startswith(f".{JOURNAL}.") and name.endswith(".tmp")
        ):
            with contextlib.suppress(OSError):
                os.unlink(os.path.join(root, name))


def recover(root: str) -> bool:
    """Restore the pyramid from the journal of an append that stopped without restoring it (``True`` when there was
    one). Called with the lease held, before anything is read."""
    return restore(root)
