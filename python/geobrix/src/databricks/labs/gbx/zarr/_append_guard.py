"""What keeps an append to a pyramid whole: one append at a time, and a way back from one that stopped.

An append writes the new steps' objects, then changes the documents that say what the pyramid holds. Two things can
go wrong with that, and this module answers both for ``gbx_zarr_pyramid(mode="append")``:

- **Two appends at once** can mix the source versions they read. An append holds a *lease* for its whole run: one
  claim row in the small Delta table ``.gbx-append`` at the pyramid, put there with the compare-and-swap commit the
  ownership claim of a store root uses (``_register.claim_in_ledger``; ``_gbx_owner`` is its sibling). A Delta
  commit is atomic across nodes and clusters, which an exclusive file create on a Unity Catalog Volume is not (atomic
  on one node only, measured on a cluster: see ``_register``), so two drivers on two nodes cannot both hold it. A
  second append that finds the claim refuses and names the ledger directory. The claim is not broken by age or by a
  guess that its holder is gone: a driver that was killed leaves its claim, and a person who knows no append is
  running removes the directory, as the refusal says. The lease is released on success and on failure. It is a
  claim in a table, so it needs a Spark session with Delta (every GeoBrix pyramid build has one) and a pyramid path
  Spark can write: a Volume, or local disk.
- **An append that stops part way** (an error, or the driver killed) would leave documents and coordinates that
  disagree. Before its first write an append saves a *journal*, ``.gbx-append.journal``: the root, level and array
  documents and the chunks of the coordinates it is about to change, in one file made through a temp name and a
  rename, so it is there whole or not at all. An append that fails restores from it and removes it. An append that
  finds one (the earlier driver was killed, so it could not restore) restores from it first, and only then goes on:
  it never saves the enlarged documents as its own restore point. A journal is read as untrusted input: every path
  in it must be relative, free of ``..`` and empty parts, resolve inside the pyramid, and name a document or
  coordinate array of the pyramid's own layout; a journal that does not is refused whole (``ZarrError``) and nothing
  is written or removed.

The journal is restored documents first (the root's last), then the coordinate chunks, then it is removed; every step
is a whole-file replacement and can be done again, so a restore that is itself killed is redone by the next append.
Objects the stopped append wrote past the pyramid's shape stay (nothing reads them: the shape says where the
pyramid ends) and the next append over those steps replaces them.
"""

from __future__ import annotations

import base64
import contextlib
import json
import logging
import os
import socket
import time

from databricks.labs.gbx.zarr.errors import ZarrError

__all__ = [
    "Lease",
    "LeaseLost",
    "JOURNAL",
    "LEDGER",
    "acquire",
    "clear",
    "recover",
    "restore",
    "rollback",
    "save",
]

_LOG = logging.getLogger(__name__)

LEDGER = ".gbx-append"
JOURNAL = ".gbx-append.journal"


class LeaseLost(ZarrError):
    """The claim of a running append is no longer in the ledger."""


class Lease:
    """A held append lease at ``root``: ``check`` that it is still ours, ``release`` it."""

    def __init__(self, spark, root: str, claim_id: str):
        self.spark = spark
        self.root = root
        self.claim_id = claim_id
        self.path = os.path.join(root, LEDGER)

    def held(self) -> bool:
        from databricks.labs.gbx.zarr import _register as R

        try:
            first = R._held(self.spark, R._ledger_table(self.root, LEDGER))
        except Exception:  # noqa: BLE001
            return False
        return bool(first) and first[0]["write_id"] == self.claim_id

    def check(self) -> None:
        """Raise ``LeaseLost`` when the claim is gone from the ledger or another is ahead of it: someone removed the
        ledger, and another append may have started."""
        if not self.held():
            raise LeaseLost(
                f"the append lease in {self.path} was removed or replaced while this append ran, so another append "
                "may be writing to the pyramid",
                fix="do not remove the ledger of a running append; check the pyramid, then run the append again",
            )

    def release(self) -> None:
        """Take this append's claim out of the ledger. A failure is logged, not raised: the error being handled is the
        one to read, and the Fix of the next append's refusal says how to clear a claim.
        """
        from databricks.labs.gbx.zarr import _register as R

        try:
            R._unlock(self.spark, R._ledger_table(self.root, LEDGER), self.claim_id)
        except Exception:  # noqa: BLE001
            _LOG.warning(
                "could not give back the append lease of %s; delete %s if no append is running",
                self.root,
                self.path,
                exc_info=True,
            )


def acquire(spark, root: str, *, source: str) -> Lease:
    """Take the append lease of the pyramid at ``root``, or raise ``ZarrError`` naming the ledger that holds it."""
    from databricks.labs.gbx.zarr import _register as R

    path = os.path.join(root, LEDGER)

    def refuse(owner: dict):
        raise ZarrError(
            f"another append holds the lease of {root} ({path}: pid {owner.get('pid')} on {owner.get('host')}, "
            f"source {owner.get('source')!r}, since {owner.get('since')})",
            fix=f"wait for it to finish; if no append to this pyramid is running (a driver was killed), delete the "
            f"directory {path} and run the append again: it restores the pyramid to its state before the stopped "
            "append first",
        )

    body = {
        "kind": "append",
        "pid": os.getpid(),
        "host": socket.gethostname(),
        "source": source,
        "since": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    _, claim_id = R.claim_in_ledger(
        spark,
        root,
        LEDGER,
        body,
        "append",
        refuse,
        calls="append to this pyramid",
    )
    return Lease(spark, root, claim_id)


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


def _refuse(root: str, why: str) -> ZarrError:
    path = os.path.join(root, JOURNAL)
    return ZarrError(
        f"the append journal {path} cannot be trusted ({why}), so nothing was restored from it",
        fix=f"inspect {path}; restore the pyramid from a copy, or remove {path} once you have checked that the "
        "pyramid's documents and coordinates are consistent",
    )


def _load(root: str):
    try:
        with open(os.path.join(root, JOURNAL)) as f:
            return json.load(f)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        raise _refuse(root, f"it cannot be read: {e}") from e


def _layout(root: str):
    """``(documents, coordinate dirs)`` the pyramid at ``root`` has by its own root document: the paths (relative, with
    ``/``) a journal may name. The root's ``multiscales`` layout gives the levels, ``gbx:cube`` the variables and the
    non-spatial dimensions; each level holds an array of each variable and a coordinate of each dimension, ``y``, ``x``
    and the grid mapping."""
    from databricks.labs.gbx.zarr._pyramid import _GRID_MAPPING

    try:
        with open(os.path.join(root, "zarr.json")) as f:
            attrs = json.load(f)["attributes"]
        levels = [str(i["asset"]) for i in attrs["multiscales"]["layout"]]
        cube = attrs["gbx:cube"]
        variables = list(cube["variables"])
        coords = [str(d["name"]) for d in cube.get("dimensions") or []]
    except (OSError, ValueError, KeyError, TypeError) as e:
        raise _refuse(
            root, f"the pyramid's root document does not give a layout: {e!r}"
        ) from e
    coords = [*coords, "y", "x", _GRID_MAPPING]
    docs = {"zarr.json", *(f"{lv}/zarr.json" for lv in levels)}
    docs |= {f"{lv}/{v}/zarr.json" for lv in levels for v in variables}
    docs |= {f"{lv}/{c}/zarr.json" for lv in levels for c in coords}
    return docs, {f"{lv}/{c}" for lv in levels for c in coords}


def _inside(root: str, rel) -> bool:
    """``rel`` is a plain relative path of ``/``-separated names that resolves inside ``root``."""
    if not isinstance(rel, str) or not rel or "\\" in rel or "\0" in rel:
        return False
    parts = rel.split("/")
    if (
        rel.startswith("/")
        or any(p in ("", ".", "..") for p in parts)
        or os.path.isabs(rel)
    ):
        return False
    real_root = os.path.realpath(root)
    target = os.path.realpath(os.path.join(root, *parts))
    return target == real_root or target.startswith(real_root + os.sep)


def _checked(root: str, doc) -> tuple[str, dict, list, list]:
    """``(write_id, files, documents, coordinate dirs)`` of a journal, every one checked before anything is done: the
    write id is a 32-hex id, every path is relative and resolves inside the pyramid, the documents are ones the pyramid's
    own layout has, the coordinate dirs are its coordinate arrays, and every other file lies in one of those.
    """
    from databricks.labs.gbx.zarr._manifest import _WRITE_ID_RE

    if not isinstance(doc, dict):
        raise _refuse(root, "it is not a journal")
    write_id, raw = doc.get("write_id"), doc.get("files")
    documents, dirs = doc.get("documents"), doc.get("coordinate_dirs")
    if not isinstance(write_id, str) or not _WRITE_ID_RE.fullmatch(write_id):
        raise _refuse(root, "its write id is not 32 hex digits")
    if (
        not isinstance(raw, dict)
        or not isinstance(documents, list)
        or not isinstance(dirs, list)
    ):
        raise _refuse(root, "it lacks files, documents or coordinate_dirs")
    allowed_docs, allowed_dirs = _layout(root)
    for rel in [*raw, *documents, *dirs]:
        if not _inside(root, rel):
            raise _refuse(root, f"{rel!r} is not a path inside the pyramid")
    if not set(documents) <= allowed_docs:
        raise _refuse(root, f"{sorted(set(documents) - allowed_docs)[0]!r} is not a document of the pyramid's layout")  # fmt: skip
    if not set(dirs) <= allowed_dirs:
        raise _refuse(root, f"{sorted(set(dirs) - allowed_dirs)[0]!r} is not a coordinate array of the pyramid's layout")  # fmt: skip
    if not set(documents) <= set(raw):
        raise _refuse(root, "a document it lists has no saved content")
    for rel in set(raw) - set(documents):
        if not any(rel.startswith(d + "/") for d in dirs):
            raise _refuse(root, f"{rel!r} is outside the coordinate arrays it lists")
    try:
        files = {k: base64.b64decode(v, validate=True) for k, v in raw.items()}
    except (ValueError, TypeError) as e:
        raise _refuse(root, f"a saved file is not base64: {e}") from e
    return write_id, files, list(documents), list(dirs)


def restore(root: str) -> bool:
    """Restore the pyramid at ``root`` from its journal and remove the journal; ``False`` when there is none. The
    journal is checked whole before any file is written or removed (``_checked``): a journal that names a path outside
    the pyramid's own layout is refused with a ``ZarrError`` and nothing is touched."""
    from databricks.labs.gbx.zarr._sync import _atomic_write

    doc = _load(root)
    if doc is None:
        return False
    write_id, files, documents, dirs = _checked(root, doc)
    docs = set(documents)
    # documents first, the root's last; then the coordinate chunks, and the ones the append added go
    ordered = sorted(docs, key=lambda k: (k == "zarr.json", k))
    for rel in ordered:
        _atomic_write(os.path.join(root, *rel.split("/")), [files[rel]], write_id)
    for rel in sorted(set(files) - docs):
        _atomic_write(os.path.join(root, *rel.split("/")), [files[rel]], write_id)
    for d in dirs:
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
