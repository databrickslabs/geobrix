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
  Spark can write as a path-based Delta table. On Databricks that is a Unity Catalog Volume (``/Volumes/...``): a
  path-based table resolves its path through DBFS, so on Databricks ``acquire`` takes only ``/Volumes/...``
  (``_check_claimable``; not the bare ``/Volumes``, which names no Volume); a driver path such as ``/tmp``,
  ``/local_disk0`` or ``/Workspace`` is refused, whatever the driver mounts there, and so is ``/mnt/...``: measured
  on a DBR 19 driver, Spark put the claim in the DBFS mount while a pyramid written through the driver's own ``/mnt``
  is on its local disk, so the claim would guard nothing. Off Databricks (a local session, the tests) any local path serves. The claim is taken
  out again if the append is interrupted (``KeyboardInterrupt`` included) between the commit and the return of
  ``acquire``, and on release.
- **An append that stops part way** (an error, or the driver killed) would leave documents and coordinates that
  disagree. Before its first write an append saves a *journal*, ``.gbx-append.journal``: the root, level and array
  documents and the chunks of the coordinates it is about to change, in one file made through a temp name and a
  rename, so it is there whole or not at all. An append that fails restores from it and removes it, and only from its own: a journal another append saved
  since (it has another write id) is left alone. Once its root document, the last write, is down, an append marks its journal committed
  (``.gbx-append.committed``, the journal's write id) before it removes it. The next append that finds a committed
  journal removes it with a warning naming it and restores nothing (the pyramid is the longer one, and the source may
  have dropped the steps a restore would have it read again); only an uncommitted journal is restored from. A journal
  that cannot be removed after a good append is a warning naming it, with what the next append does. An append that
  finds one (the earlier driver was killed, so it could not restore) restores from it first, and only then goes on:
  it never saves the enlarged documents as its own restore point. A journal is read as untrusted input: every path
  in it must be relative, free of ``..`` and empty parts, resolve inside the pyramid, and name a document or
  coordinate array of the pyramid's own layout; a journal that does not is refused whole (``ZarrError``) and nothing
  is written or removed.

While a journal is not committed, GeoBrix's reader takes its documents over the files (``pending_documents``), so a
read during an append, or after a killed one and before the next append restores, sees the pyramid as it was, not a
longer one whose new steps read as fill.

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
import stat
import time
import uuid
import warnings

from databricks.labs.gbx.zarr.errors import ZarrError

__all__ = [
    "Lease",
    "LeaseLost",
    "LeaseUnreadable",
    "COMMITTED",
    "JOURNAL",
    "LEDGER",
    "acquire",
    "clear",
    "commit",
    "pending_documents",
    "recover",
    "restore",
    "rollback",
    "save",
]

_LOG = logging.getLogger(__name__)

LEDGER = ".gbx-append"
JOURNAL = ".gbx-append.journal"
COMMITTED = ".gbx-append.committed"  # holds the write id of the journal whose append finished (``commit``)


class LeaseLost(ZarrError):
    """The claim of a running append is no longer in the ledger."""


class LeaseUnreadable(ZarrError):
    """The ledger of a running append could not be read, again and again: it is not known whether the claim is
    still there, which is not the same as it being gone (``LeaseLost``)."""


_READ_ATTEMPTS = 3  # reads of the ledger before it is called unreadable


def _pause(attempt: int) -> None:
    time.sleep(0.5 * (attempt + 1))


def _on_databricks() -> bool:
    from databricks.labs.gbx import _env_guard

    return _env_guard.on_databricks()


def _volume_path(root: str) -> str:
    """``root`` with the spellings of a Volume path Spark and the DBFS FUSE mount use (``dbfs:/Volumes/...``,
    ``dbfs:///Volumes/...``, ``/dbfs/Volumes/...``) as ``/Volumes/...``; any other path is only normalized.
    """
    text = root.strip()
    if text.startswith("dbfs:"):
        text = "/" + text[len("dbfs:") :]
    if text.startswith("/"):
        text = "/" + text.lstrip(
            "/"
        )  # normpath keeps exactly two leading slashes: ``//Volumes`` is ``/Volumes``
    if text == "/dbfs/Volumes" or text.startswith("/dbfs/Volumes/"):
        text = text[len("/dbfs") :]
    return os.path.normpath(text)


def _check_claimable(root: str) -> None:
    """Refuse a pyramid path that would put the claim somewhere other than the pyramid's own storage. A path-based
    Delta table on Databricks resolves its path through DBFS, so the claim is the pyramid's own only on a Unity
    Catalog Volume (``/Volumes/...``); a driver path (``/tmp``, ``/local_disk0``, ``/Workspace``, whatever the driver's
    own file system mounts there) is refused, and so is ``/mnt/...``: on a real driver Spark put the claim in the DBFS
    mount while the files written through the driver's ``/mnt`` were on its local disk (since 0.6.2). Off Databricks (a
    local session, the tests) any local path serves."""
    if not _on_databricks():
        return
    norm = _volume_path(root)
    if norm == "/Volumes":
        raise ZarrError(
            f"the append lease of {root} is a Delta table at that path, and {norm} names no Volume: it is the root of "
            "all of them",
            fix="give the pyramid's own folder, /Volumes/<catalog>/<schema>/<volume>/...",
        )
    if norm.startswith("/Volumes/"):
        return
    raise ZarrError(
        f"the append lease of {root} is a Delta table at that path, and on Databricks a path that is not on a "
        "Volume resolves through DBFS, not the pyramid's own storage, so the claim would not guard it",
        fix="keep the pyramid on a Volume, /Volumes/<catalog>/<schema>/<volume>/..., to append to it",
    )


class Lease:
    """A held append lease at ``root``: ``check`` that it is still ours, ``release`` it."""

    def __init__(self, spark, root: str, claim_id: str):
        self.spark = spark
        self.root = root
        self.claim_id = claim_id
        self.path = os.path.join(root, LEDGER)

    def _ledger_missing(self) -> bool:
        """The ledger directory is not there. Only "no such file" says so: any other error of the stat (a Volume that
        hiccups) says nothing, and the read is tried again."""
        try:
            return not stat.S_ISDIR(os.stat(self.path).st_mode)
        except (FileNotFoundError, NotADirectoryError):
            return True
        except OSError:
            return False

    def held(self) -> bool:
        """Whether the claim is the first in the ledger. A read that fails is tried again, ``_READ_ATTEMPTS`` times
        in all, since a storage hiccup is not a lost lease; a ledger that is gone (no directory, or Delta says it is
        not a table) is lost at once, and a read that fails every time raises ``LeaseUnreadable``.
        """
        from databricks.labs.gbx.zarr import _register as R

        for attempt in range(_READ_ATTEMPTS):
            try:
                first = R._held(self.spark, R._ledger_table(self.root, LEDGER))
            except Exception as e:  # noqa: BLE001
                if self._ledger_missing() or R._not_a_delta_table(e):
                    return False
                if attempt + 1 < _READ_ATTEMPTS:
                    _pause(attempt)
                    continue
                raise LeaseUnreadable(
                    f"the append lease in {self.path} could not be read {_READ_ATTEMPTS} times ({e})",
                    fix="check that the pyramid's Volume is reachable, then run the append again. This append "
                    "stops and restores the pyramid from its own journal; if that restore fails too, the journal "
                    "stays, and the next append restores the pyramid from it first",
                ) from e
            return bool(first) and first[0]["write_id"] == self.claim_id
        return False  # unreachable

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

        interrupted = None
        for _ in range(
            2
        ):  # an interrupt during the delete does not leave the claim: once more, then re-raise it
            try:
                R._unlock(self.spark, R._ledger_table(self.root, LEDGER), self.claim_id)
                break
            except Exception:  # noqa: BLE001
                _LOG.warning(
                    "could not give back the append lease of %s; delete %s if no append is running",
                    self.root,
                    self.path,
                    exc_info=True,
                )
                break
            except BaseException as e:  # noqa: BLE001 - KeyboardInterrupt, SystemExit
                interrupted = interrupted or e
        if interrupted is not None:
            raise interrupted


def acquire(spark, root: str, *, source: str) -> Lease:
    """Take the append lease of the pyramid at ``root``, or raise ``ZarrError`` naming the ledger that holds it."""
    from databricks.labs.gbx.zarr import _register as R

    _check_claimable(root)
    path = os.path.join(root, LEDGER)

    def refuse(owner: dict):
        raise ZarrError(
            f"another append holds the lease of {root} ({path}: pid {owner.get('pid')} on {owner.get('host')}, "
            f"source {owner.get('source')!r}, since {owner.get('since')})",
            fix=f"wait for it to finish; if no append to this pyramid is running (a driver was killed), delete the "
            f"directory {path} and run the append again: it first deals with the journal the stopped append left. "
            "If that append had not finished (its root document was not written), the pyramid is restored to its "
            "state before it; if it had (its journal is marked committed), the longer pyramid is kept and the "
            "journal is removed",
        )

    body = {
        "kind": "append",
        "pid": os.getpid(),
        "host": socket.gethostname(),
        "source": source,
        "since": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    claim_id = (
        uuid.uuid4().hex
    )  # known before the claim lands, so an interrupt can take it back out
    try:
        R.claim_in_ledger(
            spark,
            root,
            LEDGER,
            body,
            "append",
            refuse,
            calls="append to this pyramid",
            claim_id=claim_id,
        )
        return Lease(spark, root, claim_id)
    except BaseException:
        # an interrupt (or any error) after the commit would leave a claim no lease holds: delete it by its own id,
        # which cannot touch another claimer's row. A refusal has taken its row out already; this is then a no-op.
        with contextlib.suppress(Exception):
            R._unlock(spark, R._ledger_table(root, LEDGER), claim_id)
        raise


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


def _refuse(root: str, why: str, read: bool = False) -> ZarrError:
    path = os.path.join(root, JOURNAL)
    done = (
        "so the pyramid was not read: it is not known what it held before the append that left the journal"
        if read
        else "so nothing was restored from it"
    )
    return ZarrError(
        f"the append journal {path} cannot be trusted ({why}), {done}",
        fix=f"inspect {path}; restore the pyramid from a copy, or remove {path} once you have checked that the "
        "pyramid's documents and coordinates are consistent",
    )


def _load(root: str, read: bool = False):
    try:
        with open(os.path.join(root, JOURNAL)) as f:
            return json.load(f)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        raise _refuse(root, f"it cannot be read: {e}", read) from e


def _journal_id(root: str) -> str | None:
    """The write id of the journal on disk now (not the one a caller loaded earlier), or ``None`` when it is not
    there or not readable."""
    try:
        with open(os.path.join(root, JOURNAL)) as f:
            doc = json.load(f)
    except (OSError, ValueError):
        return None
    return doc.get("write_id") if isinstance(doc, dict) else None


def _layout(root: str, read: bool = False):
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
            root, f"the pyramid's root document does not give a layout: {e!r}", read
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


def _checked(root: str, doc, read: bool = False) -> tuple[str, dict, list, list]:
    """``(write_id, files, documents, coordinate dirs)`` of a journal, every one checked before anything is done: the
    write id is a 32-hex id, every path is relative and resolves inside the pyramid, the documents are ones the pyramid's
    own layout has, the coordinate dirs are its coordinate arrays, and every other file lies in one of those.
    """
    from databricks.labs.gbx.zarr._manifest import _WRITE_ID_RE

    if not isinstance(doc, dict):
        raise _refuse(root, "it is not a journal", read)
    write_id, raw = doc.get("write_id"), doc.get("files")
    documents, dirs = doc.get("documents"), doc.get("coordinate_dirs")
    if not isinstance(write_id, str) or not _WRITE_ID_RE.fullmatch(write_id):
        raise _refuse(root, "its write id is not 32 hex digits", read)
    if (
        not isinstance(raw, dict)
        or not isinstance(documents, list)
        or not isinstance(dirs, list)
    ):
        raise _refuse(root, "it lacks files, documents or coordinate_dirs", read)
    allowed_docs, allowed_dirs = _layout(root, read)
    for rel in [*raw, *documents, *dirs]:
        if not _inside(root, rel):
            raise _refuse(root, f"{rel!r} is not a path inside the pyramid", read)
    if not set(documents) <= allowed_docs:
        raise _refuse(root, f"{sorted(set(documents) - allowed_docs)[0]!r} is not a document of the pyramid's layout", read)  # fmt: skip
    if not set(dirs) <= allowed_dirs:
        raise _refuse(root, f"{sorted(set(dirs) - allowed_dirs)[0]!r} is not a coordinate array of the pyramid's layout", read)  # fmt: skip
    if not set(documents) <= set(raw):
        raise _refuse(root, "a document it lists has no saved content", read)
    for rel in set(raw) - set(documents):
        if not any(rel.startswith(d + "/") for d in dirs):
            raise _refuse(
                root, f"{rel!r} is outside the coordinate arrays it lists", read
            )
    try:
        files = {k: base64.b64decode(v, validate=True) for k, v in raw.items()}
    except (ValueError, TypeError) as e:
        raise _refuse(root, f"a saved file is not base64: {e}", read) from e
    return write_id, files, list(documents), list(dirs)


def restore(root: str) -> bool:
    """Restore the pyramid at ``root`` from its journal and remove the journal; ``False`` when there is none, or when it
    is the journal of an append that finished (the commit mark names it): a restore would undo that append, so the
    journal and its mark are left for ``recover``. The journal is checked whole before any file is written or removed
    (``_checked``): a journal that names a path outside the pyramid's own layout is refused with a ``ZarrError`` and
    nothing is touched."""
    doc = _load(root)
    if doc is None or _committed(root, doc):
        return False
    return _apply(root, doc)


def pending_documents(root: str) -> dict[str, bytes]:
    """The documents of the pyramid at ``root`` as they were before an append that has not finished, by path relative
    to ``root``: those of an uncommitted journal (since 0.6.2). ``{}`` when there is no journal, or when the commit mark
    names it (the append finished: its root document is down, and the pyramid is the longer one).

    A reader takes these over the files. An append writes the longer array documents before its levels and the
    root's last, so until it finishes, or after a driver that was killed part way, the files describe a pyramid
    longer than its data, whose new steps read as fill; the journal holds the pyramid as it was, whole. The chunks
    it has rewritten hold the older cells in the same places, so the old documents read the old data. A journal that
    cannot be trusted (``_checked``) raises ``ZarrError``: it is not known what the pyramid held before that append.
    """
    doc = _load(root, read=True)
    if doc is None or _committed(root, doc):
        return {}
    _, files, documents, _ = _checked(root, doc, read=True)
    return {rel: files[rel] for rel in documents}


def _apply(root: str, doc) -> bool:
    """Restore from the journal ``doc``, loaded once by the caller: what was checked is what is restored. The commit
    mark goes first: a restore that is killed half way leaves a pyramid that is neither the old one nor the new one,
    and a mark left standing would have the next ``recover`` trust it and restore nothing.
    """
    from databricks.labs.gbx.zarr._sync import _atomic_write

    write_id, files, documents, dirs = _checked(root, doc)
    _remove_mark(root)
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
    clear(root, write_id)  # the journal it applied, not one another append saved since
    return True


def _remove_mark(root: str) -> None:
    """Remove the commit mark before a restore writes anything. No mark is nothing to do. A mark that cannot be removed
    stops the restore here, before its first write: a restore that is killed half way, with the mark still standing,
    would have the next ``recover`` trust the mark and restore nothing."""
    path = os.path.join(root, COMMITTED)
    try:
        os.unlink(path)
    except FileNotFoundError:
        return
    except OSError as e:
        raise ZarrError(
            f"the commit mark {path} could not be removed ({e}), so the pyramid was not restored from its journal "
            "and nothing was written",
            fix=f"check that the pyramid's Volume is writable and run the append again; if it stays so, delete "
            f"{path} yourself once no append is running",
        ) from e


def rollback(root: str, write_id: str | None = None) -> bool:
    """The restore of an append that failed: ``restore``, and only of the journal this append saved. With
    ``write_id`` (the append's), a journal with another one is left alone and ``False`` is returned: another append
    started since (its ``recover`` restored this journal and it saved its own), and restoring its journal now would
    undo its work. A committed journal is never rolled back: the append finished (its root is written), and a restore
    would undo it. The journal is loaded once, so the id checked is the journal restored.
    """
    doc = _load(root)
    if doc is None:
        return False
    if write_id is not None and (
        not isinstance(doc, dict) or doc.get("write_id") != write_id
    ):
        return False
    if _committed(root, doc):
        return False
    return _apply(root, doc)


def commit(root: str, write_id: str) -> None:
    """Mark the journal ``write_id`` committed: the append has written its root document, the last of its writes, so
    the pyramid is the longer one and a restore would undo a finished append. Written after the root and before
    ``clear``; a journal found with this mark is removed, not restored from (``recover``).
    """
    from databricks.labs.gbx.zarr._sync import _atomic_write

    _atomic_write(os.path.join(root, COMMITTED), [write_id.encode("ascii")], write_id)


def _mark(root: str) -> str | None:
    """The write id the commit mark holds, or ``None`` when there is no mark. A read that fails for another reason
    (a Volume that hiccups) is tried again, ``_READ_ATTEMPTS`` times, and then raises: an unreadable mark is not an
    absent one, and reading it as absent would restore from a journal of an append that finished.
    """
    path = os.path.join(root, COMMITTED)
    for attempt in range(_READ_ATTEMPTS):
        try:
            with open(path, "rb") as f:
                return f.read().decode("ascii", "replace").strip()
        except FileNotFoundError:
            return None
        except OSError as e:
            if attempt + 1 < _READ_ATTEMPTS:
                _pause(attempt)
                continue
            raise ZarrError(
                f"the commit mark {path} of the append journal could not be read {_READ_ATTEMPTS} times ({e}), so it "
                "is not known whether the append that left the journal finished",
                fix=f"check that the pyramid's Volume is reachable and run the append again; if it stays unreadable, "
                f"and the pyramid's root document holds the steps of that append, delete {path} and "
                f"{os.path.join(root, JOURNAL)}",
            ) from e
    return None  # unreachable


def _committed(root: str, doc) -> bool:
    """The journal ``doc`` is the one the commit mark names."""
    mark = _mark(root)
    return mark is not None and isinstance(doc, dict) and doc.get("write_id") == mark


def clear(root: str, write_id: str | None = None) -> bool:
    """Remove the journal, its commit mark and any temp file of one that was being written when a driver was killed.
    With ``write_id``, only the journal of that write id: one another append saved since is left, with its mark.
    ``False`` and a ``RuntimeWarning`` naming the journal when it cannot be removed: it stays, with its mark (the mark
    goes last), and the next append deals with it (``recover``)."""
    left = None
    marked = os.path.exists(os.path.join(root, COMMITTED))
    names = os.listdir(root) if os.path.isdir(root) else ()
    # the temp files ``_atomic_write`` names ``.<file>.<write id>.tmp``: with a write id only that append's own, since
    # another append's ``save`` may be writing its journal now; without one, every stray one (the recovery of a killed
    # append, which holds the lease)
    mine = (
        (f".{JOURNAL}.{write_id}.tmp", f".{COMMITTED}.{write_id}.tmp")
        if write_id is not None
        else None
    )
    for name in names:
        if (
            name in mine
            if mine is not None
            else name.startswith((f".{JOURNAL}.", f".{COMMITTED}."))
            and name.endswith(".tmp")
        ):
            with contextlib.suppress(OSError):
                os.unlink(os.path.join(root, name))
    if write_id is not None and JOURNAL in names:
        if _journal_id(root) != write_id:
            return True  # not the journal this call is about: it is not ours to remove
    if JOURNAL in names:
        try:
            os.unlink(os.path.join(root, JOURNAL))
        except OSError as e:
            left = e
    if left is None:
        with contextlib.suppress(OSError):
            os.unlink(os.path.join(root, COMMITTED))
        return True
    path = os.path.join(root, JOURNAL)
    if marked:
        then = (
            "the append is done and the journal is marked committed, so the next append to this pyramid removes it "
            "and restores nothing"
        )
    else:
        then = (
            "the next append to this pyramid restores the pyramid from it first, back to the state it saved before "
            "the append that wrote it, and then appends again"
        )
    message = (
        f"could not remove the append journal {path} ({left}); {then}. "
        f"Remove {path} yourself if no append is running"
    )
    _LOG.warning(message)
    warnings.warn(message, RuntimeWarning, stacklevel=2)
    return False


def recover(root: str) -> bool:
    """Deal with the journal of an append that stopped, with the lease held and before anything is read. An
    uncommitted journal (the append stopped before its root document was written) is restored from, and ``True`` is
    returned. A committed one (the append finished and was killed, or could not remove its journal, after the root
    and before ``clear``) is removed with a warning naming it and nothing is restored: the pyramid is the longer one
    and the source may no longer hold those steps. ``False`` for no journal or a committed one.
    """
    doc = _load(root)
    if doc is None:
        clear(root)  # a commit mark with no journal, or a temp file, is nothing
        return False
    if _committed(root, doc):
        path = os.path.join(root, JOURNAL)
        message = (
            f"the append journal {path} belongs to an append that finished (it is marked committed): removed it "
            "without restoring the pyramid"
        )
        _LOG.warning(message)
        warnings.warn(message, RuntimeWarning, stacklevel=2)
        clear(root)
        return False
    return _apply(root, doc)
