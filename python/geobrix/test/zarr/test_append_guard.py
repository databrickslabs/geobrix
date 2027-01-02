"""The append journal: what a restore will and will not touch."""

import json
import os
import uuid

import pytest

from databricks.labs.gbx.zarr import _append_guard as G
from databricks.labs.gbx.zarr.errors import ZarrError


def _group(attrs=None):
    return json.dumps({"zarr_format": 3, "node_type": "group", "attributes": attrs or {}}).encode()  # fmt: skip


def _pyramid(tmp_path):
    """A pyramid's files, enough for a layout: one level "0", variable ``v``, dimension ``time``."""
    root = tmp_path / "pyr"
    root.mkdir()
    attrs = {
        "multiscales": {"layout": [{"asset": "0"}]},
        "gbx:cube": {"variables": {"v": {}}, "dimensions": [{"name": "time"}]},
    }
    files = {
        "zarr.json": _group(attrs),
        "0/zarr.json": _group(),
        "0/v/zarr.json": b'{"a": 1}',
        "0/time/zarr.json": b'{"shape": [3]}',
        "0/time/c/0": b"old-chunk",
    }
    for rel, raw in files.items():
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(raw)
    return str(root)


def _tree(tmp_path):
    out = {}
    for dirpath, _, names in os.walk(tmp_path):
        for n in names:
            p = os.path.join(dirpath, n)
            out[os.path.relpath(p, tmp_path)] = open(p, "rb").read()
    return out


def _saved(root):
    G.save(root, ["zarr.json", "0/zarr.json", "0/v/zarr.json", "0/time/zarr.json"], ["0/time"], uuid.uuid4().hex)  # fmt: skip
    return json.load(open(os.path.join(root, G.JOURNAL)))


def _tamper(root, doc):
    with open(os.path.join(root, G.JOURNAL), "w") as f:
        json.dump(doc, f)


def _damage(root):
    """What an append leaves behind: a longer chunk, a longer document, a chunk past the end."""
    open(f"{root}/0/time/c/0", "wb").write(b"new-chunk")
    open(f"{root}/0/time/c/1", "wb").write(b"added")
    open(f"{root}/0/time/zarr.json", "wb").write(b'{"shape": [5]}')


def test_a_good_journal_restores_the_pyramid_and_is_removed(tmp_path):
    root = _pyramid(tmp_path)
    before = _tree(tmp_path)
    _saved(root)
    _damage(root)
    assert G.restore(root) is True
    assert _tree(tmp_path) == before


def _b64(raw):
    import base64

    return base64.b64encode(raw).decode()


@pytest.mark.parametrize(
    "case",
    [
        "dotdot-file",
        "dotdot-document",
        "absolute-file",
        "absolute-document",
        "empty-segment",
        "dot-segment",
        "dotdot-coordinate-dir",
        "absolute-coordinate-dir",
        "coordinate-dir-outside-the-layout",
        "document-outside-the-layout",
        "file-outside-the-coordinate-dirs",
        "bad-write-id",
        "path-write-id",
        "missing-write-id",
        "not-base64",
        "not-a-journal",
        "journal-names-no-saved-document",
    ],
)
def test_a_journal_that_names_paths_outside_the_pyramid_is_refused_and_touches_nothing(
    tmp_path, case
):
    root = _pyramid(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "target").write_bytes(b"keep me")
    (outside / "zarr.json").write_bytes(b"keep me too")
    doc = _saved(root)
    ev = _b64(b"evil")
    if case == "dotdot-file":
        doc["files"]["../outside/target"] = ev
    elif case == "dotdot-document":
        doc["files"]["../outside/zarr.json"] = ev
        doc["documents"].append("../outside/zarr.json")
    elif case == "absolute-file":
        doc["files"][str(outside / "target")] = ev
    elif case == "absolute-document":
        doc["files"][str(outside / "zarr.json")] = ev
        doc["documents"].append(str(outside / "zarr.json"))
    elif case == "empty-segment":
        doc["files"]["0//time/c/0"] = ev
    elif case == "dot-segment":
        doc["files"]["0/./time/c/0"] = ev
    elif case == "dotdot-coordinate-dir":
        doc["coordinate_dirs"].append("../outside")
    elif case == "absolute-coordinate-dir":
        doc["coordinate_dirs"].append(str(outside))
    elif case == "coordinate-dir-outside-the-layout":
        doc["coordinate_dirs"].append(
            "0/v"
        )  # inside the pyramid, but an array of data, not a coordinate
    elif case == "document-outside-the-layout":
        doc["files"]["0/other/zarr.json"] = ev
        doc["documents"].append("0/other/zarr.json")
    elif case == "file-outside-the-coordinate-dirs":
        doc["files"]["0/v/c/0/0/0"] = ev
    elif case == "bad-write-id":
        doc["write_id"] = "not-hex"
    elif case == "path-write-id":
        doc["write_id"] = "../../" + "a" * 26
    elif case == "missing-write-id":
        del doc["write_id"]
    elif case == "not-base64":
        doc["files"]["0/time/c/0"] = "***"
    elif case == "not-a-journal":
        doc = ["zarr.json"]
    elif case == "journal-names-no-saved-document":
        doc["documents"].append("0/y/zarr.json")
    _tamper(root, doc)
    _damage(root)
    before = _tree(tmp_path)
    journal = os.path.join(root, G.JOURNAL)
    with pytest.raises(ZarrError) as e:
        G.restore(root)
    assert journal in e.value.message and "Fix: inspect" in str(e.value) and journal in e.value.fix  # fmt: skip
    assert "remove" in e.value.fix
    assert (
        _tree(tmp_path) == before
    )  # not a file written, changed or removed, inside or outside; the journal stays


def test_a_symlink_that_leaves_the_pyramid_is_refused(tmp_path):
    root = _pyramid(tmp_path)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "c0").write_bytes(b"keep me")
    doc = _saved(root)
    os.symlink(outside, os.path.join(root, "0", "time", "link"))
    doc["files"]["0/time/link/c0"] = _b64(b"evil")
    _tamper(root, doc)
    before = _tree(tmp_path)
    with pytest.raises(ZarrError, match="not a path inside the pyramid"):
        G.restore(root)
    assert _tree(tmp_path) == before


def test_an_unreadable_journal_and_a_pyramid_with_no_layout_are_refused(tmp_path):
    root = _pyramid(tmp_path)
    open(os.path.join(root, G.JOURNAL), "w").write("{not json")
    with pytest.raises(ZarrError, match="cannot be read.*Fix: inspect"):
        G.restore(root)
    doc = {"write_id": uuid.uuid4().hex, "files": {}, "documents": [], "coordinate_dirs": []}  # fmt: skip
    _tamper(root, doc)
    os.unlink(f"{root}/zarr.json")
    with pytest.raises(ZarrError, match="does not give a layout.*Fix: inspect"):
        G.restore(root)


# --- the lease: a transient read is retried, a real loss is a loss, an interrupt leaks nothing ----


@pytest.fixture
def no_pause(monkeypatch):
    monkeypatch.setattr(G, "_pause", lambda attempt: None)


def _lease(tmp_path, claim_id="c1"):
    root = tmp_path / "pyr"
    (root / G.LEDGER).mkdir(parents=True, exist_ok=True)
    return G.Lease(None, str(root), claim_id)


def test_a_transient_read_error_is_retried_and_the_lease_is_still_held(
    tmp_path, monkeypatch, no_pause
):
    from databricks.labs.gbx.zarr import _register as R

    calls = []

    def flaky(spark, ledger):
        calls.append(1)
        if len(calls) < 3:
            raise RuntimeError("503 from the storage layer")
        return [{"write_id": "c1"}]

    monkeypatch.setattr(R, "_held", flaky)
    lease = _lease(tmp_path)
    assert lease.held() is True and len(calls) == 3
    lease.check()  # no LeaseLost


def test_a_read_that_keeps_failing_is_not_a_lost_lease(tmp_path, monkeypatch, no_pause):
    """After the bounded retries the lease is unknown, not lost: the error says so, and it is not ``LeaseLost``
    (which is what tells an append another one may be writing)."""
    from databricks.labs.gbx.zarr import _register as R

    calls = []

    def down(spark, ledger):
        calls.append(1)
        raise RuntimeError("503 from the storage layer")

    monkeypatch.setattr(R, "_held", down)
    lease = _lease(tmp_path)
    with pytest.raises(G.LeaseUnreadable, match="503.*Fix:") as e:
        lease.check()
    assert not isinstance(e.value, G.LeaseLost)
    assert len(calls) == G._READ_ATTEMPTS


def test_a_removed_ledger_is_a_lost_lease_at_once(tmp_path, monkeypatch, no_pause):
    import shutil

    from databricks.labs.gbx.zarr import _register as R

    calls = []

    def gone(spark, ledger):
        calls.append(1)
        raise RuntimeError("DELTA_MISSING_DELTA_TABLE")

    monkeypatch.setattr(R, "_held", gone)
    lease = _lease(tmp_path)
    shutil.rmtree(lease.path)
    with pytest.raises(G.LeaseLost, match="Fix:"):
        lease.check()
    assert len(calls) == 1


def test_another_claim_ahead_is_a_lost_lease(tmp_path, monkeypatch, no_pause):
    from databricks.labs.gbx.zarr import _register as R

    monkeypatch.setattr(R, "_held", lambda spark, ledger: [{"write_id": "other"}])
    with pytest.raises(G.LeaseLost):
        _lease(tmp_path).check()


# --- a journal that cannot be removed ----------------------------------------------------


def _refuse_to_unlink_the_journal(monkeypatch):
    real = os.unlink

    def unlink(path, *a, **k):
        if os.path.basename(str(path)) == G.JOURNAL:
            raise PermissionError("read-only volume")
        return real(path, *a, **k)

    monkeypatch.setattr(os, "unlink", unlink)


def test_a_journal_that_cannot_be_removed_is_a_warning_naming_it(tmp_path, monkeypatch):
    root = _pyramid(tmp_path)
    _saved(root)
    _refuse_to_unlink_the_journal(monkeypatch)
    with pytest.warns(RuntimeWarning) as w:
        assert G.clear(root) is False
    text = str(w[0].message)
    assert os.path.join(root, G.JOURNAL) in text and "read-only volume" in text
    # the way back is explicit: what the next append does, and what to do to avoid it
    assert "next append" in text and "restores" in text and "remove" in text


def test_a_journal_that_is_removed_is_silent(tmp_path, recwarn):
    root = _pyramid(tmp_path)
    _saved(root)
    assert G.clear(root) is True
    assert not os.path.exists(os.path.join(root, G.JOURNAL))
    assert not [w for w in recwarn.list if issubclass(w.category, RuntimeWarning)]


# --- a rollback touches only its own journal ------------------------------------------


def test_a_rollback_leaves_the_journal_of_another_append(tmp_path):
    root = _pyramid(tmp_path)
    other = uuid.uuid4().hex
    G.save(root, ["zarr.json", "0/zarr.json", "0/v/zarr.json", "0/time/zarr.json"], ["0/time"], other)  # fmt: skip
    _damage(root)
    assert G.rollback(root, uuid.uuid4().hex) is False
    assert os.path.exists(os.path.join(root, G.JOURNAL))
    assert open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [5]}'
    assert G.rollback(root, other) is True
    assert open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [3]}'


# --- where the claim may live ------------------------------------------------------------


def test_off_databricks_any_local_path_may_hold_the_claim(tmp_path, monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    G._check_claimable(str(tmp_path / "pyr"))


@pytest.mark.parametrize("runtime", ["17.3", "client.4.9"])
def test_on_databricks_a_plain_driver_path_is_refused(monkeypatch, runtime):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", runtime)
    with pytest.raises(ZarrError, match=r"DBFS.*Fix: .*/Volumes/"):
        G._check_claimable("/tmp/pyr")
    with pytest.raises(ZarrError, match="Fix:"):
        G.acquire(
            None, "/local_disk0/pyr", source="s"
        )  # refused before any session is used


@pytest.mark.parametrize(
    "path",
    [
        "/Volumes/main/geo/v/pyr",
        "//Volumes/main/geo/v/pyr",
        "dbfs:/Volumes/main/geo/v/pyr",
        "dbfs:///Volumes/main/geo/v/pyr",
        "/dbfs/Volumes/main/geo/v/pyr",
    ],
)
def test_on_databricks_a_volume_may_hold_the_claim(monkeypatch, path):
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "17.3")
    G._check_claimable(path)


@pytest.mark.parametrize(
    "path",
    [
        "/local_disk0/pyr",
        "/Workspace/Users/x/pyr",
        "/data/lake/pyr",
        "/dbfs/tmp/pyr",
        "/Volumesx/pyr",
        "/mnt",
        "/mnt/geo/pyr",
        "///mnt/geo/pyr",
        "dbfs:/mnt/geo/pyr",
    ],
)
def test_on_databricks_a_driver_mount_is_not_a_place_for_the_claim(monkeypatch, path):
    """Whatever the driver mounts there (``/local_disk0``, ``/Workspace``, any mount point), a path-based Delta table
    resolves through DBFS: only a Volume is the path itself. ``/mnt/...`` is the one a real driver measured: Spark put
    the claim in the DBFS mount, while the pyramid's files, written through the driver's own ``/mnt``, are on its
    local disk."""
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "17.3")
    monkeypatch.setattr(os.path, "ismount", lambda p: True)
    with pytest.raises(ZarrError, match=r"DBFS.*Fix: .*/Volumes/"):
        G._check_claimable(path)


@pytest.mark.parametrize(
    "path",
    [
        "/Volumes",
        "/Volumes/",
        "//Volumes",
        "dbfs:/Volumes",
        "/dbfs/Volumes",
    ],
)
def test_on_databricks_a_bare_volumes_root_is_no_pyramid_path(monkeypatch, path):
    """``/Volumes`` is the root of every Volume, not a place for one pyramid."""
    monkeypatch.setenv("DATABRICKS_RUNTIME_VERSION", "17.3")
    with pytest.raises(ZarrError, match=r"names no Volume.*Fix: .*/Volumes/<catalog>"):
        G._check_claimable(path)
    with pytest.raises(ZarrError, match="Fix:"):
        G.acquire(None, path, source="s")  # refused before any session is used


def test_off_databricks_a_bare_root_is_left_to_the_caller(monkeypatch):
    monkeypatch.delenv("DATABRICKS_RUNTIME_VERSION", raising=False)
    monkeypatch.delenv("DATABRICKS_ENV_VERSION", raising=False)
    G._check_claimable("/Volumes")


# --- an interrupt between the claim and the lease -------------------------------------


def test_an_interrupt_after_the_claim_landed_leaks_no_claim(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _register as R

    root = str(tmp_path / "pyr")
    os.makedirs(root)
    real = R.claim_in_ledger

    def lands_then_interrupted(*a, **k):
        real(*a, **k)
        raise KeyboardInterrupt

    monkeypatch.setattr(R, "claim_in_ledger", lands_then_interrupted)
    with pytest.raises(KeyboardInterrupt):
        G.acquire(spark_delta, root, source="s")
    monkeypatch.setattr(R, "claim_in_ledger", real)
    assert R._held(spark_delta, R._ledger_table(root, G.LEDGER)) == []
    G.acquire(spark_delta, root, source="s").release()  # the next one is not refused


def test_a_refused_acquire_leaves_the_holders_claim(spark_delta, tmp_path):
    from databricks.labs.gbx.zarr import _register as R

    root = str(tmp_path / "pyr")
    os.makedirs(root)
    first = G.acquire(spark_delta, root, source="s")
    with pytest.raises(ZarrError, match="another append holds the lease"):
        G.acquire(spark_delta, root, source="t")
    assert [c["write_id"] for c in R._held(spark_delta, R._ledger_table(root, G.LEDGER))] == [first.claim_id]  # fmt: skip
    first.release()


def test_an_interrupt_while_releasing_still_gives_the_claim_back(
    spark_delta, tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _register as R

    root = str(tmp_path / "pyr")
    os.makedirs(root)
    lease = G.acquire(spark_delta, root, source="s")
    real, calls = R._unlock, []

    def interrupted_once(*a, **k):
        calls.append(1)
        if len(calls) == 1:
            raise KeyboardInterrupt
        return real(*a, **k)

    monkeypatch.setattr(R, "_unlock", interrupted_once)
    with pytest.raises(KeyboardInterrupt):
        lease.release()
    monkeypatch.setattr(R, "_unlock", real)
    assert R._held(spark_delta, R._ledger_table(root, G.LEDGER)) == []


# --- one load: the id checked is the journal restored ---------------------------------------


def test_a_rollback_loads_the_journal_once(tmp_path, monkeypatch):
    root = _pyramid(tmp_path)
    mine = uuid.uuid4().hex
    G.save(root, ["zarr.json", "0/zarr.json", "0/v/zarr.json", "0/time/zarr.json"], ["0/time"], mine)  # fmt: skip
    _damage(root)
    real, loads = G._load, []

    def load(r):
        loads.append(1)
        doc = real(r)
        if (
            len(loads) > 1
        ):  # a second load meets the journal of an append that took over
            return {**doc, "write_id": uuid.uuid4().hex}
        return doc

    monkeypatch.setattr(G, "_load", load)
    assert G.rollback(root, mine) is True and len(loads) == 1
    assert open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [3]}'


# --- a stat that hiccups is not a missing ledger ---------------------------------------------


def test_an_os_error_on_the_ledger_is_retried_not_a_lost_lease(
    tmp_path, monkeypatch, no_pause
):
    import errno

    from databricks.labs.gbx.zarr import _register as R

    lease = _lease(tmp_path)
    real_stat = os.stat

    def stat(path, *a, **k):
        if str(path) == lease.path:
            raise OSError(errno.EIO, "input/output error")
        return real_stat(path, *a, **k)

    calls = []

    def down(spark, ledger):
        calls.append(1)
        raise RuntimeError("503 from the storage layer")

    monkeypatch.setattr(os, "stat", stat)
    monkeypatch.setattr(R, "_held", down)
    with pytest.raises(G.LeaseUnreadable):
        lease.check()
    assert len(calls) == G._READ_ATTEMPTS


# --- the commit mark: a finished append's journal is removed, never restored ---------------------


def _finished_append(root):
    """What a kill between the root rewrite and ``clear`` leaves: the longer documents, a journal and its mark."""
    write_id = uuid.uuid4().hex
    G.save(root, ["zarr.json", "0/zarr.json", "0/v/zarr.json", "0/time/zarr.json"], ["0/time"], write_id)  # fmt: skip
    _damage(root)
    G.commit(root, write_id)
    return write_id


def test_a_committed_journal_is_removed_and_restores_nothing(tmp_path):
    root = _pyramid(tmp_path)
    _finished_append(root)
    with pytest.warns(RuntimeWarning, match=r"\.gbx-append\.journal.*committed"):
        assert G.recover(root) is False
    assert (
        open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [5]}'
    )  # the longer pyramid stays
    assert not os.path.exists(f"{root}/{G.JOURNAL}") and not os.path.exists(
        f"{root}/{G.COMMITTED}"
    )


def test_an_uncommitted_journal_is_restored(tmp_path):
    root = _pyramid(tmp_path)
    before = _tree(tmp_path)
    _saved(root)
    _damage(root)
    assert G.recover(root) is True
    assert _tree(tmp_path) == before


def test_a_mark_that_names_another_journal_does_not_commit_this_one(tmp_path):
    root = _pyramid(tmp_path)
    before = _tree(tmp_path)
    G.commit(root, uuid.uuid4().hex)  # a stale mark of an earlier append
    _saved(root)
    _damage(root)
    assert G.recover(root) is True
    assert {k: v for k, v in _tree(tmp_path).items() if G.COMMITTED not in k} == before


def test_a_mark_with_no_journal_is_cleared(tmp_path):
    root = _pyramid(tmp_path)
    G.commit(root, uuid.uuid4().hex)
    assert G.recover(root) is False
    assert not os.path.exists(f"{root}/{G.COMMITTED}")


def test_a_journal_that_cannot_be_removed_keeps_its_mark(tmp_path, monkeypatch):
    root = _pyramid(tmp_path)
    _finished_append(root)
    _refuse_to_unlink_the_journal(monkeypatch)
    with pytest.warns(RuntimeWarning, match=r"marked committed.*restores nothing") as w:
        assert G.clear(root) is False
    assert os.path.join(root, G.JOURNAL) in str(w[0].message)
    assert os.path.exists(f"{root}/{G.COMMITTED}")


# --- the rollback of a committed append, a restore that is killed, an unreadable mark ----------------


def test_a_rollback_never_undoes_a_committed_append(tmp_path):
    root = _pyramid(tmp_path)
    write_id = _finished_append(root)
    assert G.rollback(root, write_id) is False
    assert open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [5]}'
    assert os.path.exists(f"{root}/{G.JOURNAL}") and os.path.exists(
        f"{root}/{G.COMMITTED}"
    )


def test_a_restore_that_is_killed_leaves_no_mark_for_recover_to_trust(
    tmp_path, monkeypatch
):
    from databricks.labs.gbx.zarr import _sync

    root = _pyramid(tmp_path)
    before = _tree(tmp_path)
    _finished_append(root)  # a journal and its mark
    real, writes = _sync._atomic_write, []

    def killed_after_one_write(path, parts, write_id, **k):
        writes.append(path)
        if len(writes) == 2:
            raise KeyboardInterrupt
        return real(path, parts, write_id, **k)

    with monkeypatch.context() as m:
        m.setattr(_sync, "_atomic_write", killed_after_one_write)
        with pytest.raises(KeyboardInterrupt):
            # the restore itself, under the mark: ``restore`` and ``rollback`` leave a committed journal alone, so the
            # order inside ``_apply`` (the mark goes before the first write) is checked on it directly
            G._apply(root, G._load(root))
    assert not os.path.exists(
        f"{root}/{G.COMMITTED}"
    )  # half restored, and no longer "committed"
    assert os.path.exists(f"{root}/{G.JOURNAL}")
    assert G.recover(root) is True  # so the next append finishes the restore
    assert {k: v for k, v in _tree(tmp_path).items()} == before


def test_a_read_error_on_the_mark_is_retried_and_then_raised(
    tmp_path, monkeypatch, no_pause
):
    import errno

    root = _pyramid(tmp_path)
    write_id = _finished_append(root)
    real_open, calls = open, []

    def flaky(path, *a, **k):
        if str(path).endswith(G.COMMITTED):
            calls.append(1)
            if len(calls) < 3:
                raise OSError(errno.EIO, "input/output error")
        return real_open(path, *a, **k)

    monkeypatch.setattr("builtins.open", flaky)
    with pytest.warns(RuntimeWarning, match="committed"):
        assert (
            G.recover(root) is False
        )  # the third read answers: committed, so nothing restored
    assert len(calls) == 3
    assert open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [5]}'

    _finished_append(root)
    monkeypatch.setattr("builtins.open", lambda path, *a, **k: (_ for _ in ()).throw(OSError(errno.EIO, "io")) if str(path).endswith(G.COMMITTED) else real_open(path, *a, **k))  # fmt: skip
    with pytest.raises(ZarrError, match=r"could not be read.*Fix: "):
        G.recover(
            root
        )  # never read as "not committed", which would restore a finished append
    assert open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [5]}'
    del write_id


def test_a_restore_removes_only_the_journal_it_applied(tmp_path, monkeypatch):
    root = _pyramid(tmp_path)
    mine = uuid.uuid4().hex
    G.save(root, ["zarr.json", "0/zarr.json", "0/v/zarr.json", "0/time/zarr.json"], ["0/time"], mine)  # fmt: skip
    _damage(root)
    doc = G._load(root)
    other = uuid.uuid4().hex
    real_checked = G._checked

    def and_another_append_saves_its_own(root_, doc_):
        out = real_checked(root_, doc_)
        G.save(root_, ["zarr.json"], [], other)  # saved between the load and the clear
        return out

    monkeypatch.setattr(G, "_checked", and_another_append_saves_its_own)
    assert G._apply(root, doc) is True
    assert G._load(root)["write_id"] == other  # not removed
    assert G.clear(root, mine) is True and os.path.exists(f"{root}/{G.JOURNAL}")
    assert G.clear(root, other) is True and not os.path.exists(f"{root}/{G.JOURNAL}")


# --- a restore's clear touches only the temp files of its own write --------------------------------------


def _temps(root, write_id):
    """The temp files ``_atomic_write`` leaves while it writes the journal and the mark of ``write_id``."""
    names = [f".{G.JOURNAL}.{write_id}.tmp", f".{G.COMMITTED}.{write_id}.tmp"]
    for n in names:
        open(os.path.join(root, n), "wb").write(b"half")
    return names


def test_clear_leaves_the_temp_files_of_another_append(tmp_path):
    root = _pyramid(tmp_path)
    mine, other = uuid.uuid4().hex, uuid.uuid4().hex
    G.save(root, ["zarr.json"], [], mine)
    own, theirs = _temps(root, mine), _temps(root, other)
    assert G.clear(root, mine) is True
    assert all(not os.path.exists(os.path.join(root, n)) for n in own)
    assert all(
        os.path.exists(os.path.join(root, n)) for n in theirs
    )  # another append's save is in flight


def test_clear_without_a_write_id_removes_every_temp_file(tmp_path):
    """The recovery of a killed append holds the lease, so no save of another append is in flight."""
    root = _pyramid(tmp_path)
    names = _temps(root, uuid.uuid4().hex) + _temps(root, uuid.uuid4().hex)
    G.clear(root)
    assert all(not os.path.exists(os.path.join(root, n)) for n in names)


def test_a_restore_leaves_the_temp_file_of_an_append_saving_now(tmp_path):
    root = _pyramid(tmp_path)
    before = _tree(tmp_path)
    _saved(root)
    _damage(root)
    other = uuid.uuid4().hex
    theirs = _temps(root, other)
    assert G.restore(root) is True
    assert all(os.path.exists(os.path.join(root, n)) for n in theirs)
    assert {k: v for k, v in _tree(tmp_path).items() if other not in k} == before


# --- a commit mark that cannot be removed before a restore ------------------------------------------------


def test_a_restore_that_cannot_remove_the_mark_stops_before_it_writes(
    tmp_path, monkeypatch
):
    root = _pyramid(tmp_path)
    G.commit(root, uuid.uuid4().hex)  # a stale mark of an earlier append
    _saved(root)
    _damage(root)
    damaged = _tree(tmp_path)
    real = os.unlink

    def unlink(path, *a, **k):
        if os.path.basename(str(path)) == G.COMMITTED:
            raise PermissionError("read-only volume")
        return real(path, *a, **k)

    monkeypatch.setattr(os, "unlink", unlink)
    with pytest.raises(ZarrError, match=r"commit mark.*read-only volume.*Fix: ") as e:
        G.restore(root)
    assert os.path.join(root, G.COMMITTED) in str(e.value)
    assert (
        _tree(tmp_path) == damaged
    )  # nothing was written: the journal is still there for the next append
    monkeypatch.setattr(os, "unlink", real)
    assert G.restore(root) is True  # and the next append restores it


def test_a_restore_with_no_mark_is_not_stopped_by_the_missing_file(tmp_path):
    root = _pyramid(tmp_path)
    before = _tree(tmp_path)
    _saved(root)
    _damage(root)
    assert not os.path.exists(os.path.join(root, G.COMMITTED))
    assert G.restore(root) is True
    assert _tree(tmp_path) == before


# --- restore() and the texts of the lease refusals -------------------------------------------------


def test_restore_never_undoes_a_committed_append(tmp_path):
    """``restore`` is a restore of an append that did not finish: a journal the commit mark names is left, and the
    longer pyramid stays."""
    root = _pyramid(tmp_path)
    _finished_append(root)
    assert G.restore(root) is False
    assert open(f"{root}/0/time/zarr.json", "rb").read() == b'{"shape": [5]}'
    assert os.path.exists(f"{root}/{G.JOURNAL}") and os.path.exists(
        f"{root}/{G.COMMITTED}"
    )


def test_the_stale_lease_fix_says_a_finished_append_is_kept(spark_delta, tmp_path):
    root = str(tmp_path / "pyr")
    os.makedirs(root)
    first = G.acquire(spark_delta, root, source="s")
    try:
        with pytest.raises(ZarrError) as e:
            G.acquire(spark_delta, root, source="t")
    finally:
        first.release()
    fix = e.value.fix
    assert "had not finished" in fix and "marked committed" in fix and "kept" in fix


def test_the_unreadable_lease_fix_says_what_restores_the_pyramid(
    tmp_path, monkeypatch, no_pause
):
    from databricks.labs.gbx.zarr import _register as R

    def down(spark, ledger):
        raise RuntimeError("503 from the storage layer")

    monkeypatch.setattr(R, "_held", down)
    with pytest.raises(G.LeaseUnreadable) as e:
        _lease(tmp_path).check()
    assert "its own journal" in e.value.fix and "the next append" in e.value.fix
