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
