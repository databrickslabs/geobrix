"""Maintenance of a Zarr store: optimize, vacuum, tags, history and restore.

These run on local OSS Delta. Time is injected (``_maint._utcnow``) so a vacuum can be
asked what it would do a week from now; the Delta history keeps its real timestamps.
"""

import errno
import hashlib
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import numpy as np
import pytest

zarr = pytest.importorskip("zarr")
xr = pytest.importorskip("xarray")

from test.zarr import _helpers as H  # noqa: E402

from databricks.labs.gbx.zarr import _filemode as FM  # noqa: E402
from databricks.labs.gbx.zarr import _maint  # noqa: E402
from databricks.labs.gbx.zarr import _write  # noqa: E402
from databricks.labs.gbx.zarr import _manifest as M  # noqa: E402
from databricks.labs.gbx.zarr._maint import (  # noqa: E402
    gbx_zarr_history,
    gbx_zarr_optimize,
    gbx_zarr_restore,
    gbx_zarr_tag,
    gbx_zarr_untag,
    gbx_zarr_vacuum,
)
from databricks.labs.gbx.zarr._register import (  # noqa: E402
    OWNER_MARKER,
    gbx_zarr_register,
)
from databricks.labs.gbx.zarr._sync import gbx_zarr_sync, publish  # noqa: E402
from databricks.labs.gbx.zarr._testing import (  # noqa: E402
    era5_like_dataset,
    make_era5_like,
)
from databricks.labs.gbx.zarr._write import gbx_zarr_write  # noqa: E402
from databricks.labs.gbx.zarr.errors import (  # noqa: E402
    ZarrAccessUnavailable,
    ZarrError,
    ZarrOwnershipError,
    ZarrReadOnly,
    ZarrUnsupported,
    ZarrVersionUnavailable,
)

CHUNKS = {"time": 12, "latitude": 5, "longitude": 6}
SHARDS = {"time": 24, "latitude": 10, "longitude": 12}  # two shards per variable
CHUNK = (12, 5, 6)
WHOLE = (12, 37, 72)  # one inner chunk of the registered cube


def _table(label):
    return f"gbx_zarr_maint_{label}_{uuid.uuid4().hex[:8]}"


def _cube():
    """48 hours on a 10 x 12 corner of the ERA5-like cube."""
    return era5_like_dataset().isel(latitude=slice(0, 10), longitude=slice(0, 12))


@pytest.fixture
def drop(spark_delta):
    made = []
    yield made.append
    for t in made:
        spark_delta.sql(f"DROP TABLE IF EXISTS {t}")


@pytest.fixture
def no_hooks(monkeypatch):
    monkeypatch.setattr(_write, "_FAULT", None)
    monkeypatch.setattr(_write, "_BEFORE_COMMIT", None)
    return monkeypatch


def _store(spark, drop, tmp_path, ds=None, label="s", **kw):
    """A managed store of the small cube: ``(table, root, version)``."""
    table, root = _table(label), tmp_path / f"root_{label}"
    drop(table)
    kw.setdefault("chunks", CHUNKS)
    kw.setdefault("shards", SHARDS)
    version = gbx_zarr_write(
        _cube() if ds is None else ds, table, root=str(root), spark=spark, **kw
    )
    return table, root, version


def _registered(spark, drop, tmp_path, label="r"):
    store = make_era5_like(tmp_path / f"{label}.zarr", zarr_format=3)
    table = _table(label)
    drop(table)
    gbx_zarr_register(
        spark,
        str(store),
        table,
        writable=True,
        overlay_root=str(tmp_path / f"ov_{label}"),
    )
    return store, table


def _blocks(spark, *blocks):
    return H.blocks_frame(spark, *blocks)


def _fill_block(spark, start=(0, 0, 0), shape=CHUNK, value=np.nan, name="t2m"):
    return _blocks(spark, (name, start, np.full(shape, value, dtype="float32")))


def _live(spark, table, kind, array="t2m"):
    return spark.sql(
        f"SELECT * FROM {table} WHERE kind = '{kind}' AND array = '{array}' "
        "AND tag IS NULL ORDER BY key"
    ).collect()


def _keys(rows):
    return [r["key"] for r in rows]


def _latest(spark, table):
    """The latest version that changed data: an OPTIMIZE or auto compaction after it does not count."""
    return M._latest_version(spark, table)


def _compact(spark, table):
    """What Databricks does after every MERGE, auto compaction (an OPTIMIZE version that changes no data)."""
    spark.sql(f"OPTIMIZE {table}").collect()


def _commit_meta(spark, table, write_id):
    row = spark.sql(
        f"SELECT meta FROM {table} WHERE kind = 'commit' AND key = '{write_id}'"
    ).first()
    return json.loads(row["meta"])


def _hashes(root):
    return {
        p.relative_to(root).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _at(monkeypatch, delta):
    """Make the vacuum believe it is ``delta`` from now."""
    when = datetime.now(timezone.utc) + delta
    monkeypatch.setattr(_maint, "_utcnow", lambda: when)


def _reasons(frame):
    return {r["file"]: (r["action"], r["reason"]) for r in frame.collect()}


def _by_array(reasons, array):
    return {f: v for f, v in reasons.items() if f.startswith(f"data/{array}/")}


# --- optimize ----------------------------------------------------------------------------


def test_optimize_folds_chunk_rows_and_reads_same(
    spark_delta, drop, tmp_path, no_hooks
):
    table, root, _ = _store(spark_delta, drop, tmp_path)
    want = {n: H.read_variable(spark_delta, table, n) for n in ("t2m", "u10")}
    assert len(_live(spark_delta, table, "chunk")) == 16
    assert _live(spark_delta, table, "shard") == []

    with pytest.raises(ValueError, match="not arrays of this store"):
        gbx_zarr_optimize(spark_delta, table, variables=["nope"])
    gbx_zarr_optimize(spark_delta, table, variables="u10")  # only the one asked for
    assert len(_live(spark_delta, table, "chunk", "u10")) == 0
    assert len(_live(spark_delta, table, "chunk", "t2m")) == 16
    version = gbx_zarr_optimize(spark_delta, table)

    for name in ("t2m", "u10"):
        assert _live(spark_delta, table, "chunk", name) == []
        shards = _live(spark_delta, table, "shard", name)
        assert _keys(shards) == ["c/0/0/0", "c/1/0/0"]
        for row in shards:
            assert (row["origin"], row["shard_key"]) == ("gbx", row["key"])
            assert row["write_id"] != ""
            assert os.path.getsize(root / row["file"]) >= row["offset"] + row["length"]
            assert len(row["checksum"]) == 8
        np.testing.assert_array_equal(
            H.read_variable(spark_delta, table, name), want[name]
        )
    # coordinates are one unsharded chunk each: nothing to fold
    assert len(_live(spark_delta, table, "chunk", "time")) == 1
    meta = _commit_meta(
        spark_delta, table, _live(spark_delta, table, "shard")[0]["write_id"]
    )
    assert (meta["mode"], meta["variables"], meta["shards"]) == ("optimize", ["t2m"], 2)
    assert meta["folded"] == 16

    _compact(spark_delta, table)
    again = gbx_zarr_optimize(spark_delta, table)  # nothing left to fold
    assert again == version == _latest(spark_delta, table), H.history(
        spark_delta, table
    )


def test_optimize_folds_tombstones_and_overlay_shards(
    spark_delta, drop, tmp_path, no_hooks
):
    """A registered store: the folded shard replaces the base shard in the overlay (it keeps
    the base object's identity), chunk tombstones are folded away, packs respect
    ``target_file_mb``, and sync and publish treat the result like any overlay shard."""
    store, table = _registered(spark_delta, drop, tmp_path)
    base = H.direct(store, "t2m")
    pack_dir = tmp_path / "ov_r"
    for start, value in (((0, 0, 0), 3.0), ((24, 0, 0), 4.0)):
        gbx_zarr_write(
            _blocks(
                spark_delta, ("t2m", start, np.full(WHOLE, value, dtype="float32"))
            ),
            table,
            mode="update",
        )
    gbx_zarr_write(_fill_block(spark_delta, (12, 0, 72), WHOLE), table, mode="update")
    tombs = [r for r in _live(spark_delta, table, "chunk") if r["file"] is None]
    assert len(tombs) == 1  # the fill chunk under a live base shard
    want = H.read_variable(spark_delta, table, "t2m")
    ids = {
        r["key"]: r["identity"]
        for r in _live(spark_delta, table, "shard")
        if r["origin"] == "external"
    }

    gbx_zarr_optimize(spark_delta, table, target_file_mb=1)

    assert _live(spark_delta, table, "chunk") == []
    shards = _live(spark_delta, table, "shard")
    assert [(r["key"], r["origin"], r["identity"]) for r in shards] == [
        (k, "gbx", ids[k]) for k in ("c/0/0/0", "c/1/0/0")
    ]
    assert len({r["file"] for r in shards}) == 2  # each shard is about 1 MB: two packs
    np.testing.assert_array_equal(H.read_variable(spark_delta, table, "t2m"), want)
    assert (want[0:12, 0:37, 0:72] == 3.0).all() and np.isnan(
        want[12:24, 0:37, 72:144]
    ).all()
    np.testing.assert_array_equal(
        want[12:24, :, 0:72], base[12:24, :, 0:72]
    )  # untouched cells come from the base shard

    assert gbx_zarr_sync(spark_delta, table).collect() == []  # base unmoved: no change
    publish(spark_delta, table)
    published = H.direct(store, "t2m")
    np.testing.assert_array_equal(published[0:12, 0:37, 0:72], want[0:12, 0:37, 0:72])
    assert np.isnan(published[12:24, 0:37, 72:144]).all()
    assert (published[24:36, 0:37, 0:72] == 4.0).all()
    assert pack_dir.exists()


def test_write_optimize_true_folds_touched_shards(
    spark_delta, drop, tmp_path, no_hooks
):
    table, _, _ = _store(spark_delta, drop, tmp_path)
    wid = uuid.uuid4().hex
    block = np.full(CHUNK, 7.0, dtype="float32")
    version = gbx_zarr_write(
        _blocks(spark_delta, ("t2m", (0, 0, 0), block)),
        table,
        mode="update",
        write_id=wid,
        optimize=True,
    )
    assert version == M.find_commit_version(spark_delta, table, wid)
    assert _keys(_live(spark_delta, table, "shard")) == ["c/0/0/0"]
    rest = _live(spark_delta, table, "chunk")  # t2m's other shard keeps its chunk rows
    assert {r["shard_key"] for r in rest} == {"c/1/0/0"} and len(rest) == 8
    assert len(_live(spark_delta, table, "chunk", "u10")) == 16
    got = H.read_variable(spark_delta, table, "t2m")
    assert (got[0:12, 0:5, 0:6] == 7.0).all()


def test_a_failed_fold_after_a_write_says_the_write_committed(
    spark_delta, drop, tmp_path, no_hooks
):
    table, _, _ = _store(spark_delta, drop, tmp_path)
    wid = uuid.uuid4().hex

    def broken(*args, **kw):
        raise ZarrError("a pack file could not be written", fix="free some space")

    no_hooks.setattr(_maint, "_optimize", broken)
    block = np.full(CHUNK, 7.0, dtype="float32")
    with pytest.raises(ZarrError, match="the write committed") as e:
        gbx_zarr_write(
            _blocks(spark_delta, ("t2m", (0, 0, 0), block)),
            table,
            mode="update",
            write_id=wid,
            optimize=True,
        )
    assert "free some space" in e.value.fix and "gbx_zarr_optimize" in e.value.fix
    landed = M.find_commit_version(spark_delta, table, wid)
    assert (
        landed is not None
    )  # the write stands; a retry with the same id repeats nothing
    assert (H.read_variable(spark_delta, table, "t2m")[0:12, 0:5, 0:6] == 7.0).all()


def test_optimize_skips_a_shard_that_changed_while_it_ran(
    spark_delta, drop, tmp_path, no_hooks, caplog
):
    """Another write replaces a chunk of one shard between the fold's read and its commit:
    that shard is left as it is (and reported), the other folds."""
    table, _, _ = _store(spark_delta, drop, tmp_path)
    real, state, pauses = M.commit, {"done": False, "busy": 0}, []

    def interfere(spark, name, rows, **kw):
        if kw["meta"].get("mode") == "optimize":
            if not state["done"]:
                state["done"] = True
                gbx_zarr_write(_fill_block(spark, value=8.0), name, mode="update")
            elif state["busy"] < 7:  # more rounds lost than a bare five-try loop allows
                state["busy"] += 1
                raise M.ConcurrentCommit("another commit touched the same rows")
        return real(spark, name, rows, **kw)

    no_hooks.setattr(M, "commit", interfere)
    no_hooks.setattr(_write, "_pause", pauses.append)  # the writes' jittered wait
    with caplog.at_level("WARNING"):
        gbx_zarr_optimize(spark_delta, table, variables="t2m")
    assert state["done"] and len(pauses) == 7
    assert [r["key"] for r in _live(spark_delta, table, "shard")] == ["c/1/0/0"]
    left = _live(spark_delta, table, "chunk")
    assert {r["shard_key"] for r in left} == {"c/0/0/0"} and len(left) == 8
    assert "skipped 1 shard" in caplog.text and "t2m/c/0/0/0" in caplog.text
    got = H.read_variable(spark_delta, table, "t2m")
    assert (got[0:12, 0:5, 0:6] == 8.0).all()  # the concurrent write is not lost
    no_hooks.setattr(M, "commit", real)
    gbx_zarr_optimize(spark_delta, table, variables="t2m")  # now it folds
    assert _live(spark_delta, table, "chunk") == []


@pytest.mark.parametrize("kind", ["managed", "registered"])
def test_optimize_of_a_shard_left_empty(spark_delta, drop, tmp_path, no_hooks, kind):
    """Every chunk of a shard written as fill: nothing is left to fold. A managed store
    drops the shard; a registered one keeps a tombstone that remembers the base shard, so a
    sync does not bring its values back."""
    if kind == "managed":
        table, _, _ = _store(spark_delta, drop, tmp_path)
        shape, name = (24, 10, 12), "t2m"
        gbx_zarr_optimize(spark_delta, table)
    else:
        store, table = _registered(spark_delta, drop, tmp_path)
        shape, name = (24, 73, 144), "t2m"
        ident = _live(spark_delta, table, "shard")[0]["identity"]
    gbx_zarr_write(_fill_block(spark_delta, (0, 0, 0), shape), table, mode="update")
    assert (
        len([r for r in _live(spark_delta, table, "chunk") if r["file"] is None]) == 8
    )

    gbx_zarr_optimize(spark_delta, table)

    assert _live(spark_delta, table, "chunk") == []
    first = [r for r in _live(spark_delta, table, "shard") if r["key"] == "c/0/0/0"]
    if kind == "managed":
        assert first == []
    else:
        (tomb,) = first
        assert (tomb["file"], tomb["length"], tomb["origin"], tomb["identity"]) == (
            None,
            0,
            "gbx",
            ident,
        )
        assert gbx_zarr_sync(spark_delta, table).collect() == []
    got = H.read_variable(spark_delta, table, name)
    assert np.isnan(got[0:24]).all() and not np.isnan(got[24:]).any()


# --- vacuum, tags -----------------------------------------------------------------------


@pytest.fixture
def layered(spark_delta, drop, tmp_path, no_hooks):
    """Three generations of ``t2m``: ``v1`` created, ``v2`` and ``v3`` overwrite it, and a
    tag ``keep`` on ``v2`` made after ``v3``. Returns
    ``SimpleNamespace(table, root, w1, v1, v2, v3, values)``."""
    from types import SimpleNamespace

    w1 = uuid.uuid4().hex
    table, root, v1 = _store(spark_delta, drop, tmp_path, label="lay", write_id=w1)
    _compact(
        spark_delta, table
    )  # each write is followed by a compaction, as on Databricks
    values, versions = {}, [v1]
    for generation in (2, 3):
        new = np.full((48, 10, 12), float(generation), dtype="float32")
        versions.append(
            gbx_zarr_write(
                _blocks(spark_delta, ("t2m", (0, 0, 0), new)), table, mode="overwrite"
            )
        )
        _compact(spark_delta, table)
        values[generation] = new
    gbx_zarr_tag(spark_delta, table, "keep", version_as_of=versions[1])
    return SimpleNamespace(
        table=table,
        root=root,
        w1=w1,
        v1=versions[0],
        v2=versions[1],
        v3=versions[2],
        values=values,
    )


def _orphan(layered):
    """A pack file of a write that never committed (a crash after its files, say)."""
    folder = layered.root / "data" / "t2m" / uuid.uuid4().hex
    folder.mkdir(parents=True)
    pack = f"part-{uuid.uuid4().hex}.zpack"
    (folder / pack).write_bytes(b"orphan")
    return f"data/t2m/{folder.name}/{pack}"


def test_vacuum_keeps_live_tagged_and_retained(spark_delta, layered):
    orphan = _orphan(layered)
    got = _reasons(gbx_zarr_vacuum(spark_delta, layered.table))
    assert got.pop(orphan) == ("kept", "recent")  # young: its write may be in flight
    props = M._tblprops(spark_delta, layered.table)
    assert M.HORIZON_PROP not in props  # nothing went: no horizon
    assert props["delta.deletedFileRetentionDuration"] == "interval 7 days"
    kept = _by_array(got, "t2m")
    by_reason = {}
    for file, (action, reason) in kept.items():
        assert action == "kept"
        by_reason.setdefault(reason, set()).add(file.split("/")[2])  # the write_id
    assert sorted(by_reason) == ["live", "retained", "tagged"]
    assert all(a == "kept" for a, _ in got.values())  # nothing is a week old yet
    assert {len(v) for v in by_reason.values()} == {1}  # one write per generation


def test_vacuum_deletes_superseded_after_retain(spark_delta, layered, monkeypatch):
    root, table = layered.root, layered.table
    first = {f for f in _hashes(root) if f.startswith(f"data/t2m/{layered.w1}/")}
    _at(monkeypatch, timedelta(days=8))

    orphan = _orphan(layered)
    before = {f for f in _hashes(root) if f.startswith("data/")}
    dry = _reasons(gbx_zarr_vacuum(spark_delta, table, dry_run=True))
    assert dry.pop(orphan) == ("would_delete", "uncommitted")
    doomed = {f for f, (a, r) in dry.items() if a == "would_delete"}
    assert doomed == first and {dry[f][1] for f in doomed} == {"superseded"}
    assert {f for f in _hashes(root) if f.startswith("data/")} == before  # dry run
    assert M._tblprops(spark_delta, table).get(M.HORIZON_PROP) is None

    done = _reasons(gbx_zarr_vacuum(spark_delta, table))
    assert {f for f, (a, _) in done.items() if a == "deleted"} == doomed | {orphan}
    assert {f for f in _hashes(root) if f.startswith("data/")} == before - doomed - {
        orphan
    }
    assert not (root / "data" / "t2m" / layered.w1).exists()  # emptied folders go too

    # the first generation is gone for good; the commit rows stay, so a replayed write is
    # still recognised and applies nothing twice
    assert M._tblprops(spark_delta, table)[M.HORIZON_PROP]
    with pytest.raises(ZarrVersionUnavailable):
        M.snapshot(spark_delta, table, version_as_of=layered.v1)
    latest = _latest(spark_delta, table)
    replay = gbx_zarr_write(
        _blocks(spark_delta, ("t2m", (0, 0, 0), layered.values[2])),
        table,
        mode="overwrite",
        write_id=layered.w1,
    )
    assert replay == layered.v1 and _latest(spark_delta, table) == latest
    assert (H.read_variable(spark_delta, table, "t2m") == 3.0).all()


def _micros(spark, table, version):
    from pyspark.sql import functions as F

    return (
        spark.sql(f"DESCRIBE HISTORY {table}")
        .where(f"version = {version}")
        .select(F.unix_micros("timestamp"))
        .first()[0]
    )


def test_vacuum_keeps_what_the_version_at_the_horizon_still_needs(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch
):
    """``t2m`` is written at v1 and left alone by v2 (which overwrites ``u10``), then
    overwritten at v3. A vacuum whose horizon falls between v2 and v3 keeps v2 readable, so
    the ``t2m`` files only v1 and v2 refer to stay; the ``u10`` files of v1 go."""
    table, root, v1 = _store(spark_delta, drop, tmp_path, label="hz")
    new = np.full((48, 10, 12), 2.0, dtype="float32")
    v2 = gbx_zarr_write(
        _blocks(spark_delta, ("u10", (0, 0, 0), new)), table, mode="overwrite"
    )
    _compact(
        spark_delta, table
    )  # the horizon falls after it: v2 still reads, as itself
    after_v2 = spark_delta.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]
    v3 = gbx_zarr_write(
        _blocks(spark_delta, ("t2m", (0, 0, 0), new)), table, mode="overwrite"
    )
    w1 = _first_write(spark_delta, table, v1)
    t2, t3 = (_micros(spark_delta, table, v) for v in (after_v2, v3))
    assert t3 > t2
    between = datetime.fromtimestamp((t2 + t3) / 2 / 1e6, timezone.utc)
    monkeypatch.setattr(_maint, "_utcnow", lambda: between + timedelta(days=7))

    got = _reasons(gbx_zarr_vacuum(spark_delta, table, dry_run=True))
    assert {
        a for f, (a, _) in _by_array(got, "t2m").items() if f.split("/")[2] == w1
    } == {"kept"}
    assert {v for f, v in _by_array(got, "t2m").items() if f.split("/")[2] == w1} == {
        ("kept", "retained")
    }
    assert {v for f, v in _by_array(got, "u10").items() if f.split("/")[2] == w1} == {
        ("would_delete", "superseded")
    }
    M.snapshot(spark_delta, table, version_as_of=v2)  # still readable after the vacuum
    gbx_zarr_vacuum(spark_delta, table)
    np.testing.assert_array_equal(
        H.read_variable(spark_delta, table, "t2m", version_as_of=v2), _cube().t2m.values
    )
    with pytest.raises(ZarrVersionUnavailable):
        M.snapshot(spark_delta, table, version_as_of=v1)


def test_tag_survives_vacuum_and_reads_by_tag(spark_delta, layered, monkeypatch):
    table = layered.table
    _at(monkeypatch, timedelta(days=30))
    gbx_zarr_vacuum(spark_delta, table)
    for ref, expect in (("tag:keep", 2.0), (None, 3.0)):
        got = H.read_variable(spark_delta, table, "t2m", version_as_of=ref)
        assert (got == expect).all(), ref

    gbx_zarr_tag(spark_delta, table, "latest")
    with pytest.raises(ValueError, match="already exists"):
        gbx_zarr_tag(spark_delta, table, "latest")
    gbx_zarr_untag(spark_delta, table, "keep")
    with pytest.raises(ZarrVersionUnavailable):
        M.snapshot(spark_delta, table, version_as_of="tag:keep")
    with pytest.raises(ZarrVersionUnavailable):
        gbx_zarr_untag(spark_delta, table, "keep")
    dry = _reasons(gbx_zarr_vacuum(spark_delta, table, dry_run=True))
    assert any(a == "would_delete" for a, _ in dry.values())  # nothing holds them now


def test_a_tag_names_the_version_it_copied(spark_delta, layered):
    """``tag_source_version``: the data version a tag holds (the version it copied, which its tag commit records),
    through a tag of a tag, and not the latest version a read through the tag sees."""
    table = layered.table
    assert M.tag_source_version(spark_delta, table, "keep") == layered.v2
    gbx_zarr_tag(spark_delta, table, "again", version_as_of="tag:keep")
    assert M.tag_source_version(spark_delta, table, "again") == layered.v2
    assert M.snapshot(spark_delta, table, version_as_of="tag:keep").version > layered.v2  # the tag is read at the latest  # fmt: skip


def test_a_tag_with_no_commit_record_is_refused_with_a_fix(spark_delta, layered):
    """No record of the tag, or of the tag it copied: no version, and a Fix; the latest version is never put in its
    place."""
    table = layered.table
    with pytest.raises(ZarrVersionUnavailable, match="tag 'ghost' of .* is not in the table.*Fix: read a version number"):  # fmt: skip
        M.tag_source_version(spark_delta, table, "ghost")
    gbx_zarr_untag(
        spark_delta, table, "keep"
    )  # the tag's rows go, its commit stays: a record of what it named
    assert M.tag_source_version(spark_delta, table, "keep") == layered.v2
    spark_delta.sql(
        f"DELETE FROM {M._q(table)} WHERE kind = 'commit' AND get_json_object(meta, '$.tag') = 'keep'"
    )
    with pytest.raises(ZarrVersionUnavailable, match="tag 'keep'.*Fix:"):
        M.tag_source_version(spark_delta, table, "keep")


def test_vacuum_keeps_deltas_retention_at_the_stores_and_survives_a_delta_vacuum(
    spark_delta, layered, monkeypatch
):
    """A vacuum with a shorter retain used to lower Delta's retention to it. Delta's own
    maintenance (predictive optimization) then dropped the files of versions the store still
    promised: their reads failed inside Delta and every later vacuum failed on them. Now
    Delta's retention is never set below the store's retain (a lower one is raised again, a
    longer log retention is kept), a version Delta dropped is ``ZarrVersionUnavailable``,
    and a later vacuum copes with it."""
    spark, table = spark_delta, layered.table
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ("
        "'delta.deletedFileRetentionDuration' = 'interval 1 days', "
        "'delta.logRetentionDuration' = 'interval 90 days')"
    )
    gbx_zarr_vacuum(spark, table, retain="1 day")
    props = M._tblprops(spark, table)
    assert props["delta.deletedFileRetentionDuration"] == "interval 7 days"
    assert props["delta.logRetentionDuration"] == "interval 90 days"

    # Delta's maintenance a week on: it compacts, purges the rows deletion vectors hide, then
    # removes every file no current version needs (the check is relaxed for the session in
    # place of waiting a week). v1 reads at the compaction after it; the purge rewrites the
    # files of it that later writes changed, which a compaction alone may leave in place (an
    # incremental OPTIMIZE of a clustered table on Databricks does)
    check = "spark.databricks.delta.retentionDurationCheck.enabled"
    spark.conf.set(check, "false")
    try:
        spark.sql(f"OPTIMIZE {table}").collect()
        spark.sql(f"REORG TABLE {table} APPLY (PURGE)").collect()
        spark.sql(f"VACUUM {table} RETAIN 0 HOURS").collect()
    finally:
        spark.conf.set(check, "true")
    # the precondition, asked of Delta itself: it can no longer read where v1 reads. Databricks
    # kept those files on the test pool (a managed table's files outlive RETAIN 0 HOURS there,
    # before and after a version read past its compactions), so nothing was dropped to refuse
    at = M._read_version(M._history(spark, table), layered.v1)
    try:
        spark.sql(f"SELECT kind FROM {table} VERSION AS OF {at}").collect()
        kept = True
    except Exception:  # noqa: BLE001 - any failure here is the files being gone
        kept = False
    if kept:
        pytest.skip(f"Delta still reads version {at} after VACUUM RETAIN 0 HOURS")
    with pytest.raises(ZarrVersionUnavailable, match="Delta has removed"):
        M.snapshot(spark, table, version_as_of=layered.v1)

    t1, t2 = (_micros(spark, table, v) for v in (layered.v1, layered.v2))
    midway = datetime.fromtimestamp((t1 + t2) / 2 / 1e6, timezone.utc)
    monkeypatch.setattr(_maint, "_utcnow", lambda: midway + timedelta(days=7))
    got = _reasons(
        gbx_zarr_vacuum(spark, table)
    )  # its horizon version is one Delta dropped
    assert {"live", "tagged"} <= {r for _, r in _by_array(got, "t2m").values()}
    assert (H.read_variable(spark, table, "t2m", version_as_of="tag:keep") == 2.0).all()


def test_a_write_in_flight_keeps_its_files_from_a_vacuum_unless_forced(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch
):
    """The files of a write that has not committed are kept for the store's retain, whatever
    ``retain`` the vacuum is given. With ``force=True`` they can go, and then the write
    fails when it comes to commit instead of committing a version that cannot be read.
    """
    table, root, _ = _store(spark_delta, drop, tmp_path)
    _at(monkeypatch, timedelta(hours=2))  # the writes below have been running two hours
    fates = {}

    def vacuum_midway(force):
        def hook(write_id):
            mine = {
                p.relative_to(root).as_posix()
                for p in (root / "data").rglob(f"{write_id}/*.zpack")
            }
            got = _reasons(
                gbx_zarr_vacuum(spark_delta, table, retain="1 hour", force=force)
            )
            fates.update({f: got.get(f) for f in mine})

        return hook

    def put(value):
        return _blocks(
            spark_delta, ("t2m", (0, 0, 0), np.full(CHUNK, value, "float32"))
        )

    no_hooks.setattr(_write, "_BEFORE_COMMIT", vacuum_midway(False))
    gbx_zarr_write(put(9.0), table, mode="update")
    assert fates and set(fates.values()) == {("kept", "recent")}
    assert (H.read_variable(spark_delta, table, "t2m")[0:12, 0:5, 0:6] == 9.0).all()

    fates.clear()
    wid = uuid.uuid4().hex
    no_hooks.setattr(_write, "_BEFORE_COMMIT", vacuum_midway(True))
    with pytest.raises(ZarrError, match="pack file") as e:
        gbx_zarr_write(put(5.0), table, mode="update", write_id=wid)
    assert set(fates.values()) == {("deleted", "uncommitted")}
    assert "force=True" in str(e.value) and "again" in e.value.fix
    assert M.find_commit_version(spark_delta, table, wid) is None
    assert (H.read_variable(spark_delta, table, "t2m")[0:12, 0:5, 0:6] == 9.0).all()


@pytest.mark.parametrize(
    "case",
    [
        "registered",
        "foreign-owner",
        "read-only",
        "foreign-file",
        "nested-store",
        "nested-store-no-marker",
    ],
)
def test_vacuum_never_touches_base_or_unowned_root(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch, case
):
    """Only the packs this store wrote are candidates: not the vendor's base, not another
    table's root, not a file a user keeps in the overlay root, and not a whole store that was
    created under this one's ``data/`` (marker included)."""
    _at(monkeypatch, timedelta(days=60))
    old = (
        time.time() - 90 * 86400
    )  # all of it is old enough to be deleted, were it ours
    if case == "foreign-owner":
        table, root, _ = _store(spark_delta, drop, tmp_path)
        marker = root / OWNER_MARKER
        doc = json.loads(marker.read_text())
        marker.write_text(json.dumps({**doc, "table": "main.other.table"}))
        with pytest.raises(ZarrOwnershipError):
            gbx_zarr_vacuum(spark_delta, table)
        assert any((root / "data").rglob("*.zpack"))
        return
    if case.startswith("nested-store"):
        table, root, _ = _store(spark_delta, drop, tmp_path, label="outer")
        inner = _table("inner")
        drop(inner)
        nested = root / "data" / "nested"
        gbx_zarr_write(
            _cube(), inner, root=str(nested), chunks=CHUNKS, spark=spark_delta
        )
        bare = case.endswith(
            "no-marker"
        )  # the marker is the note: the ledger still claims
        if bare:
            (nested / OWNER_MARKER).unlink()
        for p in nested.rglob("*"):
            os.utime(p, (old, old))
        mine = _hashes(nested)
        got = _reasons(gbx_zarr_vacuum(spark_delta, table))
        assert not [f for f in got if f.startswith("data/nested/")]
        assert _hashes(nested) == mine and (OWNER_MARKER in mine) == (not bare)
        assert any(f.endswith(".zpack") for f in mine)
        assert H.read_variable(spark_delta, inner, "t2m").shape == (48, 10, 12)
        return
    store = make_era5_like(tmp_path / "base.zarr", zarr_format=3)
    table = _table(case.replace("-", "_"))
    drop(table)
    kw = {"writable": True, "overlay_root": str(tmp_path / "ov")}
    users = tmp_path / "ov" / "data" / "raw" / "observations_2025.nc"
    if case == "foreign-file":  # a folder the user already keeps files in
        users.parent.mkdir(parents=True)
        users.write_bytes(b"user data that predates the registration")
        os.utime(users, (old, old))
    gbx_zarr_register(
        spark_delta, str(store), table, **(kw if case != "read-only" else {})
    )
    base = _hashes(store)
    if case != "read-only":
        for value in (3.0, 4.0):  # the second write supersedes the first one's chunk
            gbx_zarr_write(
                _blocks(
                    spark_delta, ("t2m", (0, 0, 0), np.full(WHOLE, value, "float32"))
                ),
                table,
                mode="update",
            )
    got = _reasons(gbx_zarr_vacuum(spark_delta, table))
    assert _hashes(store) == base
    if case == "read-only":
        assert got == {}  # a read-only registration owns no files
    else:
        assert {r for _, r in got.values()} >= {"live"}
        assert sum(a == "deleted" for a, _ in got.values()) == 1  # the superseded chunk
        assert _hashes(tmp_path / "ov").keys() >= {OWNER_MARKER}
    if case == "foreign-file":
        assert users.read_bytes().startswith(b"user data") and not [
            f for f in got if "raw" in f
        ]


def test_vacuum_retain_floor_and_malformed_retain(
    spark_delta, drop, tmp_path, no_hooks
):
    table, _, _ = _store(spark_delta, drop, tmp_path)
    with pytest.raises(ValueError, match="1 hour"):
        gbx_zarr_vacuum(spark_delta, table, retain="59 minutes")
    short = gbx_zarr_vacuum(
        spark_delta, table, retain="59 minutes", force=True, dry_run=True
    )
    assert short.columns == ["file", "action", "reason"]
    with pytest.raises(
        ValueError, match="geobrix.zarr.retain"
    ) as e:  # not silently capped
        gbx_zarr_vacuum(spark_delta, table, retain="30 days")
    assert "gbx_zarr_tag" in str(e.value)
    spark_delta.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ('geobrix.zarr.retain' = 'soon')"
    )
    with pytest.raises(ZarrError, match="not a duration"):
        gbx_zarr_vacuum(spark_delta, table)


def test_a_dry_run_vacuum_restores_nothing_and_reads_a_read_only_root(
    spark_delta, drop, tmp_path
):
    """`dry_run=True` changes nothing: with the marker gone it reads the ledger and passes,
    without writing the marker (so it also works on a root it cannot write). A real run puts
    the marker back. With neither marker nor ledger a dry run cannot show who owns the root,
    and says so."""
    import shutil

    table, root, _ = _store(spark_delta, drop, tmp_path)
    (root / OWNER_MARKER).unlink()
    listing = sorted(p.relative_to(root).as_posix() for p in root.rglob("*"))
    root.chmod(0o555)
    try:
        rows = gbx_zarr_vacuum(spark_delta, table, dry_run=True).collect()
    finally:
        root.chmod(0o755)
    assert (
        rows
        and sorted(p.relative_to(root).as_posix() for p in root.rglob("*")) == listing
    )
    assert not (root / OWNER_MARKER).exists()

    shutil.rmtree(root / "_gbx_owner")
    with pytest.raises(ZarrOwnershipError, match="no owner marker") as e:
        gbx_zarr_vacuum(spark_delta, table, dry_run=True)
    assert "dry run" in e.value.fix and not (root / OWNER_MARKER).exists()

    gbx_zarr_vacuum(spark_delta, table)  # a real run claims the root again
    assert (root / OWNER_MARKER).exists() and (root / "_gbx_owner").is_dir()


def test_vacuum_of_a_file_mode_managed_store_runs_delta_vacuum(
    spark_delta, drop, tmp_path, monkeypatch
):
    """The retention property is set (never below the store's retain), then a
    plain VACUUM runs, never a RETAIN clause, so retentionDurationCheck is never touched.
    GeoBrix does not write the files of a managed store."""
    monkeypatch.setattr(M, "file_column_type", lambda mode: "STRING")  # no FILE in OSS
    monkeypatch.setattr(FM, "file_supported", lambda spark: True)  # a FILE runtime
    table = _table("fm")
    drop(table)
    M.create_manifest(
        spark_delta,
        table,
        M.StoreProps("managed", str(tmp_path / "fm"), None, True, "managed", "7 days"),
    )
    spark_delta.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES "
        "('delta.deletedFileRetentionDuration' = 'interval 1 days')"
    )
    rows = gbx_zarr_vacuum(spark_delta, table).collect()
    props = M._tblprops(spark_delta, table)
    assert props["delta.deletedFileRetentionDuration"] == "interval 7 days"
    assert props[M.HORIZON_PROP]
    assert {r["reason"] for r in rows} <= {"delta"}

    with pytest.raises(ZarrUnsupported, match="managed"):
        gbx_zarr_optimize(spark_delta, table)


# --- history -----------------------------------------------------------------------------


def test_history_lists_versions_with_modes(spark_delta, drop, tmp_path, no_hooks):
    ds = _cube()
    wid = uuid.uuid4().hex
    table, _, v1 = _store(
        spark_delta, drop, tmp_path, ds.isel(time=slice(0, 24)), write_id=wid
    )
    gbx_zarr_write(ds.isel(time=slice(24, 48)), table, mode="append", spark=spark_delta)
    gbx_zarr_write(
        _fill_block(spark_delta, value=5.0), table, mode="update", spark=spark_delta
    )
    gbx_zarr_optimize(spark_delta, table)
    gbx_zarr_tag(spark_delta, table, "t")
    gbx_zarr_untag(spark_delta, table, "t")
    restored = gbx_zarr_restore(spark_delta, table, version_as_of=v1)

    frame = gbx_zarr_history(spark_delta, table)
    assert frame.columns == [
        "version",
        "timestamp",
        "user",
        "mode",
        "write_id",
        "variables",
        "region",
    ]
    rows = frame.collect()
    assert [r["mode"] for r in rows] == [
        "create",
        "append",
        "update",
        "optimize",
        "tag",
        "untag",
        "restore",
    ]
    versions = [r["version"] for r in rows]
    assert (
        versions == sorted(versions) and versions[0] == v1 and versions[-1] == restored
    )
    assert rows[0]["write_id"] == wid and rows[0]["timestamp"] is not None
    assert {"t2m", "u10"} <= set(rows[0]["variables"])
    assert rows[1]["region"]["time"] == [24, 48]  # the appended steps
    assert rows[2]["variables"] == ["t2m"] and rows[2]["region"]["time"] == [0, 12]


# --- restore -----------------------------------------------------------------------------


def test_restore_round_trip(spark_delta, drop, tmp_path, no_hooks):
    table, _, v1 = _store(spark_delta, drop, tmp_path)
    first = H.read_variable(spark_delta, table, "t2m")
    v2 = gbx_zarr_write(
        _fill_block(spark_delta, value=9.0), table, mode="update", spark=spark_delta
    )
    second = H.read_variable(spark_delta, table, "t2m")
    assert not np.array_equal(first, second)

    with pytest.raises(ValueError, match="version_as_of or timestamp_as_of"):
        gbx_zarr_restore(spark_delta, table)
    real, busy, pauses = M.commit, [0], []

    def flaky(
        spark, name, rows, **kw
    ):  # seven lost rounds: more than a bare retry loop
        if kw["meta"].get("mode") == "restore" and busy[0] < 7:
            busy[0] += 1
            raise M.ConcurrentCommit("another commit touched the same rows")
        return real(spark, name, rows, **kw)

    no_hooks.setattr(M, "commit", flaky)
    no_hooks.setattr(_write, "_pause", pauses.append)  # the writes' jittered wait
    back = gbx_zarr_restore(spark_delta, table, version_as_of=v1)
    no_hooks.setattr(M, "commit", real)
    assert back > v2 and len(pauses) == 7
    np.testing.assert_array_equal(H.read_variable(spark_delta, table, "t2m"), first)
    row = spark_delta.sql(
        f"SELECT key FROM {table} WHERE kind = 'commit' AND meta LIKE '%\"restore\"%'"
    ).first()
    assert _commit_meta(spark_delta, table, row["key"])["from"] == v1
    _compact(spark_delta, table)
    assert (
        gbx_zarr_restore(spark_delta, table, version_as_of=v1) == back
    )  # already there: the version its data is at, not the compaction's

    stamp = (
        spark_delta.sql(f"DESCRIBE HISTORY {table}")
        .where(f"version = {v2}")
        .first()["timestamp"]
    )
    gbx_zarr_restore(spark_delta, table, timestamp_as_of=stamp)  # forward again
    np.testing.assert_array_equal(H.read_variable(spark_delta, table, "t2m"), second)


@pytest.mark.parametrize("to", ["before", "after"])
def test_restore_across_a_tombstone(spark_delta, drop, tmp_path, no_hooks, to):
    """A chunk of fill over a live base shard is a tombstone. A restore to a version from
    before it brings the chunk back; one to a version after keeps it hidden."""
    store, table = _registered(spark_delta, drop, tmp_path)
    base = H.direct(store, "t2m")
    before = M.snapshot(spark_delta, table).version
    after = gbx_zarr_write(
        _fill_block(spark_delta, (0, 0, 0), WHOLE), table, mode="update"
    )
    if to == "before":
        gbx_zarr_restore(spark_delta, table, version_as_of=before)
        got = H.read_variable(spark_delta, table, "t2m")
        np.testing.assert_array_equal(got[0:12, 0:37, 0:72], base[0:12, 0:37, 0:72])
        assert [
            r for r in _live(spark_delta, table, "chunk") if r["file"] is None
        ] == []
    else:
        gbx_zarr_restore(spark_delta, table, version_as_of=before)
        gbx_zarr_restore(spark_delta, table, version_as_of=after)
        got = H.read_variable(spark_delta, table, "t2m")
        assert np.isnan(got[0:12, 0:37, 0:72]).all()
        (tomb,) = [r for r in _live(spark_delta, table, "chunk") if r["file"] is None]
        assert (tomb["length"], tomb["origin"]) == (0, "gbx")


@pytest.mark.parametrize("how", ["vacuumed", "files-gone"])
def test_restore_refuses_vacuumed_version(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch, how
):
    table, root, v1 = _store(spark_delta, drop, tmp_path)
    gbx_zarr_write(
        _blocks(spark_delta, ("t2m", (0, 0, 0), np.full((48, 10, 12), 2.0, "float32"))),
        table,
        mode="overwrite",
    )
    if how == "vacuumed":
        _at(monkeypatch, timedelta(days=30))
        gbx_zarr_vacuum(spark_delta, table)
    else:  # the files vanished behind GeoBrix's back
        for pack in (root / "data" / "t2m").rglob("*.zpack"):
            if pack.parent.name == _first_write(spark_delta, table, v1):
                pack.unlink()
    latest = _latest(spark_delta, table)
    with pytest.raises(ZarrVersionUnavailable) as e:
        gbx_zarr_restore(spark_delta, table, version_as_of=v1)
    assert "later version or" in e.value.fix and "tag" in e.value.fix
    assert _latest(spark_delta, table) == latest  # nothing was committed
    with pytest.raises(ZarrVersionUnavailable):  # a tag must not pin it either
        gbx_zarr_tag(spark_delta, table, "old", version_as_of=v1)
    assert spark_delta.sql(f"SELECT 1 FROM {table} WHERE tag = 'old'").first() is None
    np.testing.assert_array_equal(
        H.read_variable(spark_delta, table, "t2m"),
        np.full((48, 10, 12), 2.0, "float32"),
    )


@pytest.mark.parametrize(
    "code, fix",
    [
        (errno.EBUSY, "retry when the Volume is reachable"),  # the mount is down
        (errno.EACCES, "READ VOLUME"),  # no grant: retrying cannot help
    ],
)
def test_restore_does_not_call_files_vacuumed_when_it_cannot_reach_them(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch, code, fix
):
    """With the Volume mount down (EBUSY) a stat says nothing about whether a file exists:
    the refusal must say the files could not be checked, not that they were vacuumed. A
    refused read (EACCES) says to check the Volume grants, not to retry."""
    table, root, v1 = _store(spark_delta, drop, tmp_path)
    gbx_zarr_write(
        _blocks(spark_delta, ("t2m", (0, 0, 0), np.full((48, 10, 12), 2.0, "float32"))),
        table,
        mode="overwrite",
    )
    latest = _latest(spark_delta, table)
    real = os.stat

    def stat(path, *args, **kw):
        if str(path).startswith(str(root / "data")):
            raise OSError(code, os.strerror(code), str(path))
        return real(path, *args, **kw)

    monkeypatch.setattr(os, "stat", stat)
    with pytest.raises(ZarrAccessUnavailable) as e:
        gbx_zarr_restore(spark_delta, table, version_as_of=v1)
    monkeypatch.undo()
    assert "vacuumed" not in str(e.value) and "no longer exist" not in str(e.value)
    assert os.strerror(code) in e.value.message  # says why it could not look
    assert fix in e.value.fix and (code == errno.EACCES) == ("retry" not in e.value.fix)
    assert _latest(spark_delta, table) == latest  # nothing was committed


@pytest.mark.parametrize(
    "failure, raises, wording",
    [
        (
            OSError(errno.EBUSY, os.strerror(errno.EBUSY)),
            ZarrAccessUnavailable,
            "retry when the Volume is reachable",
        ),  # the mount is down: not a verdict on the files
        (
            NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR)),
            ZarrVersionUnavailable,
            "no longer exist",
        ),  # a removed parent directory: the files are gone
    ],
    ids=["unreachable", "not-a-directory"],
)
def test_tag_of_a_version_tells_unreachable_files_from_gone_ones(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch, failure, raises, wording
):
    """``gbx_zarr_tag(version_as_of=...)`` checks the version's files through the shared
    ``_require_exist``: a stat that fails with EBUSY is ``ZarrAccessUnavailable`` (never
    "vacuumed"), a ``NotADirectoryError`` (a removed parent) is a gone file, and neither
    writes a tag row."""
    table, root, v1 = _store(spark_delta, drop, tmp_path)
    gbx_zarr_write(
        _blocks(spark_delta, ("t2m", (0, 0, 0), np.full((48, 10, 12), 2.0, "float32"))),
        table,
        mode="overwrite",
    )
    latest = _latest(spark_delta, table)
    real = os.stat

    def stat(path, *args, **kw):
        if str(path).startswith(str(root / "data")):
            raise type(failure)(*failure.args, str(path))
        return real(path, *args, **kw)

    monkeypatch.setattr(os, "stat", stat)
    with pytest.raises(raises) as e:
        gbx_zarr_tag(spark_delta, table, "pinned", version_as_of=v1)
    monkeypatch.undo()
    assert wording in str(e.value)
    if raises is ZarrAccessUnavailable:
        assert "vacuumed" not in str(e.value) and "no longer exist" not in str(e.value)
    assert (
        spark_delta.sql(f"SELECT 1 FROM {table} WHERE tag = 'pinned'").first() is None
    )
    assert _latest(spark_delta, table) == latest  # nothing was committed


def test_restore_refuses_a_read_only_registration_and_a_base_that_moved(
    spark_delta, drop, tmp_path, no_hooks
):
    """A read-only registration is not restored. On a writable one, a version whose base
    objects changed since (a sync recorded it) is refused: restoring it would commit rows
    that read as drift."""
    ro = _table("ro")
    drop(ro)
    first = gbx_zarr_register(
        spark_delta, str(make_era5_like(tmp_path / "ro.zarr", zarr_format=3)), ro
    )
    with pytest.raises(ZarrReadOnly):
        gbx_zarr_restore(spark_delta, ro, version_as_of=first)

    store, table = _registered(spark_delta, drop, tmp_path, "mv")
    before = M.snapshot(spark_delta, table).version
    shard = store / "t2m" / "c" / "0" / "0" / "0"
    stat = os.stat(shard)  # the vendor rewrites it
    os.utime(shard, ns=(stat.st_atime_ns, stat.st_mtime_ns + 5_000_000_000))
    gbx_zarr_sync(spark_delta, table)
    latest = _latest(spark_delta, table)
    with pytest.raises(ZarrVersionUnavailable, match="changed since") as e:
        gbx_zarr_restore(spark_delta, table, version_as_of=before)
    assert "gbx_zarr_sync" in e.value.fix and _latest(spark_delta, table) == latest
    assert H.read_variable(spark_delta, table, "t2m").shape[0] == 48  # still reads


def test_restore_does_not_call_a_base_object_changed_when_it_cannot_reach_it(
    spark_delta, drop, tmp_path, no_hooks, monkeypatch
):
    """The same mount-down case for the base store of a registration: a stat that fails
    with EBUSY must not read as "changed since" (which sends the caller to a sync)."""
    store, table = _registered(spark_delta, drop, tmp_path, "mv")
    before = M.snapshot(spark_delta, table).version
    shard = store / "t2m" / "c" / "0" / "0" / "0"
    stat = os.stat(shard)
    os.utime(shard, ns=(stat.st_atime_ns, stat.st_mtime_ns + 5_000_000_000))
    gbx_zarr_sync(spark_delta, table)  # records the new identity: `before` is now stale
    latest = _latest(spark_delta, table)
    real = os.stat

    def down(path, *args, **kw):
        if str(path).startswith(str(store)):
            raise OSError(errno.EBUSY, os.strerror(errno.EBUSY), str(path))
        return real(path, *args, **kw)

    monkeypatch.setattr(os, "stat", down)
    with pytest.raises(ZarrAccessUnavailable) as e:
        gbx_zarr_restore(spark_delta, table, version_as_of=before)
    monkeypatch.undo()
    assert "changed since" not in str(e.value) and os.strerror(errno.EBUSY) in str(
        e.value
    )
    assert "Fix: retry when the Volume is reachable" in str(e.value)
    assert _latest(spark_delta, table) == latest  # nothing was committed
    with pytest.raises(
        ZarrVersionUnavailable, match="changed since"
    ):  # reachable again
        gbx_zarr_restore(spark_delta, table, version_as_of=before)


def _first_write(spark, table, version):
    return spark.sql(
        f"SELECT key FROM {table} WHERE kind = 'commit' AND "
        f"_metadata.row_commit_version = {version}"
    ).first()["key"]
