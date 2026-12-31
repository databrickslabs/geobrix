"""tiles/_series.py: the series root is derived from complete steps; retain, STAC, concurrency (no Spark)."""

import datetime as dt
import json
import os
import shutil
import time

import pytest
from pmtiles.tile import Compression, TileType, zxy_to_tileid

from databricks.labs.gbx.ds.tiles._header import build_header_info
from databricks.labs.gbx.ds.tiles.backend import PMTilesBackend
from databricks.labs.gbx.ds.tiles.grid import SlippyGrid
from databricks.labs.gbx.tiles import _series as S
from databricks.labs.gbx.tiles import _time as T
from databricks.labs.gbx.tiles.errors import TileTableError

UTC = dt.timezone.utc
PNG = b"\x89PNG\r\n\x1a\n" + bytes(16)
H = [dt.datetime(2026, 6, 1, tzinfo=UTC) + dt.timedelta(hours=h) for h in range(10)]
BASE = {"name": "pressure", "attribution": "ERA5"}


def settings(**kw):
    return S.Settings(layout="pmtiles", kind="utc", unit="hour", **kw)


def archive(root, value, s, tiles=((0, 0, 0),)):
    tok = S.step_token(value, s)
    meta = {"gbx:time": {"value": T.iso(value), "token": tok, "period": "PT1H"}}
    info = build_header_info(
        list(tiles), SlippyGrid(), TileType.PNG, Compression.NONE, meta
    )
    path = S.step_path(str(root), s, tok)
    PMTilesBackend().assemble(
        lambda: iter(sorted((zxy_to_tileid(*t), PNG) for t in tiles)), info, path
    )
    return tok, S.pmtiles_step(path)


def folder(root, value, s):
    tok = S.step_token(value, s)
    d = os.path.join(root, tok)
    os.makedirs(os.path.join(d, "0", "0"))
    open(os.path.join(d, "0", "0", "0.png"), "wb").write(PNG)
    marker = {"writer": "xyz_gbx", "scheme": "xyz", "status": "complete", "tile_type": "png", "minzoom": 0,
              "maxzoom": 0, "tiles": 1, "bounds": [-180, -85.05, 180, 85.05],
              "gbx:time": {"value": T.iso(value), "token": tok, "period": "PT1H"}}  # fmt: skip
    json.dump(marker, open(os.path.join(d, ".gbx-xyz.json"), "w"))
    return tok, S.folder_step(d)


def publish(root, s, touched, **kw):
    return S.publish(str(root), s, base=BASE, touched=touched, **kw)


def test_root_lists_complete_steps_only(tmp_path):
    s = settings()
    touched = dict(archive(tmp_path, v, s) for v in H[:3])
    short = S.step_path(str(tmp_path), s, S.step_token(H[3], s))
    archive(tmp_path, H[3], s)
    with open(short, "r+b") as f:  # a killed write: the archive is cut short
        f.truncate(os.path.getsize(short) - 4)
    open(S.partial_path(str(tmp_path), S.step_token(H[4], s)), "wb").write(b"partial")
    doc, dropped = publish(tmp_path, s, touched)
    assert (
        doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z", "20260601T02Z"]
        and dropped == []
    )
    assert json.load(open(tmp_path / "series.json")) == doc


def test_root_document(tmp_path):
    s = settings()
    touched = dict(archive(tmp_path, v, s, tiles=((0, 0, 0), (1, 1, 0))) for v in H[:3])
    doc, _ = publish(tmp_path, s, touched)
    assert (
        doc["tilejson"] == "3.0.0"
        and doc["pmtiles"] == "{time}.pmtiles"
        and "tiles" not in doc
    )
    assert (doc["name"], doc["minzoom"], doc["maxzoom"]) == ("pressure", 0, 1)
    assert doc["time"] == {
        "values": [T.iso(v) for v in H[:3]],
        "tokens": ["20260601T00Z", "20260601T01Z", "20260601T02Z"],
        "default": "20260601T02Z",
        "period": "PT1H",
        "unit": "hour",
        "zone": "UTC",
    }
    assert len(doc["bounds"]) == 4


def test_folder_root_has_a_time_template(tmp_path):
    s = S.Settings(layout="folder", kind="utc", unit="hour", ext="png", period="PT1H")
    touched = dict(folder(str(tmp_path), v, s) for v in H[:2])
    doc, _ = publish(tmp_path, s, touched)
    assert doc["tiles"] == ["{time}/{z}/{x}/{y}.png"] and doc["scheme"] == "xyz"
    assert (
        json.load(open(tmp_path / "tilejson.json"))["time"]["default"] == "20260601T01Z"
    )


def test_publish_refuses_other_zone(tmp_path):
    s = settings()
    publish(tmp_path, s, dict([archive(tmp_path, H[0], s)]))
    before = (tmp_path / "series.json").read_text()
    with pytest.raises(TileTableError, match="zone.*Fix:"):
        S.settings_for(str(tmp_path), "pmtiles", [dt.datetime(2026, 6, 1, 3)])
    assert (tmp_path / "series.json").read_text() == before


def test_settings_mismatch_refused(tmp_path):
    s = settings(time_format="%Y%m%d%H")
    publish(tmp_path, s, dict([archive(tmp_path, H[0], s)]))
    with pytest.raises(TileTableError, match="timeFormat.*Fix:"):
        S.settings_for(str(tmp_path), "pmtiles", [H[1]], time_format="%Y%m%dT%H")
    with pytest.raises(TileTableError, match="layout.*Fix:"):
        S.settings_for(str(tmp_path), "folder", [H[1]], time_format="%Y%m%d%H")


def test_a_new_root_from_one_value_needs_a_period(tmp_path):
    with pytest.raises(TileTableError, match="period.*Fix:.*pass period"):
        S.settings_for(str(tmp_path / "new"), "pmtiles", [H[0]])
    s = S.settings_for(str(tmp_path / "new"), "pmtiles", [H[0]], period="PT1H")
    assert (s.unit, s.period) == ("hour", "PT1H")


def test_read_marker(tmp_path):
    assert S.read_marker(str(tmp_path)) is None
    (tmp_path / S.MARKER).write_text("{not json")
    with pytest.raises(TileTableError, match="marker.*Fix:"):
        S.read_marker(str(tmp_path))
    s = settings()
    (tmp_path / S.MARKER).unlink()
    publish(tmp_path, s, dict([archive(tmp_path, H[0], s)]))
    assert S.read_marker(str(tmp_path))["unit"] == "hour"


def test_settings_for_a_new_root_takes_the_unit_once(tmp_path):
    s = S.settings_for(str(tmp_path / "new"), "pmtiles", H[:3])
    assert (s.unit, s.kind, s.zone, s.period) == ("hour", "utc", "UTC", None)
    with pytest.raises(TileTableError, match=r"date_trunc\('HOUR'"):
        S.step_token(H[0] + dt.timedelta(minutes=30), s)


def test_retain_drops_oldest_and_deletes_after_the_root(tmp_path):
    s = settings()
    touched = dict(archive(tmp_path, v, s) for v in H[:5])
    doc, dropped = publish(tmp_path, s, touched, retain=2)
    assert doc["time"]["tokens"] == ["20260601T03Z", "20260601T04Z"]
    assert dropped == ["20260601T00Z", "20260601T01Z", "20260601T02Z"]
    assert sorted(p.name for p in tmp_path.glob("*.pmtiles")) == [
        "20260601T03Z.pmtiles",
        "20260601T04Z.pmtiles",
    ]


def test_killed_retain_never_resurrects(tmp_path, monkeypatch):
    s = settings()
    touched = dict(archive(tmp_path, v, s) for v in H[:5])

    def killed(*a, **k):
        raise KeyboardInterrupt("killed after the root was written")

    monkeypatch.setattr(S, "_delete_steps", killed)
    with pytest.raises(KeyboardInterrupt):
        publish(tmp_path, s, touched, retain=2)
    assert json.load(open(tmp_path / "series.json"))["time"]["tokens"] == [
        "20260601T03Z",
        "20260601T04Z",
    ]
    monkeypatch.undo()
    doc, dropped = publish(
        tmp_path, s, dict([archive(tmp_path, H[5], s)])
    )  # no retain given: the recorded one holds
    assert doc["time"]["tokens"] == ["20260601T04Z", "20260601T05Z"]
    assert (
        "20260601T00Z" in dropped and not (tmp_path / "20260601T00Z.pmtiles").exists()
    )


def test_retain_all_clears_the_window(tmp_path):
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:3]), retain=1)
    doc, _ = publish(
        tmp_path, s, dict(archive(tmp_path, v, s) for v in H[3:5]), retain="all"
    )
    assert doc["time"]["tokens"] == [
        "20260601T02Z",
        "20260601T03Z",
        "20260601T04Z",
    ]  # 0 and 1 went under the old window
    assert json.load(open(tmp_path / S.MARKER))["retain"] is None


def test_rebuild_opens_only_new_steps(tmp_path, monkeypatch):
    s = settings()
    many = [
        dt.datetime(2026, 1, 1, tzinfo=UTC) + dt.timedelta(hours=h) for h in range(60)
    ]
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in many))
    new = dt.datetime(2026, 1, 3, 12, tzinfo=UTC)
    touched = dict([archive(tmp_path, new, s)])
    opened = []
    real = S.pmtiles_step
    monkeypatch.setattr(S, "pmtiles_step", lambda p: opened.append(p) or real(p))
    doc, _ = publish(tmp_path, s, touched)
    assert (
        len(doc["time"]["tokens"]) == 61 and opened == []
    )  # the new step came in through `touched`


def test_concurrent_publish_loses_no_step(tmp_path, monkeypatch):
    s = settings()
    publish(tmp_path, s, dict([archive(tmp_path, H[0], s)]))
    a = dict([archive(tmp_path, H[1], s)])
    real = S.list_steps
    state = {"armed": True}

    def interleaved(*args, **kw):
        # B completes its step and publishes in full while A lists the root: A's record check then sees a change
        if state["armed"]:
            state["armed"] = False
            S.publish(
                str(tmp_path), s, base=BASE, touched=dict([archive(tmp_path, H[2], s)])
            )
        return real(*args, **kw)

    monkeypatch.setattr(S, "list_steps", interleaved)
    publish(tmp_path, s, a)
    assert json.load(open(tmp_path / "series.json"))["time"]["tokens"] == [
        "20260601T00Z", "20260601T01Z", "20260601T02Z",
    ]  # fmt: skip


def test_root_written_in_place_when_replace_fails(tmp_path, monkeypatch):
    s = settings()

    def no_rename(*a, **k):
        raise OSError("rename is not supported")

    touched = dict(
        [archive(tmp_path, H[0], s)]
    )  # before the patch: the archive itself is written normally
    monkeypatch.setattr(S.os, "replace", no_rename)
    doc, _ = publish(tmp_path, s, touched)
    assert json.load(open(tmp_path / "series.json")) == doc
    assert not [p for p in os.listdir(tmp_path) if ".tmp-" in p]


def test_stac_collection_and_items(tmp_path):
    s = settings()
    doc, _ = publish(
        tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:3]), catalog="stac"
    )
    col = json.load(open(tmp_path / "collection.json"))
    items = json.load(open(tmp_path / "items.json"))
    assert col["type"] == "Collection" and col["stac_version"] == "1.0.0"
    assert col["extent"]["temporal"]["interval"] == [
        ["2026-06-01T00:00:00Z", "2026-06-01T02:00:00Z"]
    ]
    assert items["type"] == "FeatureCollection" and len(items["features"]) == 3
    first = items["features"][0]
    assert (
        first["properties"]["datetime"] == "2026-06-01T00:00:00Z"
        and first["id"] == "20260601T00Z"
    )
    assert first["assets"]["tiles"]["href"] == "20260601T00Z.pmtiles"


def test_stac_refused_for_a_local_series(tmp_path):
    s = S.Settings(layout="pmtiles", kind="local", unit="hour")
    v = dt.datetime(2026, 6, 1, 0)
    tok = S.step_token(v, s)
    meta = {"gbx:time": {"value": T.iso(v), "token": tok, "period": None}}
    info = build_header_info(
        [(0, 0, 0)], SlippyGrid(), TileType.PNG, Compression.NONE, meta
    )
    PMTilesBackend().assemble(
        lambda: iter([(0, PNG)]), info, S.step_path(str(tmp_path), s, tok)
    )
    with pytest.raises(TileTableError, match="STAC.*Fix:"):
        publish(
            tmp_path,
            s,
            {tok: S.pmtiles_step(S.step_path(str(tmp_path), s, tok))},
            catalog="stac",
        )


def test_clear_root_refuses_a_foreign_folder(tmp_path):
    (tmp_path / "mine.txt").write_text("not a series")
    with pytest.raises(TileTableError, match="Fix:"):
        S.clear_root(str(tmp_path))
    assert (tmp_path / "mine.txt").exists()


def test_settle_loop_exhaustion_raises_and_keeps_every_step(tmp_path, monkeypatch):
    s = settings()
    touched = dict([archive(tmp_path, H[0], s)])
    real = S.list_steps
    later = iter(
        dt.datetime(2026, 7, 1, tzinfo=UTC) + dt.timedelta(hours=h) for h in range(100)
    )

    def busy(
        root, st, cache, check=None, guards=None, *rest
    ):  # another writer completes a step between every two listings
        out = real(root, st, cache, check, guards, *rest)
        archive(tmp_path, next(later), s)
        return out

    monkeypatch.setattr(S, "list_steps", busy)
    with pytest.raises(TileTableError, match="Fix: rerun the write"):
        publish(tmp_path, s, touched, attempts=3)
    monkeypatch.undo()
    assert len(list(tmp_path.glob("*.pmtiles"))) == 1 + 6  # nothing was deleted
    doc, _ = publish(tmp_path, s, {})  # the rerun lists every step
    assert len(doc["time"]["tokens"]) == 7


@pytest.mark.parametrize("rename_works", [True, False])
def test_killed_folder_delete_never_resurrects(tmp_path, monkeypatch, rename_works):
    s = S.Settings(layout="folder", kind="utc", unit="hour", ext="png", period="PT1H")
    publish(tmp_path, s, dict(folder(str(tmp_path), v, s) for v in H[:3]))
    if not rename_works:

        def no_rename(*a, **k):
            raise OSError("rename is not supported")

        monkeypatch.setattr(S.os, "rename", no_rename)
    real_rmtree = shutil.rmtree
    seen = {}

    def killed(path, *a, **k):
        seen["marker"] = os.path.exists(os.path.join(path, ".gbx-xyz.json"))
        seen["path"] = str(path)
        real_rmtree(os.path.join(path, "0"))  # half the folder is gone, then the kill
        raise KeyboardInterrupt("killed during the delete")

    monkeypatch.setattr(S.shutil, "rmtree", killed)
    with pytest.raises(KeyboardInterrupt):
        publish(tmp_path, s, {}, retain=1)
    monkeypatch.undo()
    first = str(tmp_path / "20260601T00Z")
    if rename_works:  # the step name is already gone: only a dot name remains
        assert seen["path"].endswith(".20260601T00Z.deleting") and not os.path.exists(
            first
        )
    else:  # no rename: the marker went before the tree
        assert seen["path"] == first and seen["marker"] is False
    doc, _ = publish(
        tmp_path, s, {}, retain="all"
    )  # a wider window must not bring the broken step back
    assert doc["time"]["tokens"] == ["20260601T01Z", "20260601T02Z"]
    assert not [n for n in os.listdir(tmp_path) if n.endswith(".deleting")]


def test_a_replaced_step_that_is_cut_short_is_not_named(tmp_path):
    """The real path: a writer names its own step, and an earlier killed replace is on the disk with its guard."""
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:3]))
    short = S.step_path(str(tmp_path), s, "20260601T01Z")
    guard = S.begin_replace(
        str(tmp_path), "20260601T01Z", "dead"
    )  # the writer that was killed
    with open(
        short, "r+b"
    ) as f:  # a killed copy-emulated replace of a step the root names
        f.truncate(os.path.getsize(short) - 4)
    new = dict([archive(tmp_path, H[3], s)])  # a later append names another step
    doc, _ = publish(tmp_path, s, new)
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T02Z", "20260601T03Z"]
    assert os.path.exists(guard)  # fresh and not this write's: it may be a live replace
    old = time.time() - 2 * 3600
    os.utime(
        guard, (old, old)
    )  # its writer is gone once it is older than the stale age
    publish(tmp_path, s, dict([archive(tmp_path, H[4], s)]))
    assert not [n for n in os.listdir(tmp_path) if n.endswith(".replacing")]


def test_a_publish_removes_the_guards_of_its_own_write_and_no_others(tmp_path):
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:3]))
    mine = S.begin_replace(str(tmp_path), "20260601T00Z", "mine")
    live = S.begin_replace(str(tmp_path), "20260601T01Z", "theirs")
    publish(tmp_path, s, dict([archive(tmp_path, H[3], s)]), write_id="mine")
    assert not os.path.exists(mine)
    assert os.path.exists(live)


def test_a_cut_short_step_is_not_named_when_no_step_is_touched_either(tmp_path):
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:3]))
    short = S.step_path(str(tmp_path), s, "20260601T01Z")
    with open(
        short, "r+b"
    ) as f:  # no guard: a call that names no step checks every step
        f.truncate(os.path.getsize(short) - 4)
    doc, _ = publish(tmp_path, s, {})
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T02Z"]


def test_a_replace_killed_after_its_copy_updates_the_step_on_the_next_append(
    tmp_path,
):
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:3]))
    S.begin_replace(str(tmp_path), "20260601T01Z", "dead")  # still fresh: re-checked
    archive(
        tmp_path, H[1], s, tiles=((0, 0, 0), (1, 0, 0))
    )  # complete, deeper, never published
    doc, _ = publish(tmp_path, s, dict([archive(tmp_path, H[3], s)]))
    recorded = json.load(open(tmp_path / S.MARKER))["steps"]["20260601T01Z"]
    assert recorded["bounds"] == [
        -180.0,
        0.0,
        0.0,
        85.0511288,
    ]  # the new archive's, not the old one's
    assert len(doc["time"]["tokens"]) == 4


def test_a_replace_that_finished_leaves_no_guard(tmp_path):
    s = settings()
    publish(tmp_path, s, dict([archive(tmp_path, H[0], s)]))
    guard = S.begin_replace(str(tmp_path), "20260601T00Z", "w1")
    assert guard and os.path.exists(guard) and os.path.basename(guard).startswith(".")
    S.end_replace(guard)
    assert not os.path.exists(guard)
    assert (
        S.begin_replace(str(tmp_path), "20260601T09Z", "w1") is None
    )  # a new step has nothing to protect


def test_a_retain_set_meanwhile_is_not_overwritten(tmp_path, monkeypatch):
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    a = dict([archive(tmp_path, H[5], s)])
    real = S.list_steps
    state = {"armed": True}

    def interleaved(*args, **kw):
        if state["armed"]:
            state["armed"] = False
            S.publish(
                str(tmp_path), s, base=BASE, touched={}, retain=2
            )  # B sets the window
        return real(*args, **kw)

    monkeypatch.setattr(S, "list_steps", interleaved)
    doc, _ = publish(tmp_path, s, a)  # A names no window: it keeps B's
    assert doc["time"]["tokens"] == ["20260601T04Z", "20260601T05Z"]
    assert json.load(open(tmp_path / S.MARKER))["retain"] == 2
    assert (
        json.load(open(tmp_path / "series.json"))["time"]["tokens"]
        == doc["time"]["tokens"]
    )


def test_stac_is_written_once_after_the_root_settles(tmp_path, monkeypatch):
    s = settings()
    publish(tmp_path, s, dict([archive(tmp_path, H[0], s)]), catalog="stac")
    a = dict([archive(tmp_path, H[1], s)])
    real = S.step_names
    state = {"armed": True}
    calls = []

    def interleaved(names, st):
        if state["armed"]:  # after A wrote its record, before its settle check
            state["armed"] = False
            S.publish(
                str(tmp_path), s, base=BASE, touched=dict([archive(tmp_path, H[2], s)])
            )
        return real(names, st)

    real_stac = S._write_stac
    monkeypatch.setattr(S, "step_names", interleaved)
    monkeypatch.setattr(S, "_write_stac", lambda *x: calls.append(1) or real_stac(*x))
    publish(tmp_path, s, a, catalog="stac")  # two rounds: the second sees B's step
    assert len(calls) == 1
    assert len(json.load(open(tmp_path / "items.json"))["features"]) == 3


def test_stac_with_no_steps_left_removes_the_stale_catalog(tmp_path):
    s = settings()
    publish(tmp_path, s, dict([archive(tmp_path, H[0], s)]), catalog="stac")
    os.remove(S.step_path(str(tmp_path), s, "20260601T00Z"))
    doc, _ = publish(tmp_path, s, {}, catalog="stac")
    assert doc["time"]["tokens"] == []
    assert (
        not (tmp_path / "items.json").exists()
        and not (tmp_path / "collection.json").exists()
    )


def test_a_date_does_not_join_a_local_series(tmp_path):
    s = S.Settings(layout="pmtiles", kind="local", unit="hour", period="PT1H")
    publish(tmp_path, s, dict([archive(tmp_path, dt.datetime(2026, 6, 1, 0), s)]))
    with pytest.raises(TileTableError, match="zone.*Fix:"):
        S.settings_for(str(tmp_path), "pmtiles", [dt.date(2026, 6, 1)])


def test_a_folder_step_still_writing_is_not_listed(tmp_path):
    s = S.Settings(layout="folder", kind="utc", unit="hour", ext="png", period="PT1H")
    touched = dict(folder(str(tmp_path), v, s) for v in H[:2])
    tok, _ = folder(str(tmp_path), H[2], s)
    marker = tmp_path / tok / ".gbx-xyz.json"
    doc = json.load(open(marker))
    doc["status"] = "writing"
    json.dump(doc, open(marker, "w"))
    assert S.folder_step(str(tmp_path / tok)) is None
    out, _ = publish(tmp_path, s, touched)
    assert out["time"]["tokens"] == ["20260601T00Z", "20260601T01Z"]


def test_a_copy_under_another_name_is_not_a_step(tmp_path):
    s = settings()
    touched = dict(archive(tmp_path, v, s) for v in H[:2])
    shutil.copy(
        tmp_path / "20260601T00Z.pmtiles", tmp_path / "stray.pmtiles"
    )  # same value, other name
    doc, dropped = publish(tmp_path, s, touched)
    assert doc["time"]["tokens"] == ["20260601T00Z", "20260601T01Z"] and dropped == []
    cold, _ = publish(
        tmp_path, s, {}
    )  # and a listing that opens every file says the same
    assert cold["time"]["tokens"] == doc["time"]["tokens"]


def test_read_marker_retries_a_half_written_marker(tmp_path, monkeypatch):
    (tmp_path / S.MARKER).write_text("{}")
    answers = iter([None, None, {"retain": 1}])
    monkeypatch.setattr(S, "_read_json", lambda p: next(answers))
    monkeypatch.setattr(S.time, "sleep", lambda t: None)
    assert S.read_marker(str(tmp_path)) == {"retain": 1}


def test_an_append_costs_the_same_however_many_steps_are_on_disk(tmp_path, monkeypatch):
    """One more step: one listing of the names, one stat for the step it wrote, no archive opened.

    On a Volume every stat is a round trip, so the append used to cost two per step on disk (14 s at 145 steps, 57 s at 745).
    """

    def append_cost(root, n):
        s = settings(period="PT1H")
        root.mkdir()
        publish(
            root,
            s,
            dict(archive(root, H[0] + dt.timedelta(hours=h), s) for h in range(n)),
        )
        new = dict([archive(root, H[0] + dt.timedelta(hours=n), s)])
        calls = {"stat": 0, "open": 0, "scan": 0}
        real_scandir, real_step = S.os.scandir, S.pmtiles_step

        class Entry:
            def __init__(self, e):
                self._e = e
                self.name, self.path = e.name, e.path

            def stat(self):
                calls["stat"] += 1
                return self._e.stat()

            def is_dir(self):
                return self._e.is_dir()

        def scandir(p):
            calls["scan"] += 1
            return [Entry(e) for e in real_scandir(p)]

        def opened(path):
            calls["open"] += 1
            return real_step(path)

        monkeypatch.setattr(S.os, "scandir", scandir)
        monkeypatch.setattr(S, "pmtiles_step", opened)
        doc, _ = publish(root, s, new)
        monkeypatch.undo()
        assert len(doc["time"]["tokens"]) == n + 1
        return calls

    small = append_cost(tmp_path / "a", 5)
    large = append_cost(tmp_path / "b", 60)
    assert small == large
    assert large["stat"] == 1 and large["open"] == 0


def test_a_call_that_names_no_step_checks_every_step(tmp_path, monkeypatch):
    s = settings(period="PT1H")
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:6]))
    stats = []
    real = S.os.scandir

    class Entry:
        def __init__(self, e):
            self._e, self.name, self.path = e, e.name, e.path

        def stat(self):
            stats.append(self.name)
            return self._e.stat()

        def is_dir(self):
            return self._e.is_dir()

    monkeypatch.setattr(S.os, "scandir", lambda p: [Entry(e) for e in real(p)])
    publish(tmp_path, s, {})
    assert len(stats) == 6


def test_a_replace_in_flight_adds_one_stat_for_its_step_only(tmp_path, monkeypatch):
    s = settings(period="PT1H")
    publish(
        tmp_path,
        s,
        dict(archive(tmp_path, H[0] + dt.timedelta(hours=h), s) for h in range(40)),
    )
    S.begin_replace(str(tmp_path), "20260601T05Z", "dead")
    new = dict([archive(tmp_path, H[0] + dt.timedelta(hours=40), s)])
    stats = []
    real = S.os.scandir

    class Entry:
        def __init__(self, e):
            self._e, self.name, self.path = e, e.name, e.path

        def stat(self):
            stats.append(self.name)
            return self._e.stat()

        def is_dir(self):
            return self._e.is_dir()

    monkeypatch.setattr(S.os, "scandir", lambda p: [Entry(e) for e in real(p)])
    publish(tmp_path, s, new)
    assert sorted(stats) == ["20260601T05Z.pmtiles", "20260602T16Z.pmtiles"]


def test_pmap_keeps_item_order_and_runs_steps_at_once():
    import threading

    from databricks.labs.gbx.tiles import _series as S

    gate = threading.Barrier(4, timeout=5)  # four steps must be in flight together

    def work(i):
        gate.wait()
        return i * 2

    assert S.pmap(work, range(4), workers=4) == [0, 2, 4, 6]


def test_pmap_one_worker_is_a_plain_loop_and_empty_is_empty():
    from databricks.labs.gbx.tiles import _series as S

    assert S.pmap(lambda i: i + 1, [1, 2], workers=1) == [2, 3]
    assert S.pmap(lambda i: i, []) == []


def test_pmap_failure_stops_unstarted_steps_and_raises_the_first_in_order():
    from databricks.labs.gbx.tiles import _series as S

    started = []

    def work(i):
        started.append(i)
        if i == 2:
            raise ValueError(f"step {i}")
        return i

    with pytest.raises(ValueError, match="step 2"):
        S.pmap(work, range(100), workers=2)
    assert len(started) < 100  # the steps behind the failure never started


def test_step_workers_env_override(monkeypatch):
    from databricks.labs.gbx.tiles import _series as S

    monkeypatch.setenv("GBX_SERIES_WORKERS", "1")
    assert S.step_workers(50) == 1
    monkeypatch.setenv("GBX_SERIES_WORKERS", "7")
    assert S.step_workers(50) == 7
    assert S.step_workers(3) == 3  # never more threads than steps
    monkeypatch.delenv("GBX_SERIES_WORKERS")
    assert 1 <= S.step_workers(1000) <= 16


def test_a_step_another_write_replaced_meanwhile_keeps_its_new_entry(
    tmp_path, monkeypatch
):
    """B replaces step 00 (other tiles, a deeper zoom) and publishes while A lists: A's root carries B's entry for 00, not
    the one A read before."""
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:2]))
    a = dict([archive(tmp_path, H[2], s)])
    real = S.list_steps
    state = {"armed": True}

    def interleaved(*args, **kw):
        if state["armed"]:
            state["armed"] = False
            os.remove(S.step_path(str(tmp_path), s, "20260601T00Z"))
            new = archive(tmp_path, H[0], s, tiles=((1, 1, 0),))
            S.publish(str(tmp_path), s, base=BASE, touched=dict([new]))
        return real(*args, **kw)

    monkeypatch.setattr(S, "list_steps", interleaved)
    doc, _ = publish(tmp_path, s, a)
    assert doc["maxzoom"] == 1
    assert json.load(open(tmp_path / "series.json"))["maxzoom"] == 1


def test_the_sweep_after_a_publish_stats_no_step(tmp_path, monkeypatch):
    """A stat is a round trip on a Volume (about 11 ms): the sweep looks only at the dot files it may remove."""
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H))
    seen = []
    real = S.os.path.getmtime

    def spy(p):
        if not os.path.basename(p).startswith(".") and S._LOG not in p:
            seen.append(p)  # a step (the record's one version file is no step)
        return real(p)

    monkeypatch.setattr(S.os.path, "getmtime", spy)
    S._clean_orphans(str(tmp_path), s, {}, sorted(os.listdir(tmp_path)))
    assert seen == []


def test_two_writes_with_different_windows_agree_instead_of_taking_turns(tmp_path):
    """Two publishes name different windows and both read the record before either wrote. They run in turns, as two
    machines that keep finding each other's version do: from the second turn on, both apply the same window.
    """
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    root = str(tmp_path)
    x = S._Publish(root, s, BASE, {}, 2, 8, "aaaaaaaaaaaa")
    y = S._Publish(root, s, BASE, {}, 3, 8, "bbbbbbbbbbbb")
    windows = []
    for _ in range(3):
        for p in (x, y):
            p.rounds()
            windows.append(S._record(root).retain)
    assert len(set(windows[1:])) == 1, windows
    assert x.window == y.window == windows[-1]


def test_an_entry_whose_value_changes_is_checked_again(tmp_path):
    """A publish checked step 00 against its value. A hand edit then gives 00 the value of 05:00: the next read drops it."""
    s = settings()
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:2]))
    root = str(tmp_path)
    p = S._Publish(root, s, BASE, {}, None, 8, None)
    assert "20260601T00Z" in p.rec.steps
    log = os.path.join(root, S._LOG)
    (name,) = os.listdir(log)
    doc = json.load(open(os.path.join(log, name)))
    doc["steps"]["20260601T00Z"]["value"] = "2026-06-01T05:00:00Z"
    json.dump(doc, open(os.path.join(log, name), "w"))
    assert "20260601T00Z" not in p._read().steps


def test_a_phantom_outside_the_window_leaves_the_record_at_once(tmp_path):
    """The record names a step 00 whose file is gone, older than the window of three. A step kept unseen holds no slot
    of the window (a real step is never deleted for it), but one the window would drop is not kept: the record names
    only the three newest real steps, and no step is lost for it."""
    s = settings()
    root = str(tmp_path)
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    os.remove(S.step_path(root, s, S.step_token(H[0], s)))
    publish(tmp_path, s, {}, retain=3, write_id="a" * 12)
    kept = [S.step_token(v, s) for v in H[2:5]]
    assert sorted(S.recorded_steps(root)) == kept
    assert json.load(open(tmp_path / "series.json"))["time"]["tokens"] == kept


def test_a_phantom_inside_the_window_stays_without_taking_a_slot(tmp_path):
    """The same series, the phantom is the middle step: it is inside the window, so it stays for a while, and the
    real steps keep their three places."""
    s = settings()
    root = str(tmp_path)
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    os.remove(S.step_path(root, s, S.step_token(H[3], s)))
    publish(tmp_path, s, {}, retain=3, write_id="a" * 12)
    toks = {v: S.step_token(v, s) for v in H[:5]}
    assert toks[H[3]] in S.recorded_steps(root)
    on_disk = sorted(n[:-8] for n in os.listdir(root) if n.endswith(".pmtiles"))
    assert on_disk == [toks[H[1]], toks[H[2]], toks[H[4]]]


def _carry_of(tmp_path, *, deleted=False, gone=False, on_disk=True):
    """``(token, steps)`` after ``_carry`` met a recorded step the listing did not show."""
    s = settings()
    root = str(tmp_path)
    tok, entry = archive(tmp_path, H[0], s)
    if not on_disk:
        os.remove(S.step_path(root, s, tok))
    rec = S._Record({tok: entry}, [], [], set(), deleted={tok} if deleted else set())
    steps: dict = {}
    S._carry(
        root,
        s,
        rec,
        steps,
        {tok: entry},
        set(),
        set(),
        frozenset(),
        True,
        {tok} if gone else set(),
    )
    return tok, steps


def test_a_file_on_disk_is_not_dropped_by_another_heads_deleted_list(tmp_path):
    """A listing that misses a file the disk has, and a head not yet merged that names the step in its ``deleted``
    (the step was written again since): the file is there, so the record keeps it."""
    tok, steps = _carry_of(tmp_path, deleted=True)
    assert tok in steps and "unseen" not in steps[tok]


def test_a_deleted_step_with_no_file_is_not_kept(tmp_path):
    tok, steps = _carry_of(tmp_path, deleted=True, on_disk=False)
    assert tok not in steps


def test_a_step_this_publish_deleted_is_not_carried_back(tmp_path):
    tok, steps = _carry_of(tmp_path, gone=True)
    assert tok not in steps


def test_a_write_that_loses_its_window_to_another_says_so(tmp_path, caplog):
    """Two publishes name windows at the same time (neither read the other's version). The one that ranks higher wins
    on both, and the write that loses is told, in a warning that names both windows and the one that applied.
    """
    import logging

    s = settings()
    root = str(tmp_path)
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    x = S._Publish(root, s, BASE, {}, 2, 8, "aaaaaaaaaaaa")
    y = S._Publish(root, s, BASE, {}, 3, 8, "bbbbbbbbbbbb")
    y.by = "z" * 32  # y ranks higher
    with caplog.at_level(logging.WARNING, logger=S._log.name):
        for _ in range(3):
            for p in (x, y):
                p.rounds()
    told = [r.getMessage() for r in caplog.records if "window" in r.getMessage()]
    assert len(told) == 1, told  # once, and only the write that lost
    assert (
        "retain=2" in told[0]
        and "retain=3" in told[0]
        and "retain=3 applies" in told[0]
    )
    assert root in told[0]


def test_a_window_that_wins_or_matches_says_nothing(tmp_path, caplog):
    import logging

    s = settings()
    root = str(tmp_path)
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    x = S._Publish(root, s, BASE, {}, 3, 8, "aaaaaaaaaaaa")
    y = S._Publish(
        root, s, BASE, {}, 3, 8, "bbbbbbbbbbbb"
    )  # the same window: nothing to tell
    with caplog.at_level(logging.WARNING, logger=S._log.name):
        for _ in range(3):
            for p in (x, y):
                p.rounds()
    assert not [r for r in caplog.records if "window" in r.getMessage()]


def test_deleting_a_pmtiles_step_is_one_call_per_file(tmp_path, monkeypatch):
    """A call on a Volume is a round trip: a step goes with one remove (it never follows a link), and one already gone
    is no error."""
    s = settings()
    root = str(tmp_path)
    toks = [archive(tmp_path, v, s)[0] for v in H[:3]]
    calls = []
    real = {n: getattr(S.os.path, n) for n in ("islink", "exists", "isdir")}
    for n in real:
        monkeypatch.setattr(
            S.os.path, n, lambda p, _n=n: calls.append(_n) or real[_n](p)
        )
    real_remove = S.os.remove
    monkeypatch.setattr(
        S.os, "remove", lambda p: calls.append("remove") or real_remove(p)
    )
    S._delete_steps(root, s, toks + ["20260601T09Z"])  # the last is not on disk
    assert calls == ["remove"] * 4
    assert not [n for n in os.listdir(root) if n.endswith(".pmtiles")]


def test_deleting_a_step_never_follows_a_link_out_of_the_root(tmp_path):
    s = settings()
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside.pmtiles"
    outside.write_bytes(b"keep")
    tok = S.step_token(H[0], s)
    os.symlink(outside, S.step_path(str(root), s, tok))
    S._delete_steps(str(root), s, [tok, "../outside"])
    assert outside.read_bytes() == b"keep"


def test_the_lost_window_reaches_the_export_status(tmp_path):
    """The warning is also a note under the root, which the export's status and the writing call read: the writer runs
    on the cluster, where its log is not the notebook's."""
    from databricks.labs.gbx import progress

    s = settings()
    root = str(tmp_path)
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    x = S._Publish(root, s, BASE, {}, 2, 8, "aaaaaaaaaaaa")
    y = S._Publish(root, s, BASE, {}, 3, 8, "bbbbbbbbbbbb")
    y.by = "z" * 32
    for _ in range(3):
        for p in (x, y):
            p.rounds()
    notes = [n for n in os.listdir(root) if n.startswith(progress.NOTE)]
    assert notes == [f"{progress.NOTE}aaaaaaaaaaaa.json"]
    assert "retain=3 applies" in json.load(open(tmp_path / notes[0]))["note"]


def test_a_write_without_a_caller_to_read_it_leaves_no_note(tmp_path):
    """A write made straight through the DataFrame writer has no export call that prints its notes, so a lost window is
    logged only: no note file stays under the root for nobody to remove."""
    from databricks.labs.gbx import progress

    s = settings()
    root = str(tmp_path)
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    x = S._Publish(root, s, BASE, {}, 2, 8, "aaaaaaaaaaaa", note=False)
    y = S._Publish(root, s, BASE, {}, 3, 8, "bbbbbbbbbbbb", note=False)
    y.by = "z" * 32
    for _ in range(3):
        for p in (x, y):
            p.rounds()
    assert not [n for n in os.listdir(root) if n.startswith(progress.NOTE)]


def test_a_note_is_named_by_the_callers_note_id_not_the_writers(tmp_path):
    from databricks.labs.gbx import progress

    s = settings()
    root = str(tmp_path)
    publish(tmp_path, s, dict(archive(tmp_path, v, s) for v in H[:5]))
    x = S._Publish(root, s, BASE, {}, 2, 8, "aaaaaaaaaaaa", note_id="cccccccccccc")
    y = S._Publish(root, s, BASE, {}, 3, 8, "bbbbbbbbbbbb")
    y.by = "z" * 32
    for _ in range(3):
        for p in (x, y):
            p.rounds()
    notes = [n for n in os.listdir(root) if n.startswith(progress.NOTE)]
    assert notes == [f"{progress.NOTE}cccccccccccc.json"]
