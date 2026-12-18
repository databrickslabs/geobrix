"""The land task's decisions: what a run keeps, fetches, swaps and writes. No Spark: the table is a fake."""

import json
import os
import time
from datetime import datetime, timedelta, timezone

import pytest

from land import inventory, land_task, sources

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)


def _spec(name, fetch, fmt="JSON", kind="telemetry"):
    return sources.SourceSpec(name, kind, fmt, fetch, "EPSG:4326")


def _json_files(*names, body='{"a": 1}'):
    """A fetch that writes the named JSON files and returns them."""

    def fetch(out_dir):
        out = []
        for n in names:
            p = os.path.join(out_dir, n)
            os.makedirs(os.path.dirname(p), exist_ok=True)
            with open(p, "w") as fh:
                fh.write(body)
            out.append(p)
        return out

    return fetch


def _boom(msg="503"):
    def fetch(out_dir):
        raise IOError(msg)

    return fetch


class FakeTable:
    """Stands in for the inventory table: what `read_prev` returns and what `write_inventory` was given."""

    def __init__(self, prev=None, fail_write=False):
        self.prev = prev or {}
        self.fail_write = fail_write
        self.written = None

    def install(self, monkeypatch):
        monkeypatch.setattr(land_task, "read_prev", lambda spark, fq: dict(self.prev))

        def write(spark, fq, rows):
            if self.fail_write:
                raise RuntimeError("warehouse down")
            self.written = rows

        monkeypatch.setattr(land_task, "write_inventory", write)
        return self


def _run(raw, specs, wanted=None, force=False, max_age_days=7.0, now=NOW):
    return land_task.run_land(
        None, "c.s", str(raw), wanted or list(specs), specs, force=force, max_age_days=max_age_days, now=now
    )


def _by_source(table):
    return {r["source"]: r for r in table.written}


# --- read_prev -------------------------------------------------------------------------------------------------------


class _Spark:
    def __init__(self, exc=None, rows=()):
        self.exc, self.rows = exc, list(rows)

    def table(self, name):
        if self.exc:
            raise self.exc
        return self

    def collect(self):
        return self.rows


class _Row(dict):
    def asDict(self):
        return dict(self)


def test_read_prev_returns_rows_by_source():
    spark = _Spark(rows=[_Row(source="dem", path="/p", status="fresh")])
    assert land_task.read_prev(spark, "c.s.inventory")["dem"]["path"] == "/p"


def test_read_prev_treats_a_missing_table_as_empty():
    exc = RuntimeError("[TABLE_OR_VIEW_NOT_FOUND] The table or view `c`.`s`.`inventory` cannot be found.")
    assert land_task.read_prev(_Spark(exc=exc), "c.s.inventory") == {}


@pytest.mark.parametrize("exc", [RuntimeError("warehouse timed out"), PermissionError("denied")])
def test_read_prev_stops_the_task_on_any_other_error(exc):
    with pytest.raises(RuntimeError, match="could not read c.s.inventory.*will not replace"):
        land_task.read_prev(_Spark(exc=exc), "c.s.inventory")


# --- the last good copy comes from the Volume -----------------------------------------------------------------------


def test_files_on_the_volume_are_the_last_good_copy_when_the_inventory_is_empty(tmp_path, monkeypatch):
    table = FakeTable().install(monkeypatch)
    (tmp_path / "usgs_water").mkdir()
    (tmp_path / "usgs_water" / "s1.json").write_text('{"good": true}')
    rc = _run(tmp_path, {"usgs_water": _spec("usgs_water", _boom())}, force=True)
    row = _by_source(table)["usgs_water"]
    assert row["status"] == "stale" and row["path"].endswith("usgs_water/s1.json") and "503" in row["note"]
    assert rc == 0  # a stale source does not fail the task
    assert (tmp_path / "usgs_water" / "s1.json").read_text() == '{"good": true}'


def test_a_copy_that_does_not_validate_is_not_a_last_good_copy(tmp_path, monkeypatch):
    table = FakeTable().install(monkeypatch)
    (tmp_path / "usgs_water").mkdir()
    (tmp_path / "usgs_water" / "s1.json").write_text("{broken")
    rc = _run(tmp_path, {"usgs_water": _spec("usgs_water", _boom())}, force=True)
    assert _by_source(table)["usgs_water"]["status"] == "missing" and rc == 1


def test_a_row_that_points_at_nothing_falls_back_to_the_volume(tmp_path, monkeypatch):
    dead = {"usgs_water": {"source": "usgs_water", "path": str(tmp_path / "gone"), "status": "fresh", "bytes": 1}}
    table = FakeTable(prev=dead).install(monkeypatch)
    (tmp_path / "usgs_water").mkdir()
    (tmp_path / "usgs_water" / "s1.json").write_text("{}")
    _run(tmp_path, {"usgs_water": _spec("usgs_water", _boom())}, force=True)
    assert _by_source(table)["usgs_water"]["status"] == "stale"


# --- statuses, the exit code and the merge --------------------------------------------------------------------------


def test_fresh_stale_and_missing_in_one_run(tmp_path, monkeypatch):
    prev = {"b": {"source": "b", "path": str(tmp_path / "b" / "x.json"), "sha256": "ab", "bytes": 2, "status": "fresh"}}
    (tmp_path / "b").mkdir()
    (tmp_path / "b" / "x.json").write_text("{}")
    table = FakeTable(prev=prev).install(monkeypatch)
    specs = {"a": _spec("a", _json_files("a.json")), "b": _spec("b", _boom()), "c": _spec("c", _boom())}
    rc = _run(tmp_path, specs)
    rows = _by_source(table)
    assert {k: rows[k]["status"] for k in "abc"} == {"a": "fresh", "b": "stale", "c": "missing"}
    assert rows["b"]["sha256"] == "ab" and rows["c"]["path"] is None
    assert rc == 1  # c is missing
    assert [r["source"] for r in table.written] == ["a", "b", "c"]  # in the order of the source set


def test_all_fresh_or_stale_exits_zero(tmp_path, monkeypatch):
    table = FakeTable().install(monkeypatch)
    assert _run(tmp_path, {"a": _spec("a", _json_files("a.json"))}) == 0
    assert _by_source(table)["a"]["status"] == "fresh"
    assert _by_source(table)["a"]["bytes"] == 8 and len(_by_source(table)["a"]["sha256"]) == 64


def test_a_failed_inventory_write_fails_the_task_after_the_report(tmp_path, monkeypatch, capsys):
    FakeTable(fail_write=True).install(monkeypatch)
    rc = _run(tmp_path, {"a": _spec("a", _json_files("a.json"))})
    out = capsys.readouterr().out
    assert rc == 1
    assert "could not write c.s.inventory" in out and "warehouse down" in out
    assert out.index("source         status") < out.index("could not write")  # the report comes first


def test_a_subset_run_keeps_the_other_rows(tmp_path, monkeypatch):
    other = {
        "source": "dem",
        "path": "/p/dem",
        "format": "GeoTIFF",
        "bytes": 5,
        "sha256": "x",
        "status": "fresh",
        "note": "n",
    }
    table = FakeTable(prev={"dem": other}).install(monkeypatch)
    specs = {"dem": _spec("dem", _boom()), "a": _spec("a", _json_files("a.json"))}
    rc = _run(tmp_path, specs, wanted=["a"])
    rows = _by_source(table)
    assert set(rows) == {"dem", "a"} and rows["dem"]["path"] == "/p/dem" and rows["dem"]["note"] == "n"
    assert rows["a"]["status"] == "fresh" and rc == 0


def test_a_missing_row_outside_the_subset_still_fails_the_run(tmp_path, monkeypatch):
    gap = {"source": "dem", "path": None, "status": "missing", "note": "no copy yet"}
    FakeTable(prev={"dem": gap}).install(monkeypatch)
    specs = {"dem": _spec("dem", _boom()), "a": _spec("a", _json_files("a.json"))}
    assert _run(tmp_path, specs, wanted=["a"]) == 1  # the table is the contract: a gap anywhere fails the task


# --- the age rule ------------------------------------------------------------------------------------------------------


def _fresh_copy(tmp_path, days_old, files=("s1.json",)):
    d = tmp_path / "usgs_water"
    d.mkdir(exist_ok=True)
    for f in files:
        (d / f).write_text('{"a": 1}')
    return {
        "usgs_water": {
            "source": "usgs_water",
            "path": str(d),
            "format": "JSON",
            "bytes": 8 * len(files),
            "sha256": "keepme",
            "status": "fresh",
            "fetched_at": NOW - timedelta(days=days_old),
            "note": "36 files",
        }
    }


def test_a_valid_young_copy_is_kept_not_fetched(tmp_path, monkeypatch):
    table = FakeTable(prev=_fresh_copy(tmp_path, 1.5)).install(monkeypatch)
    calls = []
    specs = {"usgs_water": _spec("usgs_water", lambda d: calls.append(d) or [])}
    assert _run(tmp_path, specs) == 0
    row = _by_source(table)["usgs_water"]
    assert calls == [] and row["status"] == "fresh" and row["sha256"] == "keepme"
    assert "kept: copy is 1.5 days old, under the 7.0 day limit" in row["note"] and row["note"].startswith("36 files")
    assert row["fetched_at"] == NOW - timedelta(days=1.5)  # the fetch time does not move


def test_a_second_kept_run_does_not_stack_notes(tmp_path, monkeypatch):
    table = FakeTable(prev=_fresh_copy(tmp_path, 1.0)).install(monkeypatch)
    specs = {"usgs_water": _spec("usgs_water", _boom())}
    _run(tmp_path, specs)
    first = _by_source(table)["usgs_water"]
    FakeTable(prev={"usgs_water": first}).install(monkeypatch)
    _run(tmp_path, specs, now=NOW + timedelta(days=1))
    assert first["note"].count("kept:") == 1


def test_an_old_copy_is_fetched_again(tmp_path, monkeypatch):
    table = FakeTable(prev=_fresh_copy(tmp_path, 9)).install(monkeypatch)
    specs = {"usgs_water": _spec("usgs_water", _json_files("new.json", body='{"b": 2}'))}
    _run(tmp_path, specs)
    row = _by_source(table)["usgs_water"]
    assert (
        row["status"] == "fresh"
        and row["fetched_at"] == NOW
        and sorted(os.listdir(tmp_path / "usgs_water")) == ["new.json"]
    )


def test_force_fetches_a_young_valid_copy(tmp_path, monkeypatch):
    table = FakeTable(prev=_fresh_copy(tmp_path, 0.1)).install(monkeypatch)
    specs = {"usgs_water": _spec("usgs_water", _json_files("new.json"))}
    _run(tmp_path, specs, force=True)
    assert sorted(os.listdir(tmp_path / "usgs_water")) == ["new.json"] and "kept" not in (
        _by_source(table)["usgs_water"]["note"] or ""
    )


def test_a_young_copy_that_no_longer_validates_is_fetched_again(tmp_path, monkeypatch):
    prev = _fresh_copy(tmp_path, 1)
    (tmp_path / "usgs_water" / "s1.json").write_text("{x")  # same size class, no longer JSON
    FakeTable(prev=prev).install(monkeypatch)
    specs = {"usgs_water": _spec("usgs_water", _json_files("new.json"))}
    _run(tmp_path, specs)
    assert sorted(os.listdir(tmp_path / "usgs_water")) == ["new.json"]


def test_a_row_whose_bytes_differ_from_the_files_is_rebuilt_from_the_volume(tmp_path, monkeypatch):
    prev = _fresh_copy(tmp_path, 1)
    prev["usgs_water"]["bytes"] = 999  # a run swapped, then died before it wrote the table
    prev["usgs_water"]["sha256"] = "old-sha"
    table = FakeTable(prev=prev).install(monkeypatch)
    _run(tmp_path, {"usgs_water": _spec("usgs_water", _boom())}, force=True)
    row = _by_source(table)["usgs_water"]
    assert row["status"] == "stale" and row["bytes"] == 8 and row["sha256"] != "old-sha" and len(row["sha256"]) == 64


def test_a_row_that_disagrees_with_files_that_do_not_validate_is_dropped(tmp_path, monkeypatch):
    prev = _fresh_copy(tmp_path, 1)
    prev["usgs_water"]["bytes"] = 999
    (tmp_path / "usgs_water" / "s1.json").write_text("{broken")
    table = FakeTable(prev=prev).install(monkeypatch)
    rc = _run(tmp_path, {"usgs_water": _spec("usgs_water", _boom())}, force=True)
    assert _by_source(table)["usgs_water"]["status"] == "missing" and rc == 1


def test_a_row_that_agrees_with_the_files_is_trusted_without_a_hash(tmp_path):
    prev = _fresh_copy(tmp_path, 1)
    spec = _spec("usgs_water", _boom())
    assert land_task.reconcile(prev, [spec], str(tmp_path))["usgs_water"]["sha256"] == "keepme"


def test_a_stale_row_is_never_kept(tmp_path, monkeypatch):
    prev = _fresh_copy(tmp_path, 0.5)
    prev["usgs_water"]["status"] = "stale"
    FakeTable(prev=prev).install(monkeypatch)
    _run(tmp_path, {"usgs_water": _spec("usgs_water", _json_files("new.json"))})
    assert sorted(os.listdir(tmp_path / "usgs_water")) == ["new.json"]


def test_force_argument_parses_bare_and_with_a_value():
    assert land_task._truthy(land_task.parse_args(["--force"]).force)
    assert land_task._truthy(land_task.parse_args(["--force", "true"]).force)
    assert not land_task._truthy(land_task.parse_args(["--force", "false"]).force)
    assert not land_task._truthy(land_task.parse_args([]).force)
    assert land_task.parse_args(["--max-age-days", "2.5"]).max_age_days == 2.5


# --- the folder swap --------------------------------------------------------------------------------------------------


def _old_folder(tmp_path, names=("o1.json", "o2.json")):
    d = tmp_path / "usgs_water"
    d.mkdir()
    for n in names:
        (d / n).write_text('{"old": true}')
    return d


def test_a_multi_file_source_swaps_as_one_folder(tmp_path):
    dest = _old_folder(tmp_path)
    spec = _spec("usgs_water", _json_files("n1.json", "n2.json", "sub/n3.json"))
    rows = land_task.stage_source(spec, str(tmp_path))
    assert sorted(os.path.relpath(p, dest) for p in _all_files(dest)) == ["n1.json", "n2.json", "sub/n3.json"]
    assert {r["path"] for r in rows} == {str(dest / "n1.json"), str(dest / "n2.json"), str(dest / "sub" / "n3.json")}
    assert os.listdir(tmp_path / ".tmp") == []  # the set-aside folder and the scratch are gone


def _all_files(folder):
    return [os.path.join(r, f) for r, _, fs in os.walk(folder) for f in fs]


def test_one_bad_file_leaves_the_whole_old_folder(tmp_path):
    dest = _old_folder(tmp_path)

    def fetch(out_dir):
        good = _json_files("n1.json")(out_dir)
        bad = os.path.join(out_dir, "n2.json")
        open(bad, "w").write("{broken")
        return good + [bad]

    with pytest.raises(ValueError, match="n2.json"):
        land_task.stage_source(_spec("usgs_water", fetch), str(tmp_path))
    assert sorted(os.listdir(dest)) == ["o1.json", "o2.json"]  # not a mix of old and new
    assert os.listdir(tmp_path / ".tmp") == []


def test_a_swap_that_fails_puts_the_old_folder_back(tmp_path, monkeypatch):
    dest = _old_folder(tmp_path)
    real = os.replace
    calls = []

    def flaky(src, dst):
        calls.append((os.path.basename(src), os.path.basename(dst)))
        if os.path.basename(src) == "new":  # the second rename: stage -> dest
            raise OSError("rename refused")
        return real(src, dst)

    monkeypatch.setattr(land_task.os, "replace", flaky)
    with pytest.raises(OSError, match="rename refused"):
        land_task.stage_source(_spec("usgs_water", _json_files("n1.json")), str(tmp_path))
    monkeypatch.setattr(land_task.os, "replace", real)
    assert sorted(os.listdir(dest)) == ["o1.json", "o2.json"]
    assert len(calls) == 3 and calls[0][0] == "usgs_water"  # dest set aside, the swap refused, the old copy put back


def test_the_old_folder_goes_only_after_the_swap(tmp_path, monkeypatch):
    _old_folder(tmp_path)
    seen = {}
    real = land_task.rmtree_retry

    def spy(path, *a, **k):
        if path.endswith(land_task.OLD_SUFFIX):
            seen["dest_then"] = sorted(os.listdir(tmp_path / "usgs_water"))
        return real(path, *a, **k)

    monkeypatch.setattr(land_task, "rmtree_retry", spy)
    land_task.stage_source(_spec("usgs_water", _json_files("n1.json")), str(tmp_path))
    assert seen["dest_then"] == ["n1.json"]  # the new folder was already in place when the old one was removed


def test_rmtree_retry_tries_again_and_reports(tmp_path, monkeypatch):
    victim = tmp_path / "v"
    victim.mkdir()
    (victim / "f").write_text("x")
    real = land_task.shutil.rmtree
    attempts = []

    def stubborn(path, ignore_errors=False):
        attempts.append(1)
        if len(attempts) < 3:
            return  # the Volume refused
        real(path)

    monkeypatch.setattr(land_task.shutil, "rmtree", stubborn)
    monkeypatch.setattr(land_task.time, "sleep", lambda s: None)
    assert land_task.rmtree_retry(str(victim)) is True and len(attempts) == 3
    keep = tmp_path / "k"
    keep.mkdir()
    monkeypatch.setattr(land_task.shutil, "rmtree", lambda p, ignore_errors=False: None)
    assert land_task.rmtree_retry(str(keep), tries=2) is False


# --- the scratch sweep ----------------------------------------------------------------------------------------------


def test_sweep_removes_old_scratch_and_keeps_recent(tmp_path):
    tmp = tmp_path / ".tmp"
    old, recent = tmp / "naip-aaaa1111", tmp / "dem-bbbb2222"
    for d in (old, recent):
        (d / "new").mkdir(parents=True)
        (d / "new" / "f.tif").write_text("x")
    long_ago = time.time() - 7 * 3600
    os.utime(old, (long_ago, long_ago))
    restored, removed = land_task.sweep_tmp(str(tmp_path))
    assert removed == ["naip-aaaa1111"] and restored == []
    assert not old.exists() and recent.exists()


def test_sweep_puts_back_a_copy_a_dead_run_set_aside(tmp_path):
    tmp = tmp_path / ".tmp"
    aside = tmp / "dem-cccc3333.old"
    aside.mkdir(parents=True)
    (aside / "a.tif").write_text("x")
    restored, removed = land_task.sweep_tmp(str(tmp_path))  # raw/dem is missing: the run died between the renames
    assert restored == ["dem-cccc3333.old"] and (tmp_path / "dem" / "a.tif").exists() and not aside.exists()


def test_sweep_drops_a_set_aside_copy_older_than_the_limit_when_the_folder_exists(tmp_path):
    (tmp_path / "dem").mkdir()
    aside = tmp_path / ".tmp" / "dem-cccc3333.old"
    aside.mkdir(parents=True)
    os.utime(aside, (time.time() - 8 * 3600,) * 2)
    restored, removed = land_task.sweep_tmp(str(tmp_path))
    assert restored == [] and removed == ["dem-cccc3333.old"]


def test_a_failed_run_leaves_no_scratch(tmp_path):
    with pytest.raises(IOError):
        land_task.stage_source(_spec("usgs_water", _boom()), str(tmp_path))
    assert os.listdir(tmp_path / ".tmp") == []


# --- the empty fetch, the sweep's check, the describe guard, a forced bad fetch ----------------------------------------


def test_an_empty_fetch_never_swaps_over_a_good_folder(tmp_path):
    dest = _old_folder(tmp_path)
    with pytest.raises(ValueError, match="usgs_water: the fetch returned no files"):
        land_task.stage_source(_spec("usgs_water", lambda out_dir: []), str(tmp_path))
    assert sorted(os.listdir(dest)) == ["o1.json", "o2.json"]
    assert os.listdir(tmp_path / ".tmp") == []


def test_an_empty_fetch_leaves_the_copy_stale_in_a_run(tmp_path, monkeypatch):
    prev = _fresh_copy(tmp_path, 9)
    table = FakeTable(prev=prev).install(monkeypatch)
    rc = _run(tmp_path, {"usgs_water": _spec("usgs_water", lambda out_dir: [])})
    row = _by_source(table)["usgs_water"]
    assert row["status"] == "stale" and "no files" in row["note"] and rc == 0
    assert os.listdir(tmp_path / "usgs_water") == ["s1.json"]


def _aside(tmp_path, name="dem-cccc3333.old", body="good"):
    aside = tmp_path / ".tmp" / name
    aside.mkdir(parents=True)
    (aside / "a.json").write_text(f'{{"v": "{body}"}}')
    return aside


def test_the_sweep_drops_a_set_aside_copy_only_when_the_current_folder_validates(tmp_path):
    spec = _spec("dem", _boom())
    (tmp_path / "dem").mkdir()
    (tmp_path / "dem" / "a.json").write_text('{"v": "new"}')
    aside = _aside(tmp_path)
    os.utime(aside, (time.time() - 8 * 3600,) * 2)
    restored, removed = land_task.sweep_tmp(str(tmp_path), specs={"dem": spec})
    assert restored == [] and removed == ["dem-cccc3333.old"]
    assert (tmp_path / "dem" / "a.json").read_text() == '{"v": "new"}'


def test_the_sweep_restores_a_set_aside_copy_when_the_current_folder_is_bad(tmp_path):
    spec = _spec("dem", _boom())
    (tmp_path / "dem").mkdir()
    (tmp_path / "dem" / "a.json").write_text("{half a copy")  # a swap that died part way
    aside = _aside(tmp_path)
    os.utime(aside, (time.time() - 8 * 3600,) * 2)  # old enough to be dropped if the folder were good
    restored, removed = land_task.sweep_tmp(str(tmp_path), specs={"dem": spec})
    assert restored == ["dem-cccc3333.old"]
    assert (tmp_path / "dem" / "a.json").read_text() == '{"v": "good"}'
    assert any(n.endswith(".bad") for n in os.listdir(tmp_path / ".tmp"))  # the bad folder is kept aside, not deleted


def test_the_sweep_restores_when_the_current_folder_is_empty(tmp_path):
    spec = _spec("dem", _boom())
    (tmp_path / "dem").mkdir()
    _aside(tmp_path)
    restored, _ = land_task.sweep_tmp(str(tmp_path), specs={"dem": spec})
    assert restored == ["dem-cccc3333.old"] and os.listdir(tmp_path / "dem") == ["a.json"]


def test_a_describe_error_becomes_a_note_not_a_crash(tmp_path, monkeypatch):
    table = FakeTable().install(monkeypatch)

    def broken(path, spec):
        raise RuntimeError("gdal exploded")

    monkeypatch.setattr(sources, "describe", broken)
    rc = _run(tmp_path, {"a": _spec("a", _json_files("a.json"))})
    row = _by_source(table)["a"]
    assert rc == 0 and row["status"] == "fresh"
    assert "describe failed: RuntimeError: gdal exploded" in row["note"]
    assert os.path.exists(tmp_path / "a" / "a.json")  # the copy was swapped in; the table still got written


def test_a_forced_run_whose_fetch_fails_validation_keeps_the_old_folder(tmp_path, monkeypatch):
    prev = _fresh_copy(tmp_path, 0.1, files=("s1.json", "s2.json"))
    table = FakeTable(prev=prev).install(monkeypatch)
    rc = _run(tmp_path, {"usgs_water": _spec("usgs_water", _json_files("n1.json", body="{broken"))}, force=True)
    row = _by_source(table)["usgs_water"]
    assert row["status"] == "stale" and "not a valid JSON file" in row["note"] and rc == 0
    assert sorted(os.listdir(tmp_path / "usgs_water")) == ["s1.json", "s2.json"]
    assert row["sha256"] == "keepme" and row["path"] == prev["usgs_water"]["path"]
