"""Tests for docs/scripts/check-lockfile-age.py (no new docs/package-lock.json version younger than the cooldown).

- versions() lists name@version for every package entry, taking the name from the path or the `name` field, not the root;
- only versions that are new against the base lockfile are checked, and a missing base counts every version as new;
- a new version published inside the cooldown fails with exit 1; an old one, or none, passes;
- an unreachable registry or a version with no publish date never blocks (warns or counts as unknown);
- an absent lockfile is skipped.
"""

import importlib.util
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "docs" / "scripts" / "check-lockfile-age.py"
_spec = importlib.util.spec_from_file_location("check_lockfile_age", SCRIPT)
cla = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cla)


def _lock(**pkgs):
    """A package-lock.json body: the root entry plus node_modules/<name> entries at the given versions."""
    entries = {"": {"name": "docs", "version": "0.0.0"}}
    entries.update({f"node_modules/{n}": {"version": v} for n, v in pkgs.items()})
    return json.dumps({"packages": entries})


def _stamp(days_ago):
    when = datetime.now(timezone.utc) - timedelta(days=days_ago)
    return when.strftime("%Y-%m-%dT%H:%M:%S.000Z")


@pytest.fixture
def run(tmp_path, monkeypatch):
    """Run main() against a temp lockfile, a base lockfile text (None = git show fails) and a publish-time table."""

    def _run(current, base, times, *argv):
        lock = tmp_path / "package-lock.json"
        if current is not None:
            lock.write_text(current)
        monkeypatch.setattr(cla, "LOCK", lock)
        monkeypatch.setattr(sys, "argv", ["check-lockfile-age.py", *argv])

        def fake_git(cmd, **kw):
            ok = base is not None
            return subprocess.CompletedProcess(cmd, 0 if ok else 128, stdout=base or "", stderr="")

        monkeypatch.setattr(cla.subprocess, "run", fake_git)
        if callable(times):
            monkeypatch.setattr(cla, "publish_times", times)
        else:
            monkeypatch.setattr(cla, "publish_times", lambda name: times.get(name))
        return cla.main()

    return _run


def test_versions_reads_names_from_the_path_or_the_name_field_and_skips_the_root():
    text = json.dumps(
        {
            "packages": {
                "": {"name": "docs", "version": "1.0.0"},
                "node_modules/a": {"version": "1.0.0"},
                "node_modules/a/node_modules/@s/b": {"version": "2.0.0"},
                "node_modules/alias": {"name": "real", "version": "3.0.0"},
                "node_modules/linked": {"link": True},
            }
        }
    )
    assert cla.versions(text) == {("a", "1.0.0"), ("@s/b", "2.0.0"), ("real", "3.0.0")}


def test_a_lockfile_with_no_new_version_passes_without_asking_the_registry(run, capsys):
    def boom(name):
        raise AssertionError("the registry must not be asked")

    assert run(_lock(a="1.0.0"), _lock(a="1.0.0"), boom) == 0
    assert "no new lockfile versions" in capsys.readouterr().out


def test_a_new_version_inside_the_cooldown_fails_and_is_named(run, capsys):
    times = {"fresh": {"2.0.0": _stamp(1)}, "old": {"1.0.0": _stamp(60)}}
    assert run(_lock(fresh="2.0.0", old="1.0.0"), _lock(old="1.0.0"), times) == 1
    out = capsys.readouterr().out
    assert "FAIL" in out and "fresh@2.0.0" in out and "old@1.0.0" not in out


def test_a_new_version_older_than_the_cooldown_passes(run, capsys):
    assert run(_lock(a="2.0.0"), _lock(a="1.0.0"), {"a": {"2.0.0": _stamp(30)}}) == 0
    assert "1 new version(s) all older than 7 days" in capsys.readouterr().out


def test_the_days_option_moves_the_cutoff(run):
    times = {"a": {"1.0.0": _stamp(3)}}
    assert run(_lock(a="1.0.0"), _lock(), times) == 1
    assert run(_lock(a="1.0.0"), _lock(), times, "--days", "2") == 0


def test_without_a_base_lockfile_every_version_is_new(run):
    assert run(_lock(a="1.0.0"), None, {"a": {"1.0.0": _stamp(0)}}) == 1


def test_a_version_with_no_publish_date_is_counted_unknown_and_does_not_fail(run, capsys):
    assert run(_lock(a="1.0.0"), _lock(), {}) == 0
    assert "1 had no publish date" in capsys.readouterr().out


def test_an_unreachable_registry_warns_and_does_not_block(run, capsys):
    def down(name):
        raise OSError("registry unreachable")

    assert run(_lock(a="1.0.0"), _lock(), down) == 0
    assert "warn: could not read publish dates" in capsys.readouterr().out


def test_an_absent_lockfile_is_skipped(run, capsys):
    assert run(None, _lock(), {}) == 0
    assert "lockfile absent" in capsys.readouterr().out
