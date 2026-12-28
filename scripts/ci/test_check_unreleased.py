"""Tests for scripts/ci/check_unreleased.py (nothing newer than the package version reaches main).

- a manifest whose every `since` and `changed` entry is at or below the package version passes;
- a function `since`, a data source `since` or a `changed` entry newer than the version fails and names the row;
- versions compare as numbers: 0.6.10 is newer than 0.6.9.
"""

import importlib.util
import json
from pathlib import Path

import pytest

SCRIPT = Path(__file__).with_name("check_unreleased.py")
_spec = importlib.util.spec_from_file_location("check_unreleased", SCRIPT)
cu = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cu)


@pytest.fixture
def run(tmp_path, capsys):
    def go(version="0.6.1", functions=(), datasources=()):
        init = tmp_path / "__init__.py"
        init.write_text(f'"""doc"""\n__version__ = "{version}"\n')
        man = tmp_path / "functions.json"
        man.write_text(
            json.dumps({"functions": list(functions), "datasources": list(datasources)})
        )
        rc = cu.main(["--manifest", str(man), "--init", str(init)])
        return rc, capsys.readouterr().out

    return go


def _fn(since="0.6.1", changed=None):
    row = {"sql_name": "gbx_x", "since": since}
    if changed:
        row["changed"] = changed
    return row


def test_passes_when_nothing_is_newer(run):
    rc, out = run(
        functions=[_fn("0.5.0"), _fn("0.6.1", [{"in": "0.6.1", "note": "n"}])],
        datasources=[{"name": "cog_gbx", "since": "0.6.0"}],
    )
    assert rc == 0 and out.startswith("OK")


@pytest.mark.parametrize(
    "kw, line",
    [
        ({"functions": [_fn("0.6.2")]}, "gbx_x: since 0.6.2 > package version 0.6.1"),
        (
            {"datasources": [{"name": "new_gbx", "since": "0.6.2"}]},
            "new_gbx: since 0.6.2 > package version 0.6.1",
        ),
        (
            {"functions": [_fn("0.6.0", [{"in": "0.6.2", "note": "n"}])]},
            "gbx_x: changed in 0.6.2 > package version 0.6.1",
        ),
    ],
)
def test_fails_on_a_newer_row_and_names_it(run, kw, line):
    rc, out = run(**kw)
    assert rc == 1
    assert line in out
    assert out.splitlines()[-1] == cu.FIX


def test_versions_compare_as_numbers(run):
    assert run("0.6.9", functions=[_fn("0.6.10")])[0] == 1
    assert run("0.6.10", functions=[_fn("0.6.9")])[0] == 0
