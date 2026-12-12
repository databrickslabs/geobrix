"""gbx:app:* commands take --app <folder under examples/apps>, defaulting to genie_map."""

import subprocess

import pytest
from conftest import REPO_ROOT

COMMANDS = REPO_ROOT / "scripts" / "commands"
NAMES = ["dev", "deploy", "setup", "verify", "seed-genie"]


def _run(name, *args):
    return subprocess.run(["bash", str(COMMANDS / f"gbx-app-{name}.sh"), *args], capture_output=True, text=True)


@pytest.mark.parametrize("name", NAMES)
def test_help_lists_app(name):
    res = _run(name, "--help")
    assert res.returncode == 0, res.stderr
    assert "--app" in res.stdout
    assert "genie_map" in res.stdout


@pytest.mark.parametrize("name", NAMES)
def test_the_md_registration_lists_app(name):
    assert "--app" in (COMMANDS / f"gbx-app-{name}.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("name,args", [
    ("dev", ["--app", "nope"]),
    ("deploy", ["--app", "nope", "--profile", "p"]),
])
def test_an_unknown_app_folder_fails_before_any_work(name, args):
    res = _run(name, *args)
    assert res.returncode == 2
    assert "examples/apps/nope does not exist" in res.stderr + res.stdout


def test_seed_genie_refuses_an_app_without_a_genie_space_doc():
    res = _run("seed-genie", "--app", "strata", "--dry-run")
    assert res.returncode == 2
    assert "GENIE-SPACE.md" in res.stderr


def test_dev_accepts_client_only():
    assert "--client-only" in _run("dev", "--help").stdout
