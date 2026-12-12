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


def _stub_bin(tmp_path, log, names, script_for=None):
    """A bin dir of stub commands that append their name, cwd and arguments to ``log``."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name in names:
        body = (script_for or {}).get(name, "")
        stub = bin_dir / name
        stub.write_text(f'#!/bin/bash\necho "{name} $PWD $*" >> "{log}"\n{body}\n')
        stub.chmod(0o755)
    return bin_dir


def _run_stubbed(tmp_path, name, args, stubs, script_for=None):
    import os

    log = tmp_path / "calls.log"
    log.write_text("")
    bin_dir = _stub_bin(tmp_path, log, stubs, script_for)
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}
    res = subprocess.run(["bash", str(COMMANDS / f"gbx-app-{name}.sh"), *args], capture_output=True, text=True, env=env)
    return res, log.read_text().splitlines()


_DATABRICKS = {
    "databricks": 'case "$1 $2" in "apps get") echo \'{"service_principal_client_id": "sp-1"}\';; '
    '"api post") echo \'{"status": {}}\';; *) echo \'[]\';; esac',
}


@pytest.mark.parametrize("args,deployed,secrets", [
    ([], "genie-map", True),
    (["--app", "genie_map"], "genie-map", True),
    (["--app", "genie-map"], "genie-map", True),  # the old meaning: a name that is not a folder is the deployed name
    (["--app", "strata"], "strata", False),
    (["--app", "strata", "--name", "strata-dev"], "strata-dev", False),
    (["--app", "other-name"], "other-name", True),
])
def test_setup_reads_app_as_a_folder_or_as_the_deployed_name(tmp_path, args, deployed, secrets):
    res, calls = _run_stubbed(tmp_path, "setup", ["--profile", "p", "--warehouse", "w", "--catalog", "c", *args],
                              ["databricks"], _DATABRICKS)
    assert res.returncode == 0, res.stdout + res.stderr
    assert any(c.startswith("databricks ") and f"apps get {deployed} -p p" in c for c in calls), calls
    assert any("secrets-uc" in c for c in calls) is secrets


def test_setup_gives_a_non_default_app_its_own_schema(tmp_path):
    res, calls = _run_stubbed(tmp_path, "setup", ["--profile", "p", "--warehouse", "w", "--catalog", "c", "--app", "strata"],
                              ["databricks"], _DATABRICKS)
    assert res.returncode == 0, res.stdout + res.stderr
    assert "c.strata" in res.stdout
    assert any("GRANT SELECT ON SCHEMA c.strata" in c for c in calls), calls


def test_setup_app_without_a_value_fails():
    res = _run("setup", "--profile", "p", "--app")
    assert res.returncode == 2
    assert "--app needs a value" in res.stderr


def test_dev_client_only_needs_no_env_file_and_runs_only_the_client(tmp_path):
    res, calls = _run_stubbed(tmp_path, "dev", ["--app", "strata", "--client-only"], ["pnpm", "node"])
    assert res.returncode == 0, res.stdout + res.stderr
    assert any(c.startswith("node ") and "extract_sources.mjs --dev" in c for c in calls), calls
    assert any(c.startswith("pnpm ") and c.endswith(" dev:client") for c in calls), calls
    assert not any(c.endswith(" dev") for c in calls)


def test_dev_without_client_only_needs_the_env_file(tmp_path):
    env_file = REPO_ROOT / "examples" / "apps" / "strata" / "databricks.env"
    if env_file.exists():
        pytest.skip("a local databricks.env exists")
    res, calls = _run_stubbed(tmp_path, "dev", ["--app", "strata"], ["pnpm", "node"])
    assert res.returncode == 1
    assert "--client-only" in res.stdout
    assert not any(c.endswith(" dev") for c in calls)
