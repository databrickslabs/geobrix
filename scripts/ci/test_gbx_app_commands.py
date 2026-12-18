"""gbx:app:* commands take --app <folder under examples/apps>, defaulting to strata."""

import subprocess

import pytest
from conftest import REPO_ROOT

COMMANDS = REPO_ROOT / "scripts" / "commands"
NAMES = ["dev", "deploy", "setup", "verify"]


def _run(name, *args):
    return subprocess.run(["bash", str(COMMANDS / f"gbx-app-{name}.sh"), *args], capture_output=True, text=True)


@pytest.mark.parametrize("name", NAMES)
def test_help_lists_app(name):
    res = _run(name, "--help")
    assert res.returncode == 0, res.stderr
    assert "--app" in res.stdout
    assert "default: strata" in res.stdout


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


@pytest.mark.parametrize("args,deployed", [
    ([], "strata"),
    (["--app", "strata"], "strata"),
    (["--app", "strata", "--name", "strata-dev"], "strata-dev"),
    (["--app", "other-name"], "other-name"),  # a name that is not a folder is the deployed name
])
def test_setup_reads_app_as_a_folder_or_as_the_deployed_name(tmp_path, args, deployed):
    res, calls = _run_stubbed(tmp_path, "setup", ["--profile", "p", "--warehouse", "w", "--catalog", "c", *args],
                              ["databricks"], _DATABRICKS)
    assert res.returncode == 0, res.stdout + res.stderr
    assert any(c.startswith("databricks ") and f"apps get {deployed} -p p" in c for c in calls), calls
    assert not any("secrets-uc" in c for c in calls)


def test_setup_gives_an_app_its_own_schema(tmp_path):
    res, calls = _run_stubbed(tmp_path, "setup", ["--profile", "p", "--warehouse", "w", "--catalog", "c"],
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


def _deploy_tree(tmp_path, app="strata"):
    """A copy of the deploy command beside a fake app folder with an env file, so a deploy can run on stubs."""
    import shutil

    cmds = tmp_path / "tree" / "scripts" / "commands"
    cmds.mkdir(parents=True)
    for f in ("gbx-app-deploy.sh", "common.sh"):
        shutil.copy(COMMANDS / f, cmds / f)
    docker = tmp_path / "tree" / "scripts" / "docker"
    docker.mkdir(parents=True)
    for f in (REPO_ROOT / "scripts" / "docker").glob("*.sh"):
        shutil.copy(f, docker / f.name)
    app_dir = tmp_path / "tree" / "examples" / "apps" / app
    (app_dir / "node_modules").mkdir(parents=True)
    (app_dir / "databricks.env").write_text("FOO=bar\n")
    return cmds / "gbx-app-deploy.sh", app_dir


def _run_deploy(tmp_path, args, app="strata"):
    import os

    script, app_dir = _deploy_tree(tmp_path, app)
    log = tmp_path / "calls.log"
    log.write_text("")
    bin_dir = _stub_bin(tmp_path, log, ["pnpm", "databricks"])
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}
    res = subprocess.run(["bash", str(script), *args], capture_output=True, text=True, env=env)
    return res, log.read_text().splitlines()


def test_deploy_passes_the_target_to_the_bundle_deploy_and_the_run(tmp_path):
    res, calls = _run_deploy(tmp_path, ["--app", "strata", "--profile", "p", "--target", "run"])
    assert res.returncode == 0, res.stdout + res.stderr
    assert any(c.startswith("databricks ") and c.endswith("bundle deploy --profile p --target run") for c in calls), calls
    assert any(c.startswith("databricks ") and c.endswith("bundle run strata --profile p --target run") for c in calls), calls
    assert "Bundle target: run" in res.stdout


def test_deploy_without_a_target_keeps_the_old_calls(tmp_path):
    res, calls = _run_deploy(tmp_path, ["--app", "strata", "--profile", "p"])
    assert res.returncode == 0, res.stdout + res.stderr
    assert any(c.endswith("bundle deploy --profile p") for c in calls), calls
    assert any(c.endswith("bundle run strata --profile p") for c in calls), calls
    assert not any("--target" in c for c in calls)


def test_deploy_target_without_a_value_fails():
    res = _run("deploy", "--profile", "p", "--target")
    assert res.returncode == 2
    assert "--target needs a value" in res.stderr


@pytest.mark.parametrize("name", ["deploy", "verify"])
def test_target_is_documented(name):
    assert "--target" in _run(name, "--help").stdout
    assert "--target" in (COMMANDS / f"gbx-app-{name}.md").read_text(encoding="utf-8")
