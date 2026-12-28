"""Tests for the composite action .github/actions/setup-python-exact.

The action puts an exact CPython patch version on PATH through uv, because actions/setup-python has no 3.12.3 build for
the runners' Ubuntu 26.04. Its bash step runs here against a fake `uv` and a fake base interpreter on PATH (no network):
it must refuse an inexact version before calling uv, refuse a venv of the wrong patch version, put the venv on
GITHUB_PATH / VIRTUAL_ENV, and reuse the venv when a job calls the action twice. A guard keeps every job off
actions/setup-python.
"""

import os
import stat
import subprocess

import yaml
from conftest import REPO_ROOT

ACTION = REPO_ROOT / ".github" / "actions" / "setup-python-exact" / "action.yml"
STEP = "Install the exact Python and put it on PATH"


def _step_script():
    steps = yaml.safe_load(ACTION.read_text())["runs"]["steps"]
    return next(s["run"] for s in steps if s.get("name") == STEP)


def _exe(path, body):
    path.write_text("#!/usr/bin/env bash\n" + body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


def _run(tmp_path, version, venv_version="3.12.3"):
    """Run the step with PY=version. The fake base interpreter makes a venv whose python reports venv_version and
    counts how many venvs it made in tmp_path/venvs."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    base = bin_dir / "base-python"
    _exe(
        base,
        f"""[ "$1" = -m ] && [ "$2" = venv ] || exit 97
mkdir -p "$3/bin"; echo made >> "{tmp_path}/venvs"
printf '#!/usr/bin/env bash\\necho {venv_version}\\n' > "$3/bin/python"; chmod +x "$3/bin/python"
""",
    )
    _exe(
        bin_dir / "uv",
        f"""case "$1 $2" in
  "python install") exit 0;;
  "python find") echo "{base}";;
  *) exit 98;;
esac
""",
    )
    runner_temp = tmp_path / "runner"
    runner_temp.mkdir(exist_ok=True)
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "PY": version,
        "RUNNER_TEMP": str(runner_temp),
        "GITHUB_PATH": str(tmp_path / "github_path"),
        "GITHUB_ENV": str(tmp_path / "github_env"),
    }
    return subprocess.run(["bash", "-c", _step_script()], env=env, capture_output=True, text=True)


def test_an_inexact_version_is_refused_before_uv_runs(tmp_path):
    r = _run(tmp_path, "3.12")
    assert r.returncode == 1
    assert "::error::python_version must be an exact x.y.z, got '3.12'" in r.stdout
    assert not (tmp_path / "venvs").exists()


def test_a_venv_of_another_patch_version_is_refused(tmp_path):
    r = _run(tmp_path, "3.12.3", venv_version="3.12.4")
    assert r.returncode == 1
    assert "::error::wanted Python 3.12.3, the venv has 3.12.4" in r.stdout
    assert not (tmp_path / "github_path").exists()


def test_the_exact_venv_goes_on_path_and_a_second_call_reuses_it(tmp_path):
    for _ in range(2):
        r = _run(tmp_path, "3.12.3")
        assert r.returncode == 0, r.stdout + r.stderr
    venv = tmp_path / "runner" / "gbx-python-3.12.3"
    assert (tmp_path / "github_path").read_text().splitlines() == [f"{venv}/bin"] * 2
    assert f"VIRTUAL_ENV={venv}" in (tmp_path / "github_env").read_text()
    assert (tmp_path / "venvs").read_text().splitlines() == ["made"]


def test_no_job_uses_actions_setup_python():
    users = [
        str(p.relative_to(REPO_ROOT))
        for p in (REPO_ROOT / ".github").rglob("*.yml")
        if "uses: actions/setup-python" in p.read_text()
    ]
    assert users == [], f"use .github/actions/setup-python-exact instead: {users}"
