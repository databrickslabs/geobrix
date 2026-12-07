"""gbx:test:python-dbr's Databricks targets: an existing cluster, a new job cluster or Serverless (--dry-run only)."""

import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SH = ROOT / "scripts" / "commands" / "gbx-test-python-dbr.sh"


def _run(*args):
    return subprocess.run(["bash", str(SH), *args], capture_output=True, text=True, cwd=ROOT, timeout=120)


def _args(r):
    assert r.returncode == 0, r.stdout + r.stderr
    return [line for line in r.stdout.splitlines() if line.startswith("RUN_ARGS: ")][0]


def test_serverless():
    line = _args(
        _run(
            "--serverless",
            "--profile",
            "oauth-fe",
            "--wheel",
            "/Volumes/a/b/c/w.whl",
            "--path",
            "formats/",
            "--dry-run",
        )
    )
    assert "--env-version 6" in line and "--wheel /Volumes/a/b/c/w.whl" in line and "--extra-deps pytest" in line
    assert "--existing-cluster-id" not in line and "--new-cluster" not in line and "--notebook " in line


def test_serverless_env_version_is_passed_on():
    line = _args(_run("--serverless", "--env-version", "5", "--profile", "oauth-fe", "--dry-run"))
    assert "--env-version 5" in line


def test_new_cluster_with_a_runtime():
    line = _args(
        _run(
            "--new-cluster",
            "18.x-scala2.13",
            "--profile",
            "oauth-fe",
            "--wheel",
            "/Volumes/a/b/c/w5.whl",
            "--ws-dir",
            "/Users/x/jobs/geobrix/gpq/dbr18",
            "--dry-run",
        )
    )
    assert "--new-cluster 18.x-scala2.13" in line and "--wheel /Volumes/a/b/c/w5.whl" in line
    assert "--ws-dir /Users/x/jobs/geobrix/gpq/dbr18" in line


def test_run_name_is_passed_on():
    line = _args(_run("--serverless", "--profile", "oauth-fe", "--run-name", "sl6 suite", "--dry-run"))
    assert "--run-name sl6 suite" in line


def test_new_cluster_default_runtime():
    assert "--new-cluster 19.x-scala2.13" in _args(_run("--new-cluster", "--profile", "oauth-fe", "--dry-run"))


def test_new_cluster_without_a_runtime_before_another_option():
    line = _args(_run("--new-cluster", "--profile", "oauth-fe", "--path", "formats/", "--dry-run"))
    assert "--new-cluster 19.x-scala2.13" in line and "--profile oauth-fe" in line


def test_existing_cluster_is_unchanged():
    assert "--existing-cluster-id 0123-456789-abcdefgh" in _args(
        _run("--cluster-id", "0123-456789-abcdefgh", "--profile", "oauth-fe", "--dry-run")
    )


def test_refusals():
    r = _run("--serverless", "--dry-run")
    assert r.returncode != 0 and "profile" in (r.stdout + r.stderr)
    r = _run("--serverless", "--cluster-id", "x", "--profile", "p", "--dry-run")
    assert r.returncode != 0 and "one of --cluster-id, --new-cluster, --serverless" in (r.stdout + r.stderr)
    r = _run("--serverless", "--new-cluster", "--profile", "p", "--dry-run")
    assert r.returncode != 0 and "one of --cluster-id, --new-cluster, --serverless" in (r.stdout + r.stderr)


def test_dry_run_needs_a_databricks_target():
    r = _run("--dry-run")
    assert r.returncode != 0 and "--dry-run" in (r.stdout + r.stderr)
