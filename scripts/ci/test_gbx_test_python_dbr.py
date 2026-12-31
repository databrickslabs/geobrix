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


def test_serverless_extras_and_extra_deps_append_to_pytest():
    line = _args(
        _run(
            "--serverless",
            "--profile",
            "oauth-fe",
            "--extras",
            "zarr,vizx",
            "--extra-deps",
            "obstore>=0.11,<0.13",
            "--dry-run",
        )
    )
    assert "--extra-deps pytest,obstore>=0.11,<0.13" in line and "--extras zarr,vizx" in line


def test_extras_without_serverless_are_refused():
    r = _run("--new-cluster", "--profile", "oauth-fe", "--extras", "zarr", "--dry-run")
    assert r.returncode == 1 and "--serverless" in r.stdout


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


def test_new_cluster_passes_the_jar_on():
    line = _args(
        _run(
            "--new-cluster",
            "17.3.x-scala2.13",
            "--profile",
            "oauth-fe",
            "--wheel",
            "/Volumes/a/b/c/w5.whl",
            "--jar",
            "/Volumes/a/b/c/g.jar",
            "--dry-run",
        )
    )
    assert "--new-cluster 17.3.x-scala2.13" in line and "--jar /Volumes/a/b/c/g.jar" in line


def test_a_jar_without_a_new_cluster_is_refused():
    for target in (["--serverless"], ["--cluster-id", "0101-abc"]):
        r = _run(*target, "--profile", "oauth-fe", "--jar", "/Volumes/a/b/c/g.jar", "--dry-run")
        assert r.returncode == 1 and "--jar goes with --new-cluster" in r.stdout + r.stderr, target


def test_a_spark_conf_is_passed_to_a_new_cluster_run_and_may_repeat():
    line = _args(
        _run(
            "--new-cluster",
            "19.x-scala2.13",
            "--profile",
            "oauth-fe",
            "--spark-conf",
            "spark.sql.session.timeZone=America/New_York",
            "--spark-conf",
            "spark.x.y=a=b",
            "--dry-run",
        )
    )
    assert "--spark-conf spark.sql.session.timeZone=America/New_York --spark-conf spark.x.y=a=b" in line


def test_a_spark_conf_without_a_new_cluster_is_refused():
    for target in (["--serverless"], ["--cluster-id", "0101-abc"]):
        r = _run(*target, "--profile", "oauth-fe", "--spark-conf", "spark.x=1", "--dry-run")
        assert r.returncode == 1 and "--spark-conf goes with --new-cluster" in r.stdout + r.stderr, target


def test_the_notebook_packs_the_tests_and_the_doc_test_twins():
    r = _run("--serverless", "--profile", "oauth-fe", "--dry-run")
    assert r.returncode == 0, r.stdout + r.stderr
    packed = [line for line in r.stdout.splitlines() if line.startswith("PACKED: ")]
    assert packed, r.stdout
    n = int(packed[0].split()[1])
    expected = 1 + sum(
        1
        for p in (ROOT / "docs" / "tests-dbr" / "python").rglob("*")
        if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"
    )
    names = ("native_spatial_types_examples.py", "zarr_cube_sql_examples.py")
    twins = [t for t in names if (ROOT / "docs" / "tests" / "python" / "api" / t).is_file()]
    assert n == expected + len(twins)
    for t in names:
        assert (f"twin: tests/python/api/{t}" in packed[0]) == (t in twins)


def _notebook(*args):
    """The generated notebook of a run: ``--dry-run`` removes it, so the packer's own output is read from a patched copy."""
    import json
    import re

    text = SH.read_text()
    text = text.replace('rm -rf "$GEN_DIR"\n        exit 0', 'cp "$NOTEBOOK" "$GBX_TEST_NOTEBOOK_OUT"\n        rm -rf "$GEN_DIR"\n        exit 0')
    assert "GBX_TEST_NOTEBOOK_OUT" in text
    import os
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        script = Path(d) / "run.sh"
        script.write_text(text.replace('SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"', f'SCRIPT_DIR="{SH.parent}"'))
        out = Path(d) / "nb.ipynb"
        r = subprocess.run(["bash", str(script), *args], capture_output=True, text=True, cwd=ROOT, timeout=120, env={**os.environ, "GBX_TEST_NOTEBOOK_OUT": str(out)})
        assert r.returncode == 0, r.stdout + r.stderr
        return json.loads(out.read_text())


def test_a_classic_run_installs_extra_deps_in_a_first_pip_cell_and_sets_env():
    nb = _notebook("--new-cluster", "--profile", "oauth-fe", "--extra-deps", "zarr>=3.4.1,<3.5,obstore>=0.11", "--env", "GBX_ZARR_E2E_KEEP=keep_1", "--dry-run")
    first = "".join(nb["cells"][0]["source"])
    assert first.startswith("%pip install -q ") and "'zarr>=3.4.1,<3.5'" in first and "'obstore>=0.11'" in first
    runner = "".join(nb["cells"][1]["source"])
    assert "os.environ['GBX_ZARR_E2E_KEEP'] = 'keep_1'" in runner


def test_serverless_gets_no_pip_cell_and_no_env_by_default():
    nb = _notebook("--serverless", "--profile", "oauth-fe", "--extra-deps", "obstore>=0.11", "--dry-run")
    assert len(nb["cells"]) == 1 and "GBX_ZARR_E2E_KEEP" not in "".join(nb["cells"][0]["source"])


def test_extra_deps_keep_a_specifiers_commas_and_an_extras_list():
    nb = _notebook(
        "--new-cluster", "--profile", "oauth-fe", "--extra-deps", "zarr>=3.4.1,<3.5,pkg[a,b]>=1,<2,other[c],last", "--dry-run"
    )
    first = "".join(nb["cells"][0]["source"])
    assert first == "%pip install -q 'zarr>=3.4.1,<3.5' 'pkg[a,b]>=1,<2' 'other[c]' last\n"


def test_a_bare_env_name_is_refused_with_a_fix():
    for bad in ("GBX_X", "=v", ""):
        r = _run("--new-cluster", "--profile", "oauth-fe", "--env", bad, "--dry-run")
        assert r.returncode == 1 and "--env needs K=V" in r.stdout and "Fix:" in r.stdout, (bad, r.stdout)
    r = _run("--new-cluster", "--profile", "oauth-fe", "--env", "A=b=c", "--dry-run")
    assert r.returncode == 0, r.stdout


def test_the_env_warning_is_in_help_and_the_registration():
    assert "never pass a secret" in _run("--help").stdout
    assert "never pass a secret" in (ROOT / "scripts" / "commands" / "gbx-test-python-dbr.md").read_text()
