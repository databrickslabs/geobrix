"""Tests for fixes to the gbx:test:* commands: parity discovery, doc-test isolation, locale.

Each command runs from a scratch copy of scripts/commands/ against a fake `docker` (see
conftest.py's ContainerSandbox): nothing reaches a daemon, and the work a command would send
into the container (pytest, Maven) is recorded instead of run.
"""

import base64
import json
import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import REPO_ROOT, gbx_packages

TEST_ROOT = REPO_ROOT / "python" / "geobrix" / "test"
PARITY_RE = re.compile(r"python3 -m pytest /root/geobrix/(\S+) ")

# Suites the parity gate deliberately does not run, and why (see gbx-test-parity.md).
EXCLUDED = {
    "python/geobrix/test/ds/test_vector_writer_parity.py",  # light-only round trip
    "python/geobrix/test/ds/test_writer_parity.py",  # light-only round trip
    "python/geobrix/test/ds/test_reader_parity.py",  # light-only reader check, not a tier comparison
}


def _repo_rel(path: Path) -> str:
    return path.relative_to(REPO_ROOT).as_posix()


def _parity_sandbox(sandbox, test_tree: Path):
    """A sandbox whose python/geobrix/test is `test_tree` and that has a staged JAR."""
    geobrix = sandbox.root / "python" / "geobrix"
    (geobrix / "lib").mkdir(parents=True)
    (geobrix / "lib" / "geobrix-0.0.0-jar-with-dependencies.jar").write_text("jar")
    if test_tree.is_symlink() or not test_tree.exists():
        raise AssertionError("pass a real directory")
    (geobrix / "test").symlink_to(test_tree)
    return sandbox


def _run_parity(sandbox, *args):
    res = sandbox.run(
        "gbx-test-parity.sh",
        "--skip-build",
        *args,
        FAKE_DOCKER_EXEC_STDOUT="== 3 passed in 1.00s ==",
    )
    ran = [m.group(1) for c in sandbox.execs() for m in [PARITY_RE.search(c[-1])] if m]
    return res, ran


# ------------------------------------------------------------------- parity: discovery


def test_the_default_run_covers_every_test_parity_file_in_the_repo(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)
    every = {_repo_rel(p) for p in TEST_ROOT.rglob("test_parity*.py")}
    # Not a count of today's files (they come and go): a floor that only catches a glob matching nothing.
    assert len(every) >= 5

    res, ran = _run_parity(sandbox)

    assert res.returncode == 0, res.output
    assert every - set(ran) == set(), "the default parity run skipped these suites"
    assert len(ran) == len(set(ran))  # each suite once


def test_the_default_run_covers_the_cross_tier_suites_that_need_the_jar(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)
    cross_tier = {_repo_rel(p) for p in TEST_ROOT.rglob("*_cross_tier.py")}
    assert len(cross_tier) >= 3  # netcdf, the family harness (it holds the engine rows), proximity

    res, ran = _run_parity(sandbox)

    assert cross_tier - set(ran) == set()


def test_the_default_run_keeps_the_suites_the_old_list_named(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)

    res, ran = _run_parity(sandbox)

    for old in (
        "python/geobrix/test/pyvx/test_parity_tin.py",
        "python/geobrix/test/pygx/test_parity_bng.py",
        "python/geobrix/test/ds/test_netcdf_cross_tier.py",
    ):
        assert old in ran, old


def test_the_default_run_skips_only_the_documented_exclusions(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)
    candidates = {
        _repo_rel(p)
        for pattern in ("test_parity*.py", "test_*_parity.py", "*_cross_tier.py")
        for p in TEST_ROOT.rglob(pattern)
    }

    res, ran = _run_parity(sandbox)

    assert candidates - set(ran) == EXCLUDED
    assert all((REPO_ROOT / e).exists() for e in EXCLUDED)  # no stale exclusion


def test_a_new_parity_suite_is_picked_up_without_editing_the_command(sandbox, tmp_path):
    tree = tmp_path / "tests"
    (tree / "pyrx").mkdir(parents=True)
    (tree / "pyrx" / "test_parity_brand_new.py").write_text("def test_x(): pass\n")
    (tree / "pyrx" / "test_unrelated.py").write_text("def test_y(): pass\n")
    _parity_sandbox(sandbox, tree)

    res, ran = _run_parity(sandbox)

    assert ran == ["python/geobrix/test/pyrx/test_parity_brand_new.py"]


# ----------------------------------------------------------------- parity: --path


def test_path_is_repeatable_and_runs_exactly_those_suites_in_order(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)
    a = "python/geobrix/test/pyvx/test_parity_tin.py"
    b = "python/geobrix/test/pygx/test_parity_bng.py"

    res, ran = _run_parity(sandbox, "--path", a, "--path", b)

    assert res.returncode == 0, res.output
    assert ran == [a, b]


def test_a_path_directory_runs_the_parity_suites_under_it(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)

    res, ran = _run_parity(sandbox, "--path", "python/geobrix/test/pyvx/")

    assert ran and all(r.startswith("python/geobrix/test/pyvx/") for r in ran)
    assert "python/geobrix/test/pyvx/test_parity_tin.py" in ran


def test_a_repeated_path_runs_once(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)
    a = "python/geobrix/test/pyvx/test_parity_tin.py"

    res, ran = _run_parity(sandbox, "--path", a, "--path", a)

    assert ran == [a]


def test_a_missing_path_fails_the_run(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)

    res, ran = _run_parity(sandbox, "--path", "python/geobrix/test/pyvx/test_nope.py")

    assert res.returncode == 1 and "No such suite file" in res.output and ran == []


def test_a_dot_slash_path_still_honours_the_documented_exclusions(sandbox):
    _parity_sandbox(sandbox, TEST_ROOT)

    res, ran = _run_parity(sandbox, "--path", "./python/geobrix/test/ds/")

    assert ran, res.output
    assert not set(ran) & EXCLUDED, "the exclusions were defeated by the ./ prefix"
    assert all(not r.startswith("./") for r in ran)


def test_a_parity_skip_names_missing_sample_data_when_that_is_why(sandbox):
    # Newly discovered suites skip wholesale when the container has no sample-data mounts; the
    # failure said only "0 tests passed", not why. The command runs pytest with --color=yes, so
    # the report it reads back is COLOURED (ESC[33mSKIPPED ESC[0m ...), and a '^SKIPPED' grep on
    # it matches nothing. So this test runs the REAL command string the script sends to the
    # container (the fake docker executes it, on a coloured report the test wrote): stripping
    # the colour anywhere but inside that command fails here.
    _parity_sandbox(sandbox, TEST_ROOT)
    path = ("--path", "python/geobrix/test/ds/test_netcdf_cross_tier.py")
    report = sandbox.root / "target" / "parity-test_netcdf_cross_tier.txt"
    report.parent.mkdir()
    yellow, bold, reset = "\x1b[33m", "\x1b[1m", "\x1b[0m"

    def run(reason):
        report.write_text(
            "python/geobrix/test/ds/test_netcdf_cross_tier.py::test_a "
            f"{yellow}SKIPPED{reset}{yellow} (reason){reset}\n"
            f"{yellow}=== short test summary info ==={reset}\n"
            f"{yellow}SKIPPED{reset} [2] python/geobrix/test/ds/test_netcdf_cross_tier.py:67: {reason}\n"
            f"{yellow}=============== {bold}2 skipped{reset}{yellow} in 1.00s ==============={reset}\n"
        )
        return sandbox.run(
            "gbx-test-parity.sh",
            "--skip-build",
            *path,
            FAKE_DOCKER_RUN_MATCHING="tail -6",
        )

    res = run("sample not mounted: /Volumes/x")
    assert res.returncode == 1
    assert "sample data missing" in res.output and "sample-data mounts" in res.output

    res = run("could not import 'mapbox_vector_tile' (sample of one)")
    assert res.returncode == 1 and "sample data missing" not in res.output
    assert "2 skipped" in res.output  # it still read the (coloured) summary


def test_partial_skips_are_not_reported_as_did_not_run(sandbox):
    # A file with some passes and some skips (the Rust variant has no aarch64 build) ran: the
    # report said "did NOT RUN ... 0 tests passed" for it, as if nothing had. "did NOT RUN" is for
    # a file where EVERY collected test skipped (or none were collected); a partial skip still
    # fails the gate but states the counts.
    _parity_sandbox(sandbox, TEST_ROOT)
    path = ("--path", "python/geobrix/test/ds/test_netcdf_cross_tier.py")
    report = sandbox.root / "target" / "parity-test_netcdf_cross_tier.txt"
    report.parent.mkdir()

    def run(summary):
        report.write_text(f"=== short test summary info ===\nSKIPPED [3] x.py:1: no aarch64 build\n{summary}\n")
        return sandbox.run(
            "gbx-test-parity.sh",
            "--skip-build",
            *path,
            FAKE_DOCKER_RUN_MATCHING="tail -6",
        )

    res = run("=== 29 passed, 3 skipped in 1.00s ===")
    assert res.returncode == 1  # a skipped test is still not a passing gate
    assert "did NOT RUN" not in res.output
    assert "29 passed, 3 skipped" in res.output

    res = run("=== 3 skipped in 1.00s ===")
    assert res.returncode == 1
    assert "did NOT RUN" in res.output


def test_skips_an_oracle_table_selection_leaves_out_are_not_a_gate_miss(sandbox):
    # With GBX_ORACLE_TABLES set the family harness skips the tables it leaves out, with the reason
    # "GBX_ORACLE_TABLES leaves out <table>". pytest folds equal reasons into one "SKIPPED [n]" line,
    # so the gate sums the bracketed counts and subtracts them from the "N skipped" total; any other
    # skip still counts. The command string is the real one (the fake docker runs it on a written report).
    _parity_sandbox(sandbox, TEST_ROOT)
    path = ("--path", "python/geobrix/test/manager/test_family_cross_tier.py")
    report = sandbox.root / "target" / "parity-test_family_cross_tier.txt"
    report.parent.mkdir()

    def run(skips, summary):
        report.write_text("=== short test summary info ===\n" + "".join(f"SKIPPED [{n}] x.py:1: {why}\n" for n, why in skips) + f"{summary}\n")
        return sandbox.run("gbx-test-parity.sh", "--skip-build", *path, FAKE_DOCKER_RUN_MATCHING="tail -6")

    # 5 + 2 skips are the selection's: 12 passed and nothing else missing is a pass
    res = run([(5, "GBX_ORACLE_TABLES leaves out MVP_H"), (2, "GBX_ORACLE_TABLES leaves out MVP_G")], "=== 12 passed, 7 skipped in 1.00s ===")
    assert res.returncode == 0, res.output
    assert "12 test(s) actually ran" in res.output

    # one skip of another reason beside the selection's still fails the gate, and names the remainder
    res = run([(5, "GBX_ORACLE_TABLES leaves out MVP_H"), (1, "no aarch64 build")], "=== 12 passed, 6 skipped in 1.00s ===")
    assert res.returncode == 1
    assert "12 passed, 1 skipped" in res.output


# --------------------------------------------------- python-docs: single-file isolation


def _docs_run_cmd(sandbox, *args):
    sandbox.run("gbx-test-python-docs.sh", "--skip-build", *args)
    return [c[-1] for c in sandbox.execs() if "pytest" in c[-1]][-1]


@pytest.mark.parametrize(
    "args, doc_dir",
    [
        (["--path", "api/test_rasterx_functions_sql.py"], "api"),
        (["--test", "api/test_rasterx_functions_sql.py::test_x"], "api"),
        (["--path", "readers/test_one.py"], "readers"),
    ],
    ids=["path-file", "test-nodeid", "other-dir"],
)
def test_a_single_file_target_gets_its_directory_on_pythonpath(sandbox, args, doc_dir):
    run_cmd = _docs_run_cmd(sandbox, *args)

    base = "/root/geobrix/docs/tests/python"
    # The sibling example modules (`from _fixtures import ...`) resolve as they do when the
    # whole directory is collected: the file's directory first, then its parent.
    assert f"export PYTHONPATH={base}/{doc_dir}:{base}" in run_cmd


@pytest.mark.parametrize(
    "args",
    [["--suite", "api"], ["--path", "api/"], []],
    ids=["suite", "directory", "default"],
)
def test_a_directory_target_leaves_pythonpath_alone(sandbox, args):
    assert "PYTHONPATH" not in _docs_run_cmd(sandbox, *args)


def test_two_targets_in_one_python_docs_run_are_refused_not_run_as_the_last(sandbox):
    res = sandbox.run(
        "gbx-test-python-docs.sh", "--skip-build", "--path", "a.py", "--path", "b.py"
    )

    assert res.returncode == 1
    assert "One target per run" in res.output and "Fix:" in res.output
    assert not [c for c in sandbox.execs() if "pytest" in c[-1]]


# -------------------------------------------------------------- scala: non-ASCII paths


def test_scala_runs_pass_a_utf8_locale_to_the_container(sandbox):
    sandbox.run("gbx-test-scala.sh", "--suite", "com.databricks.labs.gbx.util.*")
    sandbox.run("gbx-test-scala.sh", "--by-package")

    maven = [
        (c, e)
        for c, e in zip(sandbox.execs(), sandbox.exec_envs())
        if "mvn test" in c[-1]
    ]
    assert len(maven) == 1 + len(gbx_packages())  # the single run, then one per package
    # The JVM derives sun.jnu.encoding from the locale; without one, non-ASCII file names
    # cannot be encoded and the tests that use them are cancelled.
    assert all(e.get("LC_ALL") == "C.UTF-8" for _, e in maven), [e for _, e in maven]


def test_the_scala_package_list_is_one_list_in_the_scripts_and_the_ci_matrices():
    # A package added or dropped in one place and not the others leaves a package untested in CI
    # (or a matrix shard with no tests); the scripts and both Scala matrices name the same set.
    packages = gbx_packages("gbx-test-scala.sh")
    assert gbx_packages("gbx-coverage-scala.sh") == packages
    for wf in ("build_scala_by_package.yml", "codecov-scala-parallel.yml"):
        text = (REPO_ROOT / ".github" / "workflows" / wf).read_text()
        matrix = re.search(r"^\s*package: \[([^\]]+)\]", text, re.M).group(1)
        assert [p.strip() for p in matrix.split(",")] == packages, wf


@pytest.mark.parametrize(
    "command, args",
    [
        ("gbx-test-scala-docs.sh", []),
        ("gbx-coverage-scala.sh", []),
        ("gbx-coverage-scala.sh", ["--by-package"]),
        ("gbx-coverage-scala-package.sh", ["rasterx"]),
        ("gbx-coverage-scala-docs.sh", []),
        ("gbx-bench-heavyweight.sh", ["--functions", "gbx_rst_x"]),
    ],
    ids=[
        "scala-docs",
        "coverage",
        "coverage-by-package",
        "coverage-package",
        "coverage-docs",
        "bench",
    ],
)
def test_every_maven_test_run_gets_the_utf8_locale(sandbox, command, args):
    # gbx:test:scala had it; the other Maven test runs cancelled the non-ASCII file-name tests
    # (NodeFilePathUtilTest) for want of a locale, so coverage and the suite disagreed.
    sandbox.run(command, *args)

    maven = [
        (c, e)
        for c, e in zip(sandbox.execs(), sandbox.exec_envs())
        if re.search(
            r"\bmvn (clean )?(scoverage:(test|integration-check)|test)\b", c[-1]
        )
    ]
    assert maven, sandbox.execs()
    for c, e in maven:
        assert e.get("LC_ALL") == "C.UTF-8" or "export LC_ALL=C.UTF-8" in c[-1], c[-1]


# ------------------------------------- light-tier tests run natively on the host (no container)


def _fake_venv(sandbox, venv=None):
    """A venv (default `.venv-pyrx`) whose python records the PySpark worker settings and args."""
    venv = venv or sandbox.root / ".venv-pyrx"
    bin_dir = venv / "bin"
    bin_dir.mkdir(parents=True)
    log = venv / "calls.log"
    python = bin_dir / "python"
    python.write_text(
        "#!/bin/sh\n"
        f'printf "%s|%s|%s\\n" "$PYSPARK_PYTHON" "$PYSPARK_DRIVER_PYTHON" "$*" >> "{log}"\n'
        f'printf "%s\\n" "$TZ" >> "{log}.tz"\n'
        f'printf "%s\\n" "$PYTHONPYCACHEPREFIX" >> "{log}.pycache"\n'
        f'printf "%s\\n" "$@" > "{log}.argv"\n'  # one word per line: the last call's arguments
        '[ "$1" = "-" ] && cat > /dev/null\n'
        'exit "${FAKE_PYTHON_RC:-0}"\n'
    )
    python.chmod(0o755)
    (bin_dir / "activate").write_text(f'export PATH="{bin_dir}:$PATH"\n')
    return python, log


def _last_python_call(log):
    workers, driver, argv = log.read_text().splitlines()[-1].split("|", 2)
    return workers, driver, argv


def test_the_host_run_starts_spark_workers_on_the_venv_python(sandbox):
    python, log = _fake_venv(sandbox)

    # A caller's shell may export another interpreter; workers on it fail the version check.
    res = sandbox.run(
        "gbx-test-pyrx.sh",
        "--path",
        "python/geobrix/test/zarr/test_write.py",
        PYSPARK_PYTHON="/usr/bin/python3",
    )

    assert res.returncode == 0, res.output
    workers, driver, argv = _last_python_call(log)
    assert Path(workers).resolve() == Path(driver).resolve() == python.resolve()
    assert "-m pytest python/geobrix/test/zarr/test_write.py" in argv
    assert sandbox.execs() == []  # the host run never reaches the container


def test_the_host_run_keeps_its_bytecode_out_of_the_tree_the_container_shares(sandbox):
    """pytest's rewritten test modules keep the absolute path of the file they were compiled from: one the host compiled
    ran in the container with /Users/... as its source path, and a test reading its own source found none."""
    python, log = _fake_venv(sandbox)

    res = sandbox.run("gbx-test-pyrx.sh", "--path", "python/geobrix/test/zarr/test_write.py")

    assert res.returncode == 0, res.output
    prefix = Path(str(log) + ".pycache").read_text().strip()
    assert Path(prefix) == python.parent.parent / "pycache"


def _last_m(words):
    """The word after the last `-m` (the first is `python -m pytest`)."""
    return words[len(words) - words[::-1].index("-m")]


def test_markers_narrow_the_default_and_pytest_addopts_reaches_pytest(sandbox):
    # `-m "not delta"` must work through the commands, as one pytest argument, without
    # re-admitting the integration tests the default excludes.
    python, log = _fake_venv(sandbox)
    argv = Path(str(log) + ".argv")
    path = "python/geobrix/test/zarr/test_keys.py"

    sandbox.run("gbx-test-pyrx.sh", "--path", path, "--markers", "not delta")
    words = argv.read_text().splitlines()
    assert _last_m(words) == "((not integration) and (not perf)) and (not delta)"

    sandbox.run("gbx-test-light.sh", "--path", path, "--markers", "slow or fast")
    words = argv.read_text().splitlines()
    assert _last_m(words) == "((not integration) and (not perf)) and (slow or fast)"

    sandbox.run("gbx-test-pyrx.sh", "--path", path)  # no --markers: the unit loop skips perf
    words = argv.read_text().splitlines()
    assert _last_m(words) == "(not integration) and (not perf)"

    sandbox.run("gbx-test-pyrx.sh", "--path", path, "--perf")  # opt in to the perf cases
    words = argv.read_text().splitlines()
    assert _last_m(words) == "not integration"

    sandbox.run("gbx-test-pyrx.sh", "--path", path, "--with-integration")  # opt in to the network tests
    words = argv.read_text().splitlines()
    assert _last_m(words) == "not perf"

    # Both opt-ins leave nothing to exclude: pytest gets an empty -m, which selects everything.
    sandbox.run("gbx-test-pyrx.sh", "--path", path, "--perf", "--with-integration")
    words = argv.read_text().splitlines()
    assert _last_m(words) == ""

    # --docker: the marker is still one word in the container's command, and the caller's
    # PYTEST_ADDOPTS (--durations, --junitxml) is passed into the container.
    sandbox.run(
        "gbx-test-pyrx.sh",
        *("--docker", "--path", path, "--markers", "not delta"),
        PYTEST_ADDOPTS="--durations=5",
    )
    command, env = [
        (c, e)
        for c, e in zip(sandbox.execs(), sandbox.exec_envs())
        if "pytest" in c[-1]
    ][-1]
    words = shlex.split(command[-1])
    assert _last_m(words) == "((not integration) and (not perf)) and (not delta)"
    assert env["PYTEST_ADDOPTS"] == "--durations=5"


def test_a_native_payload_reaches_the_container_pytest_runs(sandbox):
    # GBX_NATIVE_ROOT names a payload under the checkout (relative or absolute): the container's pytest gets its
    # /root/geobrix path, on the light run, on gbx:test:python's and on the parity run; unset, nothing is passed.
    # GBX_NATIVE_PTH=0 goes with it: the image's startup .pth would put the image's own bindings first on sys.path.
    path = "python/geobrix/test/zarr/test_keys.py"

    def pytest_env():
        return [e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "pytest" in c[-1]][-1]

    sandbox.run("gbx-test-pyrx.sh", "--docker", "--path", path, GBX_NATIVE_ROOT="build/env-wheel/env6/payload")
    assert pytest_env()["GBX_NATIVE_ROOT"] == "/root/geobrix/build/env-wheel/env6/payload"
    assert pytest_env()["GBX_NATIVE_PTH"] == "0"
    sandbox.run("gbx-test-pyrx.sh", "--docker", "--path", path)
    assert "GBX_NATIVE_ROOT" not in pytest_env() and "GBX_NATIVE_PTH" not in pytest_env()
    tree = sandbox.root / "t"
    tree.mkdir()
    (tree / "test_x_cross_tier.py").write_text("def test_x():\n    pass\n")
    _parity_sandbox(sandbox, tree)
    payload = str(sandbox.root / "build" / "env-wheel" / "env6" / "payload")
    res = sandbox.run(
        "gbx-test-parity.sh", "--skip-build", GBX_NATIVE_ROOT=payload,
        FAKE_DOCKER_EXEC_STDOUT="== 3 passed in 1.00s ==",
    )
    assert res.returncode == 0, res.output
    assert pytest_env()["GBX_NATIVE_ROOT"] == "/root/geobrix/build/env-wheel/env6/payload"
    assert pytest_env()["GBX_NATIVE_PTH"] == "0"
    # gbx:test:python passes them too (the parity sandbox above staged a JAR, its heavy-tier precondition)
    py_path = "python/geobrix/test/pyrx/test_x.py"
    res = sandbox.run("gbx-test-python.sh", "--path", py_path, GBX_NATIVE_ROOT="build/env-wheel/env6/payload")
    assert res.returncode == 0, res.output
    assert pytest_env()["GBX_NATIVE_ROOT"] == "/root/geobrix/build/env-wheel/env6/payload"
    assert pytest_env()["GBX_NATIVE_PTH"] == "0"
    sandbox.run("gbx-test-python.sh", "--path", py_path)
    assert "GBX_NATIVE_ROOT" not in pytest_env() and "GBX_NATIVE_PTH" not in pytest_env()


def test_the_oracle_table_selection_reaches_the_container_pytest_runs(sandbox):
    # GBX_ORACLE_TABLES (the family harness's table selection) is passed into the container's pytest unchanged, on the
    # parity run and on the light --docker run; unset, nothing is passed.
    def pytest_env():
        return [e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "pytest" in c[-1]][-1]

    tree = sandbox.root / "t"
    tree.mkdir()
    (tree / "test_x_cross_tier.py").write_text("def test_x():\n    pass\n")
    _parity_sandbox(sandbox, tree)
    for env in ({"GBX_ORACLE_TABLES": "GRID_SCALAR"}, {}):
        res = sandbox.run("gbx-test-parity.sh", "--skip-build", FAKE_DOCKER_EXEC_STDOUT="== 3 passed in 1.00s ==", **env)
        assert res.returncode == 0, res.output
        assert pytest_env().get("GBX_ORACLE_TABLES") == env.get("GBX_ORACLE_TABLES")
    path = "python/geobrix/test/zarr/test_keys.py"
    sandbox.run("gbx-test-pyrx.sh", "--docker", "--path", path, GBX_ORACLE_TABLES="GRID_SCALAR,GRID_ARRAY")
    assert pytest_env()["GBX_ORACLE_TABLES"] == "GRID_SCALAR,GRID_ARRAY"
    sandbox.run("gbx-test-pyrx.sh", "--docker", "--path", path)
    assert "GBX_ORACLE_TABLES" not in pytest_env()


def test_pytest_addopts_reaches_the_gbx_test_python_container_run(sandbox):
    # The caller's PYTEST_ADDOPTS (--durations, --junitxml) is passed into the container's pytest, as gbx:test:pyrx does.
    lib = sandbox.root / "python" / "geobrix" / "lib"
    lib.mkdir(parents=True)
    (lib / "geobrix-0.0.0-jar-with-dependencies.jar").write_text("jar")
    res = sandbox.run(
        "gbx-test-python.sh",
        *("--path", "python/geobrix/test/manager/test_x.py"),
        PYTEST_ADDOPTS="--durations=5",
    )
    assert res.returncode == 0, res.output
    env = [e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "pytest" in c[-1]][-1]
    assert env["PYTEST_ADDOPTS"] == "--durations=5"

    # the phased run (no --path) passes it to every phase's pytest; unset, nothing is passed
    for action in ("python_build", "pyrx_build"):
        dest = sandbox.root / ".github" / "actions" / action / "action.yml"
        dest.parent.mkdir(parents=True)
        dest.write_text((REPO_ROOT / ".github" / "actions" / action / "action.yml").read_text())

    def phase_envs():
        return [e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "pytest" in c[-1]]

    before = len(phase_envs())
    sandbox.run("gbx-test-python.sh", PYTEST_ADDOPTS="--durations=7")
    phases = phase_envs()[before:]
    assert len(phases) == 2 and all(e["PYTEST_ADDOPTS"] == "--durations=7" for e in phases)
    before = len(phase_envs())
    sandbox.run("gbx-test-python.sh")
    phases = phase_envs()[before:]
    assert len(phases) == 2 and all("PYTEST_ADDOPTS" not in e for e in phases)


def test_heavy_ci_env_loads_the_blocking_plugin_and_runs_only_the_heavy_phase(sandbox):
    # --heavy-ci-env puts the plugin on pytest's command line (and its dir on PYTHONPATH, since -p resolves before
    # pytest reads `pythonpath`), for --path and for the phased run, which then has no light phase.
    lib = sandbox.root / "python" / "geobrix" / "lib"
    lib.mkdir(parents=True)
    (lib / "geobrix-0.0.0-jar-with-dependencies.jar").write_text("jar")
    for action in ("python_build", "pyrx_build"):
        dest = sandbox.root / ".github" / "actions" / action / "action.yml"
        dest.parent.mkdir(parents=True)
        dest.write_text((REPO_ROOT / ".github" / "actions" / action / "action.yml").read_text())

    def pytest_commands():
        return [c[-1] for c in sandbox.execs() if "python3 -m pytest" in c[-1]]

    plugin = REPO_ROOT / "python" / "geobrix" / "test" / "_plugins" / "heavy_ci_env.py"
    assert plugin.is_file()
    path = "python/geobrix/test/gridx/test_x.py"
    res = sandbox.run("gbx-test-python.sh", "--heavy-ci-env", "--path", path)
    assert res.returncode == 0, res.output
    (single,) = pytest_commands()
    assert "/root/geobrix/python/geobrix/test/_plugins" in single and "-p heavy_ci_env" in single
    assert f"/root/geobrix/{path}" in single

    sandbox.run("gbx-test-python.sh", "--heavy-ci-env")
    phased = pytest_commands()[1:]
    assert len(phased) == 1 and "-p heavy_ci_env" in phased[0] and "--ignore=test/pyrx" in phased[0]

    sandbox.run("gbx-test-python.sh", "--path", path)  # off by default
    assert "heavy_ci_env" not in pytest_commands()[-1]


def test_a_native_payload_reaches_the_scala_test_jvm(sandbox):
    # The Scala run passes GBX_NATIVE_ROOT (as its /root/geobrix path) beside the locale; unset, nothing is passed.
    def maven_env():
        return [e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "mvn test" in c[-1]][-1]

    sandbox.run("gbx-test-scala.sh", "--suite", "x.Y", GBX_NATIVE_ROOT="build/env-wheel/env6/payload")
    env = maven_env()
    assert env["GBX_NATIVE_ROOT"] == "/root/geobrix/build/env-wheel/env6/payload" and env["LC_ALL"] == "C.UTF-8"
    sandbox.run("gbx-test-scala.sh", "--suite", "x.Y")
    assert "GBX_NATIVE_ROOT" not in maven_env()
    # the per-package loop passes it to every Maven run
    sandbox.run("gbx-test-scala.sh", "--by-package", GBX_NATIVE_ROOT="build/env-wheel/env6/payload")
    by_package = [e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "mvn test" in c[-1]][-len(gbx_packages()) :]
    assert [e.get("GBX_NATIVE_ROOT") for e in by_package] == ["/root/geobrix/build/env-wheel/env6/payload"] * len(
        gbx_packages()
    )


def _markers_of_calls(log):
    """The `-m` expression of every pytest process the fake venv python was started for, in order."""
    calls = [line.split("|", 2)[2] for line in log.read_text().splitlines()]
    return [c.rsplit(" -m ", 1)[1] for c in calls]  # the log joins the words with spaces


def test_the_spark_connect_tests_run_in_a_pytest_process_of_their_own(sandbox):
    # A test that uses the local Connect session cannot share a process with classic-session tests. The conftest marks
    # such tests `connect`; a run whose paths hold any does the others first and the Connect tests second.
    _, log = _fake_venv(sandbox)
    test_dir = sandbox.root / "python" / "geobrix" / "test"
    (test_dir / "manager").mkdir(parents=True)
    (test_dir / "manager" / "test_with_connect.py").write_text(
        "def test_x(spark_connect_local):\n    pass\n"
    )
    (test_dir / "zarr").mkdir()
    (test_dir / "zarr" / "test_plain.py").write_text("def test_y(spark):\n    pass\n")

    res = sandbox.run(
        "gbx-test-pyrx.sh",
        *("--path", "python/geobrix/test/manager/test_with_connect.py"),
        *("--path", "python/geobrix/test/zarr/test_plain.py"),
    )
    assert res.returncode == 0, res.output
    assert _markers_of_calls(log) == [
        "((not integration) and (not perf)) and (not connect)",
        "((not integration) and (not perf)) and (connect)",
    ]
    # The second process collects only the file that uses the fixture: importing the others first would bind the
    # light UDFs to a classic session before the Connect one exists.
    first, second = [c.split("|", 2)[2] for c in log.read_text().splitlines()]
    assert "test_plain.py" in first and "test_with_connect.py" in first
    assert "test_with_connect.py" in second and "test_plain.py" not in second

    log.unlink()  # paths with no Connect test: one process, the markers as before
    res = sandbox.run(
        "gbx-test-pyrx.sh", "--path", "python/geobrix/test/zarr/test_plain.py"
    )
    assert res.returncode == 0, res.output
    assert _markers_of_calls(log) == ["(not integration) and (not perf)"]

    # Only Connect tests selected: the first process collects nothing (5), which is not a failure while the second ran.
    log.unlink()
    res = sandbox.run(
        "gbx-test-pyrx.sh",
        *("--path", "python/geobrix/test/manager/test_with_connect.py"),
        FAKE_PYTHON_RC="5",
    )
    assert res.returncode == 5  # both processes collected nothing here


def test_the_parity_run_leaves_the_spark_connect_tests_out(sandbox):
    # The container has no gRPC client and a parity file's process holds a classic session: a Connect test there can
    # only skip, and a skip fails the gate. Connect tests run in gbx:test:pyrx.
    tree = sandbox.root / "t"  # a one-file tree is enough to reach the pytest line
    tree.mkdir()
    (tree / "test_x_cross_tier.py").write_text("def test_x():\n    pass\n")
    _parity_sandbox(sandbox, tree)
    res, ran = _run_parity(sandbox)
    assert res.returncode == 0, res.output
    pytest_lines = [c[-1] for c in sandbox.execs() if PARITY_RE.search(c[-1])]
    assert pytest_lines and all("-m 'not connect'" in c for c in pytest_lines)


def test_a_run_that_selects_nothing_says_which_cases_are_skipped(sandbox):
    # A file whose only tests are perf- or integration-marked exits 5 (no tests collected) with no other sign why.
    _fake_venv(sandbox)
    path = "python/geobrix/test/pygx/test_geomk_golden.py"

    res = sandbox.run("gbx-test-pyrx.sh", "--path", path, FAKE_PYTHON_RC="5")
    assert res.returncode == 5 and "--perf" in res.output.split("exit code: 5")[-1]

    res = sandbox.run("gbx-test-pyrx.sh", "--path", path, "--perf", FAKE_PYTHON_RC="5")
    assert res.returncode == 5 and "--perf" not in res.output.split("exit code: 5")[-1]
    assert "--with-integration" in res.output.split("exit code: 5")[-1]  # integration still skipped

    res = sandbox.run(
        "gbx-test-pyrx.sh",
        *("--path", path, "--perf", "--with-integration"),
        FAKE_PYTHON_RC="5",
    )
    hint = res.output.split("exit code: 5")[-1]
    assert res.returncode == 5 and "--perf" not in hint and "--with-integration" not in hint


def test_spatial_types_runs_the_spatial_types_marker_in_the_pyspark_42_venv(sandbox):
    # --spatial-types: the connector venv (PySpark 4.2), the `spatial_types` marker ANDed with the default, its test dir
    python, log = _fake_venv(sandbox, sandbox.root / ".venv-connectors")
    argv = Path(str(log) + ".argv")

    res = sandbox.run("gbx-test-pyrx.sh", "--spatial-types")

    assert res.returncode == 0, res.output
    workers, driver, args = _last_python_call(log)
    assert Path(workers).resolve() == Path(driver).resolve() == python.resolve()
    assert "-m pytest python/geobrix/test/spatial_types/" in args
    assert _last_m(argv.read_text().splitlines()) == "((not integration) and (not perf)) and (spatial_types)"
    assert sandbox.execs() == []  # the host run never reaches the container

    # --markers narrows it further; --path replaces the default dir
    sandbox.run("gbx-test-pyrx.sh", "--spatial-types", "--markers", "not delta", "--path", "python/geobrix/test/spatial_types/test_x.py")
    words = argv.read_text().splitlines()
    assert _last_m(words) == "((not integration) and (not perf)) and (spatial_types and (not delta))"
    assert "python/geobrix/test/spatial_types/test_x.py" in words


def test_spatial_types_prefers_the_spatial_venv_to_the_connector_venv(sandbox):
    # .venv-spatial (gbx:venv:sync --spatial: the CI shard's lock, with the oracle tables' dependencies) wins when it exists
    connectors, connectors_log = _fake_venv(sandbox, sandbox.root / ".venv-connectors")
    spatial, spatial_log = _fake_venv(sandbox, sandbox.root / ".venv-spatial")

    res = sandbox.run("gbx-test-pyrx.sh", "--spatial-types")

    assert res.returncode == 0, res.output
    workers, _driver, _args = _last_python_call(spatial_log)
    assert Path(workers).resolve() == spatial.resolve()
    assert not connectors_log.exists()  # the connector venv is the fallback only


def test_spatial_types_refuses_a_venv_without_the_geometry_type_and_the_container(sandbox):
    python, log = _fake_venv(sandbox, sandbox.root / ".venv-connectors")
    python.write_text("#!/bin/sh\nexit 3\n")  # `import ... GeometryType` fails: PySpark 4.0
    res = sandbox.run("gbx-test-pyrx.sh", "--spatial-types")
    assert res.returncode == 2 and "PySpark 4.2" in res.output and "Fix:" in res.output
    assert not log.exists()  # pytest never started

    res = sandbox.run("gbx-test-pyrx.sh", "--spatial-types", "--docker")
    assert res.returncode == 2 and "Fix: drop --docker" in res.output
    assert sandbox.execs() == []


def test_the_host_run_pins_utc_as_the_container_and_ci_do(sandbox):
    # The container and the CI runners are UTC; a developer's local zone makes the timestamp
    # tests (e.g. test/zarr/test_read.py) fail natively.
    python, log = _fake_venv(sandbox)

    res = sandbox.run(
        "gbx-test-pyrx.sh",
        "--path",
        "python/geobrix/test/zarr/test_read.py",
        TZ="America/New_York",
    )

    assert res.returncode == 0, res.output
    assert Path(str(log) + ".tz").read_text().split() == ["UTC"]

    # GBX_TEST_TZ is the one way to another zone; the caller's TZ is still ignored.
    res = sandbox.run(
        "gbx-test-pyrx.sh",
        "--path",
        "python/geobrix/test/zarr/test_read.py",
        TZ="Asia/Tokyo",
        GBX_TEST_TZ="America/New_York",
    )

    assert res.returncode == 0, res.output
    # (the fake python appends one line per run)
    assert Path(str(log) + ".tz").read_text().split() == ["UTC", "America/New_York"]


CI_ACTION = REPO_ROOT / ".github" / "actions" / "pyrx_build" / "action.yml"


def _ci_light_dirs():
    """The dirs of the light CI phase's pytest line, in the order CI runs them."""
    line = next(
        x
        for x in CI_ACTION.read_text().splitlines()
        if x.strip().startswith("pytest test/")
    )
    return re.findall(r"\btest/(\w+)", line)


def _light_sandbox(sandbox):
    python, log = _fake_venv(sandbox)
    test_dir = sandbox.root / "python" / "geobrix" / "test"
    test_dir.mkdir(parents=True)
    (test_dir / "conftest.py").write_text((TEST_ROOT / "conftest.py").read_text())
    action = sandbox.root / ".github" / "actions" / "pyrx_build" / "action.yml"
    action.parent.mkdir(parents=True)
    action.write_text(CI_ACTION.read_text())
    return log


def _light_dirs_conftest_lists():
    block = re.search(
        r"_LIGHT_TEST_DIRS = \[(.*?)\]", (TEST_ROOT / "conftest.py").read_text(), re.S
    )
    return re.findall(r'"(\w+)"', block.group(1))


def test_the_light_command_runs_every_light_dir_in_the_ci_order(sandbox):
    log = _light_sandbox(sandbox)

    res = sandbox.run("gbx-test-light.sh")

    assert res.returncode == 0, res.output
    _, _, argv = _last_python_call(log)
    ran = [a.rstrip("/") for a in argv.split() if a.startswith("python/geobrix/test/")]
    ci = _ci_light_dirs()
    assert ran == [f"python/geobrix/test/{d}" for d in ci]
    # ... and it covers exactly the dirs the heavy phase ignores.
    assert sorted(ci) == sorted(_light_dirs_conftest_lists())


def test_the_light_command_runs_only_the_paths_it_is_given(sandbox):
    log = _light_sandbox(sandbox)

    res = sandbox.run(
        "gbx-test-light.sh",
        "--path",
        "python/geobrix/test/zarr/test_keys.py",
        "--path",
        "python/geobrix/test/zarr/test_layout.py",
    )

    assert res.returncode == 0, res.output
    _, _, argv = _last_python_call(log)
    ran = [a for a in argv.split() if a.startswith("python/geobrix/test/")]
    assert ran == [
        "python/geobrix/test/zarr/test_keys.py",
        "python/geobrix/test/zarr/test_layout.py",
    ]
    assert sandbox.execs() == []


def _fake_uv(sandbox):
    log = sandbox.root / "uv.log"
    uv = sandbox.bin / "uv"
    uv.write_text(f'#!/bin/sh\necho "$*" >> "{log}"\n')
    uv.chmod(0o755)
    return log


def _fake_lock(sandbox):
    lock = sandbox.root / "python" / "geobrix" / "requirements-light-env6-ci.txt"
    lock.parent.mkdir(parents=True, exist_ok=True)
    lock.write_text("pyspark==4.0.0 \\\n    --hash=sha256:aa\n")
    return lock


def test_venv_sync_installs_the_ci_lock_into_an_existing_venv(sandbox):
    # `uv venv` refuses an existing venv, so the sync must not call it when one is there.
    _fake_venv(sandbox)
    uv_log = _fake_uv(sandbox)
    lock = _fake_lock(sandbox)

    res = sandbox.run("gbx-venv-sync.sh")

    assert res.returncode == 0, res.output
    calls = uv_log.read_text().splitlines()
    assert not [c for c in calls if c.startswith("venv")], calls
    # What the light CI phase installs: the hash-pinned lock (CI's exact versions, so the
    # results match CI; an extras install floats and keeps a stale venv's versions), then the
    # package alone. The `test` extra is never used: it pins mapbox-vector-tile<2.2, which
    # the env6 lock's 2.2 cannot satisfy.
    installs = [c for c in calls if c.startswith("pip install")]
    assert len(installs) == 2, calls
    assert "--require-hashes" in installs[0] and f"-r {lock}" in installs[0]
    assert "--no-deps" in installs[1] and "-e ./python/geobrix" in installs[1]
    assert "[" not in installs[1]


def test_venv_sync_connect_adds_the_client_deps_for_the_venvs_own_pyspark(sandbox):
    # Opt-in: the CI lock has no gRPC client, so the local Connect tier needs `pyspark[connect]`
    # at the venv's pyspark version, constrained to what is installed (no locked version moves).
    bin_dir = sandbox.root / ".venv-pyrx" / "bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.write_text(
        "#!/bin/sh\n"
        '[ "$1" = "-c" ] && case "$2" in "import pyspark"*) echo 4.0.0;; esac\n'
        '[ "$1" = "-" ] && cat > /dev/null\n'
        "exit 0\n"
    )
    python.chmod(0o755)
    uv_log = _fake_uv(sandbox)
    _fake_lock(sandbox)

    sandbox.run("gbx-venv-sync.sh")
    plain = uv_log.read_text().splitlines()
    assert not [
        c for c in plain if "pyspark[connect]" in c or c.startswith("pip freeze")
    ]

    uv_log.unlink()
    res = sandbox.run("gbx-venv-sync.sh", "--connect")

    assert res.returncode == 0, res.output
    calls = uv_log.read_text().splitlines()
    assert [c for c in calls if c.startswith("pip freeze")], calls
    extra = [c for c in calls if "pyspark[connect]" in c]
    assert len(extra) == 1 and "pyspark[connect]==4.0.0 zstandard" in extra[0], calls
    assert " -c " in extra[0] and "--require-hashes" not in extra[0]
    assert calls.index(extra[0]) > max(
        i for i, c in enumerate(calls) if "--require-hashes" in c
    )  # after the lock install


def test_python_option_on_an_existing_venv_fails_instead_of_being_ignored(sandbox):
    # `uv venv` is skipped for an existing venv, so --python used to change nothing, silently.
    bin_dir = sandbox.root / ".venv-pyrx" / "bin"
    bin_dir.mkdir(parents=True)
    python = bin_dir / "python"
    python.write_text('#!/bin/sh\n[ "$1" = "-c" ] && echo 3.12.11\nexit 0\n')
    python.chmod(0o755)
    uv_log = _fake_uv(sandbox)
    _fake_lock(sandbox)

    res = sandbox.run("gbx-venv-sync.sh", "--python", "3.11")

    assert (
        res.returncode == 1 and "--recreate" in res.output and "3.12.11" in res.output
    )
    assert not uv_log.exists()  # nothing was installed
    sandbox.run("gbx-venv-sync.sh", "--python", "3.12")  # the venv's own minor is fine
    assert uv_log.exists()


def test_venv_sync_creates_the_venv_when_it_is_missing(sandbox):
    uv_log = _fake_uv(sandbox)
    _fake_lock(sandbox)

    # The run fails at the isolation check (the fake makes no venv); only the uv calls matter.
    sandbox.run("gbx-venv-sync.sh")

    calls = uv_log.read_text().splitlines()
    assert calls[0].startswith("venv ") and "--python 3.12" in calls[0], calls


def test_venv_sync_spatial_installs_the_spatial_lock_into_the_spatial_venv(sandbox):
    # --spatial: the `spatial types` CI shard's lock (the env6 lock with PySpark 4.2) in .venv-spatial, the check wanting 4.2
    _fake_venv(sandbox, sandbox.root / ".venv-spatial")
    uv_log = _fake_uv(sandbox)
    _fake_lock(sandbox)
    spatial = sandbox.root / "python" / "geobrix" / "requirements-light-env6-spatial-ci.txt"
    spatial.write_text("pyspark==4.2.0 \\\n    --hash=sha256:bb\n")

    res = sandbox.run("gbx-venv-sync.sh", "--spatial")

    calls = uv_log.read_text().splitlines()
    installs = [c for c in calls if c.startswith("pip install")]
    assert f"-r {spatial}" in installs[0] and "--require-hashes" in installs[0], (calls, res.output)
    assert str(sandbox.root / ".venv-spatial" / "bin" / "python") in installs[0]
    # an explicit venv still wins over the default
    other = sandbox.root / "other-venv"
    _fake_venv(sandbox, other)
    uv_log.unlink()
    sandbox.run("gbx-venv-sync.sh", "--spatial", "--venv", str(other))
    assert str(other / "bin" / "python") in uv_log.read_text().splitlines()[0]


def test_venv_sync_spatial_refuses_the_container_match(sandbox):
    uv_log = _fake_uv(sandbox)
    res = sandbox.run("gbx-venv-sync.sh", "--spatial", "--match-container")
    assert res.returncode == 2 and "Fix:" in res.output
    assert not uv_log.exists()


def test_venv_sync_refuses_to_run_without_the_lock(sandbox):
    _fake_venv(sandbox)
    uv_log = _fake_uv(sandbox)

    res = sandbox.run("gbx-venv-sync.sh")

    assert res.returncode == 1 and "requirements-light-env6-ci.txt" in res.output
    assert not uv_log.exists()  # nothing was installed from an unpinned resolve


def test_the_venv_location_can_be_moved(sandbox, tmp_path):
    # So a new lock can be tried without disturbing a venv another test run is using.
    _, default_log = _fake_venv(sandbox)
    python, log = _fake_venv(sandbox, tmp_path / "other-venv")

    res = sandbox.run(
        "gbx-test-pyrx.sh",
        "--path",
        "python/geobrix/test/zarr/test_keys.py",
        GBX_PYRX_VENV=str(tmp_path / "other-venv"),
    )

    assert res.returncode == 0, res.output
    workers, _, _ = _last_python_call(log)
    assert Path(workers).resolve() == python.resolve()
    assert not default_log.exists()  # the default venv was not used


@pytest.mark.parametrize(
    "command, option",
    [
        ("gbx-test-light.sh", "--path"),
        ("gbx-test-light.sh", "--log"),
        ("gbx-test-pyrx.sh", "--path"),
        ("gbx-test-pyrx.sh", "--log"),
        ("gbx-venv-sync.sh", "--python"),
        ("gbx-venv-sync.sh", "--log"),
    ],
)
def test_an_option_without_its_value_is_refused_not_looped_on(sandbox, command, option):
    proc = sandbox.popen(command, option)
    try:
        out, _ = proc.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate()
        pytest.fail(f"{command} {option} with no value never exited")

    assert proc.returncode == 2 and option in out, out


# ------------------- workspace launchers: a Python that can import databricks-sdk (host)


# What the launchers' interpreter is asked: "is it Python 3.11+?" (version_info) and "can it
# import databricks.sdk?". The fakes answer the first with `new` and the second with `sdk`.
SDK_SPEC = re.search(
    r"GBX_DATABRICKS_SDK_SPEC:-([^}]+)\}",
    (REPO_ROOT / "scripts" / "commands" / "common.sh").read_text(),
).group(1)


def _venv_python(sandbox, *, sdk, venv=None, new=True):
    """A venv (default `.venv-pyrx`) whose python can or cannot import databricks.sdk.

    The CI-lock venv has no SDK: `python -c "import databricks.sdk"` fails there. Any other
    call (a launcher run) is recorded in calls.log next to the interpreter. `new=False` is a
    Python older than 3.11.
    """
    venv = venv or sandbox.root / ".venv-pyrx"
    (venv / "bin").mkdir(parents=True)
    python = venv / "bin" / "python"
    python.write_text(
        '#!/bin/sh\nif [ "$1" = "-c" ]; then case "$2" in *version_info*) exit %d;; esac; exit %d; fi\n'
        'echo "$*" >> "%s"\nexit 0\n'
        % (0 if new else 1, 0 if sdk else 1, venv / "calls.log")
    )
    python.chmod(0o755)
    return python, venv / "calls.log"


def _fake_python3(directory, *, sdk, new=True):
    """A `python3` that can or cannot import databricks.sdk; any other call is recorded."""
    directory.mkdir(parents=True, exist_ok=True)
    python3, log = directory / "python3", directory / "python3.log"
    python3.write_text(
        '#!/bin/sh\nif [ "$1" = "-c" ]; then case "$2" in *version_info*) exit %d;; esac; exit %d; fi\n'
        'echo "$*" >> "%s"\nexit 0\n' % (0 if new else 1, 0 if sdk else 1, log)
    )
    python3.chmod(0o755)
    return log


def _run_sdk_helper(sandbox, *packages, **env):
    """Run gbx_python_with_sdk (common.sh); returns the result and the chosen command's words."""
    res = subprocess.run(
        [
            "bash",
            "-c",
            f'PROJECT_ROOT="{sandbox.root}"; source "{sandbox.commands}/common.sh"; '
            f'gbx_python_with_sdk {" ".join(packages)} || exit 1; '
            'printf "%s\\n" "${GBX_SDK_PYTHON[@]}"',
        ],
        env=sandbox.env(**env),
        capture_output=True,
        text=True,
        timeout=60,
    )
    return res, res.stdout.split("\n")[:-1]


def _sdk_python(sandbox, *packages, **env):
    res, words = _run_sdk_helper(sandbox, *packages, **env)
    assert res.returncode == 0, res.stderr
    return words


def test_the_sdk_python_is_the_venv_only_when_the_venv_can_import_the_sdk(
    sandbox, tmp_path
):
    # With the SDK: the venv as it is. Without it (the CI-lock venv): uv layers the SDK, and any
    # extra package, over the venv's own interpreter, so the venv's packages stay importable.
    # No venv: uv on 3.12. No uv: system python3, if it can import the SDK.
    # The uv cases use the sandbox's fake uv: a CI runner may have no uv on PATH.
    _fake_uv(sandbox)
    uv = ["uv", "run", "--no-project", "--python"]
    with_sdk, _ = _venv_python(sandbox, sdk=True)
    assert _sdk_python(sandbox) == [str(with_sdk)]
    assert _sdk_python(sandbox, "build") == [
        str(with_sdk)
    ]  # extras are the venv's business

    other, _ = _venv_python(sandbox, sdk=False, venv=tmp_path / "bare")
    bare = {"GBX_PYRX_VENV": str(tmp_path / "bare")}
    assert _sdk_python(sandbox, **bare) == uv + [
        str(other),
        *("--with", SDK_SPEC, "python"),
    ]
    assert _sdk_python(sandbox, "build", **bare) == uv + [
        str(other),
        *("--with", SDK_SPEC, "--with", "build", "python"),
    ]

    nowhere = {"GBX_PYRX_VENV": str(tmp_path / "nowhere")}
    assert _sdk_python(sandbox, "build", **nowhere) == uv + [
        "3.12",
        *("--with", SDK_SPEC, "--with", "build", "python"),
    ]

    _fake_python3(tmp_path / "py3", sdk=True)
    no_uv = {**nowhere, "PATH": f"{tmp_path / 'py3'}:/usr/bin:/bin"}
    assert _sdk_python(sandbox, **no_uv) == ["python3"]


def test_without_uv_or_an_sdk_the_helper_stops_with_one_hint(sandbox, tmp_path):
    # A bare traceback ("No module named databricks") told the user nothing about the fix.
    _fake_python3(tmp_path / "py3", sdk=False)
    nowhere = str(tmp_path / "nowhere")

    res, words = _run_sdk_helper(
        sandbox, GBX_PYRX_VENV=nowhere, PATH=f"{tmp_path / 'py3'}:/usr/bin:/bin"
    )

    assert res.returncode == 1 and words == []
    assert "uv is not installed" in res.stderr and "Install uv" in res.stderr
    assert "pip install databricks-sdk" in res.stderr
    assert "Traceback" not in res.stderr


def test_the_sdk_is_pinned_and_an_interpreter_older_than_3_11_is_passed_over(
    sandbox, tmp_path
):
    # The serverless runner reads pyproject.toml with tomllib (3.11+), and `uv run --with
    # databricks-sdk` floated to whatever PyPI had that day.
    assert "==" in SDK_SPEC
    _fake_uv(sandbox)
    _venv_python(sandbox, sdk=True, new=False)  # a venv with the SDK, but Python 3.10

    words = _sdk_python(sandbox)

    assert words[:5] == ["uv", "run", "--no-project", "--python", "3.12"], words
    assert (
        SDK_SPEC in words
    )  # not the old venv's interpreter, which tomllib cannot serve

    _fake_python3(
        tmp_path / "py3", sdk=True, new=False
    )  # system python3 3.10 with the SDK
    old = {
        "GBX_PYRX_VENV": str(tmp_path / "nowhere"),
        "PATH": f"{tmp_path / 'py3'}:/usr/bin:/bin",
    }
    res, _ = _run_sdk_helper(sandbox, **old)
    assert res.returncode == 1 and "3.11" in res.stderr


@pytest.mark.parametrize(
    "command, args, env, launcher, extras",
    [
        (
            "gbx-data-stage-jar.sh",
            [],
            {"GBX_BUNDLE_SKIP_JAR": "1"},
            "stage_jar_to_volume",
            [],
        ),
        (
            "gbx-data-stage-wheel.sh",
            [],
            {"GBX_BUNDLE_SKIP_JAR": "1"},
            "stage_wheel_to_volume",
            [
                "build"
            ],  # without a venv it builds with `python -m build` on this interpreter
        ),
        ("gbx-bench-cluster.sh", [], {}, "push_and_run_bench_on_cluster", []),
        ("gbx-test-bundle-databricks.sh", [], {}, "push_and_run_bundle_on_cluster", []),
        (
            "gbx-test-bundle-databricks.sh",
            ["--local"],
            {},
            "test_bundle_on_databricks",
            ["pytest"],  # --local runs the bundle under pytest, which the SDK layer does not carry
        ),
        (
            "gbx-test-primitive-databricks.sh",
            [],
            {},
            "push_and_run_primitive_on_cluster",
            [],
        ),
        (
            "gbx-test-notebooks-serverless.sh",
            ["--notebook", "x.ipynb"],
            {},
            "run_notebooks_serverless",
            [],
        ),
        (
            "gbx-uc-sql.sh",
            ["--file", "x.sql", "--profile", "p", "--warehouse-id", "w"],
            {},
            "uc_sql",
            [],
        ),
        (
            "gbx-examples-uc-sql.sh",
            ["--profile", "p", "--warehouse-id", "w"],
            {},
            "uc_examples_sql",
            [],
        ),
    ],
)
def test_the_workspace_launchers_get_the_sdk_when_the_venv_has_none(
    sandbox, command, args, env, launcher, extras
):
    # The venv is the CI light lock and has no databricks-sdk: running a launcher on it died with
    # "No module named databricks.sdk" before anything reached the workspace.
    python, calls = _venv_python(sandbox, sdk=False)
    uv_log = _fake_uv(sandbox)
    config = sandbox.root / "examples" / "tests" / "databricks_cluster_config.env"
    config.parent.mkdir(parents=True)
    config.write_text("")  # gbx-bench-cluster.sh refuses to start without it

    res = sandbox.run(command, *args, **env)

    assert res.returncode == 0, res.output
    words = uv_log.read_text().splitlines()[-1].split()
    assert words[:4] == ["run", "--no-project", "--python", str(python)], words
    packages = ["--with", SDK_SPEC] + [x for p in extras for x in ("--with", p)]
    assert words[4 : 5 + len(packages)] == packages + ["python"], words
    assert any(w.endswith(f"examples/tests/{launcher}.py") for w in words), words
    assert not calls.exists()  # the SDK-less interpreter never ran the launcher itself


def test_a_fresh_checkout_builds_the_wheel_on_an_interpreter_that_has_build(sandbox):
    # No .venv-pyrx: stage_wheel_to_volume.py builds with `[sys.executable, -m, build]`, so the
    # ephemeral uv Python needs `build` next to the SDK or the stage dies on "No module named build".
    uv_log = _fake_uv(sandbox)
    assert not (sandbox.root / ".venv-pyrx").exists()

    res = sandbox.run("gbx-data-stage-wheel.sh", GBX_BUNDLE_SKIP_JAR="1")

    assert res.returncode == 0, res.output
    words = uv_log.read_text().splitlines()[-1].split()
    assert words[:9] == [
        *("run", "--no-project", "--python", "3.12"),
        *("--with", SDK_SPEC, "--with", "build", "python"),
    ], words
    assert words[9].endswith("examples/tests/stage_wheel_to_volume.py"), words


def test_a_local_only_wheel_build_needs_no_sdk_so_it_stays_on_python3(sandbox):
    # GBX_BUNDLE_SKIP_WHEEL_UPLOAD=1 imports no SDK: no uv, no network, and not the venv either.
    _, venv_calls = _venv_python(sandbox, sdk=False)
    uv_log = _fake_uv(sandbox)
    py3_log = _fake_python3(sandbox.bin, sdk=False)

    res = sandbox.run(
        "gbx-data-stage-wheel.sh",
        GBX_BUNDLE_SKIP_JAR="1",
        GBX_BUNDLE_SKIP_WHEEL_UPLOAD="1",
    )

    assert res.returncode == 0, res.output
    assert py3_log.read_text().split() == ["examples/tests/stage_wheel_to_volume.py"]
    assert not uv_log.exists() and not venv_calls.exists()


_FAILING_SDK = """
import os
class NotFound(Exception):
    pass
class _Files:
    def create_directory(self, path):
        pass
    def list_directory_contents(self, path):
        return []
    def upload(self, path, fh, overwrite):
        if os.environ.get("FAKE_UPLOAD_FAILS"):
            raise NotFound("Volume %s does not exist" % path)
        self.size = len(fh.read())
    def get_metadata(self, path):
        return type("M", (), {"content_length": self.size})()
class WorkspaceClient:
    def __init__(self, config=None, **kw):
        log = os.environ.get("FAKE_CONFIG_LOG")
        if log:
            import json
            open(log, "w").write(json.dumps(getattr(config, "kw", None)))
        self.files = _Files()
"""

# `databricks.sdk.core`: the script builds a Config (with a short retry budget) and hands it to the client
_SDK_CORE = """
class Config:
    def __init__(self, **kw):
        self.kw = kw
"""


def _write_stub_sdk(stub, source):
    """The package `databricks` with a stub `databricks.sdk` (`source`) and its `core.Config` under ``stub``."""
    (stub / "databricks" / "sdk").mkdir(parents=True)
    (stub / "databricks" / "__init__.py").write_text("")
    (stub / "databricks" / "sdk" / "__init__.py").write_text(source)
    (stub / "databricks" / "sdk" / "core.py").write_text(_SDK_CORE)


# what the script gives the client: a short retry budget, so a failing probe of the host gives up instead of holding the stage
_RETRY_BUDGET = {"profile": "p", "retry_timeout_seconds": 60}


@pytest.mark.parametrize("log_args", [[], ["--log", "stage.log"]], ids=["no-log", "tee-log"])
def test_stage_wheel_exits_nonzero_when_the_upload_raises(sandbox, tmp_path, log_args):
    # A chain that kept going after "NotFound: Volume ... does not exist" asked whether the command
    # swallows it. The real script runs on a stub SDK whose upload raises; with and without the
    # `| tee` of --log the command's own status is the script's, never tee's.
    stub = tmp_path / "stub"
    _write_stub_sdk(stub, _FAILING_SDK)
    python, _ = _venv_python(sandbox, sdk=True)
    # A venv python that has the stub SDK. The command probes a venv with `-c` (version, SDK import); this one
    # answers those itself, so the run does not depend on the interpreter running pytest (a host python older
    # than 3.11 fails the version probe and the command would layer the real SDK over it).
    python.write_text(
        f'#!/bin/sh\nif [ "$1" = "-c" ]; then exit 0; fi\n'
        f'PYTHONPATH="{stub}" exec "{sys.executable}" "$@"\n'
    )
    tests = sandbox.root / "examples" / "tests"
    tests.mkdir(parents=True)
    for name in ("stage_wheel_to_volume.py", "_artifact_volume.py", "_cli.py", "_cluster_config.py"):
        shutil.copy(REPO_ROOT / "examples" / "tests" / name, tests / name)
    dist = sandbox.root / "dist" / "env6"
    dist.mkdir(parents=True)
    (dist / "geobrix-0.6.0+env6-py3-none-any.whl").write_bytes(b"wheel")
    args = ["--env", "6", "--profile", "p", *log_args]

    res = sandbox.run("gbx-data-stage-wheel.sh", *args, FAKE_UPLOAD_FAILS="1")

    assert res.returncode != 0, res.output
    assert "NotFound: Volume" in res.output and "does not exist" in res.output, res.output
    assert "Done:" not in res.output

    config_log = tmp_path / "config.json"
    res = sandbox.run("gbx-data-stage-wheel.sh", *args, FAKE_CONFIG_LOG=str(config_log))  # the same run with a working upload

    assert res.returncode == 0, res.output
    assert json.loads(config_log.read_text()) == _RETRY_BUDGET, "the client is built on a Config with retry_timeout_seconds=60"
    assert "Done: /Volumes/main/default/geobrix_samples/geobrix-0.6.0+env6-py3-none-any.whl" in res.output


def test_stage_wheel_dest_stages_one_env_wheel_to_the_folder_and_refuses_the_rest(
    tmp_path,
):
    # --dest puts the wheel in an isolated Volume folder (the Unity Catalog install folder); it needs
    # exactly one --env and no --versioned, and says so with exit 2 before anything is uploaded. The
    # script runs on a stub SDK, so the launcher's interpreter choice is not part of this test.
    stub = tmp_path / "stub"
    _write_stub_sdk(stub, _FAILING_SDK)
    tests = tmp_path / "root" / "examples" / "tests"
    tests.mkdir(parents=True)
    for name in ("stage_wheel_to_volume.py", "_artifact_volume.py", "_cli.py", "_cluster_config.py"):
        shutil.copy(REPO_ROOT / "examples" / "tests" / name, tests / name)
    dist = tmp_path / "root" / "dist" / "env6"
    dist.mkdir(parents=True)
    (dist / "geobrix-0.6.0+env6-py3-none-any.whl").write_bytes(b"wheel")
    env = {
        "PATH": os.environ["PATH"],
        "PYTHONPATH": str(stub),
        "DATABRICKS_CONFIG_PROFILE": "p",
    }

    def stage(*args):
        return subprocess.run(
            [sys.executable, str(tests / "stage_wheel_to_volume.py"), *args],
            capture_output=True,
            text=True,
            env=env,
        )

    dest = "/Volumes/c/s/v/uc-env6"
    config_log = tmp_path / "config.json"
    env["FAKE_CONFIG_LOG"] = str(config_log)
    res = stage("--env", "6", "--dest", dest)
    assert res.returncode == 0, res.stderr
    assert json.loads(config_log.read_text()) == _RETRY_BUDGET
    assert f"Done: {dest}/geobrix-0.6.0+env6-py3-none-any.whl" in res.stdout
    for args in (
        ["--dest", dest],
        ["--env", "both", "--dest", dest],
        ["--env", "6", "--versioned", "--dest", dest],
        ["--env", "6", "--dest", "/tmp/not-a-volume"],
        ["--env", "6", "--dest"],
    ):
        res = stage(*args)
        assert res.returncode == 2, (args, res.stderr)
        assert "Done:" not in res.stdout, args


def test_stage_wheel_dest_without_one_env_is_refused_before_any_build_or_upload(sandbox):
    # --dest alone used to run `mvn clean package` and upload a JAR before the script refused it with exit 2.
    log = _python3_logging_args(sandbox)
    for args in (
        ["--dest", "/Volumes/c/s/v/f"],
        ["--env", "both", "--dest", "/Volumes/c/s/v/f"],
        ["--env", "6", "--versioned", "--dest", "/Volumes/c/s/v/f"],
    ):
        res = sandbox.run("gbx-data-stage-wheel.sh", *args)
        assert res.returncode == 2 and "--dest stages ONE env wheel" in res.output, (args, res.output)
        assert not log.exists(), args  # the staging script never ran, so no JAR step either
    res = sandbox.run("gbx-data-stage-wheel.sh", "--env", "6", "--dest", "/Volumes/c/s/v/f", GBX_BUNDLE_SKIP_WHEEL_UPLOAD="1")
    assert res.returncode == 0, res.output
    assert log.read_text().split()[2:] == ["--env", "6", "--dest", "/Volumes/c/s/v/f"]


_PRUNING_SDK = _FAILING_SDK.replace(
    "        return []\n",
    "        return [type('E', (), {'is_directory': False, 'name': 'geobrix-0.5.0+env6-py3-none-any.whl', 'path': path + '/geobrix-0.5.0+env6-py3-none-any.whl'})()]\n    def delete(self, path):\n        open(os.environ['FAKE_DELETE_LOG'], 'a').write(path + '\\n')\n",
)


def test_stage_wheel_dest_removes_the_other_wheels_only_after_the_upload_landed(tmp_path):
    stub = tmp_path / "stub"
    _write_stub_sdk(stub, _PRUNING_SDK)
    tests = tmp_path / "root" / "examples" / "tests"
    tests.mkdir(parents=True)
    for name in ("stage_wheel_to_volume.py", "_artifact_volume.py", "_cli.py", "_cluster_config.py"):
        shutil.copy(REPO_ROOT / "examples" / "tests" / name, tests / name)
    dist = tmp_path / "root" / "dist" / "env6"
    dist.mkdir(parents=True)
    (dist / "geobrix-0.6.0+env6-py3-none-any.whl").write_bytes(b"wheel")
    deleted = tmp_path / "deleted.log"
    env = {
        "PATH": os.environ["PATH"],
        "PYTHONPATH": str(stub),
        "DATABRICKS_CONFIG_PROFILE": "p",
        "FAKE_DELETE_LOG": str(deleted),
    }

    def stage(**extra):
        return subprocess.run(
            [sys.executable, str(tests / "stage_wheel_to_volume.py"), "--env", "6", "--dest", "/Volumes/c/s/v/uc"],
            capture_output=True,
            text=True,
            env={**env, **extra},
        )

    res = stage(FAKE_UPLOAD_FAILS="1")  # the upload fails: the wheel already there must survive
    assert res.returncode != 0 and not deleted.exists(), (res.stdout, res.stderr)
    res = stage()
    assert res.returncode == 0, res.stderr
    assert deleted.read_text().split() == ["/Volumes/c/s/v/uc/geobrix-0.5.0+env6-py3-none-any.whl"]


def test_stage_wheel_profile_reaches_the_launcher_and_an_unknown_option_is_refused(sandbox):
    # --profile was dropped by a catch-all `*) shift`, so staging used the config file's profile
    # while the caller believed it chose one. It must set the launcher's profile, and anything the
    # command does not know must fail instead of being ignored.
    python3 = sandbox.bin / "python3"
    seen = sandbox.root / "profile.log"
    python3.write_text(
        '#!/bin/sh\necho "${DATABRICKS_CONFIG_PROFILE:-unset}" >> "%s"\nexit 0\n' % seen
    )
    python3.chmod(0o755)
    # a profile the host cannot have, so an ignored --profile cannot pass by luck
    env = dict(
        GBX_BUNDLE_SKIP_JAR="1",
        GBX_BUNDLE_SKIP_WHEEL_UPLOAD="1",
        DATABRICKS_CONFIG_PROFILE="from-env",
    )

    res = sandbox.run("gbx-data-stage-wheel.sh", "--profile", "oauth-fe", **env)

    assert res.returncode == 0, res.output
    assert seen.read_text().split() == ["oauth-fe"]  # --profile wins over the environment

    seen.unlink()
    res = sandbox.run("gbx-data-stage-wheel.sh", **env)

    assert res.returncode == 0, res.output
    assert seen.read_text().split() == ["from-env"]  # without --profile, the environment's

    for args in (["--not-an-option"], ["--profile"], ["--profile", "--no-wait"]):
        seen.unlink(missing_ok=True)
        res = sandbox.run("gbx-data-stage-wheel.sh", *args, **env)

        want = "Unknown option: --not-an-option" if args[0] != "--profile" else (
            "--profile needs a profile name"
        )
        assert res.returncode == 2 and want in res.output, (args, res.output)
        assert not seen.exists(), args  # the launcher never ran


def test_a_launcher_runs_on_the_venv_itself_when_it_has_the_sdk(sandbox):
    python, calls = _venv_python(sandbox, sdk=True)
    uv_log = _fake_uv(sandbox)

    res = sandbox.run("gbx-data-stage-jar.sh", GBX_BUNDLE_SKIP_JAR="1")

    assert res.returncode == 0, res.output
    assert calls.read_text().split() == ["examples/tests/stage_jar_to_volume.py"]
    assert not uv_log.exists()  # nothing was fetched


# ------------------------------------------------------- lint: a --path scope for --fix


def test_lint_path_scopes_the_run_to_the_files_named(sandbox):
    # An unscoped --fix reformats the whole tree, other people's files included.
    geobrix = sandbox.root / "python" / "geobrix"
    (geobrix / "src").mkdir(parents=True)
    (geobrix / "src" / "mine.py").write_text("x = 1\n")
    (geobrix / "test").mkdir()
    sources = sandbox.root / "connectors" / "lakeflow" / "sources"
    sources.mkdir(parents=True)
    (sources / "conn.py").write_text("y = 2\n")

    def lint(*args):
        res = sandbox.run("gbx-lint-python.sh", *args)
        envs = sandbox.exec_envs()
        return res, (envs[-1] if envs else {})

    res, env = lint("--fix", "--path", "python/geobrix/src/mine.py")
    assert res.returncode == 0, res.output
    assert env["LINT_PKG_PATHS"] == "src/mine.py\n" and env["LINT_LAKEFLOW_PATHS"] == ""
    assert env["ISORT_FLAGS"] == "" and env["BLACK_FLAGS"] == ""  # still a fix run

    res, env = lint("--check", "--path", "python/geobrix/test/", "--path", str(sources))
    assert env["LINT_PKG_PATHS"] == "test\n"  # a directory, trailing slash dropped
    assert env["LINT_LAKEFLOW_PATHS"] == "sources\n"
    assert env["BLACK_FLAGS"] == "--check"

    res, env = lint()  # no --path: the CI scopes, unchanged (the package plus the catalog-listing tools)
    assert env["LINT_PKG_PATHS"] == "src\ntest\n../../scripts/sage\n"
    assert env["LINT_LAKEFLOW_PATHS"] == "sources\n"

    before = len(sandbox.execs())
    res, _ = lint("--fix", "--path", "scripts/commands/common.sh")
    assert res.returncode == 2 and "outside the lint scopes" in res.output
    assert len(sandbox.execs()) == before  # nothing was run


def test_stage_jar_writes_a_log_when_asked(sandbox):
    # The gbx convention is --log <path> on every command; stage-jar refused it as unknown.
    _fake_uv(sandbox)

    res = sandbox.run(
        "gbx-data-stage-jar.sh", "--log", "stage.log", GBX_BUNDLE_SKIP_JAR="1"
    )

    assert res.returncode == 0, res.output
    assert (
        "Logging to" in res.output
        and (sandbox.root / "test-logs" / "stage.log").exists()
    )


def _python3_logging_args(sandbox):
    """A python3 on PATH that records its arguments and the profile it sees; returns the log path."""
    log = sandbox.root / "py3-args.log"
    py3 = sandbox.bin / "python3"
    py3.write_text('#!/bin/sh\necho "profile=${DATABRICKS_CONFIG_PROFILE:-unset} $*" >> "%s"\nexit 0\n' % log)
    py3.chmod(0o755)
    return log


def test_stage_jar_from_wheel_takes_no_lock_and_passes_the_wheel_by_absolute_path(sandbox):
    log = _python3_logging_args(sandbox)
    wheel = sandbox.root / "dist" / "env6" / "geobrix-0.6.0+env6-py3-none-any.whl"
    wheel.parent.mkdir(parents=True)
    wheel.write_bytes(b"w")

    with sandbox.lock_held_by("pid=4242 cmd=gbx-test-scala.sh since=now"):  # a Maven build would wait or exit 75
        res = sandbox.run(
            "gbx-data-stage-jar.sh", "--no-wait", "--from-wheel", "dist/env6/../env6/" + wheel.name,
            "--profile", "oauth-fe", GBX_BUNDLE_SKIP_JAR_UPLOAD="1",
        )  # fmt: skip

    assert res.returncode == 0, res.output
    assert "container lock" not in res.output
    profile, script, flag, path = log.read_text().split()
    assert (profile, flag) == ("profile=oauth-fe", "--from-wheel")
    assert script.endswith("examples/tests/stage_jar_to_volume.py")
    assert Path(path).is_absolute() and Path(path).resolve() == wheel.resolve()  # not relative to the project root


def test_stage_jar_dest_reaches_the_launcher_only_with_from_wheel(sandbox):
    log = _python3_logging_args(sandbox)
    wheel = sandbox.root / "w" / "geobrix-0.6.0+env6-py3-none-any.whl"
    wheel.parent.mkdir()
    wheel.write_bytes(b"w")
    for args in (["--dest", "/Volumes/c/s/v/f"], ["--dest"], ["--dest", "--from-wheel", str(wheel)]):
        res = sandbox.run("gbx-data-stage-jar.sh", *args, GBX_BUNDLE_SKIP_JAR_UPLOAD="1")
        assert res.returncode == 2 and "--dest" in res.output, (args, res.output)
        assert not log.exists(), args  # neither the launcher nor a build ran
    res = sandbox.run("gbx-data-stage-jar.sh", "--from-wheel", str(wheel), "--dest", "/Volumes/c/s/v/f",
                      GBX_BUNDLE_SKIP_JAR_UPLOAD="1")  # fmt: skip
    assert res.returncode == 0, res.output
    profile, script, *rest = log.read_text().split()
    assert script.endswith("examples/tests/stage_jar_to_volume.py")
    assert rest[0] == "--from-wheel" and Path(rest[1]).resolve() == wheel.resolve()
    assert rest[2:] == ["--dest", "/Volumes/c/s/v/f"], rest


@pytest.mark.parametrize("args", [["--from-wheel"], ["--from-wheel", "--no-wait"], ["--profile"], ["--profile", "--no-wait"]])
def test_stage_jar_options_that_need_a_value_are_refused(sandbox, args):
    log = _python3_logging_args(sandbox)
    res = sandbox.run("gbx-data-stage-jar.sh", *args, GBX_BUNDLE_SKIP_JAR_UPLOAD="1")
    assert res.returncode == 2 and "needs" in res.output and not log.exists()


def test_stage_wheel_help_wins_over_a_versioned_without_env(sandbox):
    log = _python3_logging_args(sandbox)
    res = sandbox.run("gbx-data-stage-wheel.sh", "--versioned", "--help")
    assert res.returncode == 0 and "Usage:" in res.output and "--versioned" in res.output
    assert "stages env wheels: pass" not in res.output and not log.exists()


def test_stage_jar_from_wheel_runs_the_launcher_even_with_skip_jar_set(sandbox):
    log = _python3_logging_args(sandbox)
    wheel = sandbox.root / "w" / "geobrix-0.6.0+env6-py3-none-any.whl"
    wheel.parent.mkdir()
    wheel.write_bytes(b"w")
    res = sandbox.run("gbx-data-stage-jar.sh", "--from-wheel", str(wheel),
                      GBX_BUNDLE_SKIP_JAR="1", GBX_BUNDLE_SKIP_JAR_UPLOAD="1")  # fmt: skip
    assert res.returncode == 0, res.output
    assert "--from-wheel" in log.read_text()


def test_stage_wheel_versioned_reaches_the_launcher_only_with_env(sandbox):
    log = _python3_logging_args(sandbox)
    env = dict(GBX_BUNDLE_SKIP_WHEEL_UPLOAD="1")

    res = sandbox.run("gbx-data-stage-wheel.sh", "--versioned", **env)
    assert res.returncode == 2 and "--versioned stages env wheels" in res.output and not log.exists()

    res = sandbox.run("gbx-data-stage-wheel.sh", "--env", "6", "--versioned", **env)
    assert res.returncode == 0, res.output
    assert log.read_text().split()[2:] == ["--env", "6", "--versioned"]


def test_ci_status_help_is_help_not_the_run_limit(tmp_path):
    # `--help` was taken as the LIMIT: `gh run list --limit --help` failed. gh must not be called.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    gh = bin_dir / "gh"
    gh.write_text(f'#!/bin/sh\necho "$*" >> "{tmp_path / "gh.log"}"\n')
    gh.chmod(0o755)
    env = {**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"}
    command = REPO_ROOT / "scripts" / "commands" / "gbx-ci-status.sh"

    for flag in ("--help", "-h"):
        res = subprocess.run(
            ["bash", str(command), flag], env=env, capture_output=True, text=True
        )
        assert res.returncode == 0 and "Usage" in res.stdout, (flag, res.stderr)
    bad = subprocess.run(
        ["bash", str(command), "--nope"], env=env, capture_output=True, text=True
    )

    assert bad.returncode == 1 and "Unknown option" in bad.stderr
    letters = subprocess.run(
        ["bash", str(command), "abc"], env=env, capture_output=True, text=True
    )
    assert letters.returncode == 1 and "abc" in letters.stderr  # a LIMIT must be a number
    assert not (tmp_path / "gh.log").exists()


def test_review_round_skips_the_generated_lock_files_unless_asked(sandbox):
    # The compiled lock files are hash-pinned output nobody reviews; Isaac loads every changed
    # file in full, so they only cost context. They are opted out through a layered config.
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(sandbox.root)]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "base"], check=True)
    (sandbox.root / "change.txt").write_text("x\n")
    subprocess.run([*git, "add", "change.txt"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "change"], check=True)
    argv = sandbox.root / "dbexec.argv"
    dbexec = sandbox.bin / "dbexec"
    dbexec.write_text(f'#!/bin/sh\nprintf "%s\\n" "$@" > "{argv}"\necho reviewed\n')
    dbexec.chmod(0o755)

    def review(*args):
        res = sandbox.run("gbx-review-round.sh", "--base", "HEAD~1", *args)
        assert res.returncode == 0, res.output
        return argv.read_text().splitlines()

    words = review()
    config = Path(words[words.index("-c") + 1])
    assert config == sandbox.commands / "isaac-review-local.yaml"
    text = config.read_text()
    for pattern in ("**/requirements-dev-container*.txt", "**/requirements*-ci.txt"):
        assert f'"{pattern}"' in text
    assert (
        '"third_party/go/vendor/**"' in text
    )  # Isaac's own defaults are repeated: lists replace
    for severity in ("critical", "major", "minor", "info"):
        assert f"    {severity}: true" in text  # all severities are reported, not just the top two

    # --include-generated keeps the lock files in, and still reports every severity
    words = review("--include-generated")
    config = Path(words[words.index("-c") + 1])
    assert config == sandbox.commands / "isaac-review-severities.yaml"
    text = config.read_text()
    assert "\nopt_out:" not in text  # the lock files stay in
    for severity in ("critical", "major", "minor", "info"):
        assert f"    {severity}: true" in text
    assert (
        review("--", "-c", "mine.yaml").count("-c") == 1
    )  # the caller's config, not ours


@pytest.mark.parametrize(
    "output_args",
    [
        ["-o", "test-logs/r.md"],
        ["--output", "test-logs/r.md"],
        ["-o=test-logs/r.md"],
        ["--output=test-logs/r.md"],
    ],
    ids=["-o", "--output", "-o=", "--output="],
)
def test_review_round_keeps_a_relative_report_when_notebooks_are_stripped(
    sandbox, output_args
):
    # A changed .ipynb sends isaac into a scratch worktree that is deleted on exit; a relative
    # `-o` was written there and lost. The report must land under the caller's directory.
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(sandbox.root)]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "base"], check=True)
    (sandbox.root / "nb.ipynb").write_text(json.dumps({"cells": [], "nbformat": 4}) + "\n")
    subprocess.run([*git, "add", "nb.ipynb"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "notebook"], check=True)
    dbexec = sandbox.bin / "dbexec"
    dbexec.write_text(
        '#!/bin/sh\nout=""\nwhile [ $# -gt 0 ]; do\n'
        '  case "$1" in -o|--output) out="$2";; -o=*|--output=*) out="${1#*=}";; esac\n'
        "  shift\ndone\n"
        'mkdir -p "$(dirname "$out")" && echo report > "$out"\necho reviewed\n'
    )
    dbexec.chmod(0o755)

    # No git identity anywhere (a CI runner): the scratch base must bring its own. useConfigOnly
    # stops git from guessing one from the user and host name, which a developer's machine can.
    no_identity = dict(
        HOME=str(sandbox.root / "empty-home"),
        GIT_CONFIG_GLOBAL="/dev/null",
        GIT_CONFIG_NOSYSTEM="1",
        GIT_CONFIG_COUNT="1",
        GIT_CONFIG_KEY_0="user.useConfigOnly",
        GIT_CONFIG_VALUE_0="true",
    )
    res = sandbox.run(
        "gbx-review-round.sh", "--base", "HEAD~1", "--", *output_args, **no_identity
    )

    assert res.returncode == 0, res.output
    assert (sandbox.root / "test-logs" / "r.md").read_text() == "report\n"



def test_review_round_reviews_head_in_a_clean_worktree_when_the_checkout_is_dirty(
    sandbox, tmp_path
):
    # isaac's local mode reviews uncommitted and untracked files too: a dirty checkout (another agent's work in
    # progress) is reviewed from a clean worktree at HEAD, removed after; a clean one in place
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(sandbox.root)]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "base"], check=True)
    (sandbox.root / "change.txt").write_text("x\n")
    subprocess.run([*git, "add", "change.txt"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "change"], check=True)
    seen = tmp_path / "seen"
    dbexec = sandbox.bin / "dbexec"
    dbexec.write_text(
        f'#!/bin/sh\n{{ pwd -P; ls; printf "%s\\n" "$@"; }} > "{seen}"\necho reviewed\n'
    )
    dbexec.chmod(0o755)

    def review(*args):
        res = sandbox.run("gbx-review-round.sh", "--base", "HEAD~1", *args)
        assert res.returncode == 0, res.output
        return seen.read_text().splitlines()

    lines = review()
    assert lines[0] == str(sandbox.root.resolve())  # clean: in place
    (sandbox.root / "wip.txt").write_text("not mine\n")
    lines = review("--", "-c", "mine.yaml")
    assert lines[0] != str(sandbox.root.resolve())
    assert "change.txt" in lines and "wip.txt" not in lines
    assert str(sandbox.root / "mine.yaml") in lines  # a relative config still names the caller's file
    worktrees = subprocess.run(
        [*git, "worktree", "list"], capture_output=True, text=True, check=True
    ).stdout.splitlines()
    assert len(worktrees) == 1  # the scratch worktree is gone


def test_review_round_survives_an_edit_of_its_own_script_mid_run(sandbox, tmp_path):
    # bash reads a script as it runs, so a commit or an edit that changes the file during the minutes-long
    # isaac step moved the read offset: the rest of the run died with "line 230: syntax error". The
    # whole body is parsed before it runs now. The stub isaac rewrites the script (5 lines in front).
    git = ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(sandbox.root)]
    subprocess.run([*git, "init", "-q"], check=True)
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "base"], check=True)
    (sandbox.root / "change.txt").write_text("x\n")
    subprocess.run([*git, "add", "change.txt"], check=True)
    subprocess.run([*git, "commit", "-q", "-m", "change"], check=True)
    script = sandbox.commands / "gbx-review-round.sh"
    stub = sandbox.bin / "dbexec"
    stub.write_text(
        f'#!/bin/sh\n{{ printf "# a\\n# b\\n# c\\n# d\\n# e\\n"; cat "{script}"; }} > "{tmp_path}/new"\n'
        f'cat "{tmp_path}/new" > "{script}"\necho reviewed\n'
    )
    stub.chmod(0o755)

    res = sandbox.run("gbx-review-round.sh", "--base", "HEAD~1")

    assert res.returncode == 0, res.output
    assert "reviewed" in res.output
    assert "syntax error" not in res.output and "command not found" not in res.output


# ----------------------------------------- host venv curated to match the container (venv check)


def _env_json(python="3.12.3", natives=None, **packages):
    return json.dumps(
        {
            "python": python,
            "packages": packages,
            "natives": natives or {"gdal": "3.12.1", "proj": "9.5.1", "geos": "3.13.1"},
        }
    )


def _curated_sandbox(sandbox, host_json):
    """Sandbox with the report script and a host venv whose `python - collect` prints host_json.

    Any other call of that python (running the report's compare / match-requirements) runs on the
    real interpreter, so the comparison itself is the real code."""
    ci = sandbox.root / "scripts" / "ci"
    ci.mkdir(parents=True)
    shutil.copy(REPO_ROOT / "scripts" / "ci" / "venv_env_report.py", ci)
    venv = sandbox.root / ".venv-pyrx"
    (venv / "bin").mkdir(parents=True)
    python = venv / "bin" / "python"
    python.write_text(
        f'#!/bin/sh\nif [ "$1" = "-" ]; then cat > /dev/null; cat <<\'JSON\'\n{host_json}\nJSON\nexit 0; fi\n'
        f'exec "{sys.executable}" "$@"\n'
    )
    python.chmod(0o755)
    return venv


def test_venv_check_fails_on_drift_and_passes_on_a_match(sandbox):
    # The host cannot reach PROJ (pyproj missing or broken): that is a broken host, not a pass.
    host_natives = {"gdal": "3.12.1", "proj": None, "geos": "3.13.1"}
    host = _env_json(
        python="3.12.11",
        numpy="2.3.4",
        scipy="1.16.3",
        extra="1.0",
        natives=host_natives,
    )
    venv = _curated_sandbox(sandbox, host)

    # Python patch, numpy and natives drift; `extra` is host-only (not comparable).
    drifted = _env_json(
        python="3.12.3",
        numpy="2.1.3",
        scipy="1.16.3",
        natives={"gdal": "3.11.0", "proj": "9.5.1", "geos": "3.13.1"},
    )
    res = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_STDOUT=drifted)
    assert res.returncode == 3, res.output  # drift has its own exit code
    assert re.search(r"python\s+3\.12\.11\s+3\.12\.3\s+DRIFT", res.output)
    assert re.search(r"numpy\s+2\.3\.4\s+2\.1\.3\s+DRIFT", res.output)
    assert re.search(r"gdal\s+3\.12\.1\s+3\.11\.0\s+DRIFT", res.output)
    assert re.search(
        r"proj\s+-\s+9\.5\.1\s+DRIFT", res.output
    )  # unreachable on the host
    assert (
        "scipy" not in res.output.split("item")[1].split("packages in both")[0]
    )  # equal: not listed

    same = _env_json(
        python="3.12.11", numpy="2.3.4", scipy="1.16.3", natives=host_natives
    )
    res = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_STDOUT=same)
    assert res.returncode == 0, res.output
    assert "2 packages in both, 0 differ" in res.output

    # Packages `gbx:venv:sync --connect` added that the container lacks are declared, not drift.
    (venv / ".gbx-connect-extras").write_text("extra\n")
    res = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_STDOUT=same)
    assert res.returncode == 0, res.output
    assert "declared connect-tier extras (host only): extra" in res.output
    assert (
        "1 packages only on the host" not in res.output
    )  # counted as declared, not stray


def test_venv_sync_match_container_builds_on_the_containers_python_and_versions(
    sandbox,
):
    container = _env_json(python="3.12.3", numpy="2.1.3", pyspark="4.0.0", trans="2.0")
    _curated_sandbox(sandbox, _env_json(python="3.12.3", numpy="2.1.3", trans="1.0"))
    shutil.rmtree(sandbox.root / ".venv-pyrx")  # a fresh checkout: uv creates the venv
    log = sandbox.root / "uv.calls"
    uv = sandbox.bin / "uv"
    uv.write_text(
        "#!/bin/sh\n"
        f'echo "$*" >> "{log}"\n'
        'case "$1" in\n'
        f'  venv) mkdir -p "$2/bin"; cp "{sandbox.root}/.venv-fake-python" "$2/bin/python";;\n'
        '  pip) while [ $# -gt 0 ]; do [ "$1" = "-r" ] && cp "$2" "$(mktemp "'
        + str(sandbox.root)
        + '/req.XXXXXX")"; shift; done;;\n'
        "esac\n"
    )
    uv.chmod(0o755)
    # the python the fake `uv venv` installs: prints the host environment for `python - collect`
    fake = sandbox.root / ".venv-fake-python"
    fake.write_text(
        '#!/bin/sh\nif [ "$1" = "-" ]; then cat > /dev/null; '
        f"echo '{_env_json(python='3.12.3', numpy='2.3.4', trans='1.0')}'; exit 0; fi\n"
        f'exec "{sys.executable}" "$@"\n'
    )
    fake.chmod(0o755)
    lock = _fake_lock(sandbox)
    lock.write_text(
        "numpy==2.3.4 \\\n    --hash=sha256:aa\nonlylock==9.9 \\\n    --hash=sha256:bb\n"
        "pyspark==4.0.0 \\\n    --hash=sha256:cc\n"
        'marked==1.0 ; python_version < "3.13" \\\n    --hash=sha256:dd\n'
    )

    res = sandbox.run(
        "gbx-venv-sync.sh", "--match-container", FAKE_DOCKER_EXEC_STDOUT=container
    )

    calls = log.read_text().splitlines()
    assert calls[0].startswith("venv ") and "--python 3.12.3" in calls[0], calls
    installs = [c for c in calls if c.startswith("pip install")]
    assert all(
        "--require-hashes" not in c for c in installs
    )  # CI's hashes are another platform
    reqs = [p.read_text() for p in sandbox.root.glob("req.*")]
    first = next(r for r in reqs if "onlylock" in r)
    assert (
        "numpy==2.1.3" in first and "numpy==2.3.4" not in first
    )  # the container's version
    assert (
        "onlylock==9.9" in first
    )  # a package the container lacks keeps the lock's version
    assert 'marked==1.0 ; python_version < "3.13"' in first  # environment markers are kept
    # Matching can pull in packages the lock does not name at their newest: they are pinned too.
    pins = next(r for r in reqs if "onlylock" not in r)
    assert pins.split() == [
        "numpy==2.1.3",
        "trans==2.0",
    ]  # what the host has at other versions
    # The fake never really installs, so the final check still sees drift: the sync must fail.
    assert res.returncode == 1 and "drifts from the container" in res.output, res.output


def _swap_uv(sandbox, fail_install=False):
    """A `uv` whose `venv` makes a working fake venv and whose `pip install` may fail."""
    log = sandbox.root / "uv.calls"
    fake = sandbox.root / ".venv-fake-python"
    fake.write_text(
        '#!/bin/sh\n[ "$1" = "-c" ] && case "$2" in "import platform"*) echo 3.12.3;; esac\n'
        '[ "$1" = "-" ] && cat > /dev/null\nexit 0\n'
    )
    fake.chmod(0o755)
    uv = sandbox.bin / "uv"
    uv.write_text(
        "#!/bin/sh\n"
        f'echo "$*" >> "{log}"\n'
        'case "$1" in\n'
        f'  venv) mkdir -p "$2/bin"; cp "{fake}" "$2/bin/python"; touch "$2/new-venv";;\n'
        + ('  pip) echo "there is no version of rasterio==1.5.2+gbx1" >&2; exit 1;;\n' if fail_install else "")
        + "esac\n"
    )
    uv.chmod(0o755)
    return log


def _old_venv(sandbox, venv=None):
    python, _ = _fake_venv(sandbox, venv)
    old = python.parent.parent
    (old / "old-venv").write_text("keep me")
    return old


def test_recreate_leaves_the_old_venv_alone_when_the_install_fails(sandbox):
    # The destructive step used to run first: a failed install left the venv empty.
    old = _old_venv(sandbox)
    _swap_uv(sandbox, fail_install=True)
    _fake_lock(sandbox)

    res = sandbox.run("gbx-venv-sync.sh", "--recreate")

    assert res.returncode != 0, res.output
    assert "Fix:" in res.output, res.output
    assert (old / "old-venv").read_text() == "keep me"
    assert (old / "bin" / "python").exists()
    assert not (old / "new-venv").exists()
    assert [p.name for p in sandbox.root.glob(".venv-pyrx*")] == [".venv-pyrx"]  # no staging left


def test_recreate_swaps_the_new_venv_in_once_the_install_succeeded(sandbox):
    old = _old_venv(sandbox)
    log = _swap_uv(sandbox)
    _fake_lock(sandbox)

    res = sandbox.run("gbx-venv-sync.sh", "--recreate")

    assert "Fix:" not in res.output
    assert (old / "new-venv").exists() and not (old / "old-venv").exists(), res.output
    assert [p.name for p in sandbox.root.glob(".venv-pyrx*")] == [".venv-pyrx"]
    first_install = next(c for c in log.read_text().splitlines() if c.startswith("pip install"))
    assert ".venv-pyrx/bin/python" not in first_install  # built in the staging venv, not in place


def _fake_mv(sandbox, on_staging):
    """A `mv` that fails (`exit 1`) or interrupts the script (TERM to its parent, then a no-op move) when it is
    asked to move a staging venv; every other move is the real one."""
    mv = sandbox.bin / "mv"
    mv.write_text(
        f'#!/bin/sh\ncase "$1" in *.staging.*) {on_staging};; esac\nexec /bin/mv "$@"\n'
    )
    mv.chmod(0o755)


def _no_leftovers(sandbox):
    return [p.name for p in sandbox.root.glob(".venv-pyrx*")] == [".venv-pyrx"]


def test_recreate_restores_the_old_venv_when_the_new_one_cannot_be_moved_in(sandbox):
    old = _old_venv(sandbox)
    _swap_uv(sandbox)
    _fake_lock(sandbox)
    _fake_mv(sandbox, "exit 1")  # the staging -> final move fails, after the old venv was moved aside

    res = sandbox.run("gbx-venv-sync.sh", "--recreate")

    assert res.returncode != 0, res.output
    assert "could not move the new venv into place" in res.output and "Fix:" in res.output
    assert (old / "old-venv").read_text() == "keep me"
    assert not (old / "new-venv").exists()
    assert _no_leftovers(sandbox)  # neither .old.* nor .staging.* remains


def test_an_interrupt_during_the_swap_puts_the_old_venv_back(sandbox):
    old = _old_venv(sandbox)
    _swap_uv(sandbox)
    _fake_lock(sandbox)
    _fake_mv(sandbox, 'kill -TERM "$PPID"; exit 0')  # TERM lands between the two moves

    res = sandbox.run("gbx-venv-sync.sh", "--recreate")

    assert res.returncode == 130, res.output
    assert (old / "old-venv").read_text() == "keep me" and (old / "bin" / "python").exists()
    assert _no_leftovers(sandbox)


def test_an_interrupt_after_the_new_venv_is_in_place_keeps_it_and_drops_the_old(sandbox):
    old = _old_venv(sandbox)
    _swap_uv(sandbox)
    _fake_lock(sandbox)
    _fake_mv(sandbox, '/bin/mv "$@"; kill -TERM "$PPID"; exit 0')  # the move lands, then TERM

    res = sandbox.run("gbx-venv-sync.sh", "--recreate")

    assert res.returncode == 130, res.output
    assert (old / "new-venv").exists() and not (old / "old-venv").exists()
    assert _no_leftovers(sandbox)


@pytest.mark.parametrize("suffix", ["/.", "/./", "/", "//"])
def test_a_dot_segment_on_the_venv_does_not_put_the_staging_dir_inside_it(sandbox, suffix):
    old = _old_venv(sandbox)
    _swap_uv(sandbox)
    _fake_lock(sandbox)

    res = sandbox.run("gbx-venv-sync.sh", "--recreate", "--venv", f"{old}{suffix}")

    assert res.returncode == 0, res.output
    assert (old / "new-venv").exists() and not (old / "old-venv").exists()
    assert _no_leftovers(sandbox)


def test_venv_dot_means_the_callers_directory(sandbox):
    old = _old_venv(sandbox)
    _swap_uv(sandbox)
    _fake_lock(sandbox)
    proc = subprocess.run(
        ["bash", str(sandbox.commands / "gbx-venv-sync.sh"), "--recreate", "--venv", "."],
        cwd=old,
        env=sandbox.env(),
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert (old / "new-venv").exists() and not (old / "old-venv").exists()
    assert _no_leftovers(sandbox)


def test_a_relative_gbx_pyrx_venv_means_the_same_to_every_command(sandbox, tmp_path):
    """From a subdirectory, GBX_PYRX_VENV=rel-venv names <subdir>/rel-venv for the test commands too, not
    <repo>/rel-venv (they cd to the repo root before they read it)."""
    here = tmp_path / "elsewhere"
    here.mkdir()
    python, log = _fake_venv(sandbox, here / "rel-venv")
    proc = subprocess.run(
        ["bash", str(sandbox.commands / "gbx-test-pyrx.sh"), "--path", "python/geobrix/test/zarr/test_keys.py"],
        cwd=here,
        env=sandbox.env(GBX_PYRX_VENV="rel-venv"),
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    workers, _, _ = _last_python_call(log)
    assert Path(workers).resolve() == python.resolve()


def test_an_unreadable_container_is_not_reported_as_drift(sandbox):
    _curated_sandbox(sandbox, _env_json(numpy="2.1.3"))

    res = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_RC="1")

    assert res.returncode == 1, res.output  # drift is 3
    assert "could not read the container" in res.output and "drifts" not in res.output


def test_recreate_match_container_says_when_it_could_not_check(sandbox):
    old = _old_venv(sandbox)
    _curated_sandbox_files = sandbox.root / "scripts" / "ci"
    _curated_sandbox_files.mkdir(parents=True)
    shutil.copy(REPO_ROOT / "scripts" / "ci" / "venv_env_report.py", _curated_sandbox_files)
    fake = sandbox.root / ".venv-fake-python"
    fake.write_text(
        '#!/bin/sh\nif [ "$1" = "-" ]; then cat > /dev/null; '
        f"echo '{_env_json()}'; exit 0; fi\n"
        f'exec "{sys.executable}" "$@"\n'
    )
    fake.chmod(0o755)
    uv = sandbox.bin / "uv"
    uv.write_text(
        "#!/bin/sh\n"
        f'case "$1" in venv) mkdir -p "$2/bin"; cp "{fake}" "$2/bin/python"; touch "$2/new-venv";; esac\n'
    )
    uv.chmod(0o755)
    _fake_lock(sandbox)
    # the container is read once for the Python version (ok), then not at all for the check
    flaky = sandbox.bin / "docker"
    real = flaky.read_text()
    counter = sandbox.root / "docker.calls"
    flaky.write_text(
        f'#!/bin/sh\nif [ "$1" = "exec" ]; then n=$(cat "{counter}" 2>/dev/null || echo 0); n=$((n+1)); '
        f'echo $n > "{counter}"; [ $n -ge 2 ] && exit 1; fi\n' + real.split("\n", 1)[1]
    )

    res = sandbox.run(
        "gbx-venv-sync.sh", "--match-container", "--recreate", FAKE_DOCKER_EXEC_STDOUT=_env_json()
    )

    assert res.returncode == 1, res.output
    assert "could not be checked against the container" in res.output
    assert "drifts from the container" not in res.output
    assert (old / "old-venv").read_text() == "keep me" and _no_leftovers(sandbox)


@pytest.mark.parametrize("command", ["gbx-venv-sync.sh", "gbx-venv-check.sh"])
def test_a_relative_venv_resolves_against_the_callers_directory_not_the_repo(
    sandbox, tmp_path, command
):
    here = tmp_path / "elsewhere"
    here.mkdir()
    _swap_uv(sandbox)
    _fake_lock(sandbox)
    if command == "gbx-venv-check.sh":
        _curated_sandbox(sandbox, _env_json())
        shutil.move(str(sandbox.root / ".venv-pyrx"), str(here / "rel-venv"))
    proc = subprocess.run(
        ["bash", str(sandbox.commands / command), "--venv", "rel-venv"],
        cwd=here,
        env=sandbox.env(FAKE_DOCKER_EXEC_STDOUT=_env_json()),
        capture_output=True,
        text=True,
    )
    out = proc.stdout + proc.stderr
    if command == "gbx-venv-sync.sh":
        assert (here / "rel-venv" / "new-venv").exists(), out
        assert not (sandbox.root / "rel-venv").exists()
    else:
        assert f"host venv : {here}/rel-venv" in out, out


def test_relocatable_is_asked_of_the_staging_venv_only(sandbox):
    log = _swap_uv(sandbox)
    _fake_lock(sandbox)
    sandbox.run("gbx-venv-sync.sh")  # a first sync: the venv stays where it is built
    fresh = [c for c in log.read_text().splitlines() if c.startswith("venv ")]
    assert len(fresh) == 1 and "--relocatable" not in fresh[0], fresh

    log.unlink()
    sandbox.run("gbx-venv-sync.sh", "--recreate")  # staging: moved afterwards
    staged = [c for c in log.read_text().splitlines() if c.startswith("venv ")]
    assert len(staged) == 1 and "--relocatable" in staged[0], staged


def _match_recreate(sandbox, *, host_numpy, container_numpy):
    """`--match-container --recreate` over an old venv: the staging venv reports `host_numpy`, the container
    `container_numpy`."""
    _curated_sandbox(sandbox, _env_json(numpy="0.0.1"))  # the old venv's own report: never consulted
    old = sandbox.root / ".venv-pyrx"
    (old / "old-venv").write_text("keep me")
    fake = sandbox.root / ".venv-fake-python"
    fake.write_text(
        '#!/bin/sh\nif [ "$1" = "-" ]; then cat > /dev/null; '
        f"echo '{_env_json(numpy=host_numpy)}'; exit 0; fi\n"
        f'exec "{sys.executable}" "$@"\n'
    )
    fake.chmod(0o755)
    uv = sandbox.bin / "uv"
    uv.write_text(
        "#!/bin/sh\n"
        f'case "$1" in venv) mkdir -p "$2/bin"; cp "{fake}" "$2/bin/python"; touch "$2/new-venv";; esac\n'
    )
    uv.chmod(0o755)
    _fake_lock(sandbox)
    res = sandbox.run(
        "gbx-venv-sync.sh",
        "--match-container",
        "--recreate",
        FAKE_DOCKER_EXEC_STDOUT=_env_json(numpy=container_numpy),
    )
    return res, old


def test_recreate_match_container_keeps_the_old_venv_when_the_new_one_drifts(sandbox):
    res, old = _match_recreate(sandbox, host_numpy="2.3.4", container_numpy="2.1.3")

    assert res.returncode == 1, res.output
    assert "the new venv drifts from the container" in res.output and "Fix:" in res.output
    assert re.search(r"numpy\s+2\.3\.4\s+2\.1\.3\s+DRIFT", res.output)
    assert (old / "old-venv").read_text() == "keep me" and not (old / "new-venv").exists()
    assert _no_leftovers(sandbox)


def test_recreate_match_container_swaps_in_a_venv_that_matches(sandbox):
    res, old = _match_recreate(sandbox, host_numpy="2.1.3", container_numpy="2.1.3")

    assert res.returncode == 0, res.output
    assert (old / "new-venv").exists() and not (old / "old-venv").exists()
    assert res.output.count("host venv matches the container") == 1  # checked once, before the swap
    assert _no_leftovers(sandbox)


def test_venv_check_prints_the_fix_on_drift_and_a_plain_tick_on_a_clean_match(sandbox):
    _curated_sandbox(sandbox, _env_json(numpy="2.3.4"))

    drift = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_STDOUT=_env_json(numpy="2.1.3"))
    assert drift.returncode == 3, drift.output
    assert "Fix: bash scripts/commands/gbx-venv-sync.sh --match-container --recreate" in drift.output

    clean = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_STDOUT=_env_json(numpy="2.3.4"))
    assert clean.returncode == 0, clean.output
    assert "✅ host venv matches the container" in clean.output
    assert "WARN" not in clean.output and "Fix:" not in clean.output


def test_venv_check_passes_with_a_warn_on_the_expected_payload_divergence(sandbox):
    payload = {"gdal": "3.13.3", "proj": "9.9.0", "geos": "3.15.0"}
    host = _env_json(numpy="2.1.3", rasterio="1.5.2")
    _curated_sandbox(sandbox, host)
    container = _env_json(numpy="2.1.3", rasterio="1.5.2+gbx1", natives=payload)

    res = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_STDOUT=container)

    assert res.returncode == 0, res.output
    assert re.search(r"rasterio\s+1\.5\.2\s+1\.5\.2\+gbx1\s+EXPECTED", res.output)
    assert re.search(r"gdal\s+3\.12\.1\s+3\.13\.3\s+EXPECTED", res.output)
    assert "WARN" in res.output and "container" in res.output
    assert "DRIFT" not in res.output.replace("drifts from", "")

    # Any other drift still fails, beside the expected divergence.
    drifted = _env_json(numpy="2.0.0", rasterio="1.5.2+gbx1", natives=payload)
    res = sandbox.run("gbx-venv-check.sh", FAKE_DOCKER_EXEC_STDOUT=drifted)
    assert res.returncode == 3, res.output
    assert re.search(r"numpy\s+2\.1\.3\s+2\.0\.0\s+DRIFT", res.output)


def test_no_command_hard_codes_a_package_index():
    # This is a public repository: a package index comes from PIP_INDEX_URL or pip's own
    # configuration, never from a literal URL in a command.
    commands = Path(__file__).resolve().parents[1] / "commands"
    literal_index = re.compile(
        r"(--(extra-)?index-url[ =]+|INDEX_URL=|index-url *= *)[\"']?https?://", re.IGNORECASE
    )
    offenders = [
        f"{path.name}:{n}"
        for path in sorted(commands.glob("*"))
        if path.suffix in {".sh", ".md", ".py"}
        for n, line in enumerate(path.read_text(errors="replace").splitlines(), 1)
        if literal_index.search(line)
    ]
    assert offenders == [], offenders


# ------------------------------------------------ gbx:data:stage-sample (the .sh around the launcher)


def _stage_sample_sandbox(sandbox):
    """The command with a stub launcher that records its argv, and a `uv` that records its own.

    The launcher itself is tested in test_stage_sample_to_volume.py; here only the script around it:
    which interpreter it picks, what it hands on, and that --help runs nothing."""
    launcher = sandbox.root / "examples" / "tests" / "stage_sample_to_volume.py"
    launcher.parent.mkdir(parents=True)
    launcher.write_text(
        "import json, os, sys\n"
        'open(os.environ["STUB_LOG"], "a").write(json.dumps(sys.argv[1:]) + "\\n")\n'
    )
    uv = sandbox.bin / "uv"
    uv.write_text('#!/bin/sh\necho "$@" >> "$UV_LOG"\nexit 1\n')
    uv.chmod(0o755)
    stub_log, uv_log = sandbox.root / "launcher.log", sandbox.root / "uv.log"
    env = dict(
        STUB_LOG=str(stub_log),
        UV_LOG=str(uv_log),
        GBX_PYRX_VENV=str(sandbox.root / "no-venv"),  # so the SDK python comes from uv, not a venv
    )
    return env, stub_log, uv_log


def test_stage_sample_help_exits_zero_and_runs_nothing(sandbox):
    env, stub_log, uv_log = _stage_sample_sandbox(sandbox)

    res = sandbox.run("gbx-data-stage-sample.sh", "--help", **env)

    assert res.returncode == 0, res.output
    assert "--dry-run" in res.output and "--profile" in res.output
    assert not stub_log.exists() and not uv_log.exists()


def test_stage_sample_dry_run_needs_neither_uv_nor_the_sdk_and_keeps_the_log_out_of_the_launcher(
    sandbox,
):
    env, stub_log, uv_log = _stage_sample_sandbox(sandbox)

    res = sandbox.run(
        "gbx-data-stage-sample.sh", "--dry-run", "--path", "x", "--log", "l.log", **env
    )

    # uv is present here and fails every call: a dry run must not call it
    assert res.returncode == 0, res.output
    assert not uv_log.exists(), uv_log.read_text()
    assert json.loads(stub_log.read_text()) == ["--dry-run", "--path", "x"]  # no --log
    assert (sandbox.root / "test-logs" / "l.log").exists()


def test_stage_sample_hands_the_corpus_options_to_the_launcher_and_documents_them(sandbox):
    env, stub_log, _uv_log = _stage_sample_sandbox(sandbox)

    helped = sandbox.run("gbx-data-stage-sample.sh", "--help", **env)
    res = sandbox.run(
        "gbx-data-stage-sample.sh", "--bench-corpus", "--dry-run", "--skip-existing", **env
    )

    assert "--bench-corpus" in helped.output and "--skip-existing" in helped.output
    assert res.returncode == 0, res.output
    assert json.loads(stub_log.read_text()) == ["--bench-corpus", "--dry-run", "--skip-existing"]


def test_the_serverless_notebook_command_hands_the_runner_its_arguments_whole(sandbox):
    """The wrapper parses only --help and --log: every other argument, valued or not, reaches the runner as given."""
    env, _stub_log, uv_log = _stage_sample_sandbox(sandbox)
    (sandbox.bin / "uv").write_text('#!/bin/sh\nfor a in "$@"; do echo "$a"; done >> "$UV_LOG"\nexit 0\n')
    runner = sandbox.root / "examples" / "tests" / "run_notebooks_serverless.py"
    runner.parent.mkdir(parents=True, exist_ok=True)
    runner.write_text("")
    args = ["--notebook", "a.ipynb", "--dep-notebook", "cfg.ipynb", "--existing-cluster-id", "0101-x",
            "--new-cluster", "--jar", "/Volumes/c/s/v/j.jar", "--access-mode", "standard"]  # fmt: skip

    res = sandbox.run("gbx-test-notebooks-serverless.sh", *args, **env)

    assert res.returncode == 0, res.output
    seen = uv_log.read_text().splitlines()
    assert seen[seen.index("python") + 2 :] == args  # after the interpreter and the runner script


def test_stage_sample_without_dry_run_runs_the_launcher_on_the_sdk_python(sandbox):
    env, stub_log, uv_log = _stage_sample_sandbox(sandbox)

    res = sandbox.run("gbx-data-stage-sample.sh", "--profile", "p", **env)

    # the fake uv fails, so the launcher never runs and the command exits non-zero
    assert res.returncode != 0
    assert not stub_log.exists()
    call = uv_log.read_text().split()
    assert call[:2] == ["run", "--no-project"]
    assert call[-4] == "python" and call[-3].endswith("examples/tests/stage_sample_to_volume.py")
    assert call[-2:] == ["--profile", "p"]


# --- the env wheels in the workspace launchers: the Serverless runner's dependency list, stage-wheel --env ------

def _launcher(name, monkeypatch):
    import importlib
    from unittest import mock

    monkeypatch.syspath_prepend(str(REPO_ROOT / "examples" / "tests"))
    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "test-profile")  # the runner picks no profile itself
    with mock.patch.dict(os.environ):  # stage_wheel_to_volume copies databricks_cluster_config.env in at import
        return importlib.import_module(name)


ENV6 = "/Volumes/c/s/v/geobrix-0.6.0+env6-py3-none-any.whl"


def _extra(env, name):
    lines = (REPO_ROOT / f"python/geobrix/envs/env{env}/extra-{name}.txt").read_text().splitlines()
    return [ln.split("#", 1)[0].strip() for ln in lines if ln.split("#", 1)[0].strip()]


@pytest.mark.parametrize(
    "wheel, extras, env_version, want",
    [
        (ENV6, ["stac", "vizx"], "6", [ENV6, *_extra(6, "stac"), *[r for r in _extra(6, "vizx") if r not in _extra(6, "stac")]]),
        (ENV6, [], "6", [ENV6]),  # the bare env wheel: its core is the wheel's own Requires-Dist
        (ENV6, ["light_env6"], "6", "needs no light extra"),
        (ENV6.replace("env6", "env5"), ["models_gpu_env5"], "5", "--extra-deps 'torch==2.9.0,torchvision==0.24.0,segment-geospatial,opencv-python-headless==4.11.0.86'"),
        ("/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl", ["photogrammetry_gpu_env5"], "5", "--extra-deps 'pycolmap-cuda12==4.2.1'"),
        ("/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl", ["light_env6"], "6", "it requires geobrix==0.6.1+env6"),
        (ENV6, ["overture"], "6", "has no [overture]"),
        (ENV6, ["vizx"], "5", "Fix: pass --env-version 6"),
        ("/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl", ["vizx"], "6", None),  # the plain wheel: pyproject's [vizx]
    ],
)  # fmt: skip
def test_the_serverless_runner_installs_an_env_wheel_with_its_own_extras(monkeypatch, wheel, extras, env_version, want):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    if isinstance(want, str):
        with pytest.raises(SystemExit, match=re.escape(want)):
            runner._build_dep_list(wheel, extras, [], env_version)
        return
    deps = runner._build_dep_list(wheel, extras, [], env_version)
    if want is None:
        import tomllib

        vizx = tomllib.loads((REPO_ROOT / "python/geobrix/pyproject.toml").read_text())["project"]
        assert deps == [wheel, *vizx["optional-dependencies"]["vizx"]]
    else:
        assert deps == want
    assert runner.wheel_env(runner.DEFAULT_WHEEL) == int(runner.DEFAULT_ENV_VERSION) == 6
    assert runner._split_deps("rich, overturemaps>=2,<3") == ["rich", "overturemaps>=2,<3"]
    # Fail on revert: an option line of an offline install (--no-index, --find-links=DIR) is its own entry, not glued
    # to its neighbours (pip: "Invalid requirement: --no-index,--find-links=...").
    assert runner._split_deps("--no-index,--find-links=/V/x86_64,--find-links=/V/aarch64,geobrix @ file:///V/g.whl,h3==4.5.0") == [
        "--no-index", "--find-links=/V/x86_64", "--find-links=/V/aarch64", "geobrix @ file:///V/g.whl", "h3==4.5.0"]


@pytest.mark.parametrize(
    "wheel, extra, want",
    [
        # the PEP 685 spellings of an extra name (case, '-', '_' and '.' are one separator) reach the same refusal
        (ENV6, "Light-Env6", "needs no light extra"),
        (ENV6.replace("env6", "env5"), "models-gpu-env5", "a 0.5.x GPU extra, dropped in 0.6.0"),
        (ENV6.replace("env6", "env5"), "GPU.ENV5.ALL", "a 0.5.x GPU extra, dropped in 0.6.0"),
        ("/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl", "models-gpu-env5", "a 0.5.x GPU extra, dropped in 0.6.0"),
        ("/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl", "light-dbr19", "a 0.5.x name; it requires geobrix=="),
        ("/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl", "Light.Env6", "it requires geobrix==0.6.1+env6"),
    ],
)  # fmt: skip
def test_the_serverless_runner_normalizes_extra_names_before_it_refuses_one(monkeypatch, wheel, extra, want):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    with pytest.raises(SystemExit, match=re.escape(want)):
        runner._build_dep_list(wheel, [extra], [], "5" if "env5" in wheel or "gpu" in extra.lower() else "6")


def test_the_serverless_runner_finds_an_extra_under_any_spelling(monkeypatch):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    assert runner._build_dep_list(ENV6, ["STAC"], [], "6") == runner._build_dep_list(ENV6, ["stac"], [], "6")
    plain = "/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl"
    assert runner._build_dep_list(plain, ["Zarr-Env6"], [], "6") == runner._build_dep_list(plain, ["zarr_env6"], [], "6")
    assert runner._build_dep_list(plain, ["zarr-env6"], [], "6")[1:]  # it has packages: not "not found"


@pytest.mark.parametrize("wheel", [ENV6, "/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl"])
def test_an_empty_extras_option_means_the_wheel_alone(monkeypatch, wheel):
    """--extras '' (the CSV is empty) must reach the job environment as the wheel and nothing else."""
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    reached = {}

    def stop(**kw):
        raise RuntimeError("workspace client reached")

    sdk = type(sys)("databricks.sdk")
    sdk.WorkspaceClient = stop
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    real = runner._build_dep_list
    monkeypatch.setattr(runner, "_build_dep_list", lambda *a: reached.setdefault("deps", real(*a)))
    nb = REPO_ROOT / "examples" / "tests" / "probe_arrow_empty_chunks.ipynb"
    monkeypatch.setattr(sys, "argv", ["run_notebooks_serverless.py", "--notebook", str(nb), "--wheel", wheel,
                                      "--extras", "", "--env-version", "6"])  # fmt: skip
    with pytest.raises(RuntimeError, match="workspace client reached"):  # no SystemExit from the option parsing
        runner.main()
    assert reached["deps"] == [wheel]


def test_the_serverless_runner_submits_one_jar_task_with_the_jar_as_a_java_dependency(monkeypatch):
    from types import SimpleNamespace

    jobs = pytest.importorskip("databricks.sdk.service.jobs")  # the launcher's own interpreter has it
    RunLifeCycleState, RunResultState = jobs.RunLifeCycleState, jobs.RunResultState
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    sent = {}

    def fake_submit(w, **kw):
        sent.update(kw)
        return SimpleNamespace(run_id=7)

    state = SimpleNamespace(life_cycle_state=RunLifeCycleState.TERMINATED, result_state=RunResultState.SUCCESS,
                            state_message="")  # fmt: skip
    w = SimpleNamespace(jobs=SimpleNamespace(
        get_run=lambda run_id: SimpleNamespace(run_page_url="u", state=state, tasks=[]),
        get_run_output=lambda run_id: SimpleNamespace(logs="E-JARtask wall_s=1.0"),
    ))  # fmt: skip
    monkeypatch.setattr(runner, "submit_once", fake_submit)
    assert runner.run_jar_task(w, "a.b.Job", "/Volumes/c/s/v/j.jar", ["t1", "t2", "3"], "6", 0)
    (env,), (task,) = sent["environments"], sent["tasks"]
    assert env.spec.java_dependencies == ["/Volumes/c/s/v/j.jar"] and env.spec.environment_version == "6"
    assert task.environment_key == env.environment_key and task.max_retries == 0 and task.disable_auto_optimization
    assert (task.spark_jar_task.main_class_name, task.spark_jar_task.parameters) == ("a.b.Job", ["t1", "t2", "3"])


def test_the_serverless_runner_submits_one_python_task_on_a_new_cluster_with_the_wheel_and_both_jars(
    monkeypatch, tmp_path
):
    from types import SimpleNamespace

    jobs = pytest.importorskip("databricks.sdk.service.jobs")  # the launcher's own interpreter has it
    workspace = pytest.importorskip("databricks.sdk.service.workspace")
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    sent, imported = {}, {}

    def fake_submit(w, **kw):
        sent.update(kw)
        return SimpleNamespace(run_id=7)

    state = SimpleNamespace(life_cycle_state=jobs.RunLifeCycleState.TERMINATED,
                            result_state=jobs.RunResultState.SUCCESS, state_message="")  # fmt: skip
    w = SimpleNamespace(
        jobs=SimpleNamespace(
            get_run=lambda run_id: SimpleNamespace(run_page_url="u", state=state, tasks=[]),
            get_run_output=lambda run_id: SimpleNamespace(logs="E-PYtask ok"),
        ),
        workspace=SimpleNamespace(
            mkdirs=lambda d: None,
            import_=lambda path, **kw: imported.update(path=path, **kw),
            get_status=lambda path: SimpleNamespace(object_type=workspace.ObjectType.FILE),
        ),
    )  # fmt: skip
    monkeypatch.setattr(runner, "submit_once", fake_submit)
    py = tmp_path / "entry.py"
    py.write_text("print('x')\n")
    cluster = runner.JobCluster(spark_version="17.3.x-scala2.13", num_workers=0, user_name="me@x.com",
                                jar="/Volumes/c/s/v/g.jar", wheel="/Volumes/c/s/v/g+env5.whl",
                                extra_jars=("/Volumes/c/s/v/t.jar",))  # fmt: skip

    assert runner.run_python_task(w, py, "/Users/me@x.com/d", ["a", "b"], cluster, 0)

    (task,) = sent["tasks"]
    assert imported["path"] == "/Users/me@x.com/d/entry.py" and imported["format"] == workspace.ImportFormat.AUTO
    assert (task.spark_python_task.python_file, task.spark_python_task.parameters) == (imported["path"], ["a", "b"])
    assert task.max_retries == 0 and task.new_cluster.spark_version == "17.3.x-scala2.13"
    assert task.new_cluster.num_workers == 0  # no worker: a single node cluster, which needs its profile and tag
    assert task.new_cluster.spark_conf["spark.databricks.cluster.profile"] == "singleNode"
    assert task.new_cluster.custom_tags == {"ResourceClass": "SingleNode"}
    assert [(lib.whl, lib.jar) for lib in task.libraries] == [
        ("/Volumes/c/s/v/g+env5.whl", None), (None, "/Volumes/c/s/v/g.jar"), (None, "/Volumes/c/s/v/t.jar"),
    ]  # fmt: skip


def _series_tree(tmp_path):
    """A series folder: a notebook, and lakeflow/land with modules, a data file, a cache, a hidden file and tests."""
    series = tmp_path / "series"
    land = series / "lakeflow" / "land"
    (land / "__pycache__").mkdir(parents=True)
    (land / "tests").mkdir()
    (land / "sub").mkdir()
    (series / "02_nb.ipynb").write_text('{"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}')
    (land / "scenes.py").write_text("X = 1\n")
    (land / "ledger.py").write_text("Y = 2\n")
    (land / "sub" / "deep.py").write_text("Z = 3\n")
    (land / "schema.json").write_text("{}")
    (land / "__pycache__" / "scenes.cpython-312.pyc").write_bytes(b"\0")
    (land / "tests" / "test_scenes.py").write_text("def test(): pass\n")
    (land / ".hidden.py").write_text("H = 1\n")
    return series


def _fake_workspace(monkeypatch):
    """A workspace client that records mkdirs/import_, with the SDK's ImportFormat stubbed (no SDK needed)."""
    from enum import Enum
    from types import SimpleNamespace

    class ImportFormat(Enum):
        AUTO = "AUTO"
        JUPYTER = "JUPYTER"

    for name in ("databricks.sdk", "databricks.sdk.service"):
        monkeypatch.setitem(sys.modules, name, type(sys)(name))
    ws_mod = type(sys)("databricks.sdk.service.workspace")
    ws_mod.ImportFormat = ImportFormat
    monkeypatch.setitem(sys.modules, "databricks.sdk.service.workspace", ws_mod)
    calls = SimpleNamespace(dirs=[], imports={})
    w = SimpleNamespace(workspace=SimpleNamespace(
        mkdirs=lambda d: calls.dirs.append(d),
        import_=lambda path, **kw: calls.imports.__setitem__(path, kw),
    ))  # fmt: skip
    return w, calls, ImportFormat


def test_dep_dir_files_land_at_their_relative_path_as_files_and_skip_cache_hidden_and_tests(monkeypatch, tmp_path):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    series = _series_tree(tmp_path)
    w, calls, fmt = _fake_workspace(monkeypatch)
    recorded = []
    monkeypatch.setattr(runner._workspace_sweep, "record", lambda w_, paths, scope: recorded.extend(paths))

    files = runner._collect_dep_dirs([str(series / "lakeflow" / "land")], series)
    runner._import_dep_files(w, files, "/Users/me@x.com/jobs/geobrix/serverless-run/L1/")

    root = "/Users/me@x.com/jobs/geobrix/serverless-run/L1/lakeflow/land"
    assert sorted(calls.imports) == [f"{root}/ledger.py", f"{root}/scenes.py", f"{root}/schema.json",
                                     f"{root}/sub/deep.py"]  # fmt: skip
    assert all(kw["format"] == fmt.AUTO and kw["overwrite"] for kw in calls.imports.values())  # files, not notebooks
    assert base64.b64decode(calls.imports[f"{root}/scenes.py"]["content"]) == b"X = 1\n"
    assert {root, f"{root}/sub"} <= set(calls.dirs)  # the parent folders are made
    assert sorted(recorded) == sorted(calls.imports)  # recorded for gbx:workspace:sweep


def test_dep_dir_files_are_not_recorded_with_keep_notebooks(monkeypatch, tmp_path):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    series = _series_tree(tmp_path)
    w, calls, _ = _fake_workspace(monkeypatch)
    recorded, forgotten = [], []
    monkeypatch.setattr(runner._workspace_sweep, "record", lambda w_, paths, scope: recorded.extend(paths))
    monkeypatch.setattr(runner._workspace_sweep, "forget", lambda w_, paths: forgotten.extend(paths))
    monkeypatch.setattr(runner, "KEEP_NOTEBOOKS", True)

    runner._import_dep_files(w, runner._collect_dep_dirs([str(series / "lakeflow" / "land")], series), "/ws")

    assert recorded == [] and sorted(forgotten) == sorted(calls.imports) and calls.imports


def test_a_dep_dir_outside_the_notebook_directory_is_refused_with_a_fix(monkeypatch, tmp_path):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    series = _series_tree(tmp_path)
    other = tmp_path / "elsewhere"
    other.mkdir()
    (other / "m.py").write_text("A = 1\n")

    with pytest.raises(ValueError, match=r"outside the notebooks' directory[\s\S]*Fix:"):
        runner._collect_dep_dirs([str(other)], series)
    with pytest.raises(ValueError, match=r"not a directory[\s\S]*Fix:"):
        runner._collect_dep_dirs([str(series / "missing")], series)


def test_a_dep_dir_python_source_notebook_is_refused_with_a_fix(monkeypatch, tmp_path):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    series = _series_tree(tmp_path)
    (series / "lakeflow" / "land" / "nb.py").write_text("# Databricks notebook source\nprint(1)\n")

    with pytest.raises(ValueError, match=r"source notebook[\s\S]*Fix:"):
        runner._collect_dep_dirs([str(series / "lakeflow" / "land")], series)


def test_the_launcher_refuses_a_dep_dir_outside_the_notebooks_before_any_workspace_call(
    monkeypatch, tmp_path, capsys
):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    series = _series_tree(tmp_path)
    other = tmp_path / "elsewhere"
    other.mkdir()
    argv = ["--notebook", str(series / "02_nb.ipynb"), "--no-wheel", "--dep-dir", str(other)]

    with pytest.raises(SystemExit) as exc:
        _run_main_to_the_workspace_client(runner, monkeypatch, argv)
    assert exc.value.code == 2
    assert "Fix:" in capsys.readouterr().err
    # inside the notebook directory the same launch gets as far as the workspace client
    argv[-1] = str(series / "lakeflow" / "land")
    assert _run_main_to_the_workspace_client(runner, monkeypatch, argv)


def _run_main_to_the_workspace_client(runner, monkeypatch, argv):
    """Run the launcher's main() with a stub client: True when it got as far as the workspace client."""

    def stop(**kw):
        raise RuntimeError("workspace client reached")

    sdk = type(sys)("databricks.sdk")
    sdk.WorkspaceClient = stop
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    monkeypatch.setattr(sys, "argv", ["run_notebooks_serverless.py", *argv])
    try:
        runner.main()
    except RuntimeError as exc:
        assert "workspace client reached" in str(exc)
        return True
    return False


@pytest.mark.parametrize(
    "runtime, wheel, want",
    [
        ("17.3.x-scala2.13", ENV6, "takes the env5 wheel"),
        ("18.0.x-scala2.13", ENV6, "takes the env5 wheel"),
        ("19.x-scala2.13", ENV6.replace("env6", "env5"), "takes the env6 wheel"),
        ("17.3.x-scala2.13", ENV6.replace("env6", "env5"), None),
        ("19.x-scala2.13", ENV6, None),
        ("19.x-scala2.13", "/Volumes/c/s/v/geobrix-0.6.1-py3-none-any.whl", None),  # the plain wheel has no env
    ],
)  # fmt: skip
def test_the_serverless_python_task_checks_the_wheel_against_the_cluster_runtime(
    monkeypatch, tmp_path, capsys, runtime, wheel, want
):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    py = tmp_path / "entry.py"
    py.write_text("print('x')\n")
    argv = ["--python-task", str(py), "--new-cluster", runtime, "--wheel", wheel]
    if want is None:
        assert _run_main_to_the_workspace_client(runner, monkeypatch, argv)
        return
    monkeypatch.setattr(sys, "argv", ["run_notebooks_serverless.py", *argv])
    with pytest.raises(SystemExit):
        runner.main()
    assert want in capsys.readouterr().err


def test_pip_wheel_repoints_only_the_pip_file_lines(monkeypatch):
    import json as _json

    runner = _launcher("run_notebooks_serverless", monkeypatch)
    nb = {"cells": [
        {"cell_type": "code", "source": ['%pip install "geobrix[zarr] @ file:///Volumes/c/s/v/geobrix-0.6.0+env6-py3-none-any.whl"\n']},
        {"cell_type": "code", "source": ['W = "/Volumes/c/s/v/geobrix-0.6.0+env6-py3-none-any.whl"\n']},
        {"cell_type": "markdown", "source": ["@ file:///Volumes/c/s/v/x.whl"]},
    ]}  # fmt: skip
    out = _json.loads(runner._repoint_pip_wheel(_json.dumps(nb).encode(), "/Volumes/c/s/iso/g+env6.whl"))
    assert out["cells"][0]["source"] == ['%pip install "geobrix[zarr] @ file:///Volumes/c/s/iso/g+env6.whl"\n']
    assert out["cells"][1]["source"] == nb["cells"][1]["source"]
    assert out["cells"][2]["source"] == nb["cells"][2]["source"]


def test_pip_wheel_repoints_a_geobrix_release_url_line_and_no_other_url(monkeypatch):
    import json as _json

    runner = _launcher("run_notebooks_serverless", monkeypatch)
    url = "https://github.com/databrickslabs/geobrix/releases/download/v0.6.0/geobrix-0.6.0+env6-py3-none-any.whl"
    nb = {"cells": [
        {"cell_type": "code", "source": ["# the env6 wheel from the release\n", f'%pip install --quiet "geobrix[vizx] @ {url}"\n',
                                         '# %pip install --quiet "geobrix[vizx] @ file:///Volumes/<c>/<s>/<v>/g.whl"\n']},
        {"cell_type": "code", "source": ['%pip install "other @ https://example.com/other-1.0-py3-none-any.whl"\n']},
    ]}  # fmt: skip
    out = _json.loads(runner._repoint_pip_wheel(_json.dumps(nb).encode(), "/Volumes/c/s/iso/g+env6.whl"))
    assert out["cells"][0]["source"][1] == '%pip install --quiet "geobrix[vizx] @ file:///Volumes/c/s/iso/g+env6.whl"\n'
    assert out["cells"][0]["source"][2] == nb["cells"][0]["source"][2]  # a comment is not a pip line
    assert out["cells"][1]["source"] == nb["cells"][1]["source"]


def test_a_dcs_image_cluster_starts_from_the_image_with_volumes_on(monkeypatch):
    pytest.importorskip("databricks.sdk.service.compute")
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    spec = runner._cluster_spec(
        runner.JobCluster(user_name="me@x.com", docker_image="mjohns797/geobrix:0.6.0-env6-x86")
    )
    assert spec.docker_image.url == "mjohns797/geobrix:0.6.0-env6-x86"
    assert spec.spark_conf == {"spark.databricks.unityCatalog.volumes.enabled": "true"}
    plain = runner._cluster_spec(runner.JobCluster(user_name="me@x.com"))
    assert plain.docker_image is None and plain.spark_conf is None


def test_a_dcs_image_run_refuses_a_jar_and_needs_a_new_cluster(monkeypatch, capsys):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    for argv in (
        ["--notebook", "x.ipynb", "--docker-image", "img"],
        ["--notebook", "x.ipynb", "--new-cluster", "--docker-image", "img", "--jar", "/Volumes/c/s/v/j.jar"],
    ):
        monkeypatch.setattr(sys, "argv", ["run_notebooks_serverless.py", *argv])
        with pytest.raises(SystemExit):
            runner.main()
        assert "--docker-image needs --new-cluster" in capsys.readouterr().err


def test_a_dcs_image_python_task_installs_no_second_geobrix_wheel(monkeypatch, tmp_path):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    py = tmp_path / "entry.py"
    py.write_text("print('x')\n")
    got = {}
    me = type("Me", (), {"user_name": "me@x.com"})
    client = type("W", (), {"current_user": type("CU", (), {"me": staticmethod(lambda: me)})})
    sdk = type(sys)("databricks.sdk")
    sdk.WorkspaceClient = lambda **kw: client
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    monkeypatch.setattr(runner, "snapshot_files", lambda files, prefix: {})
    monkeypatch.setattr(runner, "run_python_task", lambda w, py, ws, params, cluster, *a: got.update(cluster=cluster) or True)
    monkeypatch.setattr(sys, "argv", ["run_notebooks_serverless.py", "--python-task", str(py), "--new-cluster", "19.x-scala2.13",
                                      "--docker-image", "mjohns797/geobrix:0.6.0-env6-x86"])  # fmt: skip
    assert runner.main() == 0
    assert got["cluster"].wheel is None, "the image carries the wheel: a second one is a second geobrix"
    assert got["cluster"].docker_image == "mjohns797/geobrix:0.6.0-env6-x86"


def test_the_serverless_runner_refuses_an_extra_jar_on_a_jar_task(monkeypatch, capsys):
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    monkeypatch.setattr(sys, "argv", ["run_notebooks_serverless.py", "--jar-task", "a.b.Job",
                                      "--jar", "/Volumes/c/s/v/j.jar", "--extra-jar", "/Volumes/c/s/v/t.jar"])  # fmt: skip
    with pytest.raises(SystemExit):
        runner.main()
    assert "--extra-jar goes with --python-task" in capsys.readouterr().err


def test_the_serverless_python_task_reports_a_run_that_has_no_state(monkeypatch, tmp_path, capsys):
    from types import SimpleNamespace

    jobs = pytest.importorskip("databricks.sdk.service.jobs")
    workspace = pytest.importorskip("databricks.sdk.service.workspace")
    runner = _launcher("run_notebooks_serverless", monkeypatch)
    w = SimpleNamespace(
        jobs=SimpleNamespace(get_run=lambda run_id: SimpleNamespace(run_page_url="u", state=None, tasks=[])),
        workspace=SimpleNamespace(
            mkdirs=lambda d: None,
            import_=lambda path, **kw: None,
            get_status=lambda path: SimpleNamespace(object_type=workspace.ObjectType.FILE),
        ),
    )  # fmt: skip
    monkeypatch.setattr(runner, "submit_once", lambda w, **kw: SimpleNamespace(run_id=7))
    monkeypatch.setattr(runner, "_poll_run", lambda w, run_id, secs: w.jobs.get_run(run_id=run_id))
    py = tmp_path / "entry.py"
    py.write_text("print('x')\n")
    cluster = runner.JobCluster(user_name="me@x.com")
    assert not runner.run_python_task(w, py, "/Users/me@x.com/d", [], cluster, 0)
    assert "result_state=None" in capsys.readouterr().out


def test_the_serverless_command_forwards_a_python_task_and_adds_no_default_notebooks(sandbox):
    env, _stub_log, uv_log = _stage_sample_sandbox(sandbox)
    (sandbox.bin / "uv").write_text('#!/bin/sh\nfor a in "$@"; do echo "$a"; done >> "$UV_LOG"\nexit 0\n')
    runner = sandbox.root / "examples" / "tests" / "run_notebooks_serverless.py"
    runner.parent.mkdir(parents=True, exist_ok=True)
    runner.write_text("")
    args = ["--python-task", "e.py", "--python-args", "a,b", "--new-cluster", "17.3.x-scala2.13",
            "--wheel", "/Volumes/c/s/v/w.whl", "--jar", "/Volumes/c/s/v/g.jar",
            "--extra-jar", "/Volumes/c/s/v/t.jar"]  # fmt: skip

    res = sandbox.run("gbx-test-notebooks-serverless.sh", *args, **env)

    assert res.returncode == 0, res.output
    seen = uv_log.read_text().splitlines()
    assert seen[seen.index("python") + 2 :] == args  # no Helios notebook was added


def test_the_warehouse_runner_records_a_statement_with_no_result_set(monkeypatch):
    """A CREATE FUNCTION answers SUCCEEDED with no columns: a result with no value, not a stopped run."""
    from types import SimpleNamespace as NS

    sql = pytest.importorskip("databricks.sdk.service.sql")
    runner = _launcher("uc_sql", monkeypatch)
    done = NS(status=NS(state=sql.StatementState.SUCCEEDED), result=None, manifest=NS(schema=NS(columns=None)))
    w = NS(statement_execution=NS(execute_statement=lambda **kw: done))
    assert runner.run_once(w, "CREATE FUNCTION f() RETURNS INT RETURN 1", "wh", None, None, 5) == (
        sql.StatementState.SUCCEEDED, None, None, None,
    )  # fmt: skip


def test_the_warehouse_runner_counts_the_rows_a_statement_returned(monkeypatch):
    """`info` gets the row count (the examples command fails a query that returns none)."""
    from types import SimpleNamespace as NS

    sql = pytest.importorskip("databricks.sdk.service.sql")
    runner = _launcher("uc_sql", monkeypatch)
    col = NS(type_name=NS(value="INT"))

    def reply(rows, total):
        return NS(
            status=NS(state=sql.StatementState.SUCCEEDED),
            result=NS(data_array=rows),
            manifest=NS(schema=NS(columns=[col]), total_row_count=total),
        )

    for rows, total, want in (([["1"], ["2"]], 2, 2), ([], 0, 0), ([["1"]], None, 1)):
        w = NS(statement_execution=NS(execute_statement=lambda **kw: reply(rows, total)))
        info = {}
        runner.run_once(w, "SELECT 1", "wh", None, None, 5, info)
        assert info["rows"] == want


def _fake_sdk(monkeypatch, files):
    """A stub `databricks.sdk` (a `WorkspaceClient` that takes `config=` and a `core.Config` that keeps its keywords) in
    ``sys.modules``. Returns the list of configs the clients were built with."""
    built = []
    core = type(sys)("databricks.sdk.core")
    core.Config = type("Config", (), {"__init__": lambda self, **kw: setattr(self, "kw", kw)})
    sdk = type(sys)("databricks.sdk")

    def client(config=None, **kw):
        built.append(config)
        return type("W", (), {"files": files})()

    sdk.WorkspaceClient = client
    sdk.core = core
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    monkeypatch.setitem(sys.modules, "databricks.sdk.core", core)
    return built


class _FakeFiles:
    def __init__(self, listing):
        self.calls, self.listing, self.sizes = [], listing, {}

    def create_directory(self, path):
        self.calls.append(("mkdir", path))

    def list_directory_contents(self, path):
        from types import SimpleNamespace

        self.calls.append(("list", path))
        return [SimpleNamespace(is_directory=False, name=n, path=f"{path}/{n}") for n in self.listing]

    def delete(self, path):
        self.calls.append(("delete", path))

    def upload(self, path, fh, overwrite):
        self.sizes[path] = len(fh.read())
        self.calls.append(("upload", path))

    def get_metadata(self, path):
        from types import SimpleNamespace

        return SimpleNamespace(content_length=self.sizes[path])


@pytest.mark.parametrize("args", [["--env", "both"], ["--env", "6", "--no-prune"]])
def test_stage_wheel_env_puts_each_env_wheel_on_the_bundle_volroot_by_its_own_name(tmp_path, monkeypatch, args):
    # The artifact Volume dir's plain wheel (another lane's) is never listed, pruned or overwritten.
    stage = _launcher("stage_wheel_to_volume", monkeypatch)
    files = _FakeFiles(["geobrix-0.6.1-py3-none-any.whl"])
    built = _fake_sdk(monkeypatch, files)
    project = tmp_path / "repo"
    for env in (5, 6):
        (project / "dist" / f"env{env}").mkdir(parents=True)
        (project / "dist" / f"env{env}" / f"geobrix-0.6.0+env{env}-py3-none-any.whl").write_bytes(b"w" * env)
    monkeypatch.setattr(stage, "TESTS_DIR", project / "examples" / "tests")
    for k, v in {"DATABRICKS_CONFIG_PROFILE": "p", "GBX_BUNDLE_VOLUME_CATALOG": "c", "GBX_BUNDLE_VOLUME_SCHEMA": "s",
                 "GBX_BUNDLE_VOLUME_NAME": "v"}.items():  # fmt: skip
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("GBX_ARTIFACT_VOLUME", raising=False)  # not needed for an env wheel
    monkeypatch.delenv("GBX_BUNDLE_SKIP_WHEEL_UPLOAD", raising=False)
    monkeypatch.setattr(sys, "argv", ["stage_wheel_to_volume.py", *args])

    assert stage.main() == 0
    assert [c.kw for c in built] == [_RETRY_BUDGET], "one client, on a Config with retry_timeout_seconds=60"
    envs = (5, 6) if "both" in args else (6,)
    uploads = [c[1] for c in files.calls if c[0] == "upload"]
    assert uploads == [f"/Volumes/c/s/v/geobrix-0.6.0+env{e}-py3-none-any.whl" for e in envs]
    assert not [c for c in files.calls if c[0] in ("list", "delete")]



def _stage_env_wheels(tmp_path, monkeypatch, files, args, short=()):
    """main() of stage_wheel_to_volume for ``args`` against a scratch project with both env wheels built."""
    stage = _launcher("stage_wheel_to_volume", monkeypatch)
    built = _fake_sdk(monkeypatch, files)
    project = tmp_path / "repo"
    for env in (5, 6):
        (project / "dist" / f"env{env}").mkdir(parents=True)
        (project / "dist" / f"env{env}" / f"geobrix-0.6.0+env{env}-py3-none-any.whl").write_bytes(b"w" * env)
    monkeypatch.setattr(stage, "TESTS_DIR", project / "examples" / "tests")
    for k, v in {"DATABRICKS_CONFIG_PROFILE": "p", "GBX_BUNDLE_VOLUME_CATALOG": "c", "GBX_BUNDLE_VOLUME_SCHEMA": "s",
                 "GBX_BUNDLE_VOLUME_NAME": "v"}.items():  # fmt: skip
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("GBX_ARTIFACT_VOLUME", raising=False)
    monkeypatch.delenv("GBX_BUNDLE_SKIP_WHEEL_UPLOAD", raising=False)
    monkeypatch.setattr(sys, "argv", ["stage_wheel_to_volume.py", *args])
    stage.built = built
    return stage


def test_stage_wheel_env_versioned_gives_each_env_its_own_folder_and_keeps_only_that_wheel(tmp_path, monkeypatch):
    root = "/Volumes/c/s/v/geobrix/0.6.0"
    held = {  # what each folder holds before the stage
        f"{root}/env5": ["geobrix-0.5.2+env5-py3-none-any.whl", "geobrix-0.6.0+env5-py3-none-any.whl", "notes.txt"],
        f"{root}/env6": ["geobrix-0.6.1-py3-none-any.whl", "geobrix-0.6.0+env6-py3-none-any.whl"],
    }
    files = _FakeFiles([])
    real = files.list_directory_contents
    files.list_directory_contents = lambda path: (setattr(files, "listing", held[path]), real(path))[1]
    stage = _stage_env_wheels(tmp_path, monkeypatch, files, ["--env", "both", "--versioned"])

    assert stage.main() == 0
    assert [c.kw for c in stage.built] == [_RETRY_BUDGET], "the client is built on a Config with retry_timeout_seconds=60"
    calls = files.calls
    assert [c for c in calls if c[0] == "upload"] == [
        ("upload", f"{root}/env5/geobrix-0.6.0+env5-py3-none-any.whl"),
        ("upload", f"{root}/env6/geobrix-0.6.0+env6-py3-none-any.whl"),
    ]
    assert ("mkdir", f"{root}/env5") in calls and ("mkdir", f"{root}/env6") in calls
    # every other wheel of a folder goes, this env's own is overwritten, notes.txt is no wheel
    assert [c for c in calls if c[0] == "delete"] == [
        ("delete", f"{root}/env5/geobrix-0.5.2+env5-py3-none-any.whl"),
        ("delete", f"{root}/env6/geobrix-0.6.1-py3-none-any.whl"),
    ]
    assert not [c for c in calls if c[1].rstrip("/") == "/Volumes/c/s/v"]  # the volroot itself is never touched


def test_stage_wheel_env_versioned_stops_on_a_short_upload(tmp_path, monkeypatch, capsys):
    files = _FakeFiles([])
    files.get_metadata = lambda path: type("M", (), {"content_length": 0})()
    stage = _stage_env_wheels(tmp_path, monkeypatch, files, ["--env", "6", "--versioned"])

    assert stage.main() == 1
    assert "upload verification failed" in capsys.readouterr().err
    assert ("upload", "/Volumes/c/s/v/geobrix/0.6.0/env6/geobrix-0.6.0+env6-py3-none-any.whl") in files.calls


def test_stage_wheel_versioned_without_env_is_refused_before_anything_is_listed(tmp_path, monkeypatch, capsys):
    files = _FakeFiles([])
    stage = _stage_env_wheels(tmp_path, monkeypatch, files, ["--versioned"])

    assert stage.main() == 2
    assert "--versioned stages env wheels" in capsys.readouterr().err and files.calls == []


def test_the_plain_wheel_stage_prunes_only_other_plain_wheels(monkeypatch):
    # if GBX_ARTIFACT_VOLUME is the bundle volroot, a plain stage must not delete the env wheels staged there
    av = _launcher("_artifact_volume", monkeypatch)
    files = _FakeFiles(["geobrix-0.5.2-py3-none-any.whl", "geobrix-0.6.0+env5-py3-none-any.whl",
                        "geobrix-0.6.0+env6-py3-none-any.whl", "geobrix-0.6.1-py3-none-any.whl", "other.txt"])  # fmt: skip
    w = type("W", (), {"files": files})()
    removed = av.prune_stale(w, "/Volumes/c/s/v", "geobrix-", ".whl", "geobrix-0.6.1-py3-none-any.whl", exclude="+env")
    assert removed == ["/Volumes/c/s/v/geobrix-0.5.2-py3-none-any.whl"]
    text = (REPO_ROOT / "examples/tests/stage_wheel_to_volume.py").read_text()
    assert 'whl.name, exclude="+env")' in text  # the stage passes it


_SNAPSHOT_PROBE = """#!/bin/bash
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/common.sh"
gbx_snapshot_exec "${BASH_SOURCE[0]}" "$@"
echo "running from $PROJECT_ROOT, source tree ${GBX_SOURCE_ROOT:-none}"
sleep 2
echo "version ONE"
"""


def test_a_launcher_command_runs_from_a_snapshot_so_an_edit_during_the_run_cannot_change_it(sandbox):
    """Editing a gbx script under a live runner once ran half a changed line (`dk: command not found`)."""
    sandbox.write_command("gbx-snapshot-probe.sh", _SNAPSHOT_PROBE)
    proc = sandbox.popen("gbx-snapshot-probe.sh")
    first = proc.stdout.readline()  # the command is now past the snapshot and sleeping
    script = sandbox.commands / "gbx-snapshot-probe.sh"
    script.write_text(script.read_text().replace("version ONE", "version TWO") + "\nrm -rf /nonexistent-dk\n")
    out, _ = proc.communicate(timeout=30)

    assert proc.returncode == 0, first + out
    assert "version ONE" in out and "version TWO" not in out, out
    m = re.search(r"running from (\S+), source tree (\S+)", first)
    assert m and Path(m.group(2)) == sandbox.root and Path(m.group(1)) != sandbox.root, first
    assert not Path(m.group(1)).exists()  # the snapshot is removed when the run ends


_SNAPSHOT_SIZE_PROBE = """#!/bin/bash
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" && pwd )"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
source "$SCRIPT_DIR/common.sh"
gbx_snapshot_exec "${BASH_SOURCE[0]}" "$@"
echo "docker files: $(cd "$PROJECT_ROOT/scripts/docker" && find . -type f | sort | tr '\\n' ' ')"
echo "big files: $(find "$PROJECT_ROOT" -type f -size +1024k | wc -l | tr -d ' ')"
echo "m2 dirs: $(find "$PROJECT_ROOT" -name m2 | wc -l | tr -d ' ')"
"""


def test_the_snapshot_never_copies_the_maven_repo_or_any_large_data_dir(sandbox):
    """scripts/docker/m2 is a 1.1 GB persistent Maven repo: copying it cost 13 s per launch and filled /tmp."""
    docker = sandbox.root / "scripts" / "docker"
    (docker / "m2" / "repository").mkdir(parents=True)
    (docker / "m2" / "repository" / "big.jar").write_bytes(b"\0" * (3 * 1024 * 1024))
    (docker / "data").mkdir()
    (docker / "data" / "huge.bin").write_bytes(b"\0" * (3 * 1024 * 1024))
    sandbox.write_command("gbx-snapshot-size-probe.sh", _SNAPSHOT_SIZE_PROBE)

    res = sandbox.run("gbx-snapshot-size-probe.sh")

    assert res.returncode == 0, res.output
    assert "m2 dirs: 0" in res.output and "big files: 0" in res.output, res.output
    # what the snapshotted commands source or exec from scripts/docker is there
    assert "./gbx-container.sh" in res.output and "./gbx-lock.sh" in res.output, res.output


def test_help_runs_in_place_without_a_snapshot(sandbox):
    sandbox.write_command("gbx-snapshot-probe.sh", _SNAPSHOT_PROBE)

    res = sandbox.run("gbx-snapshot-probe.sh", "--help")

    assert "source tree none" in res.output and str(sandbox.root) in res.output


# ------------------------------------------------------------------- gbx:bench:local-timing


def _timing_sandbox(sandbox, jar=True, payload=True):
    if jar:
        (sandbox.root / "python" / "geobrix" / "lib").mkdir(parents=True)
        (sandbox.root / "python" / "geobrix" / "lib" / "geobrix-0.0.0-jar-with-dependencies.jar").write_text("jar")
    if payload:
        rs = sandbox.root / "build" / "env-wheel" / "env6" / "payload" / "_native" / "aarch64" / "rs"
        rs.mkdir(parents=True)
        (rs / "_gbxrs.abi3.so").write_text("so")
    return sandbox


def _timing_exec(sandbox):
    return [c[-1] for c in sandbox.execs() if "local_timing" in c[-1]]


def test_local_timing_runs_the_module_in_the_container_with_the_payload_and_its_options(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", "--set", "IO", "--k", "4")
    assert res.returncode == 0, res.output
    (cmd,) = _timing_exec(sandbox)
    assert "python3 -m databricks.labs.gbx.bench.local_timing --set IO --k 4" in cmd
    env = next(e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "local_timing" in c[-1])
    assert env["GBX_NATIVE_ROOT"] == "/root/geobrix/build/env-wheel/env6/payload"
    assert "/root/geobrix/python/geobrix/src" in env["PYTHONPATH"]
    # the image's startup .pth would put its own rasterio ahead of the payload's, whose libgdal the per-open sidecar
    # mode (readdir_option) then does not reach: the timed forms would never take the modes a cluster gives them
    assert env["GBX_NATIVE_PTH"] == "0"


def test_local_timing_passes_the_corpus_dir_through_to_the_module(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", "--corpus-dir", "/Volumes/main/default/bench-corpus/rows")
    assert res.returncode == 0, res.output
    (cmd,) = _timing_exec(sandbox)
    assert cmd.endswith("--corpus-dir /Volumes/main/default/bench-corpus/rows"), cmd


@pytest.mark.parametrize(
    "needs,missing",
    [("jar=1 rust=0", "jar"), ("jar=0 rust=1", "payload"), ("jar=1 rust=1", "jar")],
)
def test_local_timing_without_the_jar_or_the_payload_says_so_and_exits_2(sandbox, needs, missing):
    # Only an artifact the set's forms need (the --needs answer) is demanded, and it is demanded before the lock.
    _timing_sandbox(sandbox, jar=missing != "jar", payload=missing != "payload")
    res = sandbox.run("gbx-bench-local-timing.sh", FAKE_DOCKER_NEEDS_STDOUT=needs)
    assert res.returncode == 2 and "PRECONDITION MISSING" in res.output, res.output
    assert _timing_exec(sandbox) == []


def test_local_timing_demands_no_artifact_the_forms_do_not_need(sandbox):
    _timing_sandbox(sandbox, jar=False, payload=False)
    res = sandbox.run("gbx-bench-local-timing.sh", FAKE_DOCKER_NEEDS_STDOUT="jar=0 rust=0")
    assert res.returncode == 0, res.output
    assert len(_timing_exec(sandbox)) == 1  # the pass ran


def test_local_timing_probes_what_the_forms_need_with_the_environment_of_the_pass(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", "--set", "S")
    assert res.returncode == 0, res.output
    probes = [(c, e) for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "--needs" in c]
    ((probe, probe_env),) = probes
    assert probe[-3:] == ["--set", "S", "--needs"], probe
    (pass_env,) = [e for c, e in zip(sandbox.execs(), sandbox.exec_envs()) if "local_timing" in c[-1]]
    assert probe_env == pass_env and probe_env["GBX_NATIVE_PTH"] == "0", (probe_env, pass_env)
    assert probe_env["GBX_NATIVE_ROOT"] == "/root/geobrix/build/env-wheel/env6/payload"


def test_local_timing_reports_a_failed_needs_probe_as_a_failed_pass_not_a_missing_precondition(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", FAKE_DOCKER_NEEDS_RC="1")
    assert res.returncode == 3 and "--needs probe exited 1" in res.output, res.output
    assert "PRECONDITION MISSING" not in res.output and _timing_exec(sandbox) == []
    # the module's usage error (an unknown set) stays a refusal, exit 2
    res = sandbox.run("gbx-bench-local-timing.sh", "--set", "NOPE", FAKE_DOCKER_NEEDS_RC="2")
    assert res.returncode == 2 and _timing_exec(sandbox) == [], res.output


def test_local_timing_dry_run_prints_the_needs_and_the_command_and_takes_no_lock_and_runs_no_pass(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", "--dry-run", "--k", "4", FAKE_DOCKER_NEEDS_STDOUT="jar=0 rust=1")
    assert res.returncode == 0, res.output
    assert "The IO forms need: jar=0 rust=1" in res.output and "Dry run" in res.output, res.output
    assert "local_timing --set IO --k 4" in res.output, res.output
    assert _timing_exec(sandbox) == []
    # only the --needs probe reached the container: no lock holder, no pass
    assert [c for c in sandbox.execs() if "--needs" not in c] == [], sandbox.execs()
    # a dry run still stops on a missing artifact
    (sandbox.root / "build" / "env-wheel" / "env6" / "payload" / "_native" / "aarch64" / "rs" / "_gbxrs.abi3.so").unlink()
    res = sandbox.run("gbx-bench-local-timing.sh", "--dry-run", FAKE_DOCKER_NEEDS_STDOUT="jar=0 rust=1")
    assert res.returncode == 2 and "PRECONDITION MISSING" in res.output, res.output


def test_local_timing_exits_non_zero_when_the_pass_flags_a_form(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", FAKE_DOCKER_EXEC_RC="1")
    assert res.returncode == 1 and "flagged a form" in res.output, res.output


def test_local_timing_reports_a_precondition_and_a_failed_pass_apart_from_a_flag(sandbox):
    # Exit 2 (a short corpus, no baseline) used to read as "flagged a form"; exit 3 is the pass failing.
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", FAKE_DOCKER_EXEC_RC="2")
    assert res.returncode == 2 and "precondition is missing" in res.output and "flagged a form" not in res.output, res.output
    res = sandbox.run("gbx-bench-local-timing.sh", FAKE_DOCKER_EXEC_RC="3")
    assert res.returncode == 3 and "not a flag" in res.output and "flagged a form" not in res.output, res.output


@pytest.mark.parametrize("option", ["--set", "--k", "--log", "--baseline-k"])
def test_local_timing_option_without_a_value_exits_2_before_any_work(sandbox, option):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", option)
    assert res.returncode == 2 and f"Option {option} needs a value" in res.output, res.output
    assert _timing_exec(sandbox) == []


def test_local_timing_unknown_option_exits_1_with_the_usage(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", "--nope")
    assert res.returncode == 1 and "Unknown option: --nope" in res.output and "Usage:" in res.output, res.output
    assert _timing_exec(sandbox) == []


def test_local_timing_hands_the_baseline_options_to_the_module(sandbox):
    _timing_sandbox(sandbox)
    res = sandbox.run("gbx-bench-local-timing.sh", "--baseline", "--baseline-write", "--baseline-k", "2")
    assert res.returncode == 0, res.output
    (cmd,) = _timing_exec(sandbox)
    assert cmd.endswith("--baseline --baseline-write --baseline-k 2"), cmd
    res = sandbox.run("gbx-bench-local-timing.sh", "--baseline", "my base.json")
    (_, cmd) = _timing_exec(sandbox)
    assert cmd.endswith("--baseline my\\ base.json"), cmd


def test_bench_cluster_profile_without_a_value_exits_2(sandbox):
    res = sandbox.run("gbx-bench-cluster.sh", "--profile")
    assert res.returncode == 2 and "--profile needs a value" in res.output, res.output


def test_bench_cluster_takes_a_profile_and_hands_it_to_the_launcher(sandbox):
    # The profile used to come only from DATABRICKS_CONFIG_PROFILE / the config file; --profile wins over both.
    _venv_python(sandbox, sdk=False)
    uv_log = sandbox.root / "uv.log"
    uv = sandbox.bin / "uv"
    uv.write_text(f'#!/bin/sh\necho "$* PROFILE=$DATABRICKS_CONFIG_PROFILE" >> "{uv_log}"\n')
    uv.chmod(0o755)
    config = sandbox.root / "examples" / "tests" / "databricks_cluster_config.env"
    config.parent.mkdir(parents=True)
    config.write_text("")

    res = sandbox.run("gbx-bench-cluster.sh", "--profile", "oauth-fe", "--serverless", DATABRICKS_CONFIG_PROFILE="other")

    assert res.returncode == 0, res.output
    last = uv_log.read_text().splitlines()[-1]
    assert "--profile oauth-fe" in last and last.endswith("PROFILE=oauth-fe"), last


def _worktree_of(sandbox, tmp_path):
    """The sandbox repo as a git main checkout and a detached linked worktree of it (no .venv-pyrx, no config env)."""

    def git(*a, cwd=sandbox.root):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *a], cwd=cwd, check=True, capture_output=True)

    git("init", "-q")
    git("add", "scripts")
    git("commit", "-q", "-m", "x")
    wt = tmp_path / "wt"
    git("worktree", "add", "-q", "--detach", str(wt))
    return wt


def test_bench_cluster_in_a_detached_worktree_takes_the_untracked_config_and_venv_from_the_main_checkout(sandbox, tmp_path):
    # Cluster work must launch from a clean detached worktree, which has neither the untracked config env nor .venv-pyrx.
    _venv_python(sandbox, sdk=False)  # the main checkout's .venv-pyrx
    uv_log = sandbox.root / "uv.log"
    uv = sandbox.bin / "uv"
    uv.write_text(f'#!/bin/sh\necho "$* CFG=$GBX_CLUSTER_CONFIG_ENV" >> "{uv_log}"\n')
    uv.chmod(0o755)
    config = sandbox.root / "examples" / "tests" / "databricks_cluster_config.env"
    config.parent.mkdir(parents=True)
    config.write_text("")
    wt = _worktree_of(sandbox, tmp_path)
    assert not (wt / ".venv-pyrx").exists() and not (wt / "examples" / "tests" / "databricks_cluster_config.env").exists()

    proc = subprocess.run(
        ["bash", str(wt / "scripts" / "commands" / "gbx-bench-cluster.sh"), "--serverless", "--profile", "p"],
        cwd=wt, env=sandbox.env(), capture_output=True, text=True, timeout=60,
    )  # fmt: skip
    out = proc.stdout + proc.stderr

    assert proc.returncode == 0, out
    last = uv_log.read_text().splitlines()[-1]
    main = os.path.realpath(sandbox.root)
    assert f"--python {main}/.venv-pyrx/bin/python" in last, last
    assert last.endswith(f"CFG={main}/examples/tests/databricks_cluster_config.env"), last
    assert f"using the main checkout's {main}/examples/tests/databricks_cluster_config.env" in out, out
    assert f"using the main checkout's {main}/.venv-pyrx" in out, out


def test_bench_cluster_in_a_worktree_without_a_config_anywhere_still_says_how_to_make_one(sandbox, tmp_path):
    wt = _worktree_of(sandbox, tmp_path)
    proc = subprocess.run(
        ["bash", str(wt / "scripts" / "commands" / "gbx-bench-cluster.sh"), "--serverless", "--profile", "p"],
        cwd=wt, env=sandbox.env(), capture_output=True, text=True, timeout=60,
    )  # fmt: skip
    assert proc.returncode == 1 and "databricks_cluster_config.env not found" in proc.stderr, proc.stderr


def test_the_launchers_config_file_is_their_own_else_the_one_the_command_resolved(tmp_path, monkeypatch):
    cfg = _launcher("_cluster_config", monkeypatch)
    pointed = tmp_path / "main.env"
    pointed.write_text("A=1\n")
    tests = tmp_path / "tests"
    tests.mkdir()
    monkeypatch.delenv("GBX_CLUSTER_CONFIG_ENV", raising=False)
    assert cfg.cluster_config_file(tests) == tests / "databricks_cluster_config.env"  # nothing anywhere: its own, absent
    monkeypatch.setenv("GBX_CLUSTER_CONFIG_ENV", str(pointed))
    assert cfg.cluster_config_file(tests) == pointed
    (tests / "databricks_cluster_config.env").write_text("A=2\n")
    assert cfg.cluster_config_file(tests) == tests / "databricks_cluster_config.env"  # a file in the worktree wins


@pytest.mark.parametrize(
    "command, args, env, launcher",
    [
        ("gbx-data-stage-wheel.sh", [], {"GBX_BUNDLE_SKIP_JAR": "1"}, "stage_wheel_to_volume"),
        ("gbx-test-bundle-databricks.sh", [], {}, "push_and_run_bundle_on_cluster"),
        ("gbx-test-primitive-databricks.sh", [], {}, "push_and_run_primitive_on_cluster"),
        ("gbx-examples-uc-sql.sh", ["--profile", "p"], {}, "uc_examples_sql"),
        ("gbx-uc-sql.sh", ["--file", "x.sql", "--profile", "p"], {}, "uc_sql"),
    ],
)  # fmt: skip
def test_the_workspace_launchers_in_a_detached_worktree_take_the_config_from_the_main_checkout(
    sandbox, tmp_path, command, args, env, launcher
):
    # A detached worktree has no untracked config env: each command that runs a launcher reading it hands the launcher the
    # main checkout's through GBX_CLUSTER_CONFIG_ENV (and reads the warehouse id from it), as gbx:bench:cluster does.
    _venv_python(sandbox, sdk=False)
    uv_log = sandbox.root / "uv.log"
    uv = sandbox.bin / "uv"
    uv.write_text(f'#!/bin/sh\necho "$* CFG=$GBX_CLUSTER_CONFIG_ENV" >> "{uv_log}"\n')
    uv.chmod(0o755)
    config = sandbox.root / "examples" / "tests" / "databricks_cluster_config.env"
    config.parent.mkdir(parents=True)
    config.write_text("GBX_UC_WAREHOUSE_ID=wh1\n")
    wt = _worktree_of(sandbox, tmp_path)
    assert not (wt / "examples" / "tests" / "databricks_cluster_config.env").exists()

    proc = subprocess.run(
        ["bash", str(wt / "scripts" / "commands" / command), *args],
        cwd=wt, env={**sandbox.env(), **env}, capture_output=True, text=True, timeout=60,
    )  # fmt: skip
    out = proc.stdout + proc.stderr

    assert proc.returncode == 0, out
    last = uv_log.read_text().splitlines()[-1]
    main = os.path.realpath(sandbox.root)
    assert any(w.endswith(f"examples/tests/{launcher}.py") for w in last.split()), last
    assert last.endswith(f"CFG={main}/examples/tests/databricks_cluster_config.env"), last
    assert f"using the main checkout's {main}/examples/tests/databricks_cluster_config.env" in out, out
    if "uc-sql" in command:
        assert "--warehouse-id wh1" in last, last


# ------------------------------------------------------------------- gbx:bench:uc-probes


def test_uc_probes_runs_the_generator_on_the_host_venv_and_forwards_every_option(sandbox):
    python, log = _fake_venv(sandbox)
    argv_file = Path(str(log) + ".argv")

    res = sandbox.run(
        "gbx-bench-uc-probes.sh",
        "--catalog", "cat", "--schema", "base", "--volume-dir", "/Volumes/c/s/v/f", "--jar", "/Volumes/c/s/v/j.jar",
        "--volroot", "/Volumes/c/s/v", "--out-dir", "out dir", "--profile", "p", "--ws-root", "/Users/x", "--cluster-id", "0-1",
        "--only", "S6-C,W-A", "--dry-run", "--parse",
    )  # fmt: skip

    assert res.returncode == 0, res.output
    words = argv_file.read_text().splitlines()
    assert words[:4] == ["-W", "ignore", "-m", "databricks.labs.gbx.bench.t28"]
    assert words[4:] == [
        "--catalog", "cat", "--schema", "base", "--volume-dir", "/Volumes/c/s/v/f", "--jar", "/Volumes/c/s/v/j.jar",
        "--volroot", "/Volumes/c/s/v", "--out-dir", "out dir", "--profile", "p", "--ws-root", "/Users/x",
        "--cluster-id", "0-1", "--only", "S6-C,W-A", "--dry-run", "--parse",
    ]  # fmt: skip
    assert sandbox.execs() == []  # no container, no workspace


def test_uc_probes_judge_and_defaults_and_a_failed_generator_exit_code(sandbox):
    python, log = _fake_venv(sandbox)
    argv_file = Path(str(log) + ".argv")
    assert sandbox.run("gbx-bench-uc-probes.sh").returncode == 0
    assert argv_file.read_text().splitlines()[4:] == []  # the module's own defaults apply
    sandbox.run("gbx-bench-uc-probes.sh", "--judge", "out/w_slice.json")
    assert argv_file.read_text().splitlines()[4:] == ["--judge", "out/w_slice.json"]
    res = sandbox.run("gbx-bench-uc-probes.sh", "--dry-run", FAKE_PYTHON_RC="1")
    assert res.returncode == 1  # a failed check fails the command


@pytest.mark.parametrize("args", [["--catalog"], ["--only", "--dry-run"], ["--log"]])
def test_uc_probes_options_that_need_a_value_are_refused_before_python_runs(sandbox, args):
    python, log = _fake_venv(sandbox)
    res = sandbox.run("gbx-bench-uc-probes.sh", *args)
    assert res.returncode == 2 and "needs a value" in res.output and not log.exists()


def test_uc_probes_help_lists_the_options_and_an_unknown_option_is_refused(sandbox):
    res = sandbox.run("gbx-bench-uc-probes.sh", "--help")
    assert res.returncode == 0
    for opt in ("--catalog", "--schema", "--volume-dir", "--jar", "--out-dir", "--only", "--dry-run", "--judge", "--log"):
        assert opt in res.output
    res = sandbox.run("gbx-bench-uc-probes.sh", "--nope")
    assert res.returncode == 2 and "Unknown option: --nope" in res.output


def test_uc_probes_without_the_venv_says_how_to_make_it(sandbox):
    res = sandbox.run("gbx-bench-uc-probes.sh", "--dry-run")
    assert res.returncode != 0 and "pyrx venv not found" in res.output


def test_uc_probes_has_its_md_and_documents_every_option():
    md = (REPO_ROOT / "scripts" / "commands" / "gbx-bench-uc-probes.md").read_text()
    sh = (REPO_ROOT / "scripts" / "commands" / "gbx-bench-uc-probes.sh").read_text()
    for opt in re.findall(r"^\s+(--[a-z-]+)\)", sh, re.M):
        assert f"`{opt}" in md, opt
    assert md.startswith("# gbx:bench:uc-probes")


# ------------------------------------------------------- notebook runner: wheel library, harvest


@pytest.fixture
def runner(monkeypatch):
    """The Serverless notebook runner module, with a stand-in for the Databricks SDK (none is installed here)."""
    from types import ModuleType
    from unittest.mock import MagicMock

    monkeypatch.setenv("DATABRICKS_CONFIG_PROFILE", "test-profile")  # the runner picks no profile itself

    sdk = ModuleType("databricks.sdk")
    sdk.WorkspaceClient = MagicMock(name="WorkspaceClient")
    sdk.WorkspaceClient.return_value.current_user.me.return_value.user_name = (
        "me@example.com"
    )
    service = ModuleType("databricks.sdk.service")
    compute, jobs = MagicMock(name="compute"), MagicMock(name="jobs")
    compute.Library.side_effect = lambda **kw: ("library", kw)
    service.compute, service.jobs = compute, jobs
    monkeypatch.setitem(
        sys.modules,
        "databricks",
        sys.modules.get("databricks") or ModuleType("databricks"),
    )
    for name, mod in (
        ("databricks.sdk", sdk),
        ("databricks.sdk.service", service),
        ("databricks.sdk.service.compute", compute),
        ("databricks.sdk.service.jobs", jobs),
    ):
        monkeypatch.setitem(sys.modules, name, mod)
    monkeypatch.syspath_prepend(str(REPO_ROOT / "examples" / "tests"))
    monkeypatch.delitem(sys.modules, "run_notebooks_serverless", raising=False)
    import run_notebooks_serverless as mod

    mod.HARVEST_FAILURES.clear()
    yield mod
    sys.modules.pop("run_notebooks_serverless", None)


def _launch(runner, monkeypatch, tmp_path, *argv, run_one=None):
    nb = tmp_path / "nb.ipynb"
    nb.write_text(
        json.dumps({"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5})
    )
    seen = []

    def fake_run_one(**kw):
        seen.append(kw)
        return True

    monkeypatch.setattr(runner, "run_one", run_one or fake_run_one)
    monkeypatch.setattr(
        sys, "argv", ["run_notebooks_serverless.py", "--notebook", str(nb), *argv]
    )
    return runner.main(), seen


ENV5 = "/Volumes/c/s/v/geobrix-0.6.0+env5-py3-none-any.whl"
ENV6 = "/Volumes/c/s/v/geobrix-0.6.0+env6-py3-none-any.whl"


def test_a_notebook_on_a_new_cluster_gets_the_wheel_as_a_cluster_library(
    runner, monkeypatch, tmp_path
):
    """A notebook with no %pip cell imports `databricks.labs.gbx` only if the cluster installs the wheel: the
    `--python-task` route did, the notebook route did not (`No module named databricks.labs`).
    """
    code, seen = _launch(
        runner,
        monkeypatch,
        tmp_path,
        "--new-cluster",
        "19.3.x-scala2.13",
        "--wheel",
        ENV6,
        "--jar",
        "/Volumes/c/s/v/g.jar",
    )
    assert code == 0 and len(seen) == 1
    cluster = seen[0]["job_cluster"]
    assert cluster.wheel == ENV6
    assert runner._cluster_libraries(cluster) == [
        ("library", {"whl": ENV6}),
        ("library", {"jar": "/Volumes/c/s/v/g.jar"}),
    ]


def test_a_pip_wheel_with_no_wheel_is_also_the_cluster_library(runner, monkeypatch, tmp_path):
    """--pip-wheel alone once left the cluster library at the default wheel, so the workers imported an older geobrix
    than the notebook's %pip (`No module named databricks.labs.gbx.pyvx._jmath`); a --wheel given still wins."""
    iso = "/Volumes/c/s/iso/geobrix-0.6.0+env6-py3-none-any.whl"
    code, seen = _launch(runner, monkeypatch, tmp_path, "--new-cluster", "19.x-scala2.13", "--pip-wheel", iso)
    assert code == 0 and seen[0]["job_cluster"].wheel == iso
    code, seen = _launch(
        runner, monkeypatch, tmp_path, "--new-cluster", "19.x-scala2.13", "--pip-wheel", iso, "--wheel", ENV6
    )
    assert code == 0 and seen[0]["job_cluster"].wheel == ENV6


def test_no_wheel_installs_only_the_extra_deps_and_no_cluster_library(
    runner, monkeypatch, tmp_path
):
    """A plain-pyspark probe needs no geobrix wheel: --no-wheel leaves it out of the environment and the cluster."""
    code, seen = _launch(
        runner, monkeypatch, tmp_path, "--no-wheel", "--extra-deps", "rich", "--new-cluster", "19.x-scala2.13"
    )
    assert code == 0 and len(seen) == 1
    assert seen[0]["deps"] == ["rich"]  # no wheel, and none of the default extras
    assert seen[0]["job_cluster"].wheel is None
    assert runner._cluster_libraries(seen[0]["job_cluster"]) == []

    code, seen = _launch(runner, monkeypatch, tmp_path, "--no-wheel")  # Serverless: an empty environment
    assert code == 0 and seen[0]["deps"] == []

    code, seen = _launch(runner, monkeypatch, tmp_path)  # unchanged: the default wheel
    assert seen[0]["deps"][0] == runner.DEFAULT_WHEEL


def _launch_cells(runner, monkeypatch, tmp_path, sources, *argv):
    """Launch a notebook whose code cells hold ``sources``; return (exit code, the run_one calls)."""
    nb = tmp_path / "nbp.ipynb"
    nb.write_text(
        json.dumps(
            {
                "cells": [
                    {"cell_type": "code", "metadata": {}, "outputs": [], "source": src.splitlines(True)}
                    for src in sources
                ],
                "metadata": {},
                "nbformat": 4,
                "nbformat_minor": 5,
            }
        )
    )
    seen = []
    monkeypatch.setattr(runner, "run_one", lambda **kw: seen.append(kw) or True)
    monkeypatch.setattr(sys, "argv", ["run_notebooks_serverless.py", "--notebook", str(nb), *argv])
    return runner.main(), seen


PIP_CELLS = [
    '# the wheel\n%pip install --quiet "geobrix[vizx] @ https://example.com/geobrix-0.6.1+env6-py3-none-any.whl"',
    '%pip install --quiet "overturemaps>=2,<3"',
    "%pip install -r reqs.txt --index-url https://x/simple tqdm==4.66 rich",
    "# %pip install commented-out",
    "%restart_python",
]


def test_the_runner_installs_what_the_notebooks_own_pip_lines_name(runner, monkeypatch, tmp_path, capsys):
    """The %pip cells are stripped, so `overturemaps` (a separate %pip line) was missing from the run and the
    download quietly copied whole part files. The runner now reads the notebook's own %pip requirements."""
    code, seen = _launch_cells(runner, monkeypatch, tmp_path, PIP_CELLS)
    assert code == 0
    deps = seen[0]["deps"]
    assert deps[0] == runner.DEFAULT_WHEEL
    assert deps[-3:] == ["overturemaps>=2,<3", "tqdm==4.66", "rich"]
    assert not any("geobrix" in d for d in deps[1:]) and "reqs.txt" not in deps
    assert "commented-out" not in deps and "--index-url" not in deps and "https://x/simple" not in deps
    assert "Notebook %pip deps: overturemaps>=2,<3, tqdm==4.66, rich" in capsys.readouterr().out


def test_a_pip_requirement_is_added_once_and_no_pip_deps_skips_them(runner, monkeypatch, tmp_path):
    code, seen = _launch_cells(runner, monkeypatch, tmp_path, PIP_CELLS, "--extra-deps", "overturemaps>=2,<3")
    assert seen[0]["deps"].count("overturemaps>=2,<3") == 1
    code, seen = _launch_cells(runner, monkeypatch, tmp_path, PIP_CELLS, "--no-pip-deps")
    assert "overturemaps>=2,<3" not in seen[0]["deps"] and "tqdm==4.66" not in seen[0]["deps"]


def test_a_classic_cluster_keeps_its_pip_cells_and_gets_no_added_requirements(runner, monkeypatch, tmp_path):
    code, seen = _launch_cells(runner, monkeypatch, tmp_path, PIP_CELLS, "--new-cluster", "19.x-scala2.13")
    assert code == 0 and "overturemaps>=2,<3" not in seen[0]["deps"]


def test_no_wheel_and_wheel_are_exclusive(runner, monkeypatch, tmp_path, capsys):
    with pytest.raises(SystemExit) as exc:
        _launch(runner, monkeypatch, tmp_path, "--no-wheel", "--wheel", ENV6)
    assert exc.value.code == 2
    assert "--no-wheel and --wheel are exclusive" in capsys.readouterr().err


def test_a_warehouse_run_submits_a_notebook_task_with_the_warehouse_id_and_no_environment(
    runner, monkeypatch
):
    """A SQL notebook runs on a SQL warehouse: the task names it, and no environment spec or compute rides along."""
    import pathlib
    import types
    from types import SimpleNamespace

    class Stop(Exception):
        pass

    jobs_mod = types.ModuleType("databricks.sdk.service.jobs")  # bare containers: a field the code adds shows up
    jobs_mod.SubmitTask = jobs_mod.NotebookTask = lambda **kw: SimpleNamespace(**kw)
    service = types.ModuleType("databricks.sdk.service")
    service.jobs, service.compute = jobs_mod, types.ModuleType("databricks.sdk.service.compute")
    for name, mod in (("databricks.sdk.service", service), ("databricks.sdk.service.jobs", jobs_mod)):
        monkeypatch.setitem(sys.modules, name, mod)
    monkeypatch.setattr(runner, "_import_notebook", lambda *a, **k: "/ws/nb")
    sent = {}
    monkeypatch.setattr(runner, "submit_once", lambda w, **kw: sent.update(kw) or SimpleNamespace(run_id=5))
    w = SimpleNamespace(jobs=SimpleNamespace(get_run=lambda *a, **k: (_ for _ in ()).throw(Stop())))
    with pytest.raises(Stop):
        runner.run_one(w, pathlib.Path("nb.ipynb"), "/ws", [], "6", 1, True, warehouse_id="941b64977317e09e")
    (task,) = sent["tasks"]
    assert task.notebook_task.warehouse_id == "941b64977317e09e"
    assert task.notebook_task.notebook_path == "/ws/nb" and task.max_retries == 0
    assert "environments" not in sent
    for absent in ("environment_key", "compute", "new_cluster", "existing_cluster_id", "libraries"):
        assert not hasattr(task, absent), absent


def test_a_warehouse_option_reaches_the_run_with_no_wheel_no_guard_and_no_deps(runner, monkeypatch, tmp_path):
    code, seen = _launch(runner, monkeypatch, tmp_path, "--warehouse-id", "941b64977317e09e")
    assert code == 0 and len(seen) == 1
    assert seen[0]["warehouse_id"] == "941b64977317e09e" and seen[0]["job_cluster"] is None
    assert seen[0]["deps"] == [] and seen[0]["existing_cluster_id"] is None
    assert runner.WHEEL_GUARD["on"] is False  # SQL only: no wheel to compare
    code, seen = _launch(runner, monkeypatch, tmp_path)  # unchanged without the option
    assert seen[0]["warehouse_id"] is None and seen[0]["deps"][0] == runner.DEFAULT_WHEEL


@pytest.mark.parametrize(
    "other",
    [
        ["--new-cluster"],
        ["--new-cluster", "19.x-scala2.13"],
        ["--existing-cluster-id", "0101-x"],
        ["--pool", "p"],
        ["--hardware-accelerator", "GPU_1xA10"],
        ["--wheel", ENV6],
        ["--pip-wheel", ENV6],
        ["--extra-deps", "rich"],
        ["--docker-image", "img"],
        ["--jar", "/Volumes/c/s/v/j.jar"],
        ["--jar-task", "a.b.Job"],
        ["--python-task", "job.py"],
        ["--extras", "vizx"],
        ["--env-version", "5"],
        ["--dep-dir", "d"],
        ["--dep-notebook", "cfg.ipynb"],
        ["--no-pip-deps"],
        ["--spark-version", "17.3.x-scala2.13"],
        ["--node-type", "m5d.2xlarge"],
        ["--num-workers", "2"],
        ["--access-mode", "standard"],
        ["--pool-volume", "/Volumes/c/s/v"],
        ["--no-wheel-guard"],
    ],
)
def test_a_warehouse_option_is_refused_with_cluster_and_wheel_options(runner, monkeypatch, tmp_path, capsys, other):
    """A warehouse has no cluster to start and no environment to install into: refuse before any workspace call."""
    with pytest.raises(SystemExit) as exc:
        _launch(runner, monkeypatch, tmp_path, "--warehouse-id", "941b64977317e09e", *other)
    assert exc.value.code == 2
    assert "--warehouse-id is exclusive with" in capsys.readouterr().err
    sys.modules["databricks.sdk"].WorkspaceClient.assert_not_called()


def test_a_warehouse_run_is_labelled_a_sql_warehouse_in_the_harvest_context(runner):
    from types import SimpleNamespace

    args = SimpleNamespace(
        wheel=None, existing_cluster_id=None, new_cluster=None, warehouse_id="941b64977317e09e",
        env_version="6", hardware_accelerator=None, spark_version=None,
    )  # fmt: skip
    ctx = runner._run_context(args, None, None)
    assert ctx["compute"] == "sql warehouse" and ctx["label"] == "SQL warehouse 941b64977317e09e"
    assert "environment_version" not in ctx


def test_a_serverless_notebook_run_installs_no_cluster_library(
    runner, monkeypatch, tmp_path
):
    code, seen = _launch(runner, monkeypatch, tmp_path)
    assert code == 0 and seen[0]["job_cluster"] is None


def test_the_new_cluster_runtime_decides_which_env_wheel_is_taken(
    runner, monkeypatch, tmp_path
):
    """DBR 18 takes the env5 wheel without `--env-version 5` (which is the Serverless setting); DBR 19 refuses it."""
    code, seen = _launch(
        runner,
        monkeypatch,
        tmp_path,
        "--new-cluster",
        "18.0.x-scala2.13",
        "--wheel",
        ENV5,
    )
    assert code == 0 and seen[0]["job_cluster"].wheel == ENV5
    with pytest.raises(SystemExit) as exc:
        _launch(
            runner,
            monkeypatch,
            tmp_path,
            "--new-cluster",
            "19.3.x-scala2.13",
            "--wheel",
            ENV5,
        )
    assert exc.value.code == 2


def _run_with_harvest(runner, monkeypatch, tmp_path, harvest):
    """`run_one` on a run that SUCCEEDED, with the SDK calls stood in, and `harvest` as the harvest step."""
    import types
    from unittest.mock import MagicMock

    jobs = sys.modules["databricks.sdk.service.jobs"]
    done = MagicMock()
    done.state.life_cycle_state = jobs.RunLifeCycleState.TERMINATED
    done.state.result_state = jobs.RunResultState.SUCCESS
    done.state.state_message = ""
    done.tasks = []
    w = MagicMock()
    w.jobs.get_run.return_value = done
    monkeypatch.setattr(runner, "_import_notebook", lambda *a, **k: "/ws/nb")
    monkeypatch.setattr(
        runner, "submit_once", lambda *a, **k: types.SimpleNamespace(run_id=7)
    )
    monkeypatch.setitem(
        sys.modules,
        "harvest_notebook_outputs",
        types.SimpleNamespace(harvest_run_outputs=harvest),
    )
    nb = tmp_path / "nb.ipynb"
    nb.write_text("{}")
    return runner.run_one(
        w=w,
        local_path=nb,
        ws_dir="/ws",
        deps=[],
        env_version="6",
        poll_secs=0,
        strip_pip=True,
        harvest_outputs=True,
    )


def test_a_failed_output_harvest_does_not_fail_the_run_or_stop_the_chain(
    runner, monkeypatch, tmp_path, capsys
):
    def broken(*_a, **_k):
        raise ValueError("could not detect the notebook's JSON serialization")

    assert _run_with_harvest(runner, monkeypatch, tmp_path, broken) is True  # the run itself succeeded
    out = capsys.readouterr().out
    assert "HARVEST FAILED" in out and "SUCCEEDED" in out and "unchanged" in out
    assert runner.HARVEST_FAILURES == ["nb.ipynb"]  # main() exits 1 at the end of the chain


def test_a_harvest_that_works_is_not_reported_as_failed(runner, monkeypatch, tmp_path):
    from types import SimpleNamespace

    assert (
        _run_with_harvest(
            runner, monkeypatch, tmp_path,
            lambda *a, **k: SimpleNamespace(updated=3, not_run=[], deps={}, provenance=None, install_cell=None),
        )
        is True
    )
    assert runner.HARVEST_FAILURES == []


def test_a_notebook_json_that_dumps_cannot_reproduce_is_still_harvested(monkeypatch):
    """eo-series 03 and 04 hold a repeated key, so no json.dumps setting rewrites them byte for byte: the harvest
    writes them in the repo style instead of raising `could not detect the notebook JSON serialization`.
    """
    monkeypatch.syspath_prepend(str(REPO_ROOT / "examples" / "tests"))
    import harvest_notebook_outputs as hno

    original = '{\n "a": 1,\n "a": 2,\n "cells": []\n}\n'
    out = hno._dump_like(json.loads(original), original)
    assert json.loads(out) == {"a": 2, "cells": []} and out.endswith("}\n")
    plain = json.dumps({"cells": [], "n": "é"}, indent=1, ensure_ascii=True)
    assert (
        hno._dump_like({"cells": [], "n": "é"}, plain) == plain
    )  # a reproducible original is kept as it was


# ------------------------------------------------------- gbx:test:python-dbr on a cluster

_NOTEBOOK_RUNNER_STUB = """#!/bin/bash
printf '%s\\n' "$@" > "$(dirname "$0")/runner-args.txt"
nb=""
while [ $# -gt 0 ]; do [ "$1" = "--notebook" ] && nb="$2"; shift; done
cp "$nb" "$(dirname "$0")/runner-notebook.ipynb"
"""


def _dbr_sandbox(sandbox):
    tests = sandbox.root / "docs" / "tests-dbr"
    (tests / "python" / "api").mkdir(parents=True)
    (tests / "pytest.ini").write_text("[pytest]\n")
    (tests / "python" / "conftest.py").write_text("# conftest\n")
    (tests / "python" / "api" / "test_x.py").write_text("def test_x():\n    pass\n")
    sandbox.write_command("gbx-test-notebooks-serverless.sh", _NOTEBOOK_RUNNER_STUB)
    return sandbox


def test_python_dbr_with_a_cluster_runs_the_tests_there_through_the_notebook_runner(
    sandbox,
):
    import base64
    import io
    import zipfile

    _dbr_sandbox(sandbox)
    res = sandbox.run(
        "gbx-test-python-dbr.sh",
        "--cluster-id",
        "0101-abc",
        "--profile",
        "p1",
        "--path",
        "api/",
        "--markers",
        "databricks",
    )
    assert res.returncode == 0, res.output
    assert sandbox.execs() == []  # nothing ran in the local container
    args = (sandbox.commands / "runner-args.txt").read_text().split()
    assert args[:2] == ["--existing-cluster-id", "0101-abc"]
    assert "--notebook" in args and args[args.index("--profile") + 1] == "p1"
    nb = json.loads((sandbox.commands / "runner-notebook.ipynb").read_text())
    source = "".join(nb["cells"][0]["source"])
    assert (
        "os.environ['GBX_DBR_CLUSTER'] = '1'" in source
        and "pytest.main(" in source  # in this process: the spark fixture gets the notebook's own session
        and "'python/api/'" in source
        and "'databricks'" in source
    )
    blob = re.search(r"BLOB = '([^']+)'", source).group(1)
    names = set(zipfile.ZipFile(io.BytesIO(base64.b64decode(blob))).namelist())
    assert names == {
        "tests-dbr/pytest.ini",
        "tests-dbr/python/conftest.py",
        "tests-dbr/python/api/test_x.py",
    }


def test_python_dbr_with_a_cluster_needs_a_profile_and_never_picks_one(sandbox):
    _dbr_sandbox(sandbox)
    res = sandbox.run("gbx-test-python-dbr.sh", "--cluster-id", "0101-abc")
    assert res.returncode != 0 and "--profile" in res.output
    assert not (sandbox.commands / "runner-args.txt").exists()


def test_the_dbr_conftest_uses_the_cluster_session_when_asked_to():
    """On a cluster the fixture takes the session it is given: no local master, no JAR lookup, no stop()."""
    text = (REPO_ROOT / "docs" / "tests-dbr" / "python" / "conftest.py").read_text()
    assert 'os.environ.get("GBX_DBR_CLUSTER") == "1"' in text
    on_cluster = text.split("if on_cluster:", 1)[1].split("else:", 1)[0]
    assert "getOrCreate()" in on_cluster and "master(" not in on_cluster
    assert "if not on_cluster:\n        spark.stop()" in text


def test_python_dbr_without_a_cluster_still_runs_the_tests_in_the_container(sandbox):
    """The local run died on helpers that common.sh never defined (`print_header: command not found`)."""
    _dbr_sandbox(sandbox)
    res = sandbox.run(
        "gbx-test-python-dbr.sh", "--path", "api/", "--markers", "databricks"
    )
    assert "command not found" not in res.output, res.output
    assert any(
        "docs/tests-dbr/python/api/ -m databricks" in c[-1] for c in sandbox.execs()
    ), (res.output, sandbox.execs())


def test_an_env5_wheel_on_serverless_gpu_is_warned_about_the_env6_workers(runner):
    """The UDF workers of Serverless GPU run environment 6 whatever the driver runs, so the env5 wheel's import guard
    refuses in any UDF there (orthomosaic/03: `the runtime is env6`)."""
    note = runner.gpu_wheel_warning(ENV5, "GPU_1xA10")
    assert note and "env6" in note and "--env-version 6" in note
    assert runner.gpu_wheel_warning(ENV6, "GPU_1xA10") is None
    assert runner.gpu_wheel_warning(ENV5, None) is None  # CPU Serverless env 5 is unchanged


# ------------------------------------------------- docs:function-info: a new container


def test_function_info_imports_the_checkouts_source_in_a_new_container(sandbox):
    # A worktree's new container has no editable install of geobrix: the generator failed there with
    # ModuleNotFoundError: databricks. It must import the package from the checkout it writes.
    res = sandbox.run("gbx-docs-function-info.sh")
    gen = [c[-1] for c in sandbox.execs() if "gen_surfaces.py" in c[-1]]
    assert len(gen) == 1, res.output
    assert "PYTHONPATH=python/geobrix/src" in gen[0]
    assert gen[0].index("PYTHONPATH=") < gen[0].index("python3 scripts/manifest/gen_surfaces.py")


def test_the_serverless_runner_passes_param_values_to_the_notebook_task_as_widgets(monkeypatch):
    import pathlib
    import types
    from types import SimpleNamespace

    runner = _launcher("run_notebooks_serverless", monkeypatch)

    class Stop(Exception):
        pass

    jobs_mod = types.ModuleType("databricks.sdk.service.jobs")
    jobs_mod.SubmitTask = jobs_mod.NotebookTask = lambda **kw: SimpleNamespace(**kw)
    service = types.ModuleType("databricks.sdk.service")
    service.jobs, service.compute = jobs_mod, types.ModuleType("databricks.sdk.service.compute")
    for name, mod in (("databricks.sdk", types.ModuleType("databricks.sdk")), ("databricks.sdk.service", service), ("databricks.sdk.service.jobs", jobs_mod)):
        monkeypatch.setitem(sys.modules, name, mod)
    monkeypatch.setattr(runner, "_import_notebook", lambda *a, **k: "/ws/nb")
    sent = {}
    monkeypatch.setattr(runner, "submit_once", lambda w, **kw: sent.update(kw) or SimpleNamespace(run_id=5))
    w = SimpleNamespace(jobs=SimpleNamespace(get_run=lambda *a, **k: (_ for _ in ()).throw(Stop())))
    for params, want in (({"catalog": "c1", "schema": "s1"}, {"catalog": "c1", "schema": "s1"}), (None, None)):
        with pytest.raises(Stop):
            runner.run_one(w, pathlib.Path("nb.ipynb"), "/ws", [], "6", 1, False, params=params, existing_cluster_id="0101-x")
        assert sent["tasks"][0].notebook_task.base_parameters == want
