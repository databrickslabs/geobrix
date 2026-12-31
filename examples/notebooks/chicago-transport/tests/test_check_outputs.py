"""The output checker on tiny notebooks: an error output fails, two PNG outputs pass --min-images 2, and the SQL path."""

import json
import subprocess
import sys
from pathlib import Path

import check_outputs as co

TESTS = Path(__file__).resolve().parent
PNG = "iVBORw0KGgo="  # the start of a PNG; the checker counts the output, it does not decode it


def _nb(tmp_path, outputs_per_cell, name="nb.ipynb"):
    cells = [
        {"cell_type": "code", "source": "x", "metadata": {}, "execution_count": None, "outputs": o}
        for o in outputs_per_cell
    ]
    cells.append({"cell_type": "markdown", "source": "image/png here is only prose", "metadata": {}})
    p = tmp_path / name
    p.write_text(json.dumps({"cells": cells, "metadata": {}, "nbformat": 4, "nbformat_minor": 5}))
    return str(p)


STREAM = {"output_type": "stream", "name": "stdout", "text": ["label set: ", "200 pairs\n"]}
IMG = {"output_type": "display_data", "metadata": {}, "data": {"image/png": PNG, "text/plain": ["<Figure>"]}}
ERR = {"output_type": "error", "ename": "ValueError", "evalue": "bad input", "traceback": []}


def test_an_error_output_fails(tmp_path):
    res = co.check_notebook(_nb(tmp_path, [[STREAM], [ERR]]))
    assert res[0][0] is False and "cell 1 ValueError: bad input" in res[0][1]


def test_two_png_outputs_pass_min_images_two(tmp_path):
    res = co.check_notebook(_nb(tmp_path, [[IMG], [STREAM, IMG]]), min_images=2)
    assert all(ok for ok, _ in res)
    assert co.check_notebook(_nb(tmp_path, [[IMG]], "one.ipynb"), min_images=2)[1][0] is False


def test_other_image_kinds_count_once_each():
    nb = {"cells": [{"cell_type": "code", "outputs": [
        {"output_type": "display_data", "data": {"image/svg+xml": "<svg/>", "text/html": "<img src='data:image/png;base64,AA'>"}},
        {"output_type": "display_data", "data": {"text/html": ["<img src=\"data:image/png;base64,AA\">"]}},
        {"output_type": "display_data", "data": {"text/html": "<div>a map</div>"}},
    ]}]}  # fmt: skip
    assert co.collect(nb)[1] == 2


def test_expect_reads_outputs_not_source_or_markdown(tmp_path):
    p = _nb(tmp_path, [[STREAM]])
    assert co.check_notebook(p, expect=["label set: 200 pairs"])[-1][0] is True
    assert co.check_notebook(p, expect=["image/png here"])[-1][0] is False  # only in a markdown cell
    nb = json.loads(Path(p).read_text())
    nb["cells"][0]["source"] = "print('NEAREST')"
    Path(p).write_text(json.dumps(nb))
    assert co.check_notebook(p, expect=["NEAREST"])[-1][0] is False  # in the code, not in an output


def _api(responses):
    seen = []

    def api(method, path, body):
        seen.append((method, path, body))
        return responses.pop(0)

    return api, seen


def _done(value, cols=("ok",)):
    return {
        "statement_id": "s1",
        "status": {"state": "SUCCEEDED"},
        "manifest": {"schema": {"columns": [{"name": c} for c in cols]}},
        "result": {"data_array": [[value]]},
    }


def test_sql_true_passes_and_sends_the_statement():
    api, seen = _api([_done("true")])
    ok, msg = co.sql_ok("SELECT true AS ok", "wh1", "p", _api=api)
    assert ok and "ok = true" in msg
    assert seen[0][0:2] == ("POST", "/api/2.0/sql/statements")
    assert seen[0][2]["warehouse_id"] == "wh1" and seen[0][2]["statement"] == "SELECT true AS ok"


def test_sql_false_fails_and_wrong_shape_fails():
    assert co.sql_ok("s", "w", "p", _api=_api([_done("false")])[0])[0] is False
    assert co.sql_ok("s", "w", "p", _api=_api([_done("true", cols=("n",))])[0])[0] is False
    two = _done("true")
    two["result"]["data_array"].append(["true"])
    assert co.sql_ok("s", "w", "p", _api=_api([two])[0])[0] is False


def test_sql_failed_statement_and_cli_failure_are_failed_checks_with_the_reason():
    bad = {"status": {"state": "FAILED", "error": {"message": "TABLE_OR_VIEW_NOT_FOUND x"}}}
    ok, msg = co.sql_ok("SELECT 1", "w", "p", _api=_api([bad])[0])
    assert not ok and "TABLE_OR_VIEW_NOT_FOUND" in msg

    def boom(m, p, b):
        raise RuntimeError("databricks api failed: token expired")

    ok, msg = co.sql_ok("SELECT 1", "w", "p", _api=boom)
    assert not ok and "token expired" in msg


def test_sql_polls_a_running_statement():
    api, seen = _api([{"statement_id": "s9", "status": {"state": "RUNNING"}}, _done("true")])
    sleeps = []
    assert co.sql_ok("s", "w", "p", _api=api, _sleep=sleeps.append)[0] is True
    assert seen[1][0:2] == ("GET", "/api/2.0/sql/statements/s9") and sleeps == [5]


def test_the_cli_exit_status(tmp_path):
    good = _nb(tmp_path, [[IMG], [IMG]], "good.ipynb")
    bad = _nb(tmp_path, [[ERR]], "bad.ipynb")

    def run(*a):
        return subprocess.run([sys.executable, str(TESTS / "check_outputs.py"), *a], capture_output=True, text=True)

    r = run(good, "--min-images", "2")
    assert r.returncode == 0 and "PASS  2 image output(s)" in r.stdout and "2 of 2 checks passed" in r.stdout
    r = run(bad)
    assert r.returncode == 1 and "FAIL  error outputs" in r.stdout
    r = run(good, "--sql", "SELECT true AS ok")  # --sql without a profile and warehouse
    assert r.returncode == 2 and "--sql needs --profile and --warehouse" in r.stderr


def test_a_missing_expectation_fails_the_cli(tmp_path):
    r = subprocess.run(
        [sys.executable, str(TESTS / "check_outputs.py"), _nb(tmp_path, [[STREAM]]), "--expect", "no such text"],
        capture_output=True,
        text=True,
    )
    assert r.returncode == 1 and "FAIL  output text contains 'no such text'" in r.stdout


def test_forbid_fails_when_the_text_is_in_an_output_and_passes_when_it_is_not(tmp_path):
    bad = {"output_type": "stream", "name": "stderr", "text": ["/Workspace/Users/a@b.com/x.py:3: FutureWarning: groupby\n"]}
    p = _nb(tmp_path, [[STREAM, bad]])
    res = dict((m, ok) for ok, m in co.check_notebook(p, forbid=("/Workspace/Users", "FutureWarning", "no such text")))
    assert res["output text lacks '/Workspace/Users'"] is False
    assert res["output text lacks 'FutureWarning'"] is False
    assert res["output text lacks 'no such text'"] is True
    assert co.check_notebook(_nb(tmp_path, [[STREAM]], "ok.ipynb"), forbid=("FutureWarning",))[-1][0] is True
