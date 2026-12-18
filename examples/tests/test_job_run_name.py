"""``--run-name`` labels each job run, so overlapping runs of one notebook can be told apart in the Jobs UI.

Pure (no workspace).

  gbx:test:notebooks --path test_job_run_name.py
"""

import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import run_notebooks_serverless as rns  # noqa: E402


def test_no_label_keeps_the_plain_name(monkeypatch):
    monkeypatch.setattr(rns, "RUN_LABEL", None)
    assert rns.job_run_name("nb", "gbx_dbr_docs_tests") == "gbx-nb:gbx_dbr_docs_tests"


def test_label_is_appended(monkeypatch):
    monkeypatch.setattr(rns, "RUN_LABEL", "dbr19 delta repro")
    assert rns.job_run_name("py", "probe") == "gbx-py:probe [dbr19 delta repro]"
