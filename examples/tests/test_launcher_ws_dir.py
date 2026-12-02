"""Two launches of one notebook must not share a workspace path.

A notebook task reads its notebook from the workspace path when the task STARTS, not when it is submitted
(Serverless takes tens of seconds to minutes to start). The launcher imported every notebook, and every
``--dep-notebook`` such as ``config_nb``, into one folder shared by all launches, named by the file stem and
imported with ``overwrite=True``. A second launch of the same notebook, with its own ``--set-var`` values or
dependency copy, replaced the first launch's import before that run began: the first run then executed, and
its export showed, the second launch's notebook (the state run of NB07 showed the demo's outputs).

Pure (no workspace): a fake client records the imports.

  gbx:test:notebooks --path test_launcher_ws_dir.py
"""

import pathlib
import re
import sys
from types import ModuleType, SimpleNamespace

import pytest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))

import run_notebooks_serverless as rns  # noqa: E402


class FakeWorkspace:
    def __init__(self):
        self.imported = {}  # path -> bytes, the last import of a path wins
        self.dirs = []

    def mkdirs(self, path):
        self.dirs.append(path)

    def import_(self, path, format, content, overwrite):  # noqa: A002 - the SDK's name
        import base64

        self.imported[path] = base64.b64decode(content)


@pytest.fixture(autouse=True)
def _sdk_stand_in(monkeypatch):
    """_import_notebook imports ImportFormat from the SDK; the test needs no SDK, only the name."""
    for name in ("databricks.sdk", "databricks.sdk.service", "databricks.sdk.service.workspace"):
        monkeypatch.setitem(sys.modules, name, ModuleType(name))
    sys.modules["databricks.sdk.service.workspace"].ImportFormat = SimpleNamespace(JUPYTER="JUPYTER")


def _fake_w():
    return SimpleNamespace(workspace=FakeWorkspace())


def _nb(tmp_path, name, marker):
    p = tmp_path / name
    p.write_text('{"cells": [], "metadata": {"marker": "%s"}, "nbformat": 4, "nbformat_minor": 5}' % marker)
    return p


def test_each_launch_gets_a_folder_of_its_own_under_serverless_run():
    a = rns.default_ws_dir("me@example.com")
    b = rns.default_ws_dir("me@example.com")
    assert a != b
    for d in (a, b):
        assert re.fullmatch(r"/Users/me@example\.com/jobs/geobrix/serverless-run/\d{8}-\d{6}-[0-9a-f]{6}", d), d


def test_a_given_launch_id_names_the_folder():
    assert rns.default_ws_dir("me@example.com", "x1").endswith("/serverless-run/x1")


def test_two_launches_of_one_notebook_keep_their_own_imports(tmp_path):
    demo_nb = _nb(tmp_path, "07_score.ipynb", "demo")
    state_dir = tmp_path / "state"
    state_dir.mkdir()
    state_nb = _nb(state_dir, "07_score.ipynb", "state")

    w = _fake_w()
    demo_path = rns._import_notebook(w, demo_nb, rns.default_ws_dir("me@example.com"), strip_pip=True, guard=False)
    state_path = rns._import_notebook(w, state_nb, rns.default_ws_dir("me@example.com"), strip_pip=True, guard=False)

    assert demo_path != state_path
    assert b"demo" in w.workspace.imported[demo_path]
    assert b"state" in w.workspace.imported[state_path]


def test_one_launch_keeps_notebook_and_dependency_in_one_folder(tmp_path):
    # `%run ./config_nb` resolves next to the notebook, so a launch's dependency goes in its own folder too.
    ws_dir = rns.default_ws_dir("me@example.com")
    w = _fake_w()
    nb = rns._import_notebook(w, _nb(tmp_path, "07_score.ipynb", "x"), ws_dir, strip_pip=True, guard=False)
    dep = rns._import_notebook(w, _nb(tmp_path, "config_nb.ipynb", "x"), ws_dir, strip_pip=True, guard=False)
    assert pathlib.PurePosixPath(nb).parent == pathlib.PurePosixPath(dep).parent == pathlib.PurePosixPath(ws_dir)


def test_the_help_names_the_per_launch_folder():
    text = pathlib.Path(rns.__file__).read_text()
    assert "serverless-run/<launch id>" in text
