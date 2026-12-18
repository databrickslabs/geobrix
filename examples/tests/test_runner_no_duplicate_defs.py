"""A module-level function of the runner is defined once.

A second ``def`` of a name silently replaces the first: ``_cell_source`` (lines) was shadowed by a
``_cell_source`` (str), so on a classic cluster the forced geobrix install and the wheel guard were dropped.

  gbx:test:notebooks --path test_runner_no_duplicate_defs.py
"""

import ast
import collections
import pathlib

import pytest

TESTS_DIR = pathlib.Path(__file__).resolve().parent
RUNNERS = sorted(
    p for p in TESTS_DIR.glob("*.py") if not p.name.startswith("test_") and p.name != "conftest.py"
)


@pytest.mark.parametrize("path", RUNNERS, ids=lambda p: p.name)
def test_no_module_level_function_is_defined_twice(path):
    tree = ast.parse(path.read_text())
    names = collections.Counter(
        n.name for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
    )
    twice = sorted(n for n, c in names.items() if c > 1)
    assert not twice, f"{path.name} defines {twice} more than once; the last def replaces the others. Fix: rename one."
