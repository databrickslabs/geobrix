"""What a pipeline function registers: only the gbx_* names its plans can reach."""

import re
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

TRANSFORMATIONS = Path(__file__).resolve().parents[1] / "transformations"
sys.path.insert(0, str(TRANSFORMATIONS))

import _config as C  # noqa: E402

# A name built at run time (an f-string such as f"gbx_rst_{how}") would escape the scan below. The pipeline builds none; if one is
# added, its prefix goes here and its names go in PIPELINE_FUNCTIONS.
DYNAMIC_PREFIXES = ()


def _scanned():
    found = {}
    for path in sorted(TRANSFORMATIONS.glob("*.py")):
        if path.name == "_config.py":  # it lists the names: scanning it would prove nothing
            continue
        for name in set(re.findall(r"\bgbx_[a-z0-9_]*[a-z0-9]", path.read_text())):
            found.setdefault(name, path.name)
    return found


def test_the_pipeline_functions_are_exactly_the_names_the_pipeline_files_use():
    found = _scanned()
    assert set(C.PIPELINE_FUNCTIONS) == set(found), (
        f"used but not registered: {sorted(set(found) - set(C.PIPELINE_FUNCTIONS))}; "
        f"registered but unused: {sorted(set(C.PIPELINE_FUNCTIONS) - set(found))}"
    )
    assert list(C.PIPELINE_FUNCTIONS) == sorted(C.PIPELINE_FUNCTIONS)


def test_no_gbx_name_is_built_at_run_time_outside_the_listed_prefixes():
    built = []
    for path in sorted(TRANSFORMATIONS.glob("*.py")):
        built += [
            (path.name, m)
            for m in re.findall(r"\bgbx_[a-z0-9_]*\{", path.read_text())
            if not m.startswith(DYNAMIC_PREFIXES)
        ]
    assert built == []


def test_every_registered_name_is_in_the_manifest():
    from databricks.labs.gbx import manifest

    man = manifest.load()
    assert [n for n in C.PIPELINE_FUNCTIONS if n not in man.functions] == []
    assert C.PIPELINE_SOURCES == ()  # the pipeline reads Parquet and Delta only


def test_the_pipeline_registers_with_only_and_the_land_task_registers_everything(monkeypatch):
    import databricks.labs.gbx as gbx
    from databricks.labs.gbx import manager

    reg, src = MagicMock(), MagicMock()
    monkeypatch.setattr(gbx, "register", reg)
    monkeypatch.setattr(manager, "register_sources", src)
    spark = MagicMock()
    C.register_gbx(spark)
    reg.assert_called_once_with(spark, only=C.PIPELINE_FUNCTIONS)
    src.assert_not_called()  # no reader to register
    reg.reset_mock()
    C.register_gbx(spark, only=("gbx_rst_avg",))
    reg.assert_called_once_with(spark, only=("gbx_rst_avg",))
    reg.reset_mock()
    C.register_gbx(spark, full=True)
    reg.assert_called_once_with(spark)


def test_the_land_task_registers_the_full_set():
    text = (TRANSFORMATIONS.parent / "land" / "land_task.py").read_text()
    assert "C.register_gbx(spark, full=True)" in text and "C.register_gbx(spark)" not in text


@pytest.mark.parametrize("path", ["catalog.py", "reference.py"])
def test_no_pipeline_file_registers_at_import(path):
    import ast

    tree = ast.parse((TRANSFORMATIONS / path).read_text())
    assert not [
        n
        for n in tree.body
        if isinstance(n, ast.Expr) and isinstance(n.value, ast.Call) and "register_gbx" in ast.dump(n)
    ]
