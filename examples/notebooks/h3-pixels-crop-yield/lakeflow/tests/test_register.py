"""What a pipeline function registers: only the gbx_* names and readers its plans can reach."""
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


def test_every_gbx_name_in_the_pipeline_files_is_registered_by_the_pipeline():
    found = {}
    for path in sorted(TRANSFORMATIONS.glob("*.py")):
        for name in set(re.findall(r"\bgbx_[a-z0-9_]*[a-z0-9]", path.read_text())):
            found.setdefault(name, path.name)
    missing = {n: f for n, f in found.items() if n not in C.PIPELINE_FUNCTIONS}
    assert missing == {}, f"names the pipeline files use that register_gbx would not register: {missing}"
    assert set(C.PIPELINE_FUNCTIONS) <= set(found), "a name in PIPELINE_FUNCTIONS no pipeline file uses: drop it, or say who does"


def test_no_gbx_name_is_built_at_run_time_outside_the_listed_prefixes():
    built = []
    for path in sorted(TRANSFORMATIONS.glob("*.py")):
        built += [(path.name, m) for m in re.findall(r"\bgbx_[a-z0-9_]*\{", path.read_text()) if not m.startswith(DYNAMIC_PREFIXES)]
    assert built == []


def test_the_library_calls_the_pipeline_makes_have_their_functions_registered():
    # StageIvDownloader.read selects gbx_rst_getsubdataset(gbx_rst_fromcontent(content, 'netCDF'), ...)
    from databricks.labs.gbx.sample import stage4

    src = Path(stage4.__file__).read_text()
    for name in re.findall(r"\bgbx_rst_[a-z0-9_]+", src.split("def read", 1)[1].split("def download_stage4")[0]):
        assert name in C.PIPELINE_FUNCTIONS


def test_every_registered_name_and_reader_is_in_the_manifest():
    from databricks.labs.gbx import manifest

    man = manifest.load()
    assert [n for n in C.PIPELINE_FUNCTIONS if n not in man.functions] == []
    readers = {src.name() for src in manifest.datasource_classes()}
    assert [s for s in C.PIPELINE_SOURCES if s not in readers] == []


def test_the_pipeline_registers_with_only_and_the_tasks_register_everything(monkeypatch):
    import databricks.labs.gbx as gbx
    from databricks.labs.gbx import manager

    reg, src = MagicMock(), MagicMock()
    monkeypatch.setattr(gbx, "register", reg)
    monkeypatch.setattr(manager, "register_sources", src)
    spark = MagicMock()
    C.register_gbx(spark)
    reg.assert_called_once_with(spark, only=C.PIPELINE_FUNCTIONS)
    src.assert_called_once_with(spark, only=C.PIPELINE_SOURCES)
    reg.reset_mock()
    src.reset_mock()
    C.register_gbx(spark, only=("gbx_rst_clip",))
    reg.assert_called_once_with(spark, only=("gbx_rst_clip",))
    reg.reset_mock()
    src.reset_mock()
    C.register_gbx(spark, full=True)
    reg.assert_called_once_with(spark)
    src.assert_not_called()


@pytest.mark.parametrize("path", ["land/land.py", "tiles/tiles.py"])
def test_the_tasks_that_run_once_register_the_full_set(path):
    text = (TRANSFORMATIONS.parent / path).read_text()
    assert "C.register_gbx(spark, full=True)" in text and "C.register_gbx(spark)" not in text
