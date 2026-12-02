"""Unit tests for the cell helpers of ``test_notebook_via_script`` (no notebook is run)."""

import pytest
from test_notebook_via_script import _first_code_line, _is_geobrix_pip

WHEEL = (
    "https://github.com/databrickslabs/geobrix/releases/download/v0.6.1/"
    "geobrix-0.6.1-py3-none-any.whl"
)


@pytest.mark.parametrize(
    "source, expected",
    [
        ("%pip install foo", "%pip install foo"),
        ("\n\n  \n%pip install foo", "%pip install foo"),  # blank lines
        ("# a comment\n%pip install foo", "%pip install foo"),  # a magic after a comment
        ("# one\n#two\n\n# three\n%pip install foo\nimport os", "%pip install foo"),
        ("   %pip install foo  \nimport os", "%pip install foo"),  # leading and trailing space stripped
        ("\t# indented comment\n   import os", "import os"),  # an indented comment is a comment
        ("# only\n# comments\n\n", ""),  # a cell of only comments
        ("", ""),
        (None, ""),
        ("   \n\t\n", ""),  # blank
    ],
)
def test_first_code_line(source, expected):
    assert _first_code_line(source) == expected


@pytest.mark.parametrize(
    "line",
    [
        f"%pip install {WHEEL}",  # a release URL
        f"%pip install --force-reinstall {WHEEL}",
        f"%pip install --no-deps {WHEEL}",
        f"%pip install -q --no-deps --force-reinstall {WHEEL}",
        f"%pip install geobrix[vizx,stac] @ {WHEEL}",
        f"%pip install 'geobrix[vizx,stac] @ {WHEEL}'",
        "%pip install geobrix==0.6.1",
        "%pip install --force-reinstall geobrix==0.6.1",
        "%pip install /Volumes/c/s/v/wheels/geobrix-0.6.1-py3-none-any.whl",  # a Volume wheel
    ],
)
def test_is_geobrix_pip_true(line):
    assert _is_geobrix_pip(line)


@pytest.mark.parametrize(
    "line",
    [
        "%pip install onnxruntime==1.32.0",
        "%pip install --no-deps --force-reinstall onnxruntime==1.32.0",
        "%pip install -q rasterio numpy",
        # geobrix only in the URL of another package: the name before the "@" decides
        "%pip install onnxruntime @ https://example.com/geobrix-mirror/onnxruntime.whl",
        "import geobrix",  # not a %pip line
        "!pip install geobrix==0.6.1",  # a shell line, not the %pip magic
        "",
    ],
)
def test_is_geobrix_pip_false(line):
    assert not _is_geobrix_pip(line)


def test_a_geobrix_install_after_a_comment_is_found_through_first_code_line():
    source = f"# install the env wheel\n%pip install --force-reinstall {WHEEL}\n"
    assert _is_geobrix_pip(_first_code_line(source))
    assert not _is_geobrix_pip(_first_code_line("# note\n%pip install onnxruntime==1.32.0"))
