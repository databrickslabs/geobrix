"""Runs the examples of docs/docs/api/native-spatial-types.mdx that need no native types, and holds the page to the code.

The examples that need GEOMETRY and GEOGRAPHY are run on Databricks by
docs/tests-dbr/python/api/test_native_spatial_types_examples.py.
"""

import ast
import inspect
import re
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import native_spatial_types_examples as ex  # noqa: E402

PAGE = Path(__file__).resolve().parents[4] / "docs" / "docs" / "api" / "native-spatial-types.mdx"


def _run(code: str, spark):
    exec(code, {"spark": spark})  # noqa: S102 - the page's own example


def test_one_function_takes_wkt_ewkt_wkb_and_ewkb(spark):
    from databricks.labs.gbx import register

    register(spark, only=["gbx_st_crs"])
    row = spark.sql(ex.INPUT_FORMS_SQL).collect()[0]
    assert (row["ewkt"], row["ewkb"], row["wkt"], row["wkb"]) == (
        "EPSG:4326",
        "EPSG:4326",
        None,
        None,
    )


def test_a_word_that_is_no_mode_is_refused_with_its_fix(spark):
    with pytest.raises(ValueError) as err:
        _run(ex.REFUSE_MODE_PYTHON, spark)
    assert str(err.value).endswith(ex.FIX_TEXTS["mode"])


def test_target_uc_with_a_mode_is_refused_with_its_fix(spark):
    with pytest.raises(ValueError) as err:
        _run(ex.REFUSE_UC_PYTHON, spark)
    assert str(err.value).endswith(ex.FIX_TEXTS["uc"])


def test_native_mode_is_refused_where_the_runtime_has_no_geometry_type(spark):
    from databricks.labs.gbx import _native_out

    if _native_out.native_types_available():
        pytest.skip("this runtime has the GEOMETRY type; the refusal is for one that has not")
    with pytest.raises(ValueError) as err:
        _run(ex.REFUSE_NO_TYPES_PYTHON, spark)
    assert str(err.value).endswith(ex.FIX_TEXTS["no_types"])
    from databricks.labs.gbx import _api

    assert _api.geometry_mode(spark) == "wkb"  # a refused call leaves the session as it was


# Where each quoted Fix lives in the code: key of FIX_TEXTS -> the source file under the package. The whole text must be there.
SOURCES = {
    "mode": "manager/__init__.py",
    "uc": "manager/__init__.py",
    "no_types": "_native_out.py",
    "no_arrow_udf": "_native_out.py",
    "no_srid": "_native_out.py",
    "nan_z": "_native_out.py",
    "setcrs_no_srid": "pyvx/_crs.py",
    "bad_crs": "core/crs.py",
    "fix_srid_mixed": "vectorx/helpers.py",
    "fix_srid_zero": "vectorx/helpers.py",
    "fix_srid_null": "vectorx/helpers.py",
    "write_mixed": "ds/vector.py",
    "write_two_columns": "ds/vector.py",
    "write_geomcol": "ds/vector.py",
    "write_sridcol": "ds/vector.py",
    "write_not_native": "ds/vector.py",
    "reader_no_srid": "ds/vector.py",
    "reader_two_srids": "ds/vector.py",
    "reader_wkt": "ds/vector.py",
    "reader_option": "ds/vector.py",
    "reader_crs_unresolved": "ds/vector.py",
    "reader_unknown_srid": "ds/vector.py",
    "reader_nan_z": "_native_out.py",
    "reader_no_types": "ds/vector.py",
}

# A column name the code puts in a Fix is a placeholder on the page (`<col>`, `'<column>'`).
PLACEHOLDERS = re.compile(r"'<column>'|<col>")


def _literals(rel: str):
    """Every string of a source file: a constant as it is, an f-string with a NUL where an expression is."""
    import databricks.labs.gbx as gbx

    tree = ast.parse((Path(inspect.getfile(gbx)).parent / rel).read_text())
    out = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            out.append(node.value)
        elif isinstance(node, ast.JoinedStr):
            out.append(
                "".join(
                    v.value if isinstance(v, ast.Constant) else "\x00"
                    for v in node.values
                )
            )
    return out


def test_every_fix_the_page_quotes_is_the_whole_text_of_the_code():
    assert set(SOURCES) == set(ex.FIX_TEXTS)
    for key, text in ex.FIX_TEXTS.items():
        pattern = re.compile(
            "\x00".join(re.escape(part) for part in PLACEHOLDERS.split(text))
        )
        assert any(pattern.search(lit) for lit in _literals(SOURCES[key])), (
            key,
            text,
        )


def test_the_fixes_the_code_keeps_as_constants_are_the_ones_quoted():
    from databricks.labs.gbx import _native_out
    from databricks.labs.gbx.pyvx import _crs

    assert ex.FIX_TEXTS["no_srid"] == _native_out.NO_SRID_FIX
    assert ex.FIX_TEXTS["nan_z"] == _native_out.NAN_Z_FIX
    assert ex.FIX_TEXTS["setcrs_no_srid"] == _crs.SETCRS_NO_SRID_FIX


def test_the_page_quotes_each_fix():
    page = PAGE.read_text()
    for key, text in ex.FIX_TEXTS.items():
        assert text in page, f"the page does not quote the {key} fix: {text}"
