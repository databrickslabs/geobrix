"""Runs the examples of docs/docs/api/native-spatial-types.mdx that need no native types, and holds the page to the code.

The examples that need GEOMETRY and GEOGRAPHY are run on Databricks by
docs/tests-dbr/python/api/test_native_spatial_types_examples.py.
"""

import inspect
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


# Where each quoted Fix lives in the code: (key of FIX_TEXTS, source file under the package, a fragment of the code's text).
# A fragment has no placeholder: the page shows the message with a column named geom.
SOURCES = [
    ("mode", "manager/__init__.py", 'Fix: pass geometry="wkb" or geometry="native".'),
    ("uc", "manager/__init__.py", "Fix: drop geometry=, or register the session with target='session'."),
    ("no_types", "_native_out.py", 'Fix: register with geometry="wkb", or run on a runtime that has it.'),
    ("no_arrow_udf", "_native_out.py", "or run on Spark 4.1 or later or a Databricks runtime."),
    ("fix_srid_mixed", "vectorx/helpers.py", "to one SRID first, or filter on st_srid("),
    ("fix_srid_zero", "vectorx/helpers.py", "Fix: set the one you know with st_setsrid("),
    ("fix_srid_null", "vectorx/helpers.py", "Fix: set one yourself with st_setsrid("),
    ("write_mixed", "ds/vector.py", "Fix: st_transform every geometry to one SRID first (vectorx.helpers.fix_srid then gives the "),
    ("write_mixed", "ds/vector.py", "or write one SRID at a time (filter on st_srid)."),
    ("reader_no_srid", "ds/vector.py", 'Fix: read with .option("geometry", "wkb") to keep a CRS without an SRID.'),
    ("reader_two_srids", "ds/vector.py", "Fix: read the files of each SRID separately, or read with "),
    ("reader_wkt", "ds/vector.py", "Fix: drop asWKB, or read with "),
]


def _source(rel: str) -> str:
    import databricks.labs.gbx as gbx

    return (Path(inspect.getfile(gbx)).parent / rel).read_text()


def test_every_fix_the_page_quotes_is_the_text_of_the_code():
    from databricks.labs.gbx import _native_out

    assert ex.FIX_TEXTS["no_srid"] == _native_out.NO_SRID_FIX
    assert ex.FIX_TEXTS["nan_z"] == _native_out.NAN_Z_FIX
    for key, rel, fragment in SOURCES:
        text = _source(rel)
        assert fragment in text, (key, rel, fragment)


def test_the_page_quotes_each_fix():
    page = PAGE.read_text()
    for key, text in ex.FIX_TEXTS.items():
        assert text in page, f"the page does not quote the {key} fix: {text}"
