"""The burn severity function the genie task creates is notebook 06's, and its saved answer has notebook 01's columns."""

import json
import re
import sys
from pathlib import Path

import pytest

LAKEFLOW = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LAKEFLOW / "transformations"))

import _config as C  # noqa: E402

from land import severity  # noqa: E402

NB06 = LAKEFLOW.parent / "06_extras.ipynb"


def _nb06_cell(marker):
    cells = ["".join(c["source"]) for c in json.loads(NB06.read_text())["cells"] if c["cell_type"] == "code"]
    return next(c for c in cells if marker in c)


def test_the_function_text_equals_notebook_06s(tmp_path):
    """The notebook cell is run with the notebook's settings: the text it builds is the text `severity` builds."""
    ns = dict(
        catalog_name="main", schema_name="data", UC_SCHEMA="uc", PRE_WINDOW=C.PRE_WINDOW, POST_WINDOW=C.POST_WINDOW
    )
    exec(_nb06_cell("BURN_BODY = "), ns)  # noqa: S102 - the cell is this repo's own notebook
    assert severity.burn_severity_sql("main", "data", "uc", C.PRE_WINDOW, C.POST_WINDOW) == ns["BURN_SEVERITY_SQL"]


def test_the_constants_equal_notebook_06s():
    ns = dict(
        catalog_name="main", schema_name="data", UC_SCHEMA="uc", PRE_WINDOW=C.PRE_WINDOW, POST_WINDOW=C.POST_WINDOW
    )
    exec(_nb06_cell("BURN_BODY = "), ns)  # noqa: S102
    for name in ("RING_INNER_M", "RING_OUTER_M", "MIN_RING_PX", "MAX_TILES", "CLASSIFY"):
        assert getattr(severity, name) == ns[name], name


def test_the_function_names_every_geobrix_call_and_table_in_full():
    sql = severity.burn_severity_sql("c", "s", "u", C.PRE_WINDOW, C.POST_WINDOW)
    assert "c.s.aois" in sql and "c.s.rasters" in sql and "c.s.s2_scene_assets" in sql
    assert not re.search(r"(?<![.\w])gbx_rst_\w+\(", sql)
    assert "c.u.gbx_rst_nbr(" in sql and "DATE'2024-01-15'" in sql and "DATE'2024-03-31'" in sql


def test_read_resolution_steps_up_until_the_window_fits():
    wkt = "POLYGON((-101.2 35.5, -100.6 35.5, -100.6 36.0, -101.2 36.0, -101.2 35.5))"
    fine = severity.read_resolution("EPSG:32614", wkt, 10.0)
    coarse = severity.read_resolution("EPSG:32614", wkt, 160.0)
    assert fine in severity.LEVELS_M and coarse == 160.0 and fine >= 10.0
    tiny = "POLYGON((-101 35, -100.99 35, -100.99 35.01, -101 35.01, -101 35))"
    assert severity.read_resolution("EPSG:32614", tiny, 20.0) == 20.0


def test_the_saved_table_has_the_columns_of_notebook_01():
    sql = severity.summary_table_sql("c.s.burn_severity_summary", "c", "s", "smokehouse_creek", 40.0)
    assert sql.startswith(
        "CREATE OR REPLACE TABLE c.s.burn_severity_summary AS SELECT class_id, severity, pixels, km2, acres"
    )
    assert "'mean' AS overlap_rule" in sql and "c.s.burn_severity('smokehouse_creek', 40.0)" in sql
    assert list(severity.SUMMARY_COLUMNS) == [
        "class_id",
        "severity",
        "pixels",
        "km2",
        "acres",
        "pct_of_valid_pixels",
        "overlap_rule",
    ]


@pytest.mark.parametrize("text", [severity.SUMMARY_COMMENT, *severity.SUMMARY_COLUMNS.values()])
def test_the_comments_say_what_notebook_01_says(text):
    nb01 = "".join(
        "".join(c["source"]) for c in json.loads((LAKEFLOW.parent / "01_smokehouse_creek.ipynb").read_text())["cells"]
    )
    assert text in nb01
