"""Static checks of the validate notebook and of the job's parameters for it (no workspace)."""

import json
from pathlib import Path

import yaml

LAKEFLOW = Path(__file__).resolve().parents[1]
NB = json.loads((LAKEFLOW / "validate" / "validate_rg_lf.ipynb").read_text())
CODE = "\n".join("".join(c["source"]) for c in NB["cells"] if c["cell_type"] == "code")

CHECKS = (
    "Every table has rows",
    "Coverage holds standard and enhanced rows",
    "Index means in [-1, 1.5]",
    "No view stores the FILE column",
    "The seven surface functions exist",
    "Both Genie Agents exist",
    "The precomputed agent's tables have rows",
    "One surface call returns rows",
)


def test_the_notebook_has_the_widgets_of_the_job():
    B = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
    params = B["resources"]["jobs"]["raster_genie_lf_job"]["tasks"][3]["notebook_task"]["base_parameters"]
    for name in params:
        assert f'dbutils.widgets.text("{name}"' in CODE, name


def test_every_check_is_run_once_and_in_its_own_cell():
    cells = ["".join(c["source"]) for c in NB["cells"] if c["cell_type"] == "code"]
    for name in CHECKS:
        calls = [c for c in cells if f'run_check("{name}"' in c]
        assert len(calls) == 1, name
        assert calls[0].count("run_check(") == 1, name


def test_the_failures_are_collected_and_raised_at_the_end():
    last = "".join(NB["cells"][-1]["source"])
    assert "raise AssertionError" in last and "VALIDATION PASS" in last
    assert "raise AssertionError" not in "".join("".join(c["source"]) for c in NB["cells"][:-1])


def test_the_notebook_names_the_seven_functions_and_the_spaces_by_title():
    for name in (
        "raster_metadata",
        "raster_stats",
        "raster_index_stats",
        "raster_terrain_stats",
        "raster_histogram",
        "raster_change",
        "raster_zonal",
    ):
        assert f'"{name}"' in CODE
    assert "C.space_title(v, SCHEMA)" in CODE and "-1.0 <= row" in CODE and "<= 1.5" in CODE


def test_no_connect_incompatible_calls():
    for banned in (".rdd", "sparkContext", "_jvm"):
        assert banned not in CODE, banned


def test_the_committed_notebook_has_no_internal_vocabulary():
    text = json.dumps(NB).lower()
    for word in ("todo", "flag", "ruling", "wave"):
        assert word not in text.replace("flag(", ""), word
