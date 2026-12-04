"""Static checks of the validate notebook and of the job's parameters for it (no workspace)."""
import json
from pathlib import Path

import yaml

LAKEFLOW = Path(__file__).resolve().parents[1]
NB = json.loads((LAKEFLOW / "validate" / "validate_h3px_lf.ipynb").read_text())
CODE = "\n".join("".join(c["source"]) for c in NB["cells"] if c["cell_type"] == "code")
TEXT = "\n".join("".join(c["source"]) for c in NB["cells"])
B = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
TASKS = {t["task_key"]: t for t in B["resources"]["jobs"]["h3_pixels_crop_yield_lf_job"]["tasks"]}

CHECKS = (
    "Layer rows per (dataset, season)",
    "Layer resolution",
    "No duplicate keys",
    "Scores per season",
    "NDVI scores in [-1, 1]",
    "No NULL field_id or season",
    "forecast_season has fields and no NASS label",
    "NASS coverage of labelled counties",
    "yield_forecast_skill is not empty",
    "@champion reload equals county_yield_pred",
    "yield_forecast holds forecast_season for each h",
    "PMTiles archive exists for the champion",
)


def test_the_notebook_has_the_widgets():
    for name in ("catalog", "schema", "forecast_season", "volume"):
        assert f'dbutils.widgets.text("{name}"' in CODE, name
    assert 'dbutils.widgets.text("forecast_season", "2026")' in CODE and 'dbutils.widgets.text("volume", "data")' in CODE


def test_every_check_is_run_once_and_in_its_own_cell():
    cells = ["".join(c["source"]) for c in NB["cells"] if c["cell_type"] == "code"]
    for name in CHECKS:
        calls = [c for c in cells if f'run_check("{name}"' in c]
        assert len(calls) == 1, name
        assert sum(c.count("run_check(") for c in calls) == 1, name


def test_the_failures_are_collected_and_raised_at_the_end():
    last = "".join(NB["cells"][-1]["source"])
    assert "raise AssertionError" in last and "VALIDATION PASS" in last
    assert "raise AssertionError" not in "".join("".join(c["source"]) for c in NB["cells"][:-1])


def test_the_demo_skips_what_needs_a_trained_model():
    assert "skipped (demo): no training outputs" in CODE and "skipped (demo)" in CODE


def test_no_connect_incompatible_calls():
    for banned in (".rdd", "sparkContext", "_jvm"):
        assert banned not in CODE, banned


def test_the_notebook_keeps_no_outputs_and_no_internal_vocabulary():
    assert all(not c.get("outputs") and c.get("execution_count") is None for c in NB["cells"] if c["cell_type"] == "code")
    for banned in ("FLAG", "Ruling", "GAP", "Review Focus", "wave"):
        assert banned not in TEXT, banned


def test_the_job_passes_the_widgets_to_the_validate_task():
    params = TASKS["validate"]["notebook_task"]["base_parameters"]
    assert params["catalog"] == "${var.catalog}" and params["schema"] == "${var.schema}"
    assert params["forecast_season"] == "${var.forecast_season}" and params["volume"] == "${var.volume}"
    assert params["raw_dir"] == "${var.raw_dir}"
