"""The genie task: its arguments, the surface names it reads back, and the titles that keep it apart from the notebooks' agents."""

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import yaml

LAKEFLOW = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(LAKEFLOW / "transformations"))

pytest.importorskip("pyspark")
import _config as C  # noqa: E402

sys.path.insert(0, str(LAKEFLOW / "genie"))
import genie_task as G  # noqa: E402

B = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
PARAMS = B["resources"]["jobs"]["raster_genie_lf_job"]["tasks"][2]["spark_python_task"]["parameters"]


def test_the_job_parameters_parse():
    ns = G.parse_args(["--catalog", "c", "--schema", "s", "--uc-schema", "u", "--warehouse-id", ""])
    assert (ns.catalog, ns.schema, ns.uc_schema, ns.warehouse_id, ns.reflectance_scale) == ("c", "s", "u", "", 10000.0)
    flags = [p for p in PARAMS if p.startswith("--")]
    assert G.parse_args(sum(([f, "x"] for f in flags), [])).warehouse_id == "x"


def test_the_task_finds_the_series_agent_modules_beside_the_bundle():
    folder = Path(G.series_genie_dir(str(LAKEFLOW / "genie" / "genie_task.py")))
    assert (
        folder == LAKEFLOW.parent / "genie"
        and (folder / "seed_agent.py").is_file()
        and (folder / "run_questions.py").is_file()
    )


def test_the_surface_names_come_out_of_the_statements():
    s = [
        "CREATE OR REPLACE FUNCTION `c`.`s`.`raster_stats`(a STRING) RETURNS TABLE",
        "CREATE FUNCTION c.s.raster_zonal(x INT)",
    ]
    assert G.surface_names(s) == ["raster_stats", "raster_zonal"]


def test_a_table_the_pipeline_did_not_build_is_left_out_of_the_agent():
    spark = MagicMock()
    spark.catalog.tableExists.side_effect = lambda t: not t.endswith("burn_severity_summary")
    have, missing = G.present_tables(spark, ["c.s.rasters", "c.s.burn_severity_summary"])
    assert have == ["c.s.rasters"] and missing == ["c.s.burn_severity_summary"]


def test_the_agent_titles_name_the_schema_and_differ_from_the_notebooks():
    import agent_spec  # noqa: F401  (genie_task put the series folder on the path)
    import seed_agent

    live, pre = (C.space_title(v, "raster_genie_lf") for v in ("live", "precomputed"))
    assert live != pre and "raster_genie_lf" in live
    assert live not in seed_agent.TITLES.values() and live != "Texas raster (live)"


def test_the_warehouse_is_the_given_one_else_a_serverless_one():
    client = MagicMock()
    assert G.pick_warehouse(client, "abc") == "abc"
    w1 = MagicMock(enable_serverless_compute=True, state="STOPPED", name="b", id="1")
    w2 = MagicMock(enable_serverless_compute=True, state="RUNNING", name="a", id="2")
    w3 = MagicMock(enable_serverless_compute=False, state="RUNNING", name="c", id="3")
    client.warehouses.list.return_value = [w1, w3, w2]
    assert G.pick_warehouse(client) == "2"
    client.warehouses.list.return_value = [w3]
    with pytest.raises(RuntimeError, match="Fix"):
        G.pick_warehouse(client)


def test_the_task_calls_the_surface_with_the_reflectance_scale_and_warms_with_the_series_questions():
    text = (LAKEFLOW / "genie" / "genie_task.py").read_text()
    assert "genie_surface.genie_surface(" in text and "reflectance_scale=ns.reflectance_scale" in text
    assert "run_questions.PREWARM" in text and "seed_agent.find_space" in text and "apply_space(" in text
    assert "spark.conf.set" not in text and "sparkContext" not in text


def test_the_column_comments_name_the_five_pipeline_tables():
    assert sorted(C.COLUMN_COMMENTS) == ["aois", "coverage", "index_summary", "population_bg", "wells"]
