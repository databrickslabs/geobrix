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


def _wh(id, name, creator, state="RUNNING"):
    from types import SimpleNamespace

    return SimpleNamespace(id=id, name=name, creator_name=creator, state=state)


def _client(me, warehouses):
    from types import SimpleNamespace

    client = MagicMock()
    client.current_user.me.return_value = SimpleNamespace(user_name=me)
    client.warehouses.list.return_value = warehouses
    client.warehouses.get.side_effect = lambda i: next(w for w in warehouses if w.id == i)
    return client


def test_the_given_warehouse_is_used_and_named():
    client = _client("me@x.com", [_wh("9", "Given", "other@x.com")])
    assert G.pick_warehouse(client, "9") == ("9", "Given")


def test_only_your_own_warehouse_is_taken_a_running_one_first():
    mine_stopped, mine_running = _wh("1", "b", "me@x.com", "STOPPED"), _wh("2", "z", "me@x.com", "RUNNING")
    other = _wh("3", "a", "other@x.com", "RUNNING")
    assert G.pick_warehouse(_client("me@x.com", [other, mine_stopped, mine_running])) == ("2", "z")
    assert G.pick_warehouse(_client("me@x.com", [other, mine_stopped])) == ("1", "b")


def test_another_teams_warehouse_is_never_taken():
    client = _client("me@x.com", [_wh("3", "a", "other@x.com"), _wh("4", "b", "third@x.com")])
    with pytest.raises(RuntimeError, match="Fix: set warehouse_id to your SQL warehouse"):
        G.pick_warehouse(client)


def test_the_task_prints_the_warehouse_name_not_its_id():
    text = (LAKEFLOW / "genie" / "genie_task.py").read_text()
    assert 'print(f"... SQL warehouse: {warehouse_name}")' in text and "id ends {warehouse_id" not in text


def test_the_summary_is_built_from_the_function_when_it_is_missing(monkeypatch):
    spark = MagicMock()
    spark.catalog.tableExists.return_value = False
    spark.table.return_value.where.return_value.select.return_value.first.return_value = {"crs": "EPSG:32614"}
    spark.table.return_value.count.return_value = 5
    spark.sql.return_value.first.return_value = {
        "wkt": "POLYGON((-101 35, -100.99 35, -100.99 35.01, -101 35.01, -101 35))"
    }
    assert G.ensure_burn_summary(spark, "c", "s", "u") == 5
    sqls = [c.args[0] for c in spark.sql.call_args_list]
    assert sqls[0].startswith("CREATE OR REPLACE FUNCTION c.s.burn_severity(")
    assert any(
        q.startswith("CREATE OR REPLACE TABLE c.s.burn_severity_summary AS") and "'mean' AS overlap_rule" in q
        for q in sqls
    )
    assert any(q.startswith("COMMENT ON TABLE c.s.burn_severity_summary") for q in sqls)
    assert sum(q.startswith("ALTER TABLE c.s.burn_severity_summary ALTER COLUMN") for q in sqls) == 7


def test_a_summary_that_has_rows_is_kept(monkeypatch):
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    spark.table.return_value.count.return_value = 3
    assert G.ensure_burn_summary(spark, "c", "s", "u") == 0
    spark.sql.assert_not_called()


def test_the_agents_are_seeded_only_with_tables_that_exist_and_the_warm_up_fails_only_when_all_fail():
    text = (LAKEFLOW / "genie" / "genie_task.py").read_text()
    assert "does not exist." in text and "run the land task and the pipeline first" in text and "left out" not in text
    assert "if failed == n_warm:" in text and "warm-up questions failed; the live agent is seeded" in text


def test_the_task_calls_the_surface_with_the_reflectance_scale_and_warms_with_the_series_questions():
    text = (LAKEFLOW / "genie" / "genie_task.py").read_text()
    assert "genie_surface.genie_surface(" in text and "reflectance_scale=ns.reflectance_scale" in text
    assert "run_questions.PREWARM" in text and "seed_agent.find_space" in text and "apply_space(" in text
    assert "spark.conf.set" not in text and "sparkContext" not in text


def test_the_column_comments_name_the_five_pipeline_tables():
    assert sorted(C.COLUMN_COMMENTS) == ["aois", "coverage", "index_summary", "population_bg", "wells"]
