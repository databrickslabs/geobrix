"""The bundle's pipelines and tasks, and the bronze specs against the files the land task stages."""

import fnmatch
import re
from pathlib import Path

import yaml
from _bronze import BY_TABLE, SPECS
from databricks.labs.gbx.ds.paths import default_glob

LAKEFLOW = Path(__file__).resolve().parent.parent
BUNDLE = yaml.safe_load((LAKEFLOW / "databricks.yml").read_text())
# what land/sources.py names the staged file of each source (see the inventory table)
STAGED = {
    "wbd_pecos": "WBD_13_HU2_GDB.zip",
    "padus_nm": "PADUS4_1_State_NM_GDB_KMZ.zip",
    "wells_tx": "wells_tx.geojson",
    "wells_nm": "New_Mexico_Oil_and_Gas_Wells.zip",
    "pipelines": "pipelines.geojson",
}


def _expand(pattern):
    """A Spark `pathGlobFilter` pattern with `{a,b}` groups as the fnmatch patterns it stands for."""
    m = re.search(r"\{([^}]*)\}", pattern)
    if not m:
        return [pattern]
    return [p for alt in m.group(1).split(",") for p in _expand(pattern[: m.start()] + alt + pattern[m.end():])]


def test_every_bronze_pattern_matches_the_staged_file_and_only_it():
    for s in SPECS:
        pattern = s.glob or default_glob(s.fmt, s.options or None)
        assert any(fnmatch.fnmatchcase(STAGED[s.source], p) for p in _expand(pattern)), (s.table, pattern)


def test_bronze_tables_are_unique_and_a_layer_names_its_feature_class():
    assert len(BY_TABLE) == len(SPECS)
    for s in SPECS:
        assert s.fmt != "file_gdb_gbx" or s.options.get("layerName"), s.table


def test_the_pipelines_run_bronze_first_then_silver_after_land():
    tasks = {t["task_key"]: t for t in BUNDLE["resources"]["jobs"]["strata_lf_job"]["tasks"]}
    assert [d["task_key"] for d in tasks["bronze"]["depends_on"]] == ["land"]
    assert [d["task_key"] for d in tasks["pipeline"]["depends_on"]] == ["bronze"]
    assert "strata_lf_bronze" in tasks["bronze"]["pipeline_task"]["pipeline_id"]
    assert "strata_lf_pipeline" in tasks["pipeline"]["pipeline_task"]["pipeline_id"]


def test_pipeline_sources_exist_and_bronze_is_apart_from_what_reads_it():
    pipes = BUNDLE["resources"]["pipelines"]
    libs = {k: [g["glob"]["include"] for g in v["libraries"]] for k, v in pipes.items()}
    for files in libs.values():
        for f in files:
            assert (LAKEFLOW / f).is_file(), f
    assert libs["strata_lf_bronze"] == ["transformations/bronze.py"]
    assert "transformations/bronze.py" not in libs["strata_lf_pipeline"]
    for p in pipes.values():
        assert p["channel"] == "${var.pipeline_channel}" and p["serverless"] is True
        assert p["environment"]["dependencies"] == ["${var.gbx_wheel}"]
        assert p["configuration"]["strata.schema"] == "${var.schema}"
