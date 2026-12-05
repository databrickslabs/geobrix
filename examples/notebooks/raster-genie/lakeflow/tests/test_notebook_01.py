"""Notebook 01 and config_nb: the comment helper quotes, a rebuilt master cascades, nothing personal ships."""

import json
import re
from pathlib import Path

NB_DIR = Path(__file__).resolve().parents[2]


def _cells(name):
    nb = json.loads((NB_DIR / name).read_text())
    return ["".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code"]


def _nb01(containing):
    return next(c for c in _cells("01_smokehouse_creek.ipynb") if containing in c)


class _Spark:
    def __init__(self):
        self.sql_log = []

    def sql(self, text):
        self.sql_log.append(text)


def test_comment_table_escapes_single_quotes_and_backslashes():
    ns = {"spark": _Spark()}
    exec(
        _nb01("def comment_table"), {"step": None, **ns}, ns
    )  # defines comment_table in ns
    ns["comment_table"]("t", "Aoi's \\ shape", {"c": "it's the area's name"})
    comment, column = ns["spark"].sql_log
    assert comment == "COMMENT ON TABLE t IS 'Aoi\\'s \\\\ shape'"
    assert column == "ALTER TABLE t ALTER COLUMN c COMMENT 'it\\'s the area\\'s name'"


def test_a_rebuilt_master_rebuilds_what_is_derived_from_it():
    stack = _nb01('step("Stacking the master COGs"')
    assert "rebuilt.append(asset_id)" in stack
    assert "rasters_stale = bool(rebuilt)" in stack
    assert "DROP TABLE IF EXISTS burn_severity_summary" in stack
    assert (
        "are rebuilt from the new files" in stack
    )  # the cascade is printed, with its reason
    land = _nb01('step("Landing the COGs as a FILE table"')
    assert re.search(
        r"if FORCE_REBUILD or rasters_stale or not spark.catalog.tableExists\(RASTERS\):",
        land,
    )
    assert (
        "gbx.stack_version" in land
    )  # the table records the version it was written under


def test_config_ships_no_space_ids_and_no_host():
    cfg = "\n".join(_cells("config_nb.ipynb"))
    assert re.search(r'^GENIE_SPACE_ID = ""$', cfg, re.M)
    assert re.search(r'^GENIE_SPACE_ID_PRECOMPUTED = ""$', cfg, re.M)
    from _workspace_literals import findings

    raw = (NB_DIR / "config_nb.ipynb").read_text() + (
        NB_DIR / "01_smokehouse_creek.ipynb"
    ).read_text()
    assert not findings(raw), findings(raw)[:5]


def test_the_agent_cell_prints_titles_and_strips_links():
    cell = _nb01('step("Asking the Genie Agent"')
    assert "space_title" in cell and "plain(" in cell
    assert "how many people live inside the fire perimeter" in cell
    cells = json.loads((NB_DIR / "01_smokehouse_creek.ipynb").read_text())["cells"]
    md = next(
        "".join(c["source"])
        for c in cells
        if c["cell_type"] == "markdown"
        and "".join(c["source"]).startswith("## 9. Ask the Genie Agents")
    )
    assert md.startswith("## 9. Ask the Genie Agents")  # two agents, plural
    assert "answers well under a minute" in md
    assert "under half a minute" not in md and "as long as the query above" not in md
    assert "space_id})" not in cell  # the title is printed, never the id


def test_the_stack_version_check_is_the_tested_helper():
    stack = _nb01('step("Stacking the master COGs"')
    assert "table_stack_version(spark, RASTERS)" in stack
    assert "def table_stack_version" not in stack  # one copy, in lakeflow/land/scenes.py
    assert "table_stack_version" in _nb01("from land.scenes import")


def test_no_genie_space_id_in_any_output():
    nb = json.loads((NB_DIR / "01_smokehouse_creek.ipynb").read_text())
    # a Genie space id is 32 hex digits starting 01f (file checksums are 32 hex digits too, and are not ids)
    ids = re.compile(r"\b01f[0-9a-f]{29}\b")
    for i, cell in enumerate(nb["cells"], 1):
        for out in cell.get("outputs", []):
            assert not ids.search(json.dumps(out)), f"cell {i} output holds a Genie space id"


def _nb01_markdown():
    nb = json.loads((NB_DIR / "01_smokehouse_creek.ipynb").read_text())
    return ["".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "markdown"]


def test_the_burn_mosaic_takes_the_mean_in_overlaps_through_a_lateral_view():
    burn = _nb01("BURN_SEVERITY = ")
    mosaic = burn[burn.index('BURN_SEVERITY = """') : burn.index("BURN_CTES = ")]
    assert "gbx_rst_merge(collect_list(__TILE__))" in mosaic  # the union grid
    assert "gbx_rst_align_to(x, g.u)" in mosaic
    assert "LATERAL VIEW explode(g.ts) e AS x" in mosaic
    assert "gbx_rst_combineavg(collect_list(a))" in mosaic
    # UC and SQL rule: no gbx_ function is called on a lambda variable inside transform(...)
    assert not re.search(r"\btransform\([^;]*gbx_", burn)
    # the severity classes come from the mean, so the classify step reads the mean tile
    assert "gbx_rst_mapalgebra(array(m)" in mosaic


def test_the_last_wins_rule_is_kept_only_for_the_comparison():
    burn = _nb01("BURN_SEVERITY = ")
    last = burn[burn.index('BURN_LAST = """') : burn.index("_BURN_AREA = ")]
    assert "severity_last" in last and "gbx_rst_merge(collect_list(" in last
    assert "BURN_LAST" not in burn[: burn.index('BURN_LAST = """')]
    # the saved table and the map read the mean result, never the last-wins CTE
    assert 'BURN_CTES = BURN_HEAD + BURN_SEVERITY.replace("__TILE__", "tile")' in burn
    assert "BURN_LAST" not in burn[burn.index("burn_params = dict(") :]
    assert "finalize_delta(\n        spark.sql(BURN_CTES.format(" in burn
    assert "BURN_CTES" in _nb01(
        "severity_row = spark.sql("
    ) and "BURN_LAST" not in _nb01("severity_row = spark.sql(")


def test_a_cell_prints_both_rules_and_their_difference():
    cell = _nb01("last_wins = spark.sql(")
    assert "BURN_LAST" in cell and "BURN_AREA_LAST" in cell
    assert "difference_acres" in cell and "difference_pct" in cell
    assert "acres_mean" in cell and "acres_last_wins" in cell
    assert "print(" in cell and "rule_compare.display()" in cell
    assert not re.search(r"\d,\d{3} acres", cell)  # the numbers come from the run
    assert 'progress.step("Overlap rule comparison", expected=' in cell


def test_the_comparison_reads_the_cogs_once():
    cell = _nb01("last_wins = spark.sql(")
    # the lazy last-wins query is collected once; the comparison frame is built from collected rows
    assert cell.count("spark.sql(") == 1
    assert cell.count("last_wins.select(") == 1 and ".collect()" in cell
    assert "spark.createDataFrame(" in cell
    assert "last_wins.display()" not in cell and "last_wins.count()" not in cell


def test_the_saved_table_names_its_overlap_rule_and_a_stale_one_is_refused():
    burn = _nb01("BURN_SEVERITY = ")
    assert "'__RULE__' AS overlap_rule" in burn
    assert '.replace("__RULE__", "mean")' in burn
    assert '.replace("__RULE__", "last_tile_wins")' in burn
    assert '"overlap_rule":' in burn  # the column carries a comment
    cell = _nb01("last_wins = spark.sql(")
    assert (
        "overlap_rule <> 'mean'" in cell
        and "Fix: drop burn_severity_summary or set FORCE_REBUILD=True" in cell
    )
    # a table written before the column existed has another schema, so finalize_delta rewrites it
    assert "schema changed" in "\n".join(_cells("config_nb.ipynb"))


def test_the_mean_refuses_more_than_six_tiles_before_reading_any_cog():
    burn = _nb01("BURN_SEVERITY = ")
    assert "MAX_OVERLAP_TILES = 6" in burn
    guard = burn[burn.index("n_dnbr_tiles = spark.sql(") :]
    assert "SELECT count(*) FROM pairs" in guard[:200]  # the pairs CTE reads no COG
    assert (
        "n_dnbr_tiles > MAX_OVERLAP_TILES" in guard
        and "Fix: combine at most six tiles" in guard
    )
    assert guard.index("raise RuntimeError") < guard.index("finalize_delta(")


def test_the_closing_cell_lists_the_mosaic_functions():
    nb = json.loads((NB_DIR / "01_smokehouse_creek.ipynb").read_text())
    text = "\n".join(
        "".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "markdown"
    )
    assert (
        "`gbx_rst_align_to`, `gbx_rst_combineavg`"
        in text.split("GeoBrix: `StacClient`")[1]
    )


def test_the_notebook_and_readme_no_longer_say_the_overlap_effect_is_unmeasured():
    text = "\n".join(
        _nb01_markdown()
        + _cells("01_smokehouse_creek.ipynb")
        + [(NB_DIR / "README.md").read_text()]
    )
    assert "not been measured" not in text
    assert "Averaging overlapping tiles is planned" not in text
    narrative = "\n".join(_nb01_markdown())
    assert "takes the mean of the tiles' offset dNBR" in narrative
    assert "prints how far the totals move" in narrative
    readme = (NB_DIR / "README.md").read_text()
    assert "takes the mean of their dNBR" in readme and "last-tile-wins" in readme
    assert not re.search(r"\b(phase|ruling|wave|FLAG|GAP|TODO)\b", narrative)
