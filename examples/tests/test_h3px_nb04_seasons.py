"""Host-level test of the season-to-CDL-column rule in the h3-pixels-crop-yield NB04 (the 2026 rotation proxy)."""

import json
from pathlib import Path

import pytest

NB04 = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield" / "04_field_polys.ipynb"


def helpers(seasons):
    nb = json.loads(NB04.read_text())
    cell = next("".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code" and "def cdl_year" in "".join(c["source"]))
    ns = {"SEASONS": seasons}
    exec(cell, ns)  # noqa: S102 - the notebook's own definitions
    return ns


def test_a_season_csb_holds_reads_its_own_cdl_column():
    ns = helpers([2018, 2023, 2025])
    assert [ns["cdl_year"](s) for s in (2018, 2023, 2025)] == [2018, 2023, 2025]


def test_a_season_after_csb_reads_the_2024_column():
    ns = helpers([2026])
    assert ns["cdl_year"](2026) == 2024 and ns["cdl_year"](2027) == 2024


def test_no_season_before_the_csb_crop_codes():
    with pytest.raises(AssertionError):
        helpers([2023])["cdl_year"](2017)


def test_the_case_expression_maps_each_requested_season():
    sql = helpers([2023])["cdl_case"]([2025, 2026])
    assert sql == "CASE s.season WHEN 2025 THEN CAST(c.CDL2025 AS INT) WHEN 2026 THEN CAST(c.CDL2024 AS INT) END"


def test_the_proxy_is_announced_only_for_seasons_after_csb(capsys):
    helpers([2023, 2025])
    assert capsys.readouterr().out == ""
    helpers([2025, 2026])
    out = capsys.readouterr().out
    assert "[2026]" in out and "corn in 2024" in out
