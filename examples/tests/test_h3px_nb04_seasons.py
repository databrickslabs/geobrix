"""Host-level test of the season-to-CDL-column rule of the h3-pixels-crop-yield series (the rotation proxy).

`config_nb` holds `CSB_LAST_SEASON` and `proxy_season`; NB04's `cdl_year` and `cdl_case` build on them.
"""

import json
from pathlib import Path

import pytest

NOTEBOOKS = Path(__file__).resolve().parents[1] / "notebooks" / "h3-pixels-crop-yield"
NB04 = NOTEBOOKS / "04_field_polys.ipynb"
CONFIG_NB = NOTEBOOKS / "config_nb.ipynb"


def _cell(path, marker):
    nb = json.loads(path.read_text())
    return next("".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code" and marker in "".join(c["source"]))


def config():
    ns = {}
    exec(_cell(CONFIG_NB, "def proxy_season"), ns)  # noqa: S102 - the notebook's own definitions
    return ns


def helpers(seasons):
    ns = {"SEASONS": seasons, **config()}
    exec(_cell(NB04, "def cdl_year"), ns)  # noqa: S102 - the notebook's own definitions
    return ns


def test_a_season_csb_holds_reads_its_own_cdl_column():
    ns = helpers([2018, 2023, 2025])
    assert [ns["cdl_year"](s) for s in (2018, 2023, 2025)] == [2018, 2023, 2025]


@pytest.mark.parametrize("season, proxy", [(2026, 2024), (2027, 2025), (2028, 2024), (2029, 2025), (2030, 2024)])
def test_a_season_after_csb_takes_the_latest_csb_season_of_its_parity(season, proxy):
    assert config()["proxy_season"](season) == proxy
    assert (season - proxy) % 2 == 0 and proxy <= 2025 < proxy + 2


def test_a_season_after_csb_reads_the_cdl_column_of_its_proxy_season():
    ns = helpers([2026])
    assert [ns["cdl_year"](s) for s in (2026, 2027, 2028)] == [2024, 2025, 2024]


def test_no_season_before_the_csb_crop_codes():
    with pytest.raises(AssertionError):
        helpers([2023])["cdl_year"](2017)


def test_the_case_expression_maps_each_requested_season():
    sql = helpers([2023])["cdl_case"]([2025, 2026, 2027])
    assert sql == ("CASE s.season WHEN 2025 THEN CAST(c.CDL2025 AS INT) WHEN 2026 THEN CAST(c.CDL2024 AS INT) "
                   "WHEN 2027 THEN CAST(c.CDL2025 AS INT) END")


def test_the_proxy_is_announced_for_each_season_after_csb(capsys):
    helpers([2023, 2025])
    assert capsys.readouterr().out == ""
    helpers([2025, 2026, 2027])
    lines = capsys.readouterr().out.strip().splitlines()
    assert len(lines) == 2
    assert "season 2026 takes the polys that were corn in 2024" in lines[0] and "parity" in lines[0]
    assert "season 2027 takes the polys that were corn in 2025" in lines[1]
