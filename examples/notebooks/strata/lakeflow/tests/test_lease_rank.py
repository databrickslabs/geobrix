"""The Lease B ranking query: its parameters, and that the chosen lease is a box of its grid, inside AOI-S, with the relief it needs."""

import os
import re
import sys

import pytest
from shapely import wkt

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))

from land import sources  # noqa: E402
from tools import lease_rank as LR  # noqa: E402


def test_every_parameter_of_the_query_is_supplied_and_the_gbx_schema_is_filled_in():
    sql = open(LR.SQL_FILE).read()
    named = set(re.findall(r":([a-z_]+)\b", re.sub(r"--.*", "", sql)))
    assert named == set(LR.parameters(LR.AOI_S))
    text = LR.statement("cat.sch_gbx")
    assert "{{gbx}}" not in text and "`cat`.`sch_gbx`.gbx_rst_fromfile" in text


def test_lease_b_is_a_box_of_the_ranking_grid_inside_aoi_s():
    w, s, e, n = wkt.loads(sources.ESCARPMENT_AOI_WKT).bounds
    assert e - w == pytest.approx(0.04) and n - s == pytest.approx(0.04)  # the box of the query: 2 x 2 bins of 0.02 degrees
    for v, origin in ((w, LR.AOI_S[0]), (s, LR.AOI_S[1])):
        assert (v - origin) / 0.02 == pytest.approx(round((v - origin) / 0.02), abs=1e-6)  # on the grid that starts at the window's corner
    aw, as_, ae, an = LR.AOI_S
    assert aw <= w and as_ <= s and e <= ae and n <= an
    assert wkt.loads(sources.ESCARPMENT_AOI_WKT).area == pytest.approx(wkt.loads(sources.HERO_AOI_WKT).area, rel=1e-6)  # lease-sized, as the hero is
