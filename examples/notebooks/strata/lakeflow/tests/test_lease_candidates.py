"""The lease selection query: its parameters, and that the chosen hero is one of its boxes."""

import os
import re
import sys

import pytest
from shapely import wkt

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))

from land import sources  # noqa: E402
from tools import lease_candidates as LC  # noqa: E402


def test_every_parameter_of_the_query_is_supplied():
    sql = open(LC.SQL_FILE).read()
    named = set(re.findall(r":([a-z_]+)\b", re.sub(r"--.*", "", sql)))
    assert named == set(LC.parameters(sources.NAIP_BBOX))


def test_the_default_window_is_the_staged_imagery():
    assert LC.NAIP_BBOX == sources.NAIP_BBOX
    p = LC.parameters(sources.NAIP_BBOX)
    assert (p["west"], p["south"], p["east"], p["north"]) == sources.NAIP_BBOX
    assert (p["naip_west"], p["naip_south"], p["naip_east"], p["naip_north"]) == sources.NAIP_BBOX


def test_the_hero_is_a_lease_sized_box_on_the_candidate_grid_inside_the_imagery():
    w, s, e, n = wkt.loads(sources.HERO_AOI_WKT).bounds
    assert e - w == pytest.approx(n - s) and round(e - w, 3) in (0.03, 0.04, 0.05)  # one of the box sizes of the query
    for v in (w, s):
        assert v / 0.005 == pytest.approx(round(v / 0.005), abs=1e-6)  # on the 0.005 grid
    nw, ns, ne, nn = sources.NAIP_BBOX
    assert nw <= w and ns <= s and e <= ne and n <= nn
