"""The scale tier's aoi step: the footprint counties from Census TIGERweb, with their bounds and the AOI-S flag.

The table is written with the product `st_geomfromtext`, so it is checked by the dev run.
"""

import json
from types import SimpleNamespace as N

import pytest
from land import scale_task as T
from land import scale_aoi as V


def _get(features):
    def get(url, params, timeout, headers):
        assert "STATE='48'" in params["where"] and "STATE='35'" in params["where"] and params["outSR"] == "4326"
        return N(raise_for_status=lambda: None, json=lambda: {"features": features})

    return get


def _county(name, state, x0):
    ring = [[x0, 31.0], [x0 + 1, 31.0], [x0 + 1, 32.0], [x0, 32.0], [x0, 31.0]]
    return {"properties": {"BASENAME": name, "STATE": state}, "geometry": {"type": "Polygon", "coordinates": [ring]}}


def test_the_footprint_is_seven_counties_and_aoi_s_is_loving_and_ward():
    assert len(V.FOOTPRINT) == 7 and set(V.AOI_S) == {"Loving", "Ward"}
    assert {st for _, _, st in V.FOOTPRINT} == {"TX", "NM"}


def test_the_counties_come_back_in_footprint_order_with_bounds_and_the_aoi_s_flag():
    feats = [_county(n, f, -105 + k) for k, (n, f, _) in enumerate(reversed(V.FOOTPRINT))]
    got = V.fetch_counties(get=_get(feats))
    assert [(n, st) for n, st, _ in got] == [(n, st) for n, _, st in V.FOOTPRINT]
    rows = V.county_rows(got)
    by = {r[0]: r for r in rows}
    assert by["Loving"][3] is True and by["Lea"][3] is False and by["Lea"][1] == "NM" and by["Ward"][2] == "county"
    x0, y0, x1, y1 = by["Loving"][4:8]
    assert (y0, y1) == (31.0, 32.0) and x1 - x0 == 1 and by["Loving"][8].startswith("POLYGON")
    assert json.loads(got[0][2])["type"] == "Polygon"


def test_a_county_tigerweb_does_not_return_is_an_error_with_a_fix():
    feats = [_county(n, f, 0) for n, f, _ in V.FOOTPRINT[:-1]]
    with pytest.raises(RuntimeError, match="Fix"):
        V.fetch_counties(get=_get(feats))


def test_aoi_is_a_step_hero_writes_nothing_and_the_load_step_is_gone(capsys):
    assert "aoi" in T.STEPS and "load" not in T.STEPS  # the retired load wrote the side tables the pipeline's silver replaced
    assert T.main(["--step", "aoi", "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out
    assert not any(hasattr(V, f) for f in ("step_load", "load_wells", "load_arcgis", "load_overture"))
