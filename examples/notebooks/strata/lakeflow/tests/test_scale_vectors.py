"""The scale tier's load step: the footprint counties, the column a source names in more than one way, and the step's refusals.

The tables themselves are written with the product `st_*` functions and the GeoBrix readers, so they are checked by the dev run.
"""

import json
from types import SimpleNamespace as N

import pytest
from land import scale_task as T
from land import scale_vectors as V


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


def test_a_column_is_picked_without_case_from_the_names_a_source_may_use():
    assert V.pick(["objectid", "cse_nr", "RCRD_ACRS"], "lease_no") == "cse_nr"
    assert V.pick(["OBJECTID"], "operator") is None
    assert V.pick(["Operator", "OPERATOR"], "operator") == "OPERATOR"


def test_bounds_takes_point_line_or_both():
    with pytest.raises(ValueError, match="Fix"):
        V.with_bounds(None, "polygon")
    assert set(V.BOUNDS.values()) <= {"point", "line", "both"} and set(V.BOUNDS) == set(V.OVERTURE_TABLES)


def test_every_vector_file_the_parts_land_is_loaded():
    landed = {spec[0] for part in T.ARCGIS_PARTS.values() for spec in part}
    loaded = {name for files in V.ARCGIS_TABLES.values() for name, _ in files} | set(V.TX_WELL_FILES) | {"wells_nm_ocd"}
    assert landed == loaded
    assert {t for _, t in T.OVERTURE_TYPES} == set(V.OVERTURE_TABLES.values())


def test_the_load_step_refuses_an_unknown_layer(monkeypatch):
    import databricks.labs.gbx as gbx

    monkeypatch.setattr(gbx, "register", lambda spark: None)
    with pytest.raises(SystemExit, match="Fix"):
        V.step_load(None, {"catalog": "c", "schema": "s", "volume": "v"}, ["scale_nope"])


def test_load_is_a_step_and_hero_loads_nothing(capsys):
    assert "load" in T.STEPS
    assert T.main(["--step", "load", "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out


def test_a_feature_service_spud_date_in_epoch_milliseconds_becomes_the_text_prep_reads(spark):
    df = spark.createDataFrame([("{A-1}", 1262304000000), ("{B-2}", None)], "GlobalID string, SPUD_DATE long")
    got = V._nm_columns(df).select("GlobalID", "ogrid_name", "spud_date").collect()
    assert got[0]["spud_date"] == "2010-01-01" and got[1]["spud_date"] is None and got[0]["ogrid_name"] is None
    text = spark.createDataFrame([("2011-05-06T00:00:00",)], "spud_date string")
    assert V._nm_columns(text).collect()[0]["spud_date"] == "2011-05-06T00:00:00"
