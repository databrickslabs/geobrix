"""HPMS truck AADT beside a point: the query, the busiest section, border points and a failing service."""

import json
from urllib.parse import parse_qs, urlparse

from chicago import _http, aadt


def _answer(rows):
    return json.dumps({"features": [{"attributes": r} for r in rows]}).encode()


def test_candidate_states_ask_both_states_near_a_border():
    assert aadt.candidate_states(41.5, -88.5) == ["IL"]
    assert set(aadt.candidate_states(41.65, -87.2)) >= {"IL", "IN"}
    assert aadt.candidate_states(10.0, 10.0) == []


def test_query_url_is_a_point_with_a_distance_in_metres():
    url = aadt.query_url("IL", 41.6, -87.9, radius_m=400, year=2024)
    p = urlparse(url)
    q = {k: v[0] for k, v in parse_qs(p.query).items()}
    assert p.path == "/server/rest/services/Hosted/HPMS_FULL_IL_2024/FeatureServer/0/query"
    assert q["geometry"] == "-87.9,41.6" and q["distance"] == "400" and q["units"] == "esriSRUnit_Meter"
    assert q["returnGeometry"] == "false" and "aadt_combination" in q["outFields"]


def test_busiest_takes_the_largest_combination_count_and_ignores_sections_without_one():
    feats = [
        {"attributes": {"aadt_combination": 250, "aadt": 18000, "f_system": 3, "route_id": "a"}},
        {"attributes": {"aadt_combination": None, "aadt": 99999, "f_system": 7, "route_id": "b"}},
        {"attributes": {"aadt_combination": 9100, "aadt": 61000, "f_system": 1, "route_id": "c"}},
    ]
    assert aadt.busiest(feats)["route_id"] == "c" and aadt.busiest(feats)["aadt_combination"] == 9100
    assert aadt.busiest([]) is None and aadt.busiest(None) is None


def test_combination_near_takes_the_best_of_the_states_and_skips_a_failing_one():
    def _get(url, **kw):
        if "HPMS_FULL_IL_" in url:
            raise _http.NetworkError("down")
        return _answer([dict(aadt_combination=4000, aadt=30000, f_system=1, route_id="in-1")])

    hit = aadt.combination_near(41.65, -87.2, _get=_get)  # IL and IN both can hold it
    assert hit["state"] == "IN" and hit["aadt_combination"] == 4000


def test_for_points_returns_one_entry_per_key_and_none_when_nothing_is_near():
    calls = []

    def _get(url, **kw):
        calls.append(url)
        return _answer([])

    out = aadt.for_points([("a", 40.0, -88.8), ("b", 39.0, -86.0)], _get=_get)
    assert out == {"a": None, "b": None} and calls
