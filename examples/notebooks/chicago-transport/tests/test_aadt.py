"""HPMS truck AADT beside a point: the query, the busiest section, border points and a failing service."""

import json
from urllib.parse import parse_qs, urlparse

import pytest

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


def test_combination_near_takes_the_best_of_the_states():
    def _get(url, **kw):
        if "HPMS_FULL_IL_" in url:
            return _answer([dict(aadt_combination=900, aadt=9000, f_system=3, route_id="il-1")])
        return _answer([dict(aadt_combination=4000, aadt=30000, f_system=1, route_id="in-1")])

    hit = aadt.combination_near(41.65, -87.2, _get=_get)  # IL and IN both can hold it
    assert hit["state"] == "IN" and hit["aadt_combination"] == 4000


def test_a_transient_failure_is_retried_with_a_growing_wait_and_then_succeeds():
    calls, waits = [], []

    def _get(url, **kw):
        calls.append(url)
        if len(calls) < 3:
            raise _http.HttpError(503, "Service Unavailable", "", url)
        return _answer([dict(aadt_combination=700, aadt=8000, f_system=2, route_id="r")])

    hit = aadt.combination_near(41.5, -88.5, _get=_get, _sleep=waits.append)  # IL only
    assert hit["aadt_combination"] == 700 and len(calls) == 3 and waits == [1.0, 2.0]


def test_a_service_that_keeps_failing_raises_with_the_step_to_take():
    def _get(url, **kw):
        raise _http.NetworkError("timed out")

    with pytest.raises(_http.NetworkError, match="Fix:"):
        aadt.combination_near(41.5, -88.5, _get=_get, _sleep=lambda s: None)

    def _get5(url, **kw):
        raise _http.HttpError(502, "Bad Gateway", "", url)

    with pytest.raises(_http.HttpError, match="Fix:"):
        aadt.combination_near(41.5, -88.5, _get=_get5, _sleep=lambda s: None)


def test_a_client_error_is_final_and_not_retried():
    calls = []

    def _get(url, **kw):
        calls.append(1)
        raise _http.HttpError(404, "Not Found", "", url)

    with pytest.raises(_http.HttpError, match="Fix:"):
        aadt.combination_near(41.5, -88.5, _get=_get, _sleep=lambda s: None)
    assert len(calls) == 1


def test_an_arcgis_error_answer_raises_and_an_unreadable_answer_is_no_section():
    err = json.dumps({"error": {"code": 400, "message": "Invalid or missing input parameters."}}).encode()
    with pytest.raises(_http.HttpError, match="Fix:"):
        aadt.combination_near(41.5, -88.5, _get=lambda url, **kw: err, _sleep=lambda s: None)
    assert (
        aadt.combination_near(41.5, -88.5, _get=lambda url, **kw: b"<html>no road</html>", _sleep=lambda s: None)
        is None
    )


def test_an_arcgis_error_body_with_a_5xx_code_in_an_http_200_is_retried_then_raises():
    err = json.dumps({"error": {"code": 500, "message": "Error performing query operation"}}).encode()
    ok = json.dumps({"features": [{"attributes": {"aadt_combination": 900.0}}]}).encode()
    answers, waits = [err, ok], []

    def _get(url, **kw):
        return answers.pop(0) if len(answers) > 1 or answers[0] is ok else err

    hit = aadt.combination_near(41.5, -88.5, _get=_get, _sleep=waits.append)
    assert hit["aadt_combination"] == 900.0 and waits == [1.0]
    calls = []

    def _always(url, **kw):
        calls.append(1)
        return err

    with pytest.raises(_http.HttpError, match="Fix:") as e:
        aadt.combination_near(41.5, -88.5, _get=_always, _sleep=lambda s: None)
    assert e.value.code == 500 and len(calls) == aadt.ATTEMPTS


def test_an_arcgis_error_body_with_a_4xx_code_is_not_retried():
    err = json.dumps({"error": {"code": 400, "message": "Invalid"}}).encode()
    calls = []

    def _get(url, **kw):
        calls.append(1)
        return err

    with pytest.raises(_http.HttpError):
        aadt.combination_near(41.5, -88.5, _get=_get, _sleep=lambda s: None)
    assert len(calls) == 1


def test_for_points_raises_when_the_service_is_down_for_every_point():
    def _get(url, **kw):
        raise _http.NetworkError("down")

    with pytest.raises(_http.NetworkError, match="Fix:"):
        aadt.for_points([("a", 41.5, -88.5), ("b", 41.6, -88.4)], _get=_get, _sleep=lambda s: None)


def test_for_points_returns_one_entry_per_key_and_none_when_nothing_is_near():
    calls = []

    def _get(url, **kw):
        calls.append(url)
        return _answer([])

    out = aadt.for_points([("a", 40.0, -88.8), ("b", 39.0, -86.0)], _get=_get, _sleep=lambda s: None)
    assert out == {"a": None, "b": None} and calls
