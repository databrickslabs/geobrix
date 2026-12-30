"""AFDC: the one `limit=all` call, the cached file, the fallback message and the station parser (hand-written payload)."""

import json
from urllib.parse import parse_qs, urlparse

import pytest

from chicago import _http, afdc

PAYLOAD = {
    "total_results": 2,
    "fuel_stations": [
        {
            "id": 1001,
            "station_name": "Test DC Hub",
            "latitude": 41.9,
            "longitude": -87.7,
            "street_address": "1 Main St",
            "city": "Chicago",
            "state": "IL",
            "zip": "60601",
            "status_code": "E",
            "access_code": "public",
            "facility_type": "TRUCK_STOP",
            "owner_type_code": "P",
            "ev_network": "Test Net",
            "maximum_vehicle_class": "HD",
            "date_last_confirmed": "2026-09-14",
            "open_date": "2024-01-15",
            "ev_dc_fast_num": 4,
            "ev_level2_evse_num": 2,
            "ev_connector_types": ["J1772COMBO", "J1772"],
            "funding_sources": ["NEVI"],
            "ev_charging_units": [
                {
                    "charging_level": "dc_fast",
                    "port_count": 4,
                    "connectors": {
                        "J1772COMBO": {"power_kw": 150, "port_count": 4},
                        "TESLA": {"power_kw": None, "port_count": 0},
                    },
                },
                {"charging_level": "2", "port_count": 2, "connectors": {"J1772": {"power_kw": 7.2, "port_count": 2}}},
            ],
        },
        {
            "id": 1002,
            "station_name": "Test L2",
            "latitude": 41.1,
            "longitude": -87.1,
            "state": "IN",
            "funding_sources": None,
        },
    ],
}


def test_one_call_with_limit_all_and_the_key():
    url = afdc.request_url(["il", "IN"], "DEMO_KEY")
    p = urlparse(url)
    assert f"{p.scheme}://{p.netloc}{p.path}" == afdc.AFDC_URL
    q = {k: v[0] for k, v in parse_qs(p.query).items()}
    assert q == {
        "api_key": "DEMO_KEY",
        "fuel_type": "ELEC",
        "state": "IL,IN",
        "status": "all",
        "access": "all",
        "limit": "all",
    }


def test_fetch_makes_one_call_and_writes_the_file_once(tmp_path):
    out = tmp_path / "afdc" / "stations.json"
    calls = []

    def _get(url, **kw):
        calls.append(url)
        return json.dumps(PAYLOAD).encode()

    got = afdc.fetch_stations(["IL", "IN"], str(out), _get=_get)
    assert len(calls) == 1 and "limit=all" in calls[0] and "api_key=DEMO_KEY" in calls[0]
    assert got["total_results"] == 2 and json.loads(out.read_text())["total_results"] == 2
    assert not (tmp_path / "afdc" / "stations.json.part").exists()


def test_a_cached_file_that_parses_is_reused(tmp_path):
    out = tmp_path / "stations.json"
    out.write_text(json.dumps(PAYLOAD))

    def never(url, **kw):
        raise AssertionError("must not call the API when the file is there")

    assert afdc.fetch_stations(["IL"], str(out), _get=never)["total_results"] == 2


def test_a_corrupt_cache_is_fetched_again(tmp_path):
    out = tmp_path / "stations.json"
    out.write_text("{not json")
    calls = []
    afdc.fetch_stations(["IL"], str(out), _get=lambda url, **kw: calls.append(url) or json.dumps(PAYLOAD).encode())
    assert len(calls) == 1 and json.loads(out.read_text())["total_results"] == 2


def test_a_refused_call_points_to_the_download_form(tmp_path):
    def limited(url, **kw):
        raise _http.HttpError(429, "Too Many Requests")

    with pytest.raises(RuntimeError) as e:
        afdc.fetch_stations(["IL"], str(tmp_path / "s.json"), _get=limited)
    assert "afdc.energy.gov/data_download" in str(e.value) and "429" in str(e.value)
    assert not (tmp_path / "s.json").exists()


def test_parse_stations():
    rows = {r["id"]: r for r in afdc.parse_stations(PAYLOAD)}
    a = rows[1001]
    assert (a["name"], a["lat"], a["lon"], a["state"]) == ("Test DC Hub", 41.9, -87.7, "IL")
    assert a["ports_by_level"] == {"dc_fast": 4, "2": 2} and a["ports_total"] == 6
    assert a["max_kw"] == 150.0 and a["nevi"] is True and a["maximum_vehicle_class"] == "HD"
    assert a["ports_dc"] == 4 and a["ports_l2"] == 2 and a["connector_types"] == ["J1772COMBO", "J1772"]
    b = rows[1002]
    assert b["ports_total"] is None and b["max_kw"] is None and b["nevi"] is False and b["funding_sources"] == []


def test_a_timeout_makes_exactly_one_call_and_names_the_fallback(tmp_path, monkeypatch):
    calls = []

    def once(url, headers, data, timeout, method=None):
        calls.append((url, timeout))
        raise TimeoutError("timed out")

    monkeypatch.setattr(_http, "_once", once)
    with pytest.raises(RuntimeError) as e:
        afdc.fetch_stations(["IL"], str(tmp_path / "s.json"))
    assert len(calls) == 1 and calls[0][1] == 120  # no retry, a 120 s timeout
    msg = str(e.value)
    assert "afdc.energy.gov/data_download" in msg and "TimeoutError" in msg
    assert "DEMO_KEY" in msg and "api_key=DEMO_KEY" not in msg  # the key never appears as a URL parameter
    assert not (tmp_path / "s.json").exists()


def test_a_5xx_is_one_call_too(tmp_path, monkeypatch):
    calls = []

    def once(url, headers, data, timeout, method=None):
        calls.append(url)
        raise _http.HttpError(503, "Service Unavailable", url=url)

    monkeypatch.setattr(_http, "_once", once)
    with pytest.raises(RuntimeError) as e:
        afdc.fetch_stations(["IL"], str(tmp_path / "s.json"), api_key="SECRET")
    assert len(calls) == 1 and "SECRET" not in str(e.value) and "afdc.energy.gov/data_download" in str(e.value)


def test_a_non_json_body_names_the_fallback(tmp_path):
    with pytest.raises(RuntimeError) as e:
        afdc.fetch_stations(["IL"], str(tmp_path / "s.json"), _get=lambda url, **kw: b"<html>maintenance</html>")
    assert "afdc.energy.gov/data_download" in str(e.value)
    assert not (tmp_path / "s.json").exists()
    with pytest.raises(RuntimeError) as e:
        afdc.fetch_stations(["IL"], str(tmp_path / "s.json"), _get=lambda url, **kw: b'{"errors": ["API_KEY_INVALID"]}')
    assert "fuel_stations" in str(e.value) and "afdc.energy.gov/data_download" in str(e.value)


def test_a_cache_made_for_other_states_is_fetched_again_but_your_own_download_is_kept(tmp_path):
    out = tmp_path / "s.json"
    calls = []

    def _get(url, **kw):
        calls.append(url)
        return json.dumps(PAYLOAD).encode()

    afdc.fetch_stations(["IL"], str(out), _get=_get)
    afdc.fetch_stations(["il"], str(out), _get=_get)
    assert len(calls) == 1  # same states: reused
    afdc.fetch_stations(["IL", "IN"], str(out), _get=_get)
    assert len(calls) == 2 and "state=IL,IN" in calls[1]  # other states: not served stale
    mine = tmp_path / "mine.json"
    mine.write_text(json.dumps(PAYLOAD))
    afdc.fetch_stations(["WI"], str(mine), _get=_get)
    assert len(calls) == 2  # no sidecar: a file you saved yourself is trusted


def test_redacted_request_url_hides_the_key_and_keeps_the_rest():
    url = afdc.redacted_request_url(["IL", "IN"], api_key="SECRET123")
    assert "SECRET123" not in url and "api_key=***" in url
    assert "state=IL%2CIN" in url or "state=IL,IN" in url
