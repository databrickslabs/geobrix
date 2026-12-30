"""Love's: the numeric strings become ints, the terms gate, the paging and the cached file (hand-written records)."""

import json

import pytest

from chicago import loves

STORE = {
    "number": "123",
    "preferredName": "Love's Travel Stop #123",
    "latitude": 41.52,
    "longitude": -88.08,
    "customFields": [
        {"fieldName": "parkingspaces", "fieldValue": "91"},
        {"fieldName": "showercount", "fieldValue": "12"},
        {"fieldName": "dieselpumps", "fieldValue": "8"},
        {"fieldName": "def#oflanes", "fieldValue": "4"},
        {"fieldName": "bobtailspaces", "fieldValue": "6"},
        {"fieldName": "rvparkingspaces", "fieldValue": "n/a"},
    ],
    "mappedCustomFields": {
        "amenities": [{"smaFieldName": "overnightparking", "fieldName": "Overnight Parking", "fieldValue": "true"}],
        "businessHours": [],
    },
}


def test_numeric_strings_become_ints():
    r = loves.parse_store(STORE)
    assert r["store_number"] == 123 and r["name"] == "Love's Travel Stop #123"
    assert (r["lat"], r["lon"]) == (41.52, -88.08)
    assert (r["parkingspaces"], r["showercount"], r["dieselpumps"], r["def_lanes"], r["bobtail"]) == (91, 12, 8, 4, 6)
    assert r["rv"] is None  # not a number
    assert r["overnight"] is True
    assert r["catscales"] is None  # not stated


def test_custom_fields_as_a_dict_and_missing_parts():
    r = loves.parse_store({"number": 7, "customFields": {"parkingspaces": "1,205", "catscales": "true"}})
    assert r["store_number"] == 7 and r["parkingspaces"] == 1205 and r["catscales"] == 1
    assert r["lat"] is None and r["showercount"] is None and r["overnight"] is None
    assert loves.parse_store({})["parkingspaces"] is None


def test_the_terms_note_names_the_clause_and_the_gate_stops_the_fetch(tmp_path):
    assert "prior written consent" in loves.TERMS_NOTE and "terms-of-use" in loves.TERMS_NOTE

    def never(url, **kw):
        raise AssertionError("no request without accept_terms")

    with pytest.raises(PermissionError) as e:
        loves.fetch_stores([(41.88, -87.63)], str(tmp_path / "s.json"), _get=never)
    assert "Love's" in str(e.value)
    assert not (tmp_path / "s.json").exists()


def _pages(n_full, n_last, page_size, calls):
    def _get(url, *, headers=None, data=None):
        body = json.loads(data)
        calls.append(body)
        n = page_size if body["pageNumber"] < n_full else n_last
        base = body["pageNumber"] * page_size
        return json.dumps({"stores": [{"number": str(base + i), "customFields": []} for i in range(n)]}).encode()

    return _get


def test_paging_posts_page_number_size_and_point_and_dedupes(tmp_path):
    calls = []
    out = tmp_path / "loves" / "stores.json"
    n = loves.fetch_stores(
        [(41.88, -87.63)], str(out), page_size=3, _get=_pages(2, 1, 3, calls), accept_terms=True, _sleep=lambda s: None
    )
    assert n == 7  # two full pages of 3 and a last page of 1
    assert [c["pageNumber"] for c in calls] == [0, 1, 2]
    assert calls[0] == {"pageNumber": 0, "pageSize": "3", "lat": 41.88, "lng": -87.63}
    assert len(json.loads(out.read_text())) == 7
    assert loves.SEARCH_URL == "https://www.loves.com/api/search_stores"


def test_two_points_that_overlap_keep_distinct_stores(tmp_path):
    calls = []
    n = loves.fetch_stores(
        [(41.88, -87.63), (40.0, -88.0)], str(tmp_path / "s.json"), page_size=3, _get=_pages(0, 2, 3, calls),
        accept_terms=True, _sleep=lambda s: None,
    )  # fmt: skip
    assert n == 2 and len(calls) == 2  # the same two numbers from both points


def test_an_existing_file_is_reused_without_the_gate(tmp_path):
    out = tmp_path / "s.json"
    out.write_text(json.dumps([{"number": "1"}, {"number": "2"}]))

    def never(url, **kw):
        raise AssertionError("no request when the file is there")

    assert loves.fetch_stores([(41.0, -87.0)], str(out), _get=never) == 2


def test_a_store_without_a_number_is_still_deduplicated(tmp_path):
    rec = {"preferredName": "No number", "customFields": []}

    def _get(url, *, headers=None, data=None):
        return json.dumps({"stores": [rec, dict(rec)]}).encode()

    n = loves.fetch_stores(
        [(41.0, -87.0), (40.0, -88.0)],
        str(tmp_path / "s.json"),
        page_size=100,
        _get=_get,
        accept_terms=True,
        _sleep=lambda s: None,
    )
    assert n == 1


def test_other_points_are_not_served_from_the_old_file(tmp_path):
    out = str(tmp_path / "s.json")
    calls = []
    kw = dict(page_size=3, accept_terms=True, _sleep=lambda s: None)
    loves.fetch_stores([(41.0, -87.0)], out, _get=_pages(0, 2, 3, calls), **kw)
    loves.fetch_stores([(41.0, -87.0)], out, _get=_pages(0, 2, 3, calls), **kw)
    assert len(calls) == 1
    loves.fetch_stores([(40.0, -88.0)], out, _get=_pages(0, 2, 3, calls), **kw)
    assert len(calls) == 2
    with pytest.raises(PermissionError):  # stale needs the gate again
        loves.fetch_stores([(39.0, -88.0)], out, _get=_pages(0, 2, 3, calls), page_size=3)
