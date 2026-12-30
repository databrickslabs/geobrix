"""TA / Petro: the page list, the prose count and the terms gate (hand-written page text)."""

import pytest

from chicago import tapetro

PETRO = (
    "<p>Professional truck drivers can park with us overnight in one of our 405 truck parking spaces."
    " Truck Service Bays: 6</p>"
)


def _ft(name, website, brand="TA"):
    return {"type": "Feature", "properties": {"name": name, "brand": brand, "website": website}, "geometry": None}


def test_parse_spaces_reads_the_count_in_prose():
    assert tapetro.parse_spaces(PETRO) == 405
    assert tapetro.parse_spaces("one of our 1,205 Truck Parking Spaces today") == 1205
    assert tapetro.parse_spaces("<p>Truck Service Bays: 6, 80 fuel lanes</p>") is None
    assert tapetro.parse_spaces("") is None and tapetro.parse_spaces(None) is None


def test_location_urls_drop_thorntons_and_duplicates():
    feats = [
        _ft("Petro Gary", "https://www.ta-petro.com/location/in/petro-gary/"),
        _ft("TA Joliet", "https://www.ta-petro.com/location/il/joliet/"),
        _ft("Thorntons", "https://www.thorntons.com/location/il/chicago/", brand="Thorntons"),
        _ft("Thorntons Gas", "https://www.ta-petro.com/location/il/thorntons-5/", brand="Thorntons"),
        _ft("Petro Gary again", "https://www.ta-petro.com/location/in/petro-gary/"),
        _ft("No site", None),
    ]
    assert tapetro.location_urls(feats) == [
        "https://www.ta-petro.com/location/in/petro-gary/",
        "https://www.ta-petro.com/location/il/joliet/",
    ]


def test_the_gate_stops_the_fetch_and_names_the_clause(tmp_path):
    assert "robot, spider or other automatic device" in tapetro.TERMS_NOTE

    def never(url, **kw):
        raise AssertionError("no request without accept_terms")

    with pytest.raises(PermissionError):
        tapetro.fetch_pages(["https://www.ta-petro.com/location/in/petro-gary/"], str(tmp_path), _get=never)


def test_fetch_pages_reads_counts_records_failures_and_reuses_pages(tmp_path):
    urls = [
        "https://www.ta-petro.com/location/in/petro-gary/",
        "https://www.ta-petro.com/location/il/nocount/",
        "https://www.ta-petro.com/location/il/gone/",
    ]
    pages = {urls[0]: PETRO, urls[1]: "<p>Welcome</p>"}
    calls, sleeps = [], []

    def _get(url, **kw):
        calls.append(url)
        if url not in pages:
            raise RuntimeError("404")
        return pages[url].encode()

    rows = tapetro.fetch_pages(
        urls, str(tmp_path / "ta"), _get=_get, pause_s=0.5, accept_terms=True, _sleep=sleeps.append
    )
    assert [(r["spaces"], r["status"]) for r in rows] == [(405, "ok"), (None, "no_count"), (None, "RuntimeError: 404")]
    assert sleeps == [0.5, 0.5]  # a pause after each page actually fetched
    again = tapetro.fetch_pages(
        urls[:2], str(tmp_path / "ta"), _get=_get, accept_terms=False
    )  # pages on disk need no gate
    assert [r["spaces"] for r in again] == [405, None] and len(calls) == 3
