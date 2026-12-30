"""Overpass: query text per kind, tiling, saved files, and ways/nodes/relations to GeoJSON (hand-written answers)."""

import json
from urllib.parse import unquote

import pytest

from chicago import _http, overpass

BBOX = (-88.0, 41.0, -87.0, 42.0)


@pytest.mark.parametrize(
    "kind, needles",
    [
        ("rest_area", ['"highway"="rest_area"']),
        ("hgv_parking", ['"amenity"="parking"]["hgv"~"^(yes|designated)$"', '"capacity:hgv"']),
        ("parking_lot", ['nwr["amenity"="parking"](']),
        ("car_parking", ['"amenity"="parking"]["capacity"~"^[0-9]{2,}$"']),
        ("charging", ['"amenity"="charging_station"']),
        ("fuel_hgv", ['"highway"="services"]["hgv"]', '"fuel:HGV_diesel"="yes"']),
    ],
)
def test_query_text_per_kind(kind, needles):
    q = overpass.query(BBOX, [kind])
    assert q.startswith("[out:json][timeout:180];(") and q.endswith(");out geom;")
    assert "(41.0,-88.0,42.0,-87.0)" in q  # Overpass order: south, west, north, east
    for n in needles:
        assert n in q


def test_query_unions_kinds_and_rejects_unknown():
    q = overpass.query(BBOX, ["rest_area", "charging"])
    assert "rest_area" in q and "charging_station" in q and q.count("nwr") == 2
    with pytest.raises(ValueError):
        overpass.query(BBOX, ["nonsense"])


def test_tiles_cover_the_box_without_gaps():
    ts = overpass.tiles((-88.0, 41.0, -85.5, 42.5), step_deg=1.0)
    assert len(ts) == 3 * 2
    assert min(t[0] for t in ts) == -88.0 and max(t[2] for t in ts) == -85.5
    assert min(t[1] for t in ts) == 41.0 and max(t[3] for t in ts) == 42.5
    assert overpass.tiles(BBOX) == [BBOX]


def test_fetch_makes_one_post_per_tile_and_kind_and_keeps_files(tmp_path):
    calls, sleeps = [], []

    def _get(url, *, headers=None, data=None):
        calls.append((url, data))
        return json.dumps({"elements": [{"type": "node", "id": len(calls), "lat": 41.5, "lon": -87.5}]}).encode()

    paths = overpass.fetch(
        (-88.0, 41.0, -86.0, 42.0),
        ["rest_area", "charging"],
        str(tmp_path),
        _get=_get,
        pause_s=5.0,
        _sleep=sleeps.append,
    )
    assert [p.rsplit("/", 1)[1] for p in paths] == [
        "rest_area_000.json",
        "rest_area_001.json",
        "charging_000.json",
        "charging_001.json",
    ]
    assert len(calls) == 4 and sleeps == [5.0] * 4
    url, data = calls[0]
    assert url == overpass.OVERPASS_URL
    q = unquote(data.decode().split("=", 1)[1])
    assert q == overpass.query((-88.0, 41.0, -87.0, 42.0), ["rest_area"])
    overpass.fetch((-88.0, 41.0, -86.0, 42.0), ["rest_area"], str(tmp_path), _get=_get, _sleep=sleeps.append)
    assert len(calls) == 4  # the files are reused


def test_to_features_ways_nodes_and_relations():
    osm = {
        "elements": [
            {"type": "node", "id": 1, "lat": 41.9, "lon": -87.6, "tags": {"amenity": "charging_station", "capacity": "4"}},
            {"type": "way", "id": 2, "tags": {"amenity": "parking", "capacity:hgv": "30"},
             "geometry": [{"lat": 41.0, "lon": -87.0}, {"lat": 41.0, "lon": -87.1}, {"lat": 41.1, "lon": -87.1}, {"lat": 41.0, "lon": -87.0}]},
            {"type": "way", "id": 3, "tags": {"highway": "service"},
             "geometry": [{"lat": 41.0, "lon": -87.0}, {"lat": 41.1, "lon": -87.1}]},
            {"type": "way", "id": 4},
            {"type": "relation", "id": 5, "tags": {"highway": "rest_area"}, "members": [
                {"role": "outer", "geometry": [{"lat": 1, "lon": 1}, {"lat": 1, "lon": 2}, {"lat": 2, "lon": 2}, {"lat": 1, "lon": 1}]},
                {"role": "outer", "geometry": [{"lat": 5, "lon": 5}, {"lat": 5, "lon": 6}]},
                {"role": "inner", "geometry": []}]},
        ]
    }  # fmt: skip
    fs = {f["id"]: f for f in overpass.to_features(osm)}
    assert set(fs) == {"node/1", "way/2", "way/3", "relation/5"}  # way 4 has no geometry
    assert fs["node/1"]["geometry"] == {"type": "Point", "coordinates": [-87.6, 41.9]}
    assert fs["node/1"]["properties"] == {
        "amenity": "charging_station",
        "capacity": "4",
        "osm_type": "node",
        "osm_id": 1,
    }
    assert fs["way/2"]["geometry"]["type"] == "Polygon" and fs["way/2"]["geometry"]["coordinates"][0][0] == [
        -87.0,
        41.0,
    ]
    assert fs["way/2"]["properties"]["capacity:hgv"] == "30"
    assert fs["way/3"]["geometry"]["type"] == "LineString"
    assert (
        fs["relation/5"]["geometry"]["type"] == "MultiPolygon" and len(fs["relation/5"]["geometry"]["coordinates"]) == 1
    )


def test_a_different_query_in_the_same_folder_is_fetched_again(tmp_path):
    calls = []

    def _get(url, *, headers=None, data=None):
        calls.append(data)
        return json.dumps({"elements": []}).encode()

    kw = dict(_get=_get, _sleep=lambda s: None)
    overpass.fetch(BBOX, ["rest_area"], str(tmp_path), **kw)
    overpass.fetch(BBOX, ["rest_area"], str(tmp_path), **kw)
    assert len(calls) == 1
    overpass.fetch((-88.0, 41.0, -87.5, 41.5), ["rest_area"], str(tmp_path), **kw)  # another box, same file name
    assert len(calls) == 2


def _busy(code):
    return _http.HttpError(code, "Too Many Requests", "", "https://overpass-api.de/api/interpreter")


def test_a_busy_server_is_asked_again_after_growing_waits(tmp_path):
    answers = [
        _busy(429),
        _busy(504),
        json.dumps({"elements": [{"type": "node", "id": 1, "lat": 1, "lon": 2}]}).encode(),
    ]
    sleeps = []

    def _get(url, *, headers=None, data=None):
        a = answers.pop(0)
        if isinstance(a, Exception):
            raise a
        return a

    paths = overpass.fetch(BBOX, ["rest_area"], str(tmp_path), _get=_get, _sleep=sleeps.append)
    assert len(paths) == 1 and not answers
    assert sleeps == [30, 60, 5.0]  # two waits for the busy server, then the usual pause after the request


def test_a_server_that_stays_busy_raises_its_error_and_another_error_is_not_waited_on(tmp_path):
    sleeps = []

    def _busy_get(url, *, headers=None, data=None):
        raise _busy(429)

    with pytest.raises(_http.HttpError, match="429"):
        overpass.fetch(BBOX, ["rest_area"], str(tmp_path), _get=_busy_get, _sleep=sleeps.append)
    assert sleeps == list(overpass.BUSY_WAITS_S)

    sleeps.clear()

    def _bad_get(url, *, headers=None, data=None):
        raise _http.HttpError(400, "Bad Request", "", "https://overpass-api.de/api/interpreter")

    with pytest.raises(_http.HttpError, match="400"):
        overpass.fetch(BBOX, ["rest_area"], str(tmp_path / "b"), _get=_bad_get, _sleep=sleeps.append)
    assert sleeps == []
