"""All the Places: the run URL, files kept, the bounding-box filter (hand-written features)."""

import json

from chicago import atp


def _pt(lon, lat, name="x"):
    return {"type": "Feature", "properties": {"name": name}, "geometry": {"type": "Point", "coordinates": [lon, lat]}}


def test_run_url_and_spiders():
    assert atp.RUN_URL.format(spider="loves_us") == "https://data.alltheplaces.xyz/runs/latest/output/loves_us.geojson"
    assert {"loves_us", "pilot_flying_j", "travelcenters_of_america_us"} <= set(atp.SPIDERS)


def test_in_bbox_keeps_points_inside_and_drops_the_rest():
    feats = [
        _pt(-87.6, 41.9, "loop"),
        _pt(-80.0, 41.9, "east"),
        _pt(-87.6, 50.0, "north"),
        {"type": "Feature", "properties": {}, "geometry": None},
        {"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": []}},
    ]
    got = atp.in_bbox(feats, (-90.0, 38.0, -84.0, 44.0))
    assert [f["properties"]["name"] for f in got] == ["loop"]
    assert atp.in_bbox(feats, (-87.6, 41.9, -87.6, 41.9))[0]["properties"]["name"] == "loop"  # the edge is inside


def test_fetch_writes_one_file_per_spider_and_keeps_existing(tmp_path):
    calls = []

    def _get(url, **kw):
        calls.append(url)
        return json.dumps({"type": "FeatureCollection", "features": [_pt(-87.0, 41.0)]}).encode()

    paths = atp.fetch(["loves_us", "kwik_trip"], str(tmp_path / "atp"), _get=_get)
    assert [p.rsplit("/", 1)[1] for p in paths] == ["loves_us.geojson", "kwik_trip.geojson"]
    assert calls == [atp.RUN_URL.format(spider="loves_us"), atp.RUN_URL.format(spider="kwik_trip")]
    assert json.load(open(paths[0]))["features"][0]["geometry"]["coordinates"] == [-87.0, 41.0]
    atp.fetch(["loves_us"], str(tmp_path / "atp"), _get=_get)
    assert len(calls) == 2  # not fetched again
