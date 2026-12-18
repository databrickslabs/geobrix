import pytest

from transformations import _config as C


class FakeConf:
    def __init__(self, d):
        self.d = d

    def get(self, k, default=None):
        return self.d.get(k, default)


class FakeSpark:
    def __init__(self, d=None):
        self.conf = FakeConf(d or {})


def test_parse_seasons_sorts_and_dedupes():
    assert C.parse_seasons("2026, 2022,2024,2022") == [2022, 2024, 2026]


@pytest.mark.parametrize("bad", ["1999", "2101", "", "abc", "2022,x"])
def test_parse_seasons_rejects(bad):
    with pytest.raises(ValueError):
        C.parse_seasons(bad)


@pytest.mark.parametrize("season,want", [(2026, 2024), (2027, 2025), (2025, 2025), (2023, 2023), (2028, 2024)])
def test_proxy_season(season, want):
    assert C.proxy_season(season) == want


def test_proxy_season_matches_the_rule_in_the_plan():
    for s in range(2026, 2034):
        assert C.proxy_season(s) == 2025 - (2025 - s) % 2


def test_raw_dir_empty_derives_from_the_volume_and_a_set_one_wins():
    assert C.raw_dir({"catalog": "c", "schema": "s", "volume": "v", "raw_dir": ""}) == "/Volumes/c/s/v/h3-pixels-crop-yield"
    assert C.raw_dir({"catalog": "c", "schema": "s", "volume": "v", "raw_dir": "/Volumes/x/y/z/raw"}) == "/Volumes/x/y/z/raw"


def test_cfg_defaults():
    c = C.cfg(FakeSpark())
    assert (c["catalog"], c["schema"], c["volume"], c["raw_dir"]) == ("geospatial_docs", "h3_pixels_crop_yield_lf", "data", "")
    assert c["full_aoi"] is True and c["bbox"] == C.IOWA_BBOX == (-96.646, 40.3287, -90.0372, 43.5833)
    assert c["seasons"] == [2022, 2023, 2024, 2025, 2026] and c["forecast_season"] == 2026
    assert (c["field_h3_res"], c["setback_m"], c["edge_weight_d_m"], c["hls_mask_bits"]) == (13, 10, 30, [1])
    assert c["min_gain"] == 0.5 and c["retrain"] is False
    assert c["aoi_wkt"] == "POLYGON ((-96.646 40.3287, -90.0372 40.3287, -90.0372 43.5833, -96.646 43.5833, -96.646 40.3287))"


def test_cfg_reads_h3px_keys_and_the_demo_aoi():
    c = C.cfg(FakeSpark({"h3px.full_aoi": "false", "h3px.seasons": "2025", "h3px.retrain": "TRUE", "h3px.min_gain": "1",
                         "h3px.hls_mask_bits": "1,3", "h3px.raw_dir": "/Volumes/a/b/c/d"}))
    assert c["full_aoi"] is False and c["bbox"] == C.DEMO_BBOX == (-94.2434, 41.7965, -93.154, 42.2734)
    assert c["aoi_wkt"].startswith("POLYGON ((-94.2434 41.7965, -93.154 41.7965")
    assert c["seasons"] == [2025] and c["retrain"] is True and c["min_gain"] == 1.0
    assert c["hls_mask_bits"] == [1, 3] and c["raw_dir"] == "/Volumes/a/b/c/d"


def test_cfg_from_args_has_the_same_keys_as_cfg():
    import argparse

    p = argparse.ArgumentParser()
    C.add_cfg_args(p)
    ns = p.parse_args(["--catalog", "k", "--full-aoi", "false", "--seasons", "2024,2025", "--raw-dir", "/Volumes/q/r/s/t"])
    got = C.cfg_from_args(ns)
    assert set(got) == set(C.cfg(FakeSpark()))
    assert got["catalog"] == "k" and got["full_aoi"] is False and got["seasons"] == [2024, 2025] and got["raw_dir"] == "/Volumes/q/r/s/t"
    assert C.cfg_from_args(p.parse_args([])) == C.cfg(FakeSpark())


def test_the_aoi_text_is_the_one_a_downloads_row_records():
    assert C.aoi_text(C.IOWA_BBOX) == "-96.646,40.3287,-90.0372,43.5833"


def test_the_aoi_marker_round_trips_in_the_raw_dir(tmp_path):
    raw = str(tmp_path / "raw")
    assert C.aoi_marker_path(raw) == raw + "/_aoi.json" and C.read_aoi_marker(raw) is None
    C.write_aoi_marker(raw, C.aoi_text(C.DEMO_BBOX))
    assert C.read_aoi_marker(raw) == "-94.2434,41.7965,-93.154,42.2734"
    import json

    assert json.loads(open(C.aoi_marker_path(raw)).read()) == {"aoi": "-94.2434,41.7965,-93.154,42.2734"}
    C.write_aoi_marker(raw, C.aoi_text(C.IOWA_BBOX))
    assert C.read_aoi_marker(raw) == "-96.646,40.3287,-90.0372,43.5833"
