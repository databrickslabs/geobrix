"""The loaders' pure parts. Downloads and the Spark/RRC calls are not run here (no network in tests)."""

from land import sources


def test_blocks_sum_to_block_groups_in_the_listed_counties():
    rows = [
        {"GEOID20": "483030001001000", "POP20": 10},
        {"GEOID20": "483030001001001", "POP20": 5},
        {"GEOID20": "483030001002000", "POP20": 7},
        {"GEOID20": "481070001001000", "POP20": 99},  # another county
    ]
    assert sources.sum_blocks_to_groups(rows, ["303"]) == {
        "483030001001": 15,
        "483030001002": 7,
    }
    assert sources.sum_blocks_to_groups(rows, ["303", "107"])["481070001001"] == 99


def test_blocks_with_no_population_figure_count_as_zero():
    rows = [{"GEOID20": "483030001001000", "POP20": None}]
    assert sources.sum_blocks_to_groups(rows, ["303"]) == {"483030001001": 0}


def test_texas_bbox_and_worldcover_constants():
    w, s, e, n = sources.TX_BBOX
    assert (w, s, e, n) == (-106.65, 25.84, -93.51, 36.50)
    assert sources.WORLDCOVER == {
        "collection": "esa-worldcover",
        "asset": "map",
        "year": 2021,
    }


def test_texas_wells_hands_the_texas_bbox_to_the_library_downloader(
    tmp_path, monkeypatch
):
    calls = []

    class Fake:
        def download(self, bbox, out_dir, **kw):
            calls.append((tuple(bbox), out_dir))

    monkeypatch.setattr(sources, "WellsDownloader", Fake)
    path = sources.texas_wells(str(tmp_path))
    assert calls == [(sources.TX_BBOX, str(tmp_path))]
    assert path == str(tmp_path / "wells.geojson")
