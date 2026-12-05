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


def test_block_prefilter_keeps_only_the_listed_counties_in_pandas():
    import pandas as pd

    df = pd.DataFrame(
        {
            "GEOID20": ["483030001001000", "481070001001000", "480010001001000"],
            "POP20": [1, 2, 3],
        }
    )
    got = sources.blocks_in_counties(df, ["303", "001"])
    assert got["POP20"].tolist() == [1, 3]


def test_texas_wells_does_not_page_the_service_when_the_file_is_there(
    tmp_path, monkeypatch
):
    (tmp_path / "wells.geojson").write_bytes(b"x" * 5000)

    class Boom:
        def download(self, *a, **k):
            raise AssertionError("the network was called")

    monkeypatch.setattr(sources, "WellsDownloader", Boom)
    assert sources.texas_wells(str(tmp_path)) == str(tmp_path / "wells.geojson")


def test_texas_wells_pages_again_when_the_file_is_below_the_floor(
    tmp_path, monkeypatch
):
    (tmp_path / "wells.geojson").write_bytes(b"{}")
    calls = []

    class Fake:
        def download(self, bbox, out_dir, **kw):
            calls.append(out_dir)

    monkeypatch.setattr(sources, "WellsDownloader", Fake)
    sources.texas_wells(str(tmp_path))
    assert calls == [str(tmp_path)]
