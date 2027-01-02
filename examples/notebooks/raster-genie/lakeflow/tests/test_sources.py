"""The loaders' pure parts. Downloads and the Spark and service calls are not run here (no network in tests)."""

import os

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


def _fake_block_group_sources(monkeypatch, calls):
    """Stand in for the TIGER downloads: two counties of block groups, one block each."""
    import geopandas as gpd
    import pandas as pd
    from shapely.geometry import box

    blocks = pd.DataFrame(
        {
            "GEOID20": ["480010001001000", "480030001001000"],
            "POP20": [10, 20],
        }
    )
    groups = gpd.GeoDataFrame(
        {"GEOID": ["480010001001", "480030001001"]},
        geometry=[box(0, 0, 1, 1), box(1, 0, 2, 1)],
        crs="EPSG:4269",
    )

    def read_zip(path, **kw):
        calls.append(path)
        return blocks if "tabblock" in path else groups

    monkeypatch.setattr(sources, "download_file", lambda url, dest, get=None: dest)
    monkeypatch.setattr(sources, "_read_zip", read_zip)


def _geoids(path):
    import pyarrow.parquet as pq

    return sorted(pq.read_table(path).column("geoid").to_pylist())


def test_block_groups_are_rebuilt_when_the_county_set_changes(tmp_path, monkeypatch):
    calls = []
    _fake_block_group_sources(monkeypatch, calls)
    path = sources.block_groups("48", ["001"], str(tmp_path))
    assert _geoids(path) == ["480010001001"]
    n = len(calls)
    # the same counties, in any order: the file is kept and nothing is read
    assert sources.block_groups("48", ["001"], str(tmp_path)) == path
    assert len(calls) == n
    # another county set: the file holds the new counties, at the same path
    again = sources.block_groups("48", ["003", "001"], str(tmp_path))
    assert again == path and len(calls) > n
    assert _geoids(path) == ["480010001001", "480030001001"]
    assert sources.block_groups("48", ["001", "003"], str(tmp_path)) == path
    assert not os.path.exists(path + ".part")


def test_a_block_group_file_with_no_county_record_is_rebuilt(tmp_path, monkeypatch):
    import pyarrow as pa

    calls = []
    _fake_block_group_sources(monkeypatch, calls)
    old = tmp_path / "block_groups_48.parquet"
    sources._write_geoparquet(
        pa.table({"geoid": ["x"], "population": [1], "geom_wkb": [b""]}), str(old)
    )
    sources.block_groups("48", ["001"], str(tmp_path))
    assert calls and _geoids(str(old)) == ["480010001001"]
