"""The scale tier's land tasks: the tier switch, the manifest, and the parts' calls into the library (the downloaders are stand-ins)."""

import json
import os
from datetime import datetime, timezone
from types import SimpleNamespace as N

import pytest
from land import scale_task as T

NOW = datetime(2026, 12, 12, tzinfo=timezone.utc)
C = {"catalog": "cat", "schema": "sch", "volume": "vol"}
CORE = T.TIERS["core"]


def test_hero_adds_nothing_and_core_all_is_held_and_a_wrong_word_is_refused(capsys):
    assert T.tier_for("hero") is None and T.tier_for("core") is CORE
    with pytest.raises(SystemExit, match="held"):
        T.tier_for("core_all")
    with pytest.raises(SystemExit, match="Fix: use one of"):
        T.tier_for("huge")
    for step in T.STEPS:
        assert T.main(["--step", step, "--scale", "hero"]) == 0
    assert "adds nothing" in capsys.readouterr().out


def test_every_step_is_a_choice_and_the_default_scale_is_hero():
    assert T.parse_args(["--step", "naip"]).scale == "hero"
    with pytest.raises(SystemExit):
        T.parse_args(["--step", "nope"])


def test_a_part_is_one_based_for_the_task_and_zero_based_for_the_library():
    assert T.part_of(1, 4) == (0, 4) and T.part_of(4, 4) == (3, 4)
    for bad in (0, 5):
        with pytest.raises(SystemExit, match="Fix"):
            T.part_of(bad, 4)


def _get(counties):
    def get(url, params, timeout, headers):
        poly = [[[0, 0], [1, 0], [1, 1], [0, 0]]]
        feats = [{"properties": {"BASENAME": n}, "geometry": {"type": "Polygon", "coordinates": poly}} for n in counties]
        feats.append({"properties": {"BASENAME": "x"}, "geometry": {"type": "MultiPolygon", "coordinates": [poly, poly]}}) if "x" in counties else None
        return N(raise_for_status=lambda: None, json=lambda: {"features": feats})

    return get


def test_the_aoi_is_the_county_polygons_as_one_multipolygon():
    geo, found = T.fetch_aoi(CORE, get=_get(["Ward", "Loving"]))
    doc = json.loads(geo)
    assert found == ["Loving", "Ward"] and doc["type"] == "MultiPolygon" and len(doc["coordinates"]) == 2


def test_a_county_that_tigerweb_does_not_return_is_an_error_with_a_fix():
    with pytest.raises(RuntimeError, match="Fix"):
        T.fetch_aoi(CORE, get=_get(["Loving"]))


class FakeNaip:
    def __init__(self, items):
        self.items, self.calls = items, []

    def items_for_aoi(self, aoi, year):
        self.calls.append(("items_for_aoi", year))
        return self.items

    def download(self, bbox, out_dir, **kw):
        self.calls.append(("download", bbox, out_dir, kw))
        return N(collect=lambda: [{"out_file_sz": 10, "out_file_path": "x"}])


class FakeDem:
    def __init__(self, tiles):
        self.tiles, self.calls = tiles, []

    def discover_1m(self, aoi, s3_fallback_states=None):
        self.calls.append(("discover_1m", aoi["type"], s3_fallback_states))
        return N(collect=lambda: self.tiles)

    def download_1m(self, aoi, out_dir, **kw):
        self.calls.append(("download_1m", aoi, out_dir, kw))
        return N(collect=lambda: [{"out_file_sz": 5}])


SIGNED = "https://naipeuwest.blob.core.windows.net/naip/v002/tx/2024/a.tif?st=2026&sig=SECRET"
ITEMS = [("tx_2024_a", 2024, SIGNED), ("tx_2012_b", 2012, SIGNED.replace("2024", "2012").replace("a.tif", "b.tif"))]
TILES = [
    {"item_id": "USGS_1M_13_x60y350_TX_West", "href": "https://prd-tnm.s3.amazonaws.com/x/USGS_1M_13_x60y350_TX_West.tif", "size_bytes": 300,
     "project": "TX_West", "utm_zone": 13, "x": 60, "y": 350, "publication_date": "2021-06-17"}
]


def _manifest(naip=None, dem=None):
    return T.build_manifest(
        CORE, "core", NOW, naip=naip or FakeNaip(ITEMS), dem=dem or FakeDem(TILES),
        aoi=(json.dumps({"type": "MultiPolygon", "coordinates": []}), ["Loving", "Ward"]), sizes={"tx_2024_a": 400, "tx_2012_b": 200},
    )


def test_the_manifest_has_every_file_with_its_size_and_no_token():
    rows, counties = _manifest()
    assert counties == ["Loving", "Ward"]
    by = {(r[0], r[1]): r for r in rows}
    assert by["naip", "tx_2024_a"][2:6] == (2024, "a.tif", "https://naipeuwest.blob.core.windows.net/naip/v002/tx/2024/a.tif", 400)
    assert by["dem1m", "USGS_1M_13_x60y350_TX_West"][5:7] == (300, "tnm-api-stated")
    assert by["dem1m", "USGS_1M_13_x60y350_TX_West"][9:] == ("TX_West", 13, 60, 350, "2021-06-17")  # the square, and the tile's date
    assert "SECRET" not in json.dumps(rows, default=str) and "sig=" not in json.dumps(rows, default=str)
    assert len(T.MANIFEST_DDL.split(", ")) == len(rows[0])


def test_the_manifest_asks_for_the_tier_s_vintages_and_the_s3_listing_as_a_fallback():
    naip, dem = FakeNaip(ITEMS), FakeDem(TILES)
    _manifest(naip, dem)
    assert naip.calls == [("items_for_aoi", [2012, 2024])] and dem.calls == [("discover_1m", "MultiPolygon", ("TX", "NM"))]


def test_a_search_that_finds_nothing_is_an_error():
    with pytest.raises(RuntimeError, match="no NAIP item"):
        _manifest(naip=FakeNaip([]))
    with pytest.raises(RuntimeError, match="no 3DEP 1 m tile"):
        _manifest(dem=FakeDem([]))


def test_the_estimate_gives_each_part_s_size_and_minutes_at_three_rates():
    rows, _ = _manifest()
    lines = T.estimates(rows, 4, 2)
    assert lines[0].startswith("naip: 2 files, 0.0 GB, 4 parts") and "min at 14 / 50 / 75 MB/s" in lines[0] and lines[1].startswith("dem1m: 1 files")


def test_the_parts_run_inside_the_20_to_30_minute_budget_at_the_measured_rate():
    # plan sizes: NAIP 59 GB over 4 parts and the 1 m DEM 18.5 GB over 2 parts, at the 14 MB/s the plan measured with no fan-out
    assert 59e9 / CORE["naip_parts"] / 14e6 / 60 < 30 and 18.5e9 / CORE["dem_parts"] / 14e6 / 60 < 30


def test_a_naip_part_hands_its_manifest_items_and_its_part_to_the_library(monkeypatch, tmp_path):
    rows = [{"item_id": i, "year": y, "href": T._unsigned(h)} for i, y, h in ITEMS]
    monkeypatch.setattr(T, "read_manifest", lambda spark, c, source: rows)
    monkeypatch.setattr(T, "scale_dir", lambda c, *rel: str(tmp_path.joinpath(*rel)))
    dl = FakeNaip([])
    T.step_naip(None, C, CORE, part=3, parts=0, force=True, dl=dl)
    _, bbox, out, kw = dl.calls[0]
    assert bbox is None and out.endswith("naip") and kw["whole"] is True and kw["part"] == (2, 4) and kw["force"] is True and kw["workers"] == 16
    assert kw["items"] == [("tx_2024_a", 2024, T._unsigned(SIGNED)), ("tx_2012_b", 2012, T._unsigned(ITEMS[1][2]))]
    assert "sig=" not in json.dumps(kw["items"])


def test_a_dem_part_hands_the_tiles_back_as_discover_rows(spark, monkeypatch, tmp_path):
    rows = [{"item_id": t["item_id"], "href": t["href"], "bytes": t["size_bytes"], "name": t["item_id"] + ".tif", "project": t["project"],
             "utm_zone": t["utm_zone"], "x": t["x"], "y": t["y"]} for t in TILES]
    monkeypatch.setattr(T, "read_manifest", lambda spark_, c, source: rows)
    monkeypatch.setattr(T, "scale_dir", lambda c, *rel: str(tmp_path.joinpath(*rel)))
    dl = FakeDem([])
    T.step_dem(spark, C, CORE, part=2, parts=0, dl=dl)
    _, aoi, out, kw = dl.calls[0]
    assert aoi is None and out.endswith("dem1m") and kw["part"] == (1, 2) and kw["workers"] == 4
    got = kw["items"].collect()
    assert [(r["item_id"], r["href"], r["size_bytes"], r["utm_zone"], r["x"], r["y"], r["project"]) for r in got] == [
        (TILES[0]["item_id"], TILES[0]["href"], 300, 13, 60, 350, "TX_West")
    ]


def test_vectors_have_thirteen_parts_and_each_part_runs_its_own_sources(monkeypatch, tmp_path):
    monkeypatch.setattr(T, "scale_dir", lambda c, *rel: str(tmp_path.joinpath(*rel)))
    seen = []
    for part in range(1, T.VECTOR_PARTS + 1):
        T.step_vectors(C, CORE, part, overture=lambda out, force: seen.append(("overture", part)), arcgis=lambda out, spec, force: seen.append((spec[0], part)))
    names = {(n, p) for n, p in seen}
    assert ("overture", 1) in names and ("wells_tx_b1", 2) in names and ("rrc_pipelines_b1", 3) in names and ("wells_nm_ocd", 13) in names
    assert ("glo_leases", 4) in names and ("rrc_surveys", 4) in names and ("blm_leases_tx", 4) in names
    assert {p for n, p in names if n.startswith("wells_tx_b")} == {2, 5, 6, 7, 8} and {p for n, p in names if n.startswith("rrc_pipelines_b")} == {3, 9, 10, 11, 12}
    with pytest.raises(SystemExit, match="13 parts"):
        T.step_vectors(C, CORE, 14)


def test_the_texas_bands_tile_the_texas_box_with_no_gap():
    boxes = [T.band(i) for i in range(1, len(T.TX_BANDS))]
    assert boxes[0][0] == T.TX_BBOX[0] and boxes[-1][2] == T.TX_BBOX[2]
    assert all(a[2] == b[0] for a, b in zip(boxes, boxes[1:])) and all(b[1] == T.TX_BBOX[1] and b[3] == T.TX_BBOX[3] for b in boxes)


def test_arcgis_parts_cover_every_source_of_the_plan_and_name_each_file_once():
    names = [s[0] for specs in T.ARCGIS_PARTS.values() for s in specs]
    assert len(names) == len(set(names))
    for want in ("wells_tx_b1", "wells_tx_b5", "rrc_pipelines_b1", "rrc_pipelines_b5", "rrc_pipelines_14", "wells_nm_ocd", "eia_pipelines", "blm_leases_tx", "glo_leases", "rrc_surveys"):
        assert want in names
    assert sorted(T.ARCGIS_PARTS) == list(range(2, T.VECTOR_PARTS + 1))
    assert {t for _, t in T.OVERTURE_TYPES} == {"building", "segment", "connector", "place", "infrastructure", "water"}


def test_an_arcgis_layer_that_is_on_the_volume_and_valid_is_kept(tmp_path, monkeypatch):
    (tmp_path / "x.geojson").write_text('{"type": "FeatureCollection", "features": []}')
    monkeypatch.setattr(T.sources, "vector_valid", lambda p: True)

    class Boom:
        def __init__(self, *a, **k):
            raise AssertionError("fetched a valid file again")

    assert T.land_arcgis(str(tmp_path), ("x", "u", 1, T.TX_BBOX), downloader=Boom) == ("x", None, None)


def test_an_arcgis_layer_is_paged_with_a_count_that_may_differ_and_checked(tmp_path, monkeypatch):
    calls = []

    class Dl:
        def __init__(self, url, layer, out_sr=None):
            calls.append((url, layer, out_sr))

        def download(self, bbox, dest, strict_count=True):
            calls.append((bbox, strict_count))
            open(dest, "w").write("{}")
            return {"features": 99, "server_count": 100, "path": dest}

    monkeypatch.setattr(T.sources, "vector_valid", lambda p: os.path.exists(p))
    out = T.land_arcgis(str(tmp_path), ("w", "svc", 7, T.TX_BBOX), downloader=Dl)
    assert out == ("w", 99, 100) and calls == [("svc", 7, None), (T.TX_BBOX, False)]


def _overture_file(path, rows):
    import pyarrow as pa
    import pyarrow.parquet as pq

    boxes = [{"xmin": x, "ymin": y, "xmax": x + 0.01, "ymax": y + 0.01} for x, y, _ in rows]
    t = pa.table({"id": [r[2] for r in rows], "bbox": pa.array(boxes, pa.struct([("xmin", pa.float64()), ("ymin", pa.float64()), ("xmax", pa.float64()), ("ymax", pa.float64())])), "geometry": [b"x"] * len(rows)})
    meta = {b"geo": json.dumps({"columns": {"geometry": {"bbox": [-180, -90, 180, 90]}}, "primary_column": "geometry"}).encode()}
    pq.write_table(t.replace_schema_metadata(meta), path)


def test_overture_rows_are_kept_by_state_box_merged_and_written_whole(tmp_path):
    import pyarrow.fs as pafs
    import pyarrow.parquet as pq

    a, b = str(tmp_path / "a.parquet"), str(tmp_path / "b.parquet")
    _overture_file(a, [(-103.5, 32.0, "tx1"), (-100.0, 40.0, "ne1"), (-106.0, 33.0, "nm1")])  # Texas, Nebraska, New Mexico
    _overture_file(b, [(-97.0, 30.0, "tx2"), (-90.0, 35.0, "ms1")])
    local = tmp_path / "local"
    local.mkdir()
    dest = str(tmp_path / "out" / "overture_building.parquet")
    n = T.overture_type_file(pafs.LocalFileSystem(), [a, b], (T.TX_BBOX, T.NM_BBOX), dest, str(local), "building")
    got = pq.read_table(dest)
    assert n == 3
    assert sorted(got.column("id").to_pylist()) == ["nm1", "tx1", "tx2"]
    geo = json.loads(pq.read_schema(dest).metadata[b"geo"])
    assert geo["columns"]["geometry"]["bbox"][0] == pytest.approx(-106.0) and geo["columns"]["geometry"]["bbox"][2] < -96.0


def test_an_overture_type_with_no_row_in_the_states_is_an_error(tmp_path):
    import pyarrow.fs as pafs

    a = str(tmp_path / "a.parquet")
    _overture_file(a, [(-90.0, 35.0, "ms1")])
    with pytest.raises(OSError, match="no Overture"):
        T.overture_type_file(pafs.LocalFileSystem(), [a], (T.TX_BBOX, T.NM_BBOX), str(tmp_path / "o.parquet"), str(tmp_path), "place")


def test_the_mosaic_groups_come_from_the_manifest_and_a_missing_file_is_found(tmp_path):
    rows = [
        {"source": "naip", "year": 2012, "name": "b.tif"}, {"source": "naip", "year": 2024, "name": "a.tif"},
        {"source": "naip", "year": 2024, "name": "c.tif"}, {"source": "dem1m", "year": None, "name": "t.tif"},
    ]
    g = T.group_files(rows, "/v/raw/scale")
    assert g == {"dem1m": ["/v/raw/scale/dem1m/t.tif"], "naip_2012": ["/v/raw/scale/naip/2012/b.tif"], "naip_2024": ["/v/raw/scale/naip/2024/a.tif", "/v/raw/scale/naip/2024/c.tif"]}
    (tmp_path / "here").write_text("x")
    assert T.wait_for([str(tmp_path / "here"), str(tmp_path / "gone")], tries=2, wait=0) == [str(tmp_path / "gone")]


def test_a_mosaic_takes_the_pixel_size_most_of_its_files_have_not_the_finest():
    rows = [{"res_m": 0.6}] * 135 + [{"res_m": 0.3}] * 11
    assert T.mosaic_res(rows) == 0.6
    assert T.mosaic_res([{"res_m": 1.0}, {"res_m": 0.6}]) == 0.6  # a tie takes the finer
    assert T.mosaic_res([{"res_m": 1.0000001}] * 3) == 1.0


def test_the_dem_mosaic_takes_its_files_newest_last_so_the_newer_project_wins_an_overlap(tmp_path):
    rows = [
        {"source": "dem1m", "name": "USGS_1M_13_x64y348_TX_WestTexas_2018_D19.tif", "published": "2021-06-17"},
        {"source": "dem1m", "name": "USGS_1M_13_x64y348_TX_Pecos_Dallas_2018_D19.tif", "published": "2021-11-18"},
        {"source": "dem1m", "name": "USGS_1m_x70y351_TX_West_Central_B4_2018.tif", "published": None},
    ]
    got = [os.path.basename(p) for p in T.group_files(rows, "/v")["dem1m"]]
    assert got == ["USGS_1m_x70y351_TX_West_Central_B4_2018.tif", "USGS_1M_13_x64y348_TX_WestTexas_2018_D19.tif",
                   "USGS_1M_13_x64y348_TX_Pecos_Dallas_2018_D19.tif"]  # fmt: skip
    # and in a minted VRT the later of two overlapping sources is the one read
    import numpy as np
    import rasterio
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from rasterio.transform import from_origin

    paths = []
    for name, v in (("older.tif", 10.0), ("newer.tif", 20.0)):
        f = tmp_path / name
        with rasterio.open(f, "w", driver="GTiff", width=8, height=8, count=1, dtype="float32", crs="EPSG:26913",
                           transform=from_origin(640000, 3480000, 1, 1), nodata=-9999) as d:  # fmt: skip
            d.write(np.full((1, 8, 8), v, "float32"))
        paths.append(str(f))
    with rasterio.open(mint_vrt(paths, out=str(tmp_path / "m.vrt"))) as d:
        assert float(d.read(1)[4, 4]) == 20.0


def test_a_dem_mosaic_of_other_files_or_order_is_minted_again(tmp_path):
    import numpy as np
    import rasterio
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from rasterio.transform import from_origin

    paths = []
    for k, name in enumerate(("a.tif", "b.tif", "c.tif")):
        f = tmp_path / name
        with rasterio.open(f, "w", driver="GTiff", width=4, height=4, count=1, dtype="float32", crs="EPSG:26913",
                           transform=from_origin(640000 + 4 * k, 3480000, 1, 1), nodata=-9999) as d:  # fmt: skip
            d.write(np.ones((1, 4, 4), "float32"))
        paths.append(str(f))
    vrt = mint_vrt(paths[:2], out=str(tmp_path / "dem1m.vrt"))
    assert T.vrt_members(vrt) == ["a.tif", "b.tif"]
    # the rasters step keeps a VRT only when its members are the manifest's files in the manifest's order
    assert T.vrt_members(vrt) != [os.path.basename(p) for p in paths]  # a tile landed since: minted again
    assert T.vrt_members(vrt) != ["b.tif", "a.tif"]  # the same tiles, newest last in another order: minted again
    assert T.vrt_members(str(tmp_path / "none.vrt")) is None
