import json
import os
import zipfile

import pytest
from shapely import wkt
from shapely.geometry import box

from land import land_task, sources
from land.inventory import sha256_of


def test_every_spec_has_a_fetch_a_known_format_and_a_crs():
    assert set(sources.SOURCES) == {
        "wbd_pecos",
        "padus_nm",
        "wells_tx",
        "wells_nm",
        "pipelines",
        "overture_roads",
        "naip",
        "dem",
        "nlcd",
        "usgs_water",
    }
    for name, spec in sources.SOURCES.items():
        assert spec.name == name
        assert callable(spec.fetch)
        assert spec.fmt in sources.ALLOWED_FORMATS
        assert spec.kind in {"vector", "raster", "telemetry"}
        assert spec.expected_crs and ":" in spec.expected_crs


def test_published_formats_are_kept_mixed():
    fmts = {s.fmt for s in sources.SOURCES.values()}
    assert {"FileGDB", "GeoJSON", "GeoParquet", "Shapefile", "GeoTIFF", "JSON"} <= fmts


def test_hero_aoi_is_valid_and_inside_the_basin():
    aoi = wkt.loads(sources.HERO_AOI_WKT)
    assert aoi.is_valid and not aoi.is_empty and aoi.geom_type == "Polygon"
    assert box(*sources.BASIN_BBOX).contains(aoi)


def test_hero_aoi_is_in_loving_county_on_the_state_line():
    aoi = wkt.loads(sources.HERO_AOI_WKT)
    assert box(*sources.LOVING_COUNTY_BBOX).contains(aoi)
    # the Texas-New Mexico line along Loving County's north edge is the 32nd parallel: the AOI's north edge lies on it
    assert aoi.bounds[3] == pytest.approx(sources.TX_NM_LAT)
    # lease-sized: a few km on a side
    w, s, e, n = aoi.bounds
    assert 2 < (e - w) * 94.0 < 6 and 2 < (n - s) * 111.0 < 6


def test_imagery_window_surrounds_the_aoi_at_pad_scale():
    aoi = wkt.loads(sources.HERO_AOI_WKT)
    win = box(*sources.NAIP_BBOX)
    assert win.contains(aoi)
    w, s, e, n = sources.NAIP_BBOX
    assert 8 < (e - w) * 94.0 < 12 and 8 < (n - s) * 111.0 < 12


def test_validator_follows_the_kind(tmp_path):
    assert sources.validator_for(sources.SOURCES["nlcd"]) is sources.zip_tif_valid
    assert sources.validator_for(sources.SOURCES["dem"]) is sources.raster_valid
    assert sources.validator_for(sources.SOURCES["usgs_water"]) is sources.json_valid
    assert sources.validator_for(sources.SOURCES["wells_tx"]) is sources.vector_valid
    assert sources.validator_for(sources.SOURCES["overture_roads"]) is sources.geoparquet_valid


def test_json_and_zip_validators(tmp_path):
    good, bad = tmp_path / "a.json", tmp_path / "b.json"
    good.write_text('{"series": []}')
    bad.write_text('{"series": [')
    assert sources.json_valid(str(good)) and not sources.json_valid(str(bad))
    z = tmp_path / "x.zip"
    with zipfile.ZipFile(z, "w") as zf:
        zf.writestr("Annual.tif", b"II*\x00data")
    assert sources.zip_tif_valid(str(z))
    z2 = tmp_path / "y.zip"
    with zipfile.ZipFile(z2, "w") as zf:
        zf.writestr("notes.txt", b"hello")
    assert not sources.zip_tif_valid(str(z2)) and not sources.zip_tif_valid(str(tmp_path / "missing.zip"))


def test_vector_valid_reads_geojson_and_refuses_garbage(tmp_path):
    pytest.importorskip("pyogrio")
    gj = tmp_path / "a.geojson"
    gj.write_text(
        '{"type":"FeatureCollection","features":[{"type":"Feature","properties":{"a":1},"geometry":{"type":"Point","coordinates":[1,2]}}]}'
    )
    assert sources.vector_valid(str(gj))
    empty = tmp_path / "e.geojson"
    empty.write_text('{"type":"FeatureCollection","features":[]}')
    assert not sources.vector_valid(str(empty))
    junk = tmp_path / "j.geojson"
    junk.write_text("not json")
    assert not sources.vector_valid(str(junk))


def _spec(name, files_in, fmt="JSON", kind="telemetry"):
    return sources.SourceSpec(name, kind, fmt, lambda out_dir: files_in(out_dir), "EPSG:4326")


def test_stage_source_publishes_after_validation_and_drops_scratch(tmp_path):
    def fetch(out_dir):
        p = os.path.join(out_dir, "s1.json")
        open(p, "w").write('{"a": 1}')
        return [p]

    rows = land_task.stage_source(_spec("usgs_water", fetch), str(tmp_path))
    assert [os.path.relpath(r["path"], tmp_path) for r in rows] == ["usgs_water/s1.json"]
    assert rows[0]["sha256"] == sha256_of(rows[0]["path"]) and rows[0]["bytes"] == 8
    assert os.listdir(tmp_path / ".tmp") == []  # scratch removed


def test_a_bad_replacement_leaves_the_good_copy(tmp_path):
    dest = tmp_path / "usgs_water"
    dest.mkdir()
    (dest / "s1.json").write_text('{"good": true}')

    def bad(out_dir):
        p = os.path.join(out_dir, "s1.json")
        open(p, "w").write("{broken")
        return [p]

    with pytest.raises(ValueError):
        land_task.stage_source(_spec("usgs_water", bad), str(tmp_path))
    assert (dest / "s1.json").read_text() == '{"good": true}'


def test_a_fetch_error_leaves_the_good_copy(tmp_path):
    dest = tmp_path / "usgs_water"
    dest.mkdir()
    (dest / "s1.json").write_text('{"good": true}')

    def boom(out_dir):
        raise IOError("503")

    with pytest.raises(IOError):
        land_task.stage_source(_spec("usgs_water", boom), str(tmp_path))
    assert (dest / "s1.json").read_text() == '{"good": true}'


def test_a_new_set_replaces_the_old_files(tmp_path):
    dest = tmp_path / "usgs_water"
    dest.mkdir()
    (dest / "old.json").write_text('{"old": 1}')

    def fetch(out_dir):
        p = os.path.join(out_dir, "new.json")
        open(p, "w").write('{"new": 1}')
        return [p]

    land_task.stage_source(_spec("usgs_water", fetch), str(tmp_path))
    assert sorted(os.listdir(dest)) == ["new.json"]


def test_nested_files_keep_their_folders(tmp_path):
    def fetch(out_dir):
        os.makedirs(os.path.join(out_dir, "2024"))
        p = os.path.join(out_dir, "2024", "a.json")
        open(p, "w").write("[]")
        return [p]

    rows = land_task.stage_source(_spec("usgs_water", fetch), str(tmp_path))
    assert rows[0]["path"].endswith("usgs_water/2024/a.json")


def _fake_water(url, params=None):
    if url.endswith("/time-series-metadata/items"):

        def ts(site, code, end):
            return {"properties": {"monitoring_location_id": site, "parameter_code": code, "end_utc": end}}

        return {
            "features": [
                ts("USGS-1", "00060", "2999-01-01T00:00:00+00:00"),  # active, kept
                ts("USGS-1", "00300", "2999-01-01T00:00:00+00:00"),  # a parameter that is not kept
                ts("USGS-2", "72019", "2000-01-01T00:00:00+00:00"),  # silent for years
            ],
            "links": [],
        }
    if "/monitoring-locations/items/" in url:
        return {
            "geometry": {"type": "Point", "coordinates": [-104, 31]},
            "properties": {"monitoring_location_name": "Pecos", "site_type_code": "ST"},
        }
    assert "/continuous/items" in url
    row = lambda code, v: {
        "properties": {
            "time": "2026-12-10T00:00:00Z",
            "parameter_code": code,
            "value": v,
            "unit_of_measure": "ft3/s",
            "approval_status": "Provisional",
            "extra": 1,
        }
    }
    return {"features": [row("00060", 1.5), row("00300", 9.0)], "links": []}


def test_usgs_water_writes_one_json_per_active_site(tmp_path, monkeypatch):
    monkeypatch.setattr(sources, "_water_get", _fake_water)
    files = sources.fetch_usgs_water(str(tmp_path))
    assert [os.path.basename(f) for f in files] == ["USGS-1.json"]
    import json

    doc = json.load(open(files[0]))
    assert doc["site"]["id"] == "USGS-1" and doc["site"]["site_type_code"] == "ST"
    assert doc["series"] == [
        {
            "time": "2026-12-10T00:00:00Z",
            "parameter_code": "00060",
            "value": 1.5,
            "unit_of_measure": "ft3/s",
            "approval_status": "Provisional",
        }
    ]
    assert sources.json_valid(files[0])


def test_usgs_water_with_no_active_site_is_a_failure(tmp_path, monkeypatch):
    monkeypatch.setattr(sources, "_water_get", lambda url, params=None: {"features": [], "links": []})
    monkeypatch.setattr(sources.time, "sleep", lambda s: None)
    with pytest.raises(OSError):
        sources.fetch_usgs_water(str(tmp_path))


def test_describe_names_a_crs_that_has_no_authority_code(tmp_path):
    rasterio = pytest.importorskip("rasterio")
    import numpy as np
    from rasterio.transform import from_origin

    aea = (
        'PROJCS["AEA        WGS84",GEOGCS["WGS 84",DATUM["WGS_1984",SPHEROID["WGS 84",6378137,298.257223563]],'
        'PRIMEM["Greenwich",0],UNIT["degree",0.0174532925199433]],PROJECTION["Albers_Conic_Equal_Area"],'
        'PARAMETER["latitude_of_center",23],PARAMETER["longitude_of_center",-96],PARAMETER["standard_parallel_1",29.5],'
        'PARAMETER["standard_parallel_2",45.5],PARAMETER["false_easting",0],PARAMETER["false_northing",0],UNIT["metre",1]]'
    )
    path = str(tmp_path / "a.tif")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=2,
        height=2,
        count=1,
        dtype="uint8",
        crs=aea,
        transform=from_origin(0, 60, 30, 30),
    ) as ds:
        ds.write(np.zeros((2, 2), dtype="uint8"), 1)
    facts = sources.describe(path, sources.SOURCES["dem"])
    assert facts["crs"] == "WKT:AEA WGS84" and facts["shape"] == "2x2" and facts["res"] == 30
    assert sources.summarize(facts) == "WKT:AEA WGS84; 2x2 px at 30"


def _write_parquet(path, with_geo=True, rows=2):
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    table = pa.table({"id": [str(i) for i in range(rows)], "geometry": [b"\x01"] * rows})
    if with_geo:
        geo = {"version": "1.1.0", "primary_column": "geometry", "columns": {"geometry": {"encoding": "WKB"}}}
        table = table.replace_schema_metadata({"geo": json.dumps(geo)})
    pq.write_table(table, path)


def test_geoparquet_valid_needs_rows_a_geometry_column_and_geo_metadata(tmp_path):
    ok, no_geo, empty = (str(tmp_path / n) for n in ("ok.parquet", "plain.parquet", "empty.parquet"))
    _write_parquet(ok)
    _write_parquet(no_geo, with_geo=False)
    _write_parquet(empty, rows=0)
    assert sources.geoparquet_valid(ok)
    assert not sources.geoparquet_valid(no_geo) and not sources.geoparquet_valid(empty)
    assert not sources.geoparquet_valid(str(tmp_path / "missing.parquet"))


def test_describe_geoparquet_without_a_crs_is_crs84(tmp_path):
    path = str(tmp_path / "ok.parquet")
    _write_parquet(path)
    facts = sources.describe(path, sources.SOURCES["overture_roads"])
    assert facts == {"crs": "OGC:CRS84", "features": 2}
    assert sources.summarize(facts) == "OGC:CRS84; 2 features"


def test_a_non_strict_arcgis_source_notes_both_counts(tmp_path, monkeypatch):
    calls = {}

    class Fake:
        def __init__(self, url, layer, out_sr=4326):
            calls["init"] = (url, layer, out_sr)

        def download(self, bbox, out_path, page_size=1000, strict_count=True):
            calls["download"] = (bbox, page_size, strict_count)
            open(out_path, "w").write("{}")
            return {"path": out_path, "features": 4132, "pages": 5, "server_count": 4131}

    import databricks.labs.gbx.sample as sample

    monkeypatch.setattr(sample, "ArcGisFeatureDownloader", Fake)
    sources.NOTES.pop("wells_tx", None)
    files = sources.SOURCES["wells_tx"].fetch(str(tmp_path))
    assert files == [str(tmp_path / "wells_tx.geojson")]
    assert calls["init"][2] is None and calls["download"][2] is False  # layer CRS kept, count not strict
    assert sources.NOTES["wells_tx"] == "server counted 4131, paged 4132"
    assert "MapServer" in calls["init"][0] and calls["init"][1] == 1


def test_a_strict_arcgis_source_keeps_the_strict_default(tmp_path, monkeypatch):
    seen = {}

    class Fake:
        def __init__(self, url, layer, out_sr=4326):
            pass

        def download(self, bbox, out_path, page_size=1000, strict_count=True):
            seen["strict"] = strict_count
            open(out_path, "w").write("{}")
            return {"path": out_path, "features": 1, "pages": 1, "server_count": 1}

    import databricks.labs.gbx.sample as sample

    monkeypatch.setattr(sample, "ArcGisFeatureDownloader", Fake)
    sources.SOURCES["pipelines"].fetch(str(tmp_path))
    assert seen["strict"] is True and "pipelines" not in sources.NOTES
