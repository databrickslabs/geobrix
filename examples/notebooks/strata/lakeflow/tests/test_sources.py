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
        "nmslo_trust",
        "glo_psf",
        "ul_sections",
        "padus_tx",
        "pipelines",
        "overture_roads",
        "naip",
        "naip_change",
        "dem",
        "nlcd",
        "usgs_water",
        "rrc_wellbore",
        "rrc_p5",
        "rrc_permits",
        "emit",
    }
    for name, spec in sources.SOURCES.items():
        assert spec.name == name
        assert callable(spec.fetch)
        assert spec.fmt in sources.ALLOWED_FORMATS
        assert spec.kind in {"vector", "raster", "telemetry", "table"}
        assert spec.expected_crs and (":" in spec.expected_crs or spec.kind == "table")  # a table has no CRS


def test_the_trust_land_sources_record_their_terms_and_the_attribution():
    """Each source of public and trust land has its endpoint, its terms and its attribution in the registry docstring."""
    doc = sources.__doc__
    for name, host, who in [
        ("nmslo_trust", "mapservice.nmstatelands.org", "New Mexico State Land Office"),
        ("glo_psf", "services1.arcgis.com/YWG34dhJxrbxQWdF", "Texas General Land Office"),
        ("ul_sections", "services3.arcgis.com/8jYUORGmDUL39WkJ", "University Lands"),
    ]:
        block = doc[doc.index(f"- `{name}`:") :].split("\n- `")[0]
        assert host in block and f"Attribution: {who}" in block and "licence" in block, name
    assert "surface was sold" in doc  # the GLO layer's mineral-only tracts are named as left out


def test_the_trust_land_sources_are_fetched_from_their_own_hosts():
    assert sources.SOURCES["nmslo_trust"].fmt == "Shapefile" and sources.SOURCES["nmslo_trust"].expected_crs == "EPSG:26913"
    assert [sources.SOURCES[n].fmt for n in ("glo_psf", "ul_sections")] == ["GeoJSON", "GeoJSON"]
    assert {sources.SOURCES[n].expected_crs for n in ("glo_psf", "ul_sections")} == {"EPSG:3857"}


@pytest.mark.parametrize("name,layer,host", [("glo_psf", 0, "YWG34dhJxrbxQWdF"), ("ul_sections", 46, "8jYUORGmDUL39WkJ")])
def test_an_arcgis_trust_source_pages_the_layer_it_names_over_the_basin(tmp_path, monkeypatch, name, layer, host):
    seen = {}

    class Fake:
        def __init__(self, url, layer, out_sr=4326):
            seen["init"] = (url, layer, out_sr)

        def download(self, bbox, out_path, page_size=1000, strict_count=True):
            seen["download"] = (bbox, strict_count)
            open(out_path, "w").write("{}")
            return {"path": out_path, "features": 3, "pages": 1, "server_count": 3}

    import databricks.labs.gbx.sample as sample

    monkeypatch.setattr(sample, "ArcGisFeatureDownloader", Fake)
    files = sources.SOURCES[name].fetch(str(tmp_path))
    assert files == [str(tmp_path / f"{name}.geojson")]
    assert host in seen["init"][0] and seen["init"][0].endswith("/FeatureServer") and seen["init"][1:] == (layer, None)
    assert seen["download"] == (sources.BASIN_BBOX, True)  # the layer's own CRS, and the server's count must match the pages


def test_padus_tx_asks_the_pad_us_service_for_texas_federal_land_over_the_basin(tmp_path, monkeypatch):
    seen = {}

    class Fake:
        def __init__(self, url, layer, out_sr=4326, where="1=1"):
            seen["init"] = (url, layer, out_sr, where)

        def download(self, bbox, out_path, page_size=1000, strict_count=True):
            seen["download"] = (bbox, strict_count)
            open(out_path, "w").write("{}")
            return {"path": out_path, "features": 5, "pages": 1, "server_count": 5}

    import databricks.labs.gbx.sample as sample

    monkeypatch.setattr(sample, "ArcGisFeatureDownloader", Fake)
    assert sources.SOURCES["padus_tx"].fetch(str(tmp_path)) == [str(tmp_path / "padus_tx.geojson")]
    assert seen["init"] == (sources.PADUS_SERVICE, 0, 4326, "State_Nm='TX' AND Mang_Type='FED'")  # the service gives GeoJSON in WGS 84 only
    assert seen["download"] == (sources.BASIN_BBOX, True)


def test_padus_nm_is_the_sciencebase_download_when_it_is_served(tmp_path, monkeypatch):
    monkeypatch.setattr(sources, "_http_files", lambda items, hosts, check, label: lambda out: [str(tmp_path / items[0][0])])
    monkeypatch.setattr(sources, "padus_nm_from_service", lambda out: pytest.fail("the download worked: the service is not asked"))
    assert sources.SOURCES["padus_nm"].fetch(str(tmp_path)) == [str(tmp_path / sources.PADUS_NM_ZIP)]
    assert sources.NOTES["padus_nm"] == "ScienceBase state download"


def test_padus_nm_is_rebuilt_from_the_service_when_the_download_is_not_served(tmp_path, monkeypatch):
    def refuse(items, hosts, check, label):
        def fetch(out):
            raise OSError(f"{items[0][0]} did not fetch as a valid file")

        return fetch

    monkeypatch.setattr(sources, "_http_files", refuse)
    monkeypatch.setattr(sources, "padus_nm_from_service", lambda out: [os.path.join(out, sources.PADUS_NM_ZIP)])
    assert sources.SOURCES["padus_nm"].fetch(str(tmp_path)) == [str(tmp_path / sources.PADUS_NM_ZIP)]


def test_the_rebuilt_padus_nm_file_has_the_layer_the_crs_and_the_name_of_the_state_download(tmp_path, monkeypatch):
    """Two federal polygons from a fake service (GeoJSON, WGS 84) become a FileGDB in USA Contiguous Albers that the bronze reader opens."""
    pyogrio = pytest.importorskip("pyogrio")
    gpd = pytest.importorskip("geopandas")
    shapely = pytest.importorskip("shapely")
    served = gpd.GeoDataFrame(
        {"Mang_Type": ["FED", "FED"], "Mang_Name": ["BLM", "NPS"], "Unit_Nm": ["a", "b"], "State_Nm": ["NM", "NM"], "GIS_Acres": [10.0, 20.0]},
        geometry=[shapely.box(-106.0, 34.0, -105.9, 34.1), shapely.box(-107.0, 35.0, -106.9, 35.1)],
        crs="EPSG:4326",
    )
    seen = {}

    class Fake:
        def __init__(self, url, layer, out_sr=4326, where="1=1"):
            seen["init"] = (url, layer, out_sr, where)

        def download(self, bbox, out_path, page_size=1000, strict_count=True):
            seen["download"] = (bbox, strict_count)
            served.to_file(out_path, driver="GeoJSON")
            return {"path": out_path, "features": 2, "pages": 1, "server_count": 2}

    import databricks.labs.gbx.sample as sample

    monkeypatch.setattr(sample, "ArcGisFeatureDownloader", Fake)
    sources.NOTES.pop("padus_nm", None)
    files = sources.padus_nm_from_service(str(tmp_path / "out"))
    assert files == [str(tmp_path / "out" / sources.PADUS_NM_ZIP)]
    assert seen["init"] == (sources.PADUS_SERVICE, 0, 4326, sources.PADUS_NM_WHERE) and seen["download"][0] == sources.NM_BBOX
    gdb = sources._gdb_member(files[0])
    assert gdb and sources.vector_valid(files[0])
    info = pyogrio.read_info(gdb, layer=sources.PADUS_NM_LAYER)
    assert info["features"] == 2 and "102039" in info["crs"] and "Albers" in str(info["crs"])
    back = pyogrio.read_dataframe(gdb, layer=sources.PADUS_NM_LAYER)
    assert sorted(back.Mang_Name) == ["BLM", "NPS"]
    # each polygon is the same one, moved to Albers and back
    for name in ("BLM", "NPS"):
        was = served[served.Mang_Name == name].geometry.iloc[0]
        now = back[back.Mang_Name == name].to_crs(4326).geometry.iloc[0]
        assert was.symmetric_difference(now).area < 1e-6 * was.area  # the same ground to a millionth
    assert "rebuilt from the USGS PAD-US 4.1 service" in sources.NOTES["padus_nm"]


def test_published_formats_are_kept_mixed():
    fmts = {s.fmt for s in sources.SOURCES.values()}
    assert {"FileGDB", "GeoJSON", "GeoParquet", "Shapefile", "GeoTIFF", "JSON"} <= fmts


def test_hero_aoi_is_valid_and_inside_the_basin():
    aoi = wkt.loads(sources.HERO_AOI_WKT)
    assert aoi.is_valid and not aoi.is_empty and aoi.geom_type == "Polygon"
    assert box(*sources.BASIN_BBOX).contains(aoi)


def _loving_county():
    """The Census (TIGERweb) Loving County polygon, public domain, from the test fixtures."""
    from shapely.geometry import shape

    path = os.path.join(os.path.dirname(__file__), "fixtures", "loving_county.geojson")
    return shape(json.load(open(path))["features"][0]["geometry"])


def test_hero_aoi_straddles_the_state_line_at_the_north_of_loving_county():
    from shapely.geometry import box as _box

    aoi = wkt.loads(sources.HERO_AOI_WKT)
    county = _loving_county()
    # the Texas-New Mexico line along Loving County's north edge is the 32nd parallel
    assert county.is_valid
    assert county.bounds[3] == pytest.approx(sources.TX_NM_LAT, abs=0.001)
    assert tuple(round(v, 3) for v in county.bounds) == pytest.approx(sources.LOVING_COUNTY_BBOX, abs=0.002)
    # the AOI crosses it: the Texas half is inside the county itself (not only its bounding box), the other half is in New Mexico
    w, s, e, n = aoi.bounds
    assert s < sources.TX_NM_LAT < n
    texas, new_mexico = aoi.intersection(_box(w, s, e, sources.TX_NM_LAT)), aoi.intersection(_box(w, sources.TX_NM_LAT, e, n))
    assert county.buffer(1e-9).contains(texas) and texas.area == pytest.approx(new_mexico.area, rel=0.5)
    assert county.intersection(new_mexico).area < 0.02 * new_mexico.area  # the county's own edge wanders a few hundred metres
    # lease-sized: a few km on a side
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


def _wellbore_text(rows=300, footer=True):
    row = '"' + '","'.join(["x"] * sources.WELLBORE_FIELDS) + '"'
    return "\n".join([row] * rows) + ("\n\n1372250 rows selected.\n\nDumpinging PROD_OG_OWNR.OG_WELLBORE_EWA was successful\n" if footer else "")


def test_the_rrc_validators_take_the_published_files_and_refuse_a_cut_one(tmp_path):
    import gzip

    good, cut, short = tmp_path / "a.csv", tmp_path / "b.csv", tmp_path / "c.csv"
    good.write_text(_wellbore_text())
    cut.write_text(_wellbore_text(footer=False))
    short.write_text(_wellbore_text().replace('"x","x"', '"x"', 1))  # a row of 58 fields
    assert sources.rrc_wellbore_valid(str(good)) and not sources.rrc_wellbore_valid(str(cut)) and not sources.rrc_wellbore_valid(str(short))
    assert not sources.rrc_wellbore_valid(str(tmp_path / "missing.csv"))
    p5 = tmp_path / "orf850.txt.gz"
    with gzip.open(p5, "wt") as fh:
        fh.write("".join(f"A {i:06d}NAME {i}\r\n" for i in range(10001, 21000)) + "P 000001a note\r\n")
    bad = tmp_path / "bad.txt.gz"
    bad.write_bytes(p5.read_bytes()[:2000])
    assert sources.rrc_p5_valid(str(p5)) and not sources.rrc_p5_valid(str(bad)) and not sources.rrc_p5_valid(str(good))
    assert sources.validator_for(sources.SOURCES["rrc_wellbore"]) is sources.rrc_wellbore_valid
    assert sources.validator_for(sources.SOURCES["rrc_p5"]) is sources.rrc_p5_valid
    assert sources.summarize(sources.describe(str(p5), sources.SOURCES["rrc_p5"])) == "10999 records"


def test_the_permit_file_validator_reads_the_gzip_to_its_end_and_checks_the_records(tmp_path):
    import gzip

    one = "01" + "0" * 508
    two = "02" + "0" * 508
    body = "".join(f"{one}\r\n{two}\r\n" for _ in range(1000)).encode()
    good = tmp_path / "daf802.txt.gz"
    with gzip.open(good, "wb") as fh:
        fh.write(body)
    assert not sources.rrc_permits_valid(str(good))  # a real file is over 1 GB: this one is too small
    cut = tmp_path / "cut.gz"
    cut.write_bytes(good.read_bytes()[:300])
    assert not sources.rrc_permits_valid(str(cut)) and not sources.rrc_permits_valid(str(tmp_path / "missing.gz"))
    assert sources.validator_for(sources.SOURCES["rrc_permits"]) is sources.rrc_permits_valid
    assert sources.permits_file({"daf804.txt.gz", "daf802.txt.gz"}) == "daf802.txt.gz"
    with pytest.raises(RuntimeError, match="daf802.txt.gz is not among"):
        sources.permits_file({"daf804.txt.gz"})
    assert sources.summarize(sources.describe(str(good), sources.SOURCES["rrc_permits"])) == "1000 records"  # the permit records


def test_the_download_page_is_read_for_its_files_and_the_newest_wellbore_report_is_picked():
    html = (
        '<form id="fileList" name="fileList" method="post" action="/webclient/godrive/PublicGoDrive.xhtml">'
        "<a id=\"fileTable:0:j_id_2f\" href=\"#\" class=\"x\" onclick=\"PrimeFaces.addSubmitParam('fileList',{'fileTable:0:j_id_2f':'fileTable:0:j_id_2f'}).submit('fileList');return false;\">OG_WELLBORE_EWA_Report.csv</a>"
        "<a id=\"fileTable:1:j_id_2f\" href=\"#\" class=\"x\" onclick=\"PrimeFaces.addSubmitParam('fileList',{'fileTable:1:j_id_2f':'fileTable:1:j_id_2f'}).submit('fileList');return false;\">OG_WELLBORE_EWA_Report_2026-11-03.csv</a>"
        "<a id=\"fileTable:2:j_id_2f\" href=\"#\" class=\"x\" onclick=\"PrimeFaces.addSubmitParam('fileList',{'fileTable:2:j_id_2f':'fileTable:2:j_id_2f'}).submit('fileList');return false;\">OG_WELLBORE_EWA_Report_2026-12-02.csv</a>"
        '<input type="hidden" name="javax.faces.ViewState" id="j_id__v_0:javax.faces.ViewState:1" value="STATE1" autocomplete="off" /></form>'
    )
    files, action, state = sources.rrc_listing(html)
    assert action == "/webclient/godrive/PublicGoDrive.xhtml" and state == "STATE1" and files["OG_WELLBORE_EWA_Report.csv"] == "fileTable:0:j_id_2f"
    assert sources.newest_wellbore(set(files)) == "OG_WELLBORE_EWA_Report_2026-12-02.csv"  # not the undated one
    with pytest.raises(RuntimeError, match="no dated wellbore report"):
        sources.newest_wellbore({"OG_WELLBORE_EWA_Report.csv"})
    with pytest.raises(RuntimeError, match="layout changed"):
        sources.rrc_listing("<html></html>")
    with pytest.raises(RuntimeError, match="orf850.txt.gz is not among"):
        sources.p5_file({"orf850.ebc"})


class _Resp:
    def __init__(self, url, text="", body=b"", history=()):
        self.url, self.text, self._body, self.history = url, text, body, list(history)
        self.headers = {"content-length": str(len(body))} if body else {}

    def raise_for_status(self):
        pass

    def iter_content(self, n):
        yield self._body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass


def _fake_session(monkeypatch, post_url="https://mft.rrc.texas.gov/webclient/godrive/PublicGoDrive.xhtml", body=b"hello"):
    import requests

    page = (
        '<form id="fileList" name="fileList" method="post" action="/webclient/godrive/PublicGoDrive.xhtml">'
        "<a id=\"fileTable:3:j_id_2f\" href=\"#\" onclick=\"PrimeFaces.addSubmitParam('fileList',{'fileTable:3:j_id_2f':'fileTable:3:j_id_2f'}).submit('fileList');return false;\">orf850.txt.gz</a>"
        '<input type="hidden" name="javax.faces.ViewState" value="VS" /></form>'
    )
    posted = {}

    class Session:
        headers = {}

        def get(self, url, **kw):
            return _Resp("https://mft.rrc.texas.gov/webclient/godrive/PublicGoDrive.xhtml", text=page)

        def post(self, url, data=None, **kw):
            posted.update(url=url, data=data)
            return _Resp(post_url, body=body)

    monkeypatch.setattr(requests, "Session", Session)
    return posted


def test_an_rrc_file_is_posted_for_by_its_form_parameter_and_written_whole(tmp_path, monkeypatch):
    posted = _fake_session(monkeypatch)
    files = sources.SOURCES["rrc_p5"].fetch(str(tmp_path))
    assert files == [str(tmp_path / "orf850.txt.gz")] and (tmp_path / "orf850.txt.gz").read_bytes() == b"hello"
    assert posted["data"] == {"fileList_SUBMIT": "1", "javax.faces.ViewState": "VS", "fileTable:3:j_id_2f": "fileTable:3:j_id_2f"}
    assert "mft.rrc.texas.gov" in sources.NOTES["rrc_p5"] and "public" in sources.NOTES["rrc_p5"]


def test_an_rrc_download_that_leaves_the_commissions_host_is_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(sources.time, "sleep", lambda s: None)
    _fake_session(monkeypatch, post_url="https://elsewhere.example.com/file")
    with pytest.raises(RuntimeError, match="left mft.rrc.texas.gov"):
        sources.SOURCES["rrc_p5"].fetch(str(tmp_path))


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


def test_a_validator_waits_for_a_file_a_slow_volume_shows_late(tmp_path, monkeypatch):
    path = tmp_path / "late.json"
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        if len(sleeps) == 2:
            path.write_text('{"a": 1}')  # the Volume shows the file on the third look

    monkeypatch.setattr(sources.time, "sleep", sleep)
    assert sources.json_valid(str(path)) and len(sleeps) == 2


def test_a_validator_gives_up_on_a_file_that_never_shows_up(tmp_path, monkeypatch):
    monkeypatch.setattr(sources.time, "sleep", lambda s: None)
    for check in (sources.json_valid, sources.zip_tif_valid, sources.vector_valid, sources.geoparquet_valid):
        assert check(str(tmp_path / "never")) is False


def test_a_validator_does_not_retry_a_file_that_is_simply_bad(tmp_path, monkeypatch):
    bad = tmp_path / "bad.json"
    bad.write_text("{broken")
    sleeps = []
    monkeypatch.setattr(sources.time, "sleep", sleeps.append)
    assert sources.json_valid(str(bad)) is False and sleeps == []


def test_an_arcgis_server_with_no_count_is_noted_as_such(tmp_path, monkeypatch):
    class Fake:
        def __init__(self, url, layer, out_sr=4326):
            pass

        def download(self, bbox, out_path, page_size=1000, strict_count=True):
            open(out_path, "w").write("{}")
            return {"path": out_path, "features": 7, "pages": 1, "server_count": None}

    import databricks.labs.gbx.sample as sample

    monkeypatch.setattr(sample, "ArcGisFeatureDownloader", Fake)
    sources.SOURCES["wells_tx"].fetch(str(tmp_path))
    assert sources.NOTES["wells_tx"] == "server gave no count, paged 7"


# --- Overture: the bbox read and the metadata, on synthetic parts ----------------------------------------------------


def _overture_part(path, boxes, geo_bbox):
    """A parquet part shaped like Overture's: an id, a `bbox` struct, a geometry and `geo` metadata."""
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    table = pa.table(
        {
            "id": [f"r{i}" for i in range(len(boxes))],
            "bbox": pa.array(
                [{"xmin": b[0], "ymin": b[1], "xmax": b[2], "ymax": b[3]} for b in boxes],
                pa.struct(
                    [("xmin", pa.float64()), ("ymin", pa.float64()), ("xmax", pa.float64()), ("ymax", pa.float64())]
                ),
            ),
            "geometry": [b"\x01"] * len(boxes),
        }
    )
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["LineString"], "bbox": list(geo_bbox)}},
    }
    pq.write_table(table.replace_schema_metadata({"geo": json.dumps(geo)}), path, row_group_size=2)


def test_the_overture_fetch_keeps_rows_in_the_basin_and_declares_their_bbox(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    import pyarrow.fs as pafs
    import pyarrow.parquet as pq

    w, s, e, n = sources.BASIN_BBOX
    inside_a = (w + 0.1, s + 0.1, w + 0.2, s + 0.2)
    inside_b = (e - 0.3, n - 0.3, e - 0.1, n - 0.1)
    touching = (w - 1.0, s + 0.5, w + 0.05, s + 0.6)  # crosses the west edge: meets the basin
    outside = (w - 5.0, s - 5.0, w - 4.0, s - 4.0)
    part1, part2 = str(tmp_path / "p1.parquet"), str(tmp_path / "p2.parquet")
    _overture_part(part1, [outside, inside_a, touching], (-180, 20, -100, 31))
    _overture_part(part2, [inside_b, outside], (-112, 29, -97, 35))
    monkeypatch.setattr(sources, "_overture_source", lambda: (pafs.LocalFileSystem(), [part1, part2], "2026-10-21.0"))
    sources.NOTES.pop("overture_roads", None)

    files = sources.fetch_overture_roads(str(tmp_path / "out"))

    assert files == [str(tmp_path / "out" / "overture_roads.parquet")]  # one file
    table = pq.read_table(files[0])
    assert sorted(table.column("id").to_pylist()) == [
        "r0",
        "r1",
        "r2",
    ]  # inside_b, inside_a, touching: not the outside ones
    geo = json.loads(table.schema.metadata[b"geo"])["columns"]["geometry"]
    assert geo["bbox"] == [touching[0], inside_a[1], inside_b[2], inside_b[3]]  # the kept rows' extent, not the part's
    assert geo["geometry_types"] == ["LineString"] and geo["encoding"] == "WKB"
    assert sources.geoparquet_valid(files[0])
    assert sources.NOTES["overture_roads"] == "release 2026-10-21.0; 3 segments"


def test_an_overture_basin_with_no_rows_is_a_failure(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    import pyarrow.fs as pafs

    part = str(tmp_path / "p.parquet")
    _overture_part(part, [(-120.0, 10.0, -119.0, 11.0)], (-120, 10, -119, 11))
    monkeypatch.setattr(sources, "_overture_source", lambda: (pafs.LocalFileSystem(), [part], "r"))
    with pytest.raises(OSError, match="no Overture segment"):
        sources.fetch_overture_roads(str(tmp_path / "out"))


def test_the_overture_fetch_holds_one_part_at_a_time_and_writes_the_file_whole(tmp_path, monkeypatch):
    pytest.importorskip("pyarrow")
    import pyarrow as pa
    import pyarrow.fs as pafs
    import pyarrow.parquet as pq

    from databricks.labs.gbx.sample import _volume_io as V

    w, s, e, n = sources.BASIN_BBOX
    p1, p2 = str(tmp_path / "p1.parquet"), str(tmp_path / "p2.parquet")
    _overture_part(p1, [(w + 0.1, s + 0.1, w + 0.2, s + 0.2)], (-180, 20, -100, 31))
    _overture_part(p2, [(e - 0.3, n - 0.3, e - 0.1, n - 0.1)], (-112, 29, -97, 35))
    monkeypatch.setattr(sources, "_overture_source", lambda: (pafs.LocalFileSystem(), [p1, p2], "r"))

    def boom(*a, **k):
        raise AssertionError("every part was held in memory at once")

    monkeypatch.setattr(pa, "concat_tables", boom)
    wrote = []
    real = V.copy_whole
    monkeypatch.setattr(V, "copy_whole", lambda a, b: (wrote.append(b), real(a, b)))
    files = sources.fetch_overture_roads(str(tmp_path / "out"))
    assert pq.read_table(files[0]).num_rows == 2
    assert len(wrote) == 1 and ".gbx_scratch" in wrote[0]  # the Volume copy goes through the whole-file write


def test_an_rrc_stream_error_leaves_no_local_copy_on_any_try(tmp_path, monkeypatch):
    import requests

    monkeypatch.setattr(sources.time, "sleep", lambda s: None)
    made = []
    from databricks.labs.gbx.pyrx.core import local_temp

    real = local_temp.new_local_temp_dir
    monkeypatch.setattr(local_temp, "new_local_temp_dir", lambda prefix: made.append(real(prefix)) or made[-1])
    _fake_session(monkeypatch)

    class Boom(_Resp):
        def iter_content(self, n):
            yield b"part"
            raise requests.exceptions.ChunkedEncodingError("cut")

    page_post = requests.Session.post

    def post(self, url, data=None, **kw):
        page_post(self, url, data=data, **kw)
        return Boom("https://mft.rrc.texas.gov/webclient/godrive/PublicGoDrive.xhtml", body=b"hello")

    monkeypatch.setattr(requests.Session, "post", post)
    with pytest.raises(requests.exceptions.ChunkedEncodingError):
        sources.SOURCES["rrc_p5"].fetch(str(tmp_path))
    assert len(made) == 3 and not any(os.path.exists(d) for d in made)  # 3 tries, none leaked


def test_the_water_api_key_comes_from_the_shared_secret_and_stays_out_of_urls_and_errors(monkeypatch, capsys):
    """The land task's USGS source reads the key with `transformations/_usgs.read_key` (once), sends it in the header and redacts errors."""
    import types

    from transformations import _usgs

    key = "k3y-Value-0123456789"
    monkeypatch.setattr(sources, "_WATER_KEY", [])
    monkeypatch.setattr(sources, "USGS_KEY_SECRET", "strata/usgs-api-key")
    seen = []
    monkeypatch.setattr(_usgs, "read_key", lambda secret, **kw: (seen.append(secret) or key, "KEY the Water Data API key is the secret strata/usgs-api-key"))
    calls = []

    def ok(url, params=None, headers=None, timeout=None):
        calls.append((url, params, headers))
        return types.SimpleNamespace(status_code=200, json=lambda: {"features": []}, raise_for_status=lambda: None)

    assert sources._water_get(f"{sources.WATER_API}/collections/x/items", {"f": "json"}, get=ok) == {"features": []}
    sources._water_get(f"{sources.WATER_API}/collections/x/items", {"f": "json"}, get=ok)
    url, params, headers = calls[-1]
    assert headers[_usgs.KEY_HEADER] == key and key not in url and key not in str(params) and seen == ["strata/usgs-api-key"]
    out = capsys.readouterr().out
    assert out.count("KEY ") == 1 and key not in out

    def boom(url, params=None, headers=None, timeout=None):
        raise ConnectionError(f"failed {url}?api_key={key} {headers}")

    with pytest.raises(RuntimeError) as e:
        sources._water_get(f"{sources.WATER_API}/collections/x/items", get=boom)
    assert key not in str(e.value) and "<redacted>" in str(e.value)

    def bad(url, params=None, headers=None, timeout=None):
        def fail():
            raise RuntimeError(f"403 Client Error for url: {url}?api_key={key}")

        return types.SimpleNamespace(status_code=403, json=lambda: {}, raise_for_status=fail)

    with pytest.raises(RuntimeError) as e:
        sources._water_get(f"{sources.WATER_API}/collections/x/items", get=bad)
    assert key not in str(e.value)


def test_no_key_runs_anonymously_with_one_line_and_a_fix():
    from transformations import _usgs

    class NoSecret:
        def get(self, scope, key):
            raise RuntimeError("Secret does not exist")

    import types

    key, line = _usgs.read_key("strata/usgs-api-key", dbutils=types.SimpleNamespace(secrets=NoSecret()), env={})
    assert key is None and "anonymously" in line and "Fix" in line
    assert _usgs.read_key("", env={"USGS_API_KEY": "abc"})[0] == "abc"
    assert _usgs.headers(None) == _usgs.UA and _usgs.headers("abc")[_usgs.KEY_HEADER] == "abc"
