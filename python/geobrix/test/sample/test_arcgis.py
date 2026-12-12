"""Offline unit tests for ArcGisFeatureDownloader (injected _get; no network)."""

from __future__ import annotations

import json

import pytest

from databricks.labs.gbx.sample import arcgis
from databricks.labs.gbx.sample.arcgis import ArcGisFeatureDownloader

SERVICE = "https://example/arcgis/rest/services/X/FeatureServer"
BBOX = (-104, 31, -103, 32)


def _page(n, start, more):
    feats = [
        {
            "type": "Feature",
            "properties": {"id": start + i},
            "geometry": {"type": "Point", "coordinates": [0, 0]},
        }
        for i in range(n)
    ]
    return {
        "type": "FeatureCollection",
        "features": feats,
        "properties": {"exceededTransferLimit": more},
    }


def _count(params, total):
    """The answer of a ``returnCountOnly`` request, or None for a page request."""
    return {"count": total} if params.get("returnCountOnly") else None


def test_pages_until_server_stops(tmp_path):
    calls = []

    def get(url, params):
        if params.get("returnCountOnly"):
            return {"count": 4}
        calls.append(params["resultOffset"])
        off = params["resultOffset"]
        return _page(2, off, more=off < 2)

    d = ArcGisFeatureDownloader(SERVICE, _get=get)
    r = d.download(BBOX, str(tmp_path / "x.geojson"), page_size=2)
    assert r["features"] == 4 and r["pages"] == 2 and calls == [0, 2]
    gj = json.loads((tmp_path / "x.geojson").read_text())
    assert gj["type"] == "FeatureCollection"
    assert [f["properties"]["id"] for f in gj["features"]] == [0, 1, 2, 3]
    assert r["path"] == str(tmp_path / "x.geojson")


def test_pages_without_count_answer(tmp_path):
    """The fake of the task text: it answers every request as a page."""
    calls = []

    def get(url, params):
        off = params["resultOffset"]
        calls.append(off)
        return _page(2, off, more=off < 2)

    d = ArcGisFeatureDownloader(SERVICE, _get=get)
    with pytest.warns(UserWarning, match="not cross-checked"):
        r = d.download(BBOX, str(tmp_path / "x.geojson"), page_size=2)
    assert r["features"] == 4 and calls == [0, 2]


def test_request_parameters(tmp_path):
    seen = []

    def get(url, params):
        seen.append((url, dict(params)))
        return _count(params, 1) or _page(1, 0, more=False)

    ArcGisFeatureDownloader(SERVICE, layer=3, where="id>0", _get=get).download(
        (-1, -2, 3, 4), str(tmp_path / "a.geojson"), page_size=7
    )
    url, p = seen[0]
    assert url == SERVICE + "/3/query"
    assert p["f"] == "geojson" and p["where"] == "id>0"
    assert p["geometry"] == "-1,-2,3,4"
    assert p["geometryType"] == "esriGeometryEnvelope" and p["inSR"] == "4326"
    assert p["spatialRel"] == "esriSpatialRelIntersects" and p["outFields"] == "*"
    assert p["resultOffset"] == 0 and p["resultRecordCount"] == 7
    assert p["outSR"] == 4326


def _crs_get(meta, seen):
    """A fake service whose layer metadata is ``meta``; ``seen`` records every request."""

    def get(url, params):
        seen.append((url, dict(params)))
        if not url.endswith("/query"):
            return meta
        return _count(params, 1) or _page(1, 0, more=False)

    return get


def _page_requests(seen):
    return [p for u, p in seen if u.endswith("/query") and "resultOffset" in p]


def test_out_sr_none_reads_the_layer_crs_and_asks_for_it(tmp_path):
    seen = []
    meta = {"sourceSpatialReference": {"wkid": 26913, "latestWkid": 26913}}
    out = tmp_path / "a.geojson"
    ArcGisFeatureDownloader(
        SERVICE, layer=2, out_sr=None, _get=_crs_get(meta, seen)
    ).download((0, 0, 1, 1), str(out))
    assert seen[0] == (SERVICE + "/2", {"f": "json"})  # the metadata, first
    assert _page_requests(seen)[0]["outSR"] == 26913
    crs = json.loads(out.read_text())["crs"]
    assert crs["properties"]["name"] == "urn:ogc:def:crs:EPSG::26913"


def test_out_sr_none_prefers_latest_wkid_then_the_extent(tmp_path):
    seen = []
    meta = {"sourceSpatialReference": {"wkid": 102100, "latestWkid": 3857}}
    ArcGisFeatureDownloader(SERVICE, out_sr=None, _get=_crs_get(meta, seen)).download(
        (0, 0, 1, 1), str(tmp_path / "a.geojson")
    )
    assert _page_requests(seen)[0]["outSR"] == 3857
    seen.clear()
    meta = {"extent": {"spatialReference": {"wkid": 2277}}}
    out = tmp_path / "b.geojson"
    ArcGisFeatureDownloader(SERVICE, out_sr=None, _get=_crs_get(meta, seen)).download(
        (0, 0, 1, 1), str(out)
    )
    assert _page_requests(seen)[0]["outSR"] == 2277
    assert json.loads(out.read_text())["crs"]["properties"]["name"].endswith(
        "EPSG::2277"
    )


def test_web_mercator_wkids_become_3857(tmp_path):
    for wkid in (102100, 102113, 900913):
        seen = []
        out = tmp_path / f"{wkid}.geojson"
        meta = {"extent": {"spatialReference": {"wkid": wkid}}}
        ArcGisFeatureDownloader(
            SERVICE, out_sr=None, _get=_crs_get(meta, seen)
        ).download((0, 0, 1, 1), str(out))
        assert _page_requests(seen)[0]["outSR"] == 3857
        assert json.loads(out.read_text())["crs"]["properties"]["name"] == (
            "urn:ogc:def:crs:EPSG::3857"
        )


def test_an_esri_only_wkid_is_named_esri(tmp_path):
    seen = []
    out = tmp_path / "e.geojson"
    meta = {"sourceSpatialReference": {"wkid": 102003}}  # USA Contiguous Albers (Esri)
    ArcGisFeatureDownloader(SERVICE, out_sr=None, _get=_crs_get(meta, seen)).download(
        (0, 0, 1, 1), str(out)
    )
    assert _page_requests(seen)[0]["outSR"] == 102003
    assert json.loads(out.read_text())["crs"]["properties"]["name"] == (
        "urn:ogc:def:crs:ESRI::102003"
    )


def test_out_sr_none_without_a_wkid_raises(tmp_path):
    get = _crs_get({"extent": {"spatialReference": {"wkt": "PROJCS[...]"}}}, [])
    with pytest.raises(RuntimeError, match="Fix: pass out_sr"):
        ArcGisFeatureDownloader(SERVICE, out_sr=None, _get=get).download(
            (0, 0, 1, 1), str(tmp_path / "x.geojson")
        )
    assert not (tmp_path / "x.geojson").exists()


def test_out_sr_4326_reads_no_metadata_and_writes_no_crs(tmp_path):
    seen = []
    out = tmp_path / "w.geojson"
    ArcGisFeatureDownloader(SERVICE, _get=_crs_get({}, seen)).download(
        (0, 0, 1, 1), str(out)
    )
    assert all(u.endswith("/query") for u, _ in seen)
    assert "crs" not in json.loads(out.read_text())


def test_explicit_out_sr_is_named_in_the_file(tmp_path):
    seen = []
    out = tmp_path / "a.geojson"
    ArcGisFeatureDownloader(SERVICE, out_sr=102100, _get=_crs_get({}, seen)).download(
        (0, 0, 1, 1), str(out)
    )
    assert _page_requests(seen)[0]["outSR"] == 3857
    crs = json.loads(out.read_text())["crs"]
    assert crs["properties"]["name"] == "urn:ogc:def:crs:EPSG::3857"


def test_a_3857_file_reads_back_with_its_crs(tmp_path):
    """The crs member the downloader writes is one GDAL reads: EPSG:3857, metres."""
    pyogrio = pytest.importorskip("pyogrio")
    out = tmp_path / "m.geojson"

    def get(url, params):
        if params.get("returnCountOnly"):
            return {"count": 1}
        gj = _page(1, 0, more=False)
        gj["features"][0]["geometry"]["coordinates"] = [-11534000.0, 3940000.0]
        return gj

    ArcGisFeatureDownloader(SERVICE, out_sr=102100, _get=get).download(
        (0, 0, 1, 1), str(out)
    )
    assert pyogrio.read_info(str(out))["crs"] == "EPSG:3857"


def test_the_page_cap_stops_a_server_that_ignores_the_offset(tmp_path):
    calls = []

    def get(url, params):
        if params.get("returnCountOnly"):
            return {"count": 2}
        calls.append(params["resultOffset"])
        return _page(2, 0, more=True)

    out = tmp_path / "x.geojson"
    with pytest.raises(RuntimeError, match="after 3 pages"):
        ArcGisFeatureDownloader(SERVICE, _get=get).download(
            (0, 0, 1, 1), str(out), page_size=2, max_pages=3
        )
    assert len(calls) == 3 and not out.exists()


def test_failed_page_leaves_no_partial_file(tmp_path):
    def get(url, params):
        if params.get("returnCountOnly"):
            return {"count": 4}
        if params["resultOffset"] > 0:
            raise IOError("503")
        return _page(2, 0, more=True)

    out = tmp_path / "x.geojson"
    with pytest.raises(IOError):
        ArcGisFeatureDownloader(SERVICE, _get=get).download(
            (0, 0, 1, 1), str(out), page_size=2
        )
    assert not out.exists()
    assert not any(tmp_path.iterdir()) or all(
        p.name.startswith(".") for p in tmp_path.iterdir()
    )


def test_failed_download_keeps_an_earlier_file(tmp_path):
    out = tmp_path / "x.geojson"
    out.write_text("old")

    def get(url, params):
        raise IOError("503")

    with pytest.raises(IOError):
        ArcGisFeatureDownloader(SERVICE, _get=get).download((0, 0, 1, 1), str(out))
    assert out.read_text() == "old"


def test_short_download_fails_against_server_count(tmp_path):
    def get(url, params):
        return _count(params, 9) or _page(2, 0, more=False)

    out = tmp_path / "x.geojson"
    with pytest.raises(RuntimeError, match="server reports 9"):
        ArcGisFeatureDownloader(SERVICE, _get=get).download((0, 0, 1, 1), str(out))
    assert not out.exists()


def test_strict_count_is_the_default_and_refuses_a_longer_page_total(tmp_path):
    def get(url, params):
        return _count(params, 1) or _page(2, 0, more=False)

    out = tmp_path / "x.geojson"
    with pytest.raises(RuntimeError, match="server reports 1") as exc:
        ArcGisFeatureDownloader(SERVICE, _get=get).download((0, 0, 1, 1), str(out))
    assert "strict_count=False" in str(exc.value)
    assert not out.exists()


@pytest.mark.parametrize("server_count", [1, 9])
def test_strict_count_false_warns_with_both_numbers_and_writes_the_file(
    tmp_path, server_count
):
    def get(url, params):
        return _count(params, server_count) or _page(2, 0, more=False)

    out = tmp_path / "x.geojson"
    with pytest.warns(UserWarning, match=rf"paged 2 features.*counts {server_count}"):
        r = ArcGisFeatureDownloader(SERVICE, _get=get).download(
            (0, 0, 1, 1), str(out), strict_count=False
        )
    assert r["features"] == 2 and r["server_count"] == server_count
    assert len(json.loads(out.read_text())["features"]) == 2


def test_strict_count_false_stays_quiet_when_the_counts_agree(tmp_path):
    import warnings

    def get(url, params):
        return _count(params, 2) or _page(2, 0, more=False)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        r = ArcGisFeatureDownloader(SERVICE, _get=get).download(
            (0, 0, 1, 1), str(tmp_path / "x.geojson"), strict_count=False
        )
    assert r["server_count"] == 2


def test_service_error_is_raised(tmp_path):
    def get(url, params):
        return {"error": {"code": 400, "message": "Invalid query"}}

    with pytest.raises(RuntimeError, match="Invalid query"):
        ArcGisFeatureDownloader(SERVICE, _get=get).download(
            (0, 0, 1, 1), str(tmp_path / "x.geojson")
        )


def test_discover_returns_server_count():
    seen = []

    def get(url, params):
        seen.append(dict(params))
        return {"count": 1201}

    assert ArcGisFeatureDownloader(SERVICE, _get=get).discover(BBOX) == 1201
    assert seen[0]["returnCountOnly"] == "true" and "resultOffset" not in seen[0]


def test_discover_reads_geojson_count_form():
    def get(url, params):
        return {"properties": {"count": 7}, "features": []}

    assert ArcGisFeatureDownloader(SERVICE, _get=get).discover(BBOX) == 7


def test_discover_fails_when_no_count():
    with pytest.raises(RuntimeError, match="Fix:"):
        ArcGisFeatureDownloader(SERVICE, _get=lambda u, p: {}).discover(BBOX)


def test_empty_result_writes_empty_collection(tmp_path):
    def get(url, params):
        return _count(params, 0) or _page(0, 0, more=False)

    out = tmp_path / "e.geojson"
    r = ArcGisFeatureDownloader(SERVICE, _get=get).download((0, 0, 1, 1), str(out))
    assert r["features"] == 0 and json.loads(out.read_text())["features"] == []


def test_creates_parent_folder_and_accepts_dbfs_scheme(tmp_path):
    def get(url, params):
        return _count(params, 1) or _page(1, 0, more=False)

    out = tmp_path / "a" / "b" / "x.geojson"
    r = ArcGisFeatureDownloader(SERVICE, _get=get).download(
        (0, 0, 1, 1), "file:" + str(out)
    )
    assert out.exists() and r["path"] == str(out)


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com/arcgis/rest/services/X/FeatureServer",
        "file:///etc/passwd",
        "ftp://example.com/X/FeatureServer",
        "example.com/X/FeatureServer",
    ],
)
def test_refuses_a_non_https_service(url):
    with pytest.raises(ValueError, match="https"):
        ArcGisFeatureDownloader(url, _get=lambda u, p: {})


def test_default_get_refuses_a_private_host():
    """The default fetch goes through the host guard: a loopback service is refused."""
    from databricks.labs.gbx.core._http import RefusedHref

    d = ArcGisFeatureDownloader(
        "https://127.0.0.1/arcgis/rest/services/X/FeatureServer"
    )
    with pytest.raises(RefusedHref):
        d.discover(BBOX)


def test_rejects_unknown_format(tmp_path):
    with pytest.raises(ValueError, match="fmt"):
        ArcGisFeatureDownloader(SERVICE, _get=lambda u, p: {}).download(
            BBOX, str(tmp_path / "x"), fmt="shp"
        )


def test_refuses_a_service_url_that_ends_in_query():
    with pytest.raises(ValueError, match="Fix: pass the service root"):
        ArcGisFeatureDownloader(SERVICE + "/0/query", _get=lambda u, p: {})
    d = ArcGisFeatureDownloader(SERVICE + "/", layer=2, _get=lambda u, p: {})
    assert d._url == SERVICE + "/2/query"


def test_wells_reuses_the_shared_helpers():
    from databricks.labs.gbx.sample import wells

    assert wells._default_get is arcgis._default_get
    assert wells._more_pages is arcgis._more_pages
    assert arcgis._more_pages({"exceededTransferLimit": True})
    assert arcgis._more_pages({"properties": {"exceededTransferLimit": True}})
    assert not arcgis._more_pages({"properties": {}})


def test_a_page_that_fails_is_tried_again_and_the_file_is_written_whole(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(arcgis, "_sleep", lambda s: None)
    calls = {"n": 0}
    seen_offsets = []

    def get(url, params):
        if params.get("returnCountOnly"):
            return {"count": 4}
        off = params["resultOffset"]
        seen_offsets.append(off)
        if (
            off == 2 and calls["n"] < 2
        ):  # page 2 fails twice: a dropped connection, then a 503
            calls["n"] += 1
            raise ConnectionError("reset")
        return _page(2, off, more=off < 2)

    r = ArcGisFeatureDownloader(SERVICE, _get=get).download(
        BBOX, str(tmp_path / "x.geojson"), page_size=2
    )
    assert r["features"] == 4 and seen_offsets == [
        0,
        2,
        2,
        2,
    ]  # page 1 was not fetched again
    assert (tmp_path / "x.geojson").stat().st_size > 0
    assert not (tmp_path / ".gbx_scratch").exists()


def test_a_page_that_keeps_failing_raises_and_leaves_no_file(tmp_path, monkeypatch):
    monkeypatch.setattr(arcgis, "_sleep", lambda s: None)

    def get(url, params):
        if params.get("returnCountOnly"):
            return {"count": 4}
        raise TimeoutError("read timed out")

    with pytest.raises(TimeoutError):
        ArcGisFeatureDownloader(SERVICE, _get=get).download(
            BBOX, str(tmp_path / "x.geojson"), page_size=2
        )
    assert not (tmp_path / "x.geojson").exists()


def test_the_geojson_goes_to_the_volume_by_the_whole_file_write(tmp_path, monkeypatch):
    from databricks.labs.gbx.sample import _volume_io as V

    wrote = []
    real = V.copy_whole

    def spy(src, dst):
        wrote.append(dst)
        real(src, dst)

    monkeypatch.setattr(V, "copy_whole", spy)

    def get(url, params):
        return _count(params, 1) or _page(1, 0, more=False)

    ArcGisFeatureDownloader(SERVICE, _get=get).download(
        BBOX, str(tmp_path / "x.geojson")
    )
    assert len(wrote) == 1 and ".gbx_scratch" in wrote[0]


def test_a_200_with_a_busy_error_member_is_tried_again(tmp_path, monkeypatch):
    monkeypatch.setattr(arcgis, "_sleep", lambda s: None)
    n = {"k": 0}

    def get(url, params):
        if params.get("returnCountOnly"):
            return {"count": 2}
        n["k"] += 1
        if n["k"] <= 2:  # ArcGIS says busy inside a 200
            return {"error": {"code": 503, "message": "Service busy"}}
        return _page(2, 0, more=False)

    r = ArcGisFeatureDownloader(SERVICE, _get=get).download(
        BBOX, str(tmp_path / "x.geojson")
    )
    assert r["features"] == 2 and n["k"] == 3

    def bad_layer(url, params):  # a real error (code 400) is not retried
        n["k"] += 1
        return {"error": {"code": 400, "message": "Invalid query"}}

    n["k"] = 0
    with pytest.raises(RuntimeError, match="Invalid query"):
        ArcGisFeatureDownloader(SERVICE, _get=bad_layer).download(
            BBOX, str(tmp_path / "y.geojson")
        )
    assert n["k"] <= 2  # the count probe and one page
