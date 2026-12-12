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


def test_out_sr_none_keeps_service_crs(tmp_path):
    seen = {}

    def get(url, params):
        seen.update(params)
        return _count(params, 1) or _page(1, 0, more=False)

    ArcGisFeatureDownloader(SERVICE, out_sr=None, _get=get).download(
        (0, 0, 1, 1), str(tmp_path / "a.geojson")
    )
    assert "outSR" not in seen


def test_out_sr_is_named_in_the_file(tmp_path):
    def get(url, params):
        return _count(params, 1) or _page(1, 0, more=False)

    out = tmp_path / "a.geojson"
    ArcGisFeatureDownloader(SERVICE, out_sr=3857, _get=get).download(
        (0, 0, 1, 1), str(out)
    )
    crs = json.loads(out.read_text())["crs"]
    assert crs["properties"]["name"] == "urn:ogc:def:crs:EPSG::3857"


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


def test_query_url_forms():
    assert arcgis._query_url(SERVICE + "/", 2) == SERVICE + "/2/query"
    assert arcgis._query_url(SERVICE + "/5/query", 0) == SERVICE + "/5/query"


def test_wells_reuses_the_shared_helpers():
    from databricks.labs.gbx.sample import wells

    assert wells._default_get is arcgis._default_get
    assert wells._more_pages is arcgis._more_pages
    assert arcgis._more_pages({"exceededTransferLimit": True})
    assert arcgis._more_pages({"properties": {"exceededTransferLimit": True}})
    assert not arcgis._more_pages({"properties": {}})
