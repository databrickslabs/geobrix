"""EiaPipelinesDownloader: the two EIA pipeline layers to two GeoJSON files (offline; the FeatureServer is faked)."""

import json

import pytest

from databricks.labs.gbx.sample.eia_pipelines import (
    CRUDE_URL,
    GAS_URL,
    EiaPipelinesDownloader,
)

BOX = (-104, 30, -100, 33)


def _line(i, **props):
    return {
        "type": "Feature",
        "properties": {"objectid": i, **props},
        "geometry": {
            "type": "LineString",
            "coordinates": [[-102.0 + i, 31.0], [-101.0 + i, 32.0]],
        },
    }


class _Server:
    """Two FeatureServers as ``f=geojson`` answers them: one page, the count apart, no metadata call."""

    def __init__(self, crude=2, gas=2):
        self.n = {CRUDE_URL: crude, GAS_URL: gas}
        self.calls = []

    def __call__(self, url, params):
        self.calls.append((url, dict(params)))
        base = url.rsplit("/0", 1)[0]
        n = self.n[base]
        if params.get("returnCountOnly"):
            return {"count": n}
        return {
            "type": "FeatureCollection",
            "features": [_line(i, name=f"p{i}") for i in range(n)],
        }


def test_writes_both_files_and_counts(tmp_path):
    srv = _Server(crude=2, gas=3)
    got = EiaPipelinesDownloader(_get=srv).download(BOX, str(tmp_path))
    assert got == {"crude_oil_pipelines": 2, "natural_gas_pipelines": 3}
    crude = json.loads((tmp_path / "crude_oil_pipelines.geojson").read_text())
    gas = json.loads((tmp_path / "natural_gas_pipelines.geojson").read_text())
    assert crude["type"] == "FeatureCollection" and len(crude["features"]) == 2
    assert (
        len(gas["features"]) == 3
        and gas["features"][0]["geometry"]["type"] == "LineString"
    )
    urls = {c[0] for c in srv.calls}
    assert urls == {CRUDE_URL + "/0/query", GAS_URL + "/0/query"}


def test_the_service_urls_are_the_dot_geo_layers():
    assert (
        CRUDE_URL
        == "https://geo.dot.gov/server/rest/services/Hosted/Crude_Oil_Pipelines_US_EIA/FeatureServer"
    )
    assert (
        GAS_URL
        == "https://geo.dot.gov/server/rest/services/Hosted/Natural_Gas_Pipelines_US_EIA/FeatureServer"
    )


def test_the_box_goes_to_the_server_in_wgs84(tmp_path):
    srv = _Server()
    EiaPipelinesDownloader(_get=srv).download(BOX, str(tmp_path))
    page = [p for _, p in srv.calls if not p.get("returnCountOnly")][0]
    assert (
        page["geometry"] == "-104,30,-100,33"
        and page["inSR"] == "4326"
        and page["outSR"] == 4326
    )


def test_an_empty_box_writes_empty_collections(tmp_path):
    got = EiaPipelinesDownloader(_get=_Server(crude=0, gas=0)).download(
        (0, 0, 1, 1), str(tmp_path)
    )
    assert got == {"crude_oil_pipelines": 0, "natural_gas_pipelines": 0}
    for name in ("crude_oil_pipelines", "natural_gas_pipelines"):
        gj = json.loads((tmp_path / f"{name}.geojson").read_text())
        assert gj["type"] == "FeatureCollection" and gj["features"] == []


def test_out_dir_is_made(tmp_path):
    out = tmp_path / "a" / "b"
    EiaPipelinesDownloader(_get=_Server()).download(BOX, str(out))
    assert (out / "crude_oil_pipelines.geojson").is_file()


def test_a_bad_box_is_refused_before_any_request(tmp_path):
    srv = _Server()
    with pytest.raises(ValueError, match="bbox.*Fix:"):
        EiaPipelinesDownloader(_get=srv).download((-104, 30, -100), str(tmp_path))
    assert srv.calls == []


@pytest.mark.parametrize(
    "box", [(-100, 30, -104, 33), (-104, 33, -100, 30), (-104, 30, -104, 33)]
)
def test_a_box_that_is_not_west_south_east_north_is_refused_before_any_request(
    tmp_path, box
):
    srv = _Server()
    with pytest.raises(ValueError, match="bbox.*west.*Fix:"):
        EiaPipelinesDownloader(_get=srv).download(box, str(tmp_path))
    assert srv.calls == []
    assert not list(tmp_path.iterdir())
