"""crs_to_wkt2: the canonical WKT2 form written as proj:wkt2."""

import pytest
from pyproj import CRS as PyCRS

from databricks.labs.gbx.core.crs import (
    crs_equal,
    crs_to_canonical,
    crs_to_exact_canonical,
    crs_to_wkt2,
    resolve_crs,
)


@pytest.mark.parametrize("src", [4326, "EPSG:4326", resolve_crs("EPSG:4326")])
def test_geographic_forms_agree(src):
    text = crs_to_wkt2(src)
    assert text.startswith("GEOGCRS[") and 'ID["EPSG",4326]' in text


def test_projected_and_esri_keep_their_authority():
    assert crs_to_wkt2("EPSG:3857").startswith("PROJCRS[")
    assert "ESRI" in crs_to_wkt2("ESRI:54008")


def test_authority_less_lambert_is_wkt2():
    hrrr = "+proj=lcc +lat_1=38.5 +lat_2=38.5 +lat_0=38.5 +lon_0=-97.5 +a=6371229 +b=6371229 +units=m +no_defs"
    text = crs_to_wkt2(hrrr)
    assert text.startswith(("PROJCRS[", "BOUNDCRS[")) and "Lambert" in text


def test_garbage_raises_with_fix():
    with pytest.raises(ValueError, match="Fix:"):
        crs_to_wkt2("not a crs")


NEAR = "+proj=utm +zone=33 +datum=WGS84 +x_0=500100 +units=m +no_defs"


def test_exact_canonical_names_only_an_exact_authority():
    assert crs_to_exact_canonical(None) is None
    assert crs_to_exact_canonical(resolve_crs("EPSG:5070")) == "EPSG:5070"
    # crs_to_canonical (a 70% match) names a UTM zone with a shifted false easting EPSG:32633; that is another CRS
    assert crs_to_canonical(resolve_crs(NEAR)) == "EPSG:32633"
    exact = crs_to_exact_canonical(resolve_crs(NEAR))
    assert exact.startswith("PROJCS[") or exact.startswith("PROJCRS[")
    assert crs_equal(exact, NEAR) and not crs_equal(exact, "EPSG:32633")


HRAP4 = "+proj=stere +lat_0=90 +lat_ts=60 +lon_0=-105 +k=1 +x_0=0 +y_0=0 +a=6371200 +b=6371200 +units=m +no_defs"


def _wkts_of_5070():
    p = PyCRS.from_epsg(5070)
    return [p.to_wkt(v) for v in ("WKT1_GDAL", "WKT1_ESRI", "WKT2_2019")]


@pytest.mark.parametrize(
    "src,expected",
    [
        ("EPSG:4326", "EPSG:4326"),
        ("EPSG:32633", "EPSG:32633"),
        ("EPSG:5070", "EPSG:5070"),
        (3857, "EPSG:3857"),
        ("ESRI:54008", "ESRI:54008"),
        # the same CRS under another spelling keeps its code
        ("+proj=longlat +datum=WGS84 +no_defs", "EPSG:4326"),
        ("+proj=utm +zone=33 +datum=WGS84 +units=m +no_defs", "EPSG:32633"),
    ],
)
def test_exact_canonical_names_an_equivalent_authority(src, expected):
    assert crs_to_exact_canonical(resolve_crs(src)) == expected


@pytest.mark.parametrize("wkt", _wkts_of_5070(), ids=["wkt1_gdal", "wkt1_esri", "wkt2"])
def test_exact_canonical_of_wkt_forms_of_5070(wkt):
    assert crs_to_exact_canonical(resolve_crs(wkt)) == "EPSG:5070"


def test_exact_canonical_of_a_near_match_is_its_wkt_with_the_offset():
    out = crs_to_exact_canonical(resolve_crs(NEAR))
    assert "500100" in out and not out.startswith("EPSG:")


def test_exact_canonical_of_an_authority_less_crs_is_wkt():
    out = crs_to_exact_canonical(resolve_crs(HRAP4))
    assert out.startswith(("PROJCS[", "PROJCRS[")) and crs_equal(out, HRAP4)


def test_exact_canonical_does_not_go_through_the_transformer_key(monkeypatch):
    # a cache key has its own rule (100% match); the identity written into data is judged by equivalence
    from databricks.labs.gbx.core import crs as core_crs

    def boom(_):
        raise AssertionError("crs_to_exact_canonical must not use _transformer_key")

    monkeypatch.setattr(core_crs, "_transformer_key", boom)
    assert core_crs.crs_to_exact_canonical(resolve_crs("EPSG:4326")) == "EPSG:4326"


def test_crs_equal_axis_order_counts_by_default_and_not_when_asked():
    # +proj=longlat is lon/lat; EPSG:4326 is lat/lon. As raster data both are x=lon, y=lat.
    ll = "+proj=longlat +datum=WGS84 +no_defs"
    assert crs_equal(ll, "EPSG:4326") is False
    assert crs_equal(ll, "EPSG:4326", ignore_axis_order=True) is True
