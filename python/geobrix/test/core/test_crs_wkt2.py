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


# Dutch RD with a null datum shift: PROJ names it EPSG:28992 at 70%, but it is another CRS (about 180 m away across the
# Netherlands). A UTM string with a shifted +x_0 is NOT one: PROJ ignores +x_0 under +proj=utm.
NEAR = (
    "+proj=sterea +lat_0=52.15616055555555 +lon_0=5.38763888888889 +k=0.9999079 +x_0=155000 +y_0=463000 "
    "+ellps=bessel +towgs84=0,0,0,0,0,0,0 +units=m +no_defs"
)
NEIGHBOUR = "EPSG:28992"


def test_exact_canonical_names_only_an_exact_authority():
    assert crs_to_exact_canonical(None) is None
    assert crs_to_exact_canonical(resolve_crs("EPSG:5070")) == "EPSG:5070"
    # crs_to_canonical (a 70% match) names Dutch RD with a null datum shift EPSG:28992; that is another CRS
    assert crs_to_canonical(resolve_crs(NEAR)) == NEIGHBOUR
    exact = crs_to_exact_canonical(resolve_crs(NEAR))
    assert exact.startswith("PROJCS[") or exact.startswith("PROJCRS[")
    assert crs_equal(exact, NEAR) and not crs_equal(exact, NEIGHBOUR)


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


def test_exact_canonical_of_a_near_match_is_its_wkt_with_the_shift():
    out = crs_to_exact_canonical(resolve_crs(NEAR))
    assert "towgs84" in out.lower() and not out.startswith("EPSG:")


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


# ── an EPSG CRS spelled as ESRI or authority-less WKT keeps its code (PROJ identifies it at 100%) ──


def _esri_wkt(code):
    return PyCRS.from_epsg(code).to_wkt("WKT1_ESRI")


def _no_authority_wkt(code):
    import re

    wkt = PyCRS.from_epsg(code).to_wkt("WKT1_GDAL")
    return re.sub(r',AUTHORITY\["[^"]*","[^"]*"\]', "", wkt)


@pytest.mark.parametrize("code", [3035, 2193, 31467])
def test_exact_canonical_of_the_esri_wkt_of_an_epsg_crs_is_its_code(code):
    assert crs_to_exact_canonical(resolve_crs(_esri_wkt(code))) == f"EPSG:{code}"


@pytest.mark.parametrize("code", [3035, 2193, 31467])
def test_exact_canonical_of_wkt_without_authority_nodes_is_its_code(code):
    wkt = _no_authority_wkt(code)
    assert "AUTHORITY" not in wkt
    assert crs_to_exact_canonical(resolve_crs(wkt)) == f"EPSG:{code}"


# every near match: PROJ's default match names a code, the CRS is another one, so the WKT is returned
NEAR_MATCHES = {
    "towgs84": "+proj=aea +lat_0=23 +lon_0=-96 +lat_1=29.5 +lat_2=45.5 +x_0=0 +y_0=0 +ellps=GRS80 +towgs84=0,0,0,0,0,0,0 +units=m +no_defs",
    "rd_null_shift": NEAR,
    "grs80_utm_without_datum": "+proj=utm +zone=18 +ellps=GRS80 +units=m +no_defs",
    "airy_bng_without_datum": "+proj=tmerc +lat_0=49 +lon_0=-2 +k=0.9996012717 +x_0=400000 +y_0=-100000 +ellps=airy +units=m +no_defs",
    "projected_axis_neu": "+proj=utm +zone=33 +datum=WGS84 +units=m +axis=neu +no_defs",
}


@pytest.mark.parametrize("name", list(NEAR_MATCHES))
def test_a_near_match_is_still_its_wkt(name):
    crs = resolve_crs(NEAR_MATCHES[name])
    assert crs.to_authority() is not None  # PROJ names a code at 70% ...
    assert crs.to_authority(confidence_threshold=100) is None  # ... and not at 100%
    out = crs_to_exact_canonical(crs)
    assert not out.startswith(("EPSG:", "ESRI:")) and crs_equal(out, NEAR_MATCHES[name])


@pytest.mark.parametrize(
    "src",
    [
        "+proj=utm +zone=33 +datum=WGS84 +units=us-ft +no_defs",
        "+proj=longlat +datum=WGS84 +pm=paris +no_defs",
        "+proj=longlat +ellps=WGS84 +towgs84=1,2,3,0,0,0,0 +no_defs",
    ],
    ids=["us_ft", "prime_meridian_paris", "towgs84_longlat"],
)
def test_other_near_matches_are_never_given_a_code(src):
    assert not crs_to_exact_canonical(resolve_crs(src)).startswith(("EPSG:", "ESRI:"))


def test_nad27_and_nad83_keep_their_own_codes():
    assert (
        crs_to_exact_canonical(
            resolve_crs("+proj=utm +zone=18 +datum=NAD27 +units=m +no_defs")
        )
        == "EPSG:26718"
    )
    assert (
        crs_to_exact_canonical(
            resolve_crs("+proj=utm +zone=18 +datum=NAD83 +units=m +no_defs")
        )
        == "EPSG:26918"
    )
