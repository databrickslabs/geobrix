"""crs_to_wkt2: the canonical WKT2 form written as proj:wkt2."""

import pytest

from databricks.labs.gbx.core.crs import crs_to_wkt2, resolve_crs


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
