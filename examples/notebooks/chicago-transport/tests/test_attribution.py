import pytest

from chicago import attribution


def test_credit_names_the_sources_in_order():
    assert attribution.credit("OSM", "CMAP") == f"{attribution.OSM} | {attribution.CMAP}"


def test_credit_drops_a_repeated_source():
    assert attribution.credit("OSM", "OSM") == attribution.OSM


def test_credit_texts_match_the_source_terms():
    assert attribution.OSM == "\u00a9 OpenStreetMap contributors"
    assert attribution.CMAP == "Source: CMAP"
    assert "USDA Farm Service Agency" in attribution.NAIP
    assert "USGS" in attribution.USGS_3DEP
    assert "NOAA" in attribution.NOAA_HRRR


def test_credit_refuses_an_unknown_key():
    with pytest.raises(KeyError):
        attribution.credit("NOPE")
