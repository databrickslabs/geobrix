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


def test_chicago_credit_and_the_disclaimer_the_city_asks_for():
    assert "City of Chicago" in attribution.credit("CHICAGO")
    assert "makes no claims as to the content, accuracy, timeliness, or completeness" in attribution.CHICAGO_DISCLAIMER
    assert attribution.CHICAGO_DISCLAIMER.startswith("This site provides applications using data")


def test_ntad_credit_names_the_bureau_of_transportation_statistics():
    assert "Bureau of Transportation Statistics" in attribution.credit("NTAD")
