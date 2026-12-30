import pytest

from chicago import crosswalk as cw

# ---- families -------------------------------------------------------------------------------------------------


def test_overture_truck_gas_station_with_loves_brand_is_a_truck_stop():
    rec = {"taxonomy": "truck_gas_station", "brand": "Love's Travel Stop", "name": "Love's #352"}
    assert cw.family("overture", rec) == "truck_stop"


def test_overture_truck_stop_taxonomy_is_a_truck_stop_without_a_brand():
    assert cw.family("overture", {"taxonomy": "truck_stop", "brand": None, "name": "Joe's Diesel"}) == "truck_stop"


def test_overture_chain_under_gas_station_or_repair_is_found_by_brand():
    assert (
        cw.family("overture", {"taxonomy": "gas_station", "brand": "Pilot Travel Centers", "name": "Pilot"})
        == "truck_stop"
    )
    assert (
        cw.family("overture", {"taxonomy": "truck_repair", "brand": "TravelCenters of America", "name": "TA"})
        == "truck_stop"
    )
    assert (
        cw.family("overture", {"taxonomy": "gas_station", "brand": None, "name": "TA Paulsboro #0529"}) == "truck_stop"
    )
    assert (
        cw.family("overture", {"taxonomy": "convenience_store", "brand": None, "name": "Flying J Travel Center"})
        == "truck_stop"
    )


def test_overture_plain_gas_station_is_fuel_and_a_scale_is_nothing():
    assert cw.family("overture", {"taxonomy": "gas_station", "brand": "Shell", "name": "Shell"}) == "fuel"
    assert cw.family("overture", {"taxonomy": "truck_gas_station", "brand": None, "name": "CAT Scale"}) is None


def test_overture_a_brand_word_in_an_unrelated_category_is_not_a_truck_stop():
    assert cw.family("overture", {"taxonomy": "flight_school", "brand": None, "name": "Pilot Training Center"}) is None


def test_overture_parking_rest_area_and_truck_parking():
    assert cw.family("overture", {"taxonomy": "parking", "brand": None, "name": "I-80 Rest Area"}) == "rest_area"
    assert cw.family("overture", {"taxonomy": "parking_lot", "brand": None, "name": "Truck Parking"}) == "truck_parking"
    assert cw.family("overture", {"taxonomy": "parking", "brand": None, "name": "Joe's Garage"}) is None


def test_overture_ev_and_warehouse():
    assert (
        cw.family("overture", {"taxonomy": "ev_charging_station", "brand": None, "name": "ChargePoint"})
        == "ev_charging"
    )
    assert cw.family("overture", {"taxonomy": "warehouse", "brand": None, "name": "ACME Logistics"}) == "warehouse"
    assert (
        cw.family("overture", {"taxonomy": "motor_freight_trucking", "brand": None, "name": "ABC Freight"})
        == "warehouse"
    )
    assert cw.family("overture", {"taxonomy": "restaurant", "brand": None, "name": "Diner"}) is None


def test_osm_tags():
    assert cw.family("osm", {"highway": "rest_area"}) == "rest_area"
    assert cw.family("osm", {"amenity": "parking", "hgv": "designated"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking", "hgv": "yes"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking", "capacity:hgv": "12"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking"}) is None
    assert cw.family("osm", {"amenity": "charging_station"}) == "ev_charging"
    assert cw.family("osm", {"amenity": "fuel", "hgv": "yes", "brand": "Love's"}) == "truck_stop"
    assert cw.family("osm", {"amenity": "fuel", "hgv": "yes", "name": "Corner Gas"}) == "fuel"
    assert cw.family("osm", {"highway": "services", "hgv": "yes", "name": "Des Plaines Oasis"}) == "rest_area"
    assert cw.family("osm", {"highway": "services", "brand": "Pilot"}) == "truck_stop"


def test_atp_spiders_and_the_fixed_providers():
    assert cw.family("atp", {"spider": "loves_us"}) == "truck_stop"
    assert cw.family("atp", {"spider": "pilot_flying_j"}) == "truck_stop"
    assert cw.family("atp", {"spider": "travelcenters_of_america_us"}) == "truck_stop"
    assert cw.family("atp", {"spider": "road_ranger_us"}) == "truck_stop"
    assert cw.family("atp", {"spider": "kwik_trip"}) == "fuel"
    assert cw.family("ntad", {}) == "truck_parking"
    assert cw.family("tpims", {}) == "truck_parking"
    assert cw.family("afdc", {}) == "ev_charging"


def test_chicago_licences_by_licence_type():
    assert cw.family("chicago_licences", {"license_description": "Filling Station"}) == "fuel"
    assert cw.family("chicago_licences", {"license_description": "Wholesale Food Establishment"}) == "warehouse"
    assert cw.family("chicago_licences", {"license_description": "Commercial Garage"}) is None


def test_unknown_provider_is_an_error():
    with pytest.raises(ValueError, match="provider"):
        cw.family("nope", {})


def test_every_family_is_one_of_the_six():
    for rec in ({"taxonomy": "truck_stop"}, {"taxonomy": "gas_station"}, {"taxonomy": "warehouse"}):
        assert cw.family("overture", rec) in cw.FAMILIES


# ---- the SQL CASE is the same rule as the Python one ---------------------------------------------------------------

OVERTURE_CASES = [
    ("truck_gas_station", "Love's Travel Stop", "Love's #352"),
    ("truck_stop", None, "Joe's Diesel"),
    ("gas_station", "Pilot Travel Centers", "Pilot"),
    ("truck_repair", "TravelCenters of America", "TA"),
    ("gas_station", None, "TA Paulsboro #0529"),
    ("convenience_store", None, "Flying J Travel Center"),
    ("gas_station", "Shell", "Shell"),
    ("truck_gas_station", None, "CAT Scale"),
    ("flight_school", None, "Pilot Training Center"),
    ("parking", None, "I-80 Rest Area"),
    ("parking_lot", None, "Truck Parking"),
    ("parking", None, "Joe's Garage"),
    ("ev_charging_station", None, "ChargePoint"),
    ("warehouse", None, "ACME Logistics"),
    ("motor_freight_trucking", None, "ABC Freight"),
    ("restaurant", None, "Diner"),
    ("travel_service", None, "Welcome Center"),
    ("gas_station", "Road Ranger", None),
    ("gas_station", "Kwik Trip", "Kwik Trip #123"),
    ("fueling_station", None, "Speedway"),
]


def test_family_sql_overture_agrees_with_family(spark):
    rows = [(i, t, b, n) for i, (t, b, n) in enumerate(OVERTURE_CASES)]
    df = spark.createDataFrame(rows, "i int, taxonomy string, brand string, name string")
    out = df.selectExpr("i", f"{cw.family_sql_overture('taxonomy', 'brand', 'name')} AS fam").collect()
    got = {r["i"]: r["fam"] for r in out}
    for i, (t, b, n) in enumerate(OVERTURE_CASES):
        assert got[i] == cw.family("overture", {"taxonomy": t, "brand": b, "name": n}), (t, b, n)


def test_family_sql_overture_default_columns_are_overture_places_fields():
    sql = cw.family_sql_overture()
    assert "taxonomy.primary" in sql and "brand.names.primary" in sql and "names.primary" in sql


# ---- normalisers -----------------------------------------------------------------------------------------------


def test_store_name_variants_have_one_name_norm():
    a = cw.norm_name("LOVES TRAVEL STOP #352")
    b = cw.norm_name("Love's #352")
    assert a == b == "loves 352"


def test_pilot_and_flying_j_are_one_brand():
    assert cw.norm_brand("Pilot Travel Centers") == cw.norm_brand("Flying J") == cw.norm_brand("Pilot Flying J")


def test_norm_brand_of_other_brands_is_plain_text():
    assert cw.norm_brand("Kwik Trip") == "kwik trip"
    assert cw.norm_brand("Caf\u00e9 & Gas") == "cafe and gas"
    assert cw.norm_brand(None) is None
    assert cw.norm_brand("  ") is None


def test_norm_name_keeps_the_place_after_the_brand():
    assert cw.norm_name("Pilot Travel Center - Alsip") == "pilot flying j alsip"
    assert cw.norm_name("TA Paulsboro #0529") == "ta paulsboro 0529"


def test_norm_name_of_empty_is_none():
    assert cw.norm_name(None) is None
    assert cw.norm_name("...") is None


def test_norm_address_abbreviates_street_words():
    assert cw.norm_address("1234 North Main Street") == "1234 n main st"
    assert cw.norm_address("1234 N. Main St.") == "1234 n main st"
    assert cw.norm_address("5 W Jackson Boulevard, Suite 200") == "5 w jackson blvd"
    assert cw.norm_address(None) is None


def test_house_number():
    assert cw.house_number("1234 N. Main St.") == "1234"
    assert cw.house_number("  77 Wacker Dr") == "77"
    assert cw.house_number("I-80 Exit 45") is None
    assert cw.house_number(None) is None


def test_brand_variants_are_normalised_keys():
    for k, v in cw.BRAND_VARIANTS.items():
        assert k == k.lower() and "'" not in k and v == v.lower()
