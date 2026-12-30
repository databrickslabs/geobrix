import pytest

from chicago import atp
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
        cw.family("overture", {"taxonomy": "gas_station", "brand": "TravelCenters of America", "name": "TA"})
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
    assert cw.family("overture", {"taxonomy": "parking", "brand": None, "name": "Joe's Garage"}) == "car_parking"


def test_overture_parking_without_a_truck_word_is_a_car_lot():
    assert cw.family("overture", {"taxonomy": "parking_lot", "brand": None, "name": "Ravinia Lot B"}) == "car_parking"
    assert cw.family("overture", {"taxonomy": "parking", "brand": None, "name": None}) == "car_parking"
    assert cw.family("overture", {"taxonomy": "parking_lot", "brand": None, "name": "Semi Lot"}) == "truck_parking"


def test_overture_ev_and_warehouse():
    assert (
        cw.family("overture", {"taxonomy": "ev_charging_station", "brand": None, "name": "ChargePoint"})
        == "ev_charging"
    )
    assert cw.family("overture", {"taxonomy": "warehouse", "brand": None, "name": "ACME Logistics"}) == "warehouse"
    assert cw.family("overture", {"taxonomy": "motor_freight_trucking", "brand": None, "name": "ABC Freight"}) is None
    assert cw.family("overture", {"taxonomy": "restaurant", "brand": None, "name": "Diner"}) is None


def test_overture_freight_businesses_are_warehouses_only_with_a_facility_word():
    for taxonomy in ("freight_and_cargo_service", "motor_freight_trucking", "freight_forwarding_agency"):
        assert cw.family("overture", {"taxonomy": taxonomy, "brand": None, "name": "Krumma Trucking"}) is None
        assert cw.family("overture", {"taxonomy": taxonomy, "brand": None, "name": "Walmart Dc 7078"}) == "warehouse"
        assert cw.family("overture", {"taxonomy": taxonomy, "brand": None, "name": "D C Cartage"}) == "warehouse"
        assert cw.family("overture", {"taxonomy": taxonomy, "brand": "Acme Storage", "name": "Acme"}) == "warehouse"
    assert (
        cw.family("overture", {"taxonomy": "freight_and_cargo_service", "brand": None, "name": "BMM Logistics"}) is None
    )
    assert cw.family("overture", {"taxonomy": "distribution_service", "brand": None, "name": "Sysco"}) == "warehouse"


def test_osm_tags():
    assert cw.family("osm", {"highway": "rest_area"}) == "rest_area"
    assert cw.family("osm", {"amenity": "parking", "hgv": "designated"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking", "hgv": "yes", "name": "Truck Parking"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking", "capacity:hgv": "12"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking"}) is None
    assert cw.family("osm", {"amenity": "charging_station"}) == "ev_charging"
    assert cw.family("osm", {"amenity": "fuel", "hgv": "yes", "brand": "Love's"}) == "truck_stop"
    assert cw.family("osm", {"amenity": "fuel", "hgv": "yes", "name": "Corner Gas"}) == "fuel"
    assert cw.family("osm", {"highway": "services", "hgv": "yes", "name": "Des Plaines Oasis"}) == "rest_area"
    assert cw.family("osm", {"highway": "services", "brand": "Pilot"}) == "truck_stop"


def test_osm_hgv_yes_alone_is_not_truck_parking():
    # `hgv=yes` says heavy vehicles may enter, not that the lot is for them: a signal beyond the tag is needed.
    assert cw.family("osm", {"amenity": "parking", "hgv": "yes"}) is None
    assert cw.family("osm", {"amenity": "parking", "hgv": "yes", "capacity": "300"}) is None
    assert cw.family("osm", {"amenity": "parking", "hgv": "yes", "capacity:hgv": "8"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking", "hgv": "yes", "name": "Trailer Drop Lot"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking", "hgv": "designated"}) == "truck_parking"


def test_osm_car_parking_needs_a_stated_capacity_of_twenty_and_no_heavy_vehicle_tag():
    assert cw.family("osm", {"amenity": "parking", "capacity": "20"}) == "car_parking"
    assert cw.family("osm", {"amenity": "parking", "capacity": "350", "hgv": "no"}) == "car_parking"
    assert cw.family("osm", {"amenity": "parking", "capacity": "19"}) is None
    assert cw.family("osm", {"amenity": "parking", "capacity": "many"}) is None
    assert cw.family("osm", {"amenity": "parking", "capacity": "40", "hgv": "yes"}) is None
    assert cw.family("osm", {"amenity": "parking", "capacity": "40", "hgv": "designated"}) == "truck_parking"
    assert cw.family("osm", {"amenity": "parking", "capacity": "40", "capacity:hgv": "5"}) == "truck_parking"


def test_a_brand_word_is_a_truck_stop_only_in_context():
    """Every record here is a real Overture place that the first brand rule called a truck stop."""
    fuel = [
        ("convenience_store", None, "Petro Mart"),
        ("gas_station", "Petro-Canada", "Petro-Canada"),
        ("gas_station", None, "MFA Oil Petro-Card 24"),
        ("gas_station", "Marathon", "MS Petro Anderson"),
        ("convenience_store", None, "Petro-Mart"),
        ("gas_station", None, "American Petro"),
        ("convenience_store", None, "Love's Country Stores"),
        ("gas_station", "Trillium Energy Solutions", "CNG-Love's Alternative Energy"),
        ("gas_station", "Love's Alternative Energy", "Trillium - 1004"),
    ]
    for taxonomy, brand, name in fuel:
        got = cw.family("overture", {"taxonomy": taxonomy, "brand": brand, "name": name})
        assert got in ("fuel", None) and got != "truck_stop", (brand, name)
    not_stops = [
        ("convenience_store", None, "Pilot Electric Vehicle Charging Station"),
        ("gas_station", None, "Pilot EV Charging Station"),
        ("gas_station", "Pilot Flying J", "Pilot Flying J Truck Care Service Center"),
        ("gas_station", "TravelCenters-TA-Petro", "TA Truck Service"),
        ("truck_repair", "TravelCenters-TA-Petro", "TA Truck Service"),
        ("truck_repair", None, "Love's Truck Care"),
        ("truck_repair", None, "TA Trans Repair Shop"),
        ("gas_station", "Roady's", "Sapp Bros Service Center"),
    ]
    for taxonomy, brand, name in not_stops:
        got = cw.family("overture", {"taxonomy": taxonomy, "brand": brand, "name": name})
        assert got != "truck_stop", (brand, name)


def test_the_chains_are_still_truck_stops_by_their_real_names():
    stops = [
        ("convenience_store", None, "Love's Travel Stop"),
        ("gas_station", "Love's Travel Stops & Country Stores", "Love's Travel Stop"),
        ("gas_station", None, "Loves Truck Stop"),
        ("gas_station", None, "Love's #766 Travel Stop - Atkinson"),
        ("gas_station", "Pilot Flying J", "Pilot Travel Center"),
        ("gas_station", None, "Pilot"),
        ("gas_station", None, "Indianapolis Pilot Truck Stop / Hole in the Wall"),
        ("convenience_store", None, "Flying J Travel Center"),
        ("gas_station", "Petro", "Petro Gaston #0537"),
        ("travel_service", None, "Petro Travel Plaza"),
        ("gas_station", "TravelCenters-TA-Petro", "Petro Travel Center"),
        ("gas_station", "TA", "TA Effingham #0035"),
        ("gas_station", "Gulf", "TA Express Wayne"),
        ("gas_station", "Road Ranger", "Road Ranger"),
        ("truck_gas_station", "ONE9", "ONE9 Travel Center"),
    ]
    for taxonomy, brand, name in stops:
        assert cw.family("overture", {"taxonomy": taxonomy, "brand": brand, "name": name}) == "truck_stop", (
            brand,
            name,
        )


def test_osm_brand_rule_shares_the_context():
    assert cw.family("osm", {"amenity": "fuel", "name": "Petro Mart"}) == "fuel"
    assert cw.family("osm", {"amenity": "fuel", "brand": "Pilot", "name": "Pilot Travel Center"}) == "truck_stop"
    assert cw.family("osm", {"highway": "services", "name": "Pilot Truck Care Service Center"}) == "rest_area"


def test_atp_speedco_is_a_service_centre_not_a_stop():
    assert cw.family("atp", {"spider": "loves_us", "name": "Speedco"}) is None
    assert cw.family("atp", {"spider": "loves_us", "name": "Love's Travel Stop"}) == "truck_stop"
    assert cw.family("atp", {"spider": "loves_us"}) == "truck_stop"


def test_atp_spiders_and_the_fixed_providers():
    assert cw.family("atp", {"spider": "loves_us"}) == "truck_stop"
    assert cw.family("atp", {"spider": "pilot_flying_j"}) == "truck_stop"
    assert cw.family("atp", {"spider": "travelcenters_of_america_us"}) == "truck_stop"
    assert cw.family("atp", {"spider": "road_ranger_us"}) == "truck_stop"
    assert cw.family("atp", {"spider": "kwik_trip"}) == "fuel"
    assert cw.family("ntad", {}) == "truck_parking"
    assert cw.family("tpims", {}) == "truck_parking"
    assert cw.family("afdc", {}) == "ev_charging"


def test_atp_charging_spiders_are_ev_charging_and_keep_their_names():
    # a charging network's own name carries "EV" or "charging"; that must not turn it into a not-a-stop record
    for sp in ("blink", "red_e", "electrify_america_us", "shell_recharge", "flo_ca_us"):
        assert cw.family("atp", {"spider": sp}) == "ev_charging", sp
    assert cw.family("atp", {"spider": "blink", "name": "Blink EV charging"}) == "ev_charging"
    assert cw.family("atp", {"spider": "electrify_america_us", "name": "Electrify America Charging Station"}) == (
        "ev_charging"
    )
    # a charger on a truck-stop spider is still not a stop
    assert cw.family("atp", {"spider": "loves_us", "name": "Love's EV Charging"}) is None


def test_atp_charging_spiders_are_the_spiders_the_fetch_reads():
    assert set(atp.CHARGING_SPIDERS) == {"blink", "red_e", "electrify_america_us", "shell_recharge", "flo_ca_us"}
    assert set(atp.SPIDERS) == set(atp.TRUCK_SPIDERS) | set(atp.CHARGING_SPIDERS)
    assert set(atp.SPIDERS) == set(cw.ATP_FAMILY)  # every spider the fetch reads has a family, and no other has


def test_atp_brand_of_a_charging_spider_fills_a_missing_brand_only():
    assert cw.atp_brand("electrify_america_us", None) == "Electrify America"
    assert cw.atp_brand("red_e", "  ") == "Red E"
    assert cw.atp_brand("blink", "Blink Charging") == "Blink Charging"
    assert cw.atp_brand("loves_us", None) is None  # a truck-stop spider keeps what its file says


def test_chicago_licences_by_licence_type():
    assert cw.family("chicago_licences", {"license_description": "Filling Station"}) == "fuel"
    assert cw.family("chicago_licences", {"license_description": "Wholesale Food Establishment"}) == "warehouse"
    assert cw.family("chicago_licences", {"license_description": "Commercial Garage"}) is None


def test_unknown_provider_is_an_error():
    with pytest.raises(ValueError, match="provider"):
        cw.family("nope", {})


def test_every_family_is_one_of_the_seven():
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
    # an empty brand is no brand: both forms read the text of the non-empty parts only
    ("gas_station", "", "TA Paulsboro #0529"),
    ("gas_station", "   ", "TA Paulsboro #0529"),
    ("convenience_store", "", "Pilot"),
    ("gas_station", "TA", ""),
    # false positives of the first brand rule
    ("convenience_store", None, "Petro Mart"),
    ("gas_station", "Petro-Canada", "Petro-Canada"),
    ("gas_station", "Petro", "Petro Gaston #0537"),
    ("convenience_store", None, "Pilot Electric Vehicle Charging Station"),
    ("truck_repair", "TravelCenters-TA-Petro", "TA Truck Service"),
    ("convenience_store", None, "Love's Country Stores"),
    ("gas_station", None, "Love's Travel Stop"),
    ("gas_station", None, "Love's Truck Care"),
    # freight businesses and parking
    ("freight_and_cargo_service", None, "Krumma Trucking"),
    ("freight_and_cargo_service", None, "Walmart Dc 7078"),
    ("freight_forwarding_agency", "Acme Storage", "Acme"),
    ("distribution_service", None, "Sysco"),
    ("parking_lot", None, "Ravinia Lot B"),
    ("parking", None, None),
]


def test_family_sql_overture_agrees_with_family(spark):
    rows = [(i, t, b, n) for i, (t, b, n) in enumerate(OVERTURE_CASES)]
    df = spark.createDataFrame(rows, "i int, taxonomy string, brand string, name string")
    out = df.selectExpr("i", f"{cw.family_sql_overture('taxonomy', 'brand', 'name')} AS fam").collect()
    assert any(r["fam"] == "car_parking" for r in out) and any(r["fam"] == "warehouse" for r in out)
    got = {r["i"]: r["fam"] for r in out}
    for i, (t, b, n) in enumerate(OVERTURE_CASES):
        assert got[i] == cw.family("overture", {"taxonomy": t, "brand": b, "name": n}), (t, b, n)


def test_family_sql_atp_agrees_with_family(spark):
    cases = [
        ("loves_us", "Speedco"),
        ("loves_us", "Love's Travel Stop"),
        ("loves_us", None),
        ("kwik_trip", "Kwik Trip #1"),
        ("pilot_flying_j", "Pilot Travel Center"),
        ("blink", "Blink EV charging"),
        ("electrify_america_us", None),
        ("loves_us", "Love's EV Charging"),
        ("nope", "x"),
    ]
    df = spark.createDataFrame([(i, sp, n) for i, (sp, n) in enumerate(cases)], "i int, spider string, name string")
    out = {r["i"]: r["fam"] for r in df.selectExpr("i", f"{cw.family_sql_atp('spider', 'name')} AS fam").collect()}
    for i, (sp, n) in enumerate(cases):
        assert out[i] == cw.family("atp", {"spider": sp, "name": n}), (sp, n)


def test_atp_brand_sql_agrees_with_atp_brand(spark):
    cases = [
        ("electrify_america_us", None),
        ("red_e", "  "),
        ("blink", "Blink Charging"),
        ("loves_us", None),
        ("nope", ""),
    ]
    df = spark.createDataFrame([(i, sp, b) for i, (sp, b) in enumerate(cases)], "i int, spider string, brand string")
    out = {r["i"]: r["b"] for r in df.selectExpr("i", f"{cw.atp_brand_sql('spider', 'brand')} AS b").collect()}
    for i, (sp, b) in enumerate(cases):
        assert out[i] == cw.atp_brand(sp, b), (sp, b)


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
