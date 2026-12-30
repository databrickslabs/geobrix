"""The category crosswalk and the text normalisers that put every provider's records on one standard.

`family(provider, record)` gives the `category_family` of a record: one of `FAMILIES`, or None when the record is
not one of the stops the series studies (a garage, a flight school, a CAT scale). Each provider names its categories
its own way, so the record is the provider's own fields:

* `overture`: `taxonomy` (the primary taxonomy value), `brand`, `name`.
* `osm`: the element's tags.
* `atp`: `spider`, the All the Places spider the file came from.
* `chicago_licences`: `license_description`.
* `ntad`, `tpims` and `afdc` are one family each.

`family_sql_overture` is the same Overture rule as one SQL CASE, so a table of millions of places is classified
where it sits. The two forms share their regular expressions and category lists, and a test runs both on the same rows.

The normalisers (`norm_name`, `norm_brand`, `norm_address`, `house_number`) give the comparison keys the resolution
notebooks use: the same stop written two ways has one key.
"""

import re
import unicodedata

FAMILIES = ("truck_stop", "truck_parking", "rest_area", "ev_charging", "fuel", "warehouse")

# ---- the shared rules ------------------------------------------------------------------------------------------
# Regular expressions run on lower-case text with apostrophes removed (`_plain`). They use no backslash, so the same
# text is a Python pattern and a SQL string.

# Truck-stop chains. A name or brand that matches, in a fuel or travel category, is a truck stop whatever the category.
TRUCK_BRAND_RX = (
    "(^|[^a-z])(loves|pilot|flying j|petro|road ranger|sapp bros|one9|travelcenters|travel centers of america)"
    "([^a-z]|$)|^ta([^a-z]|$)|(^|[^a-z])ta (petro|travel|express)"
)
REST_AREA_RX = "rest area|rest stop|welcome center|service plaza|oasis"
TRUCK_PARKING_RX = "(^|[^a-z])(truck|trucks|trucker|truckers|trailer|trailers|semi|hgv|tractor)([^a-z]|$)"
SCALE_RX = "(^|[^a-z])scales?([^a-z]|$)"

# Overture `taxonomy.primary` values (the taxonomy replaced `categories`).
BRAND_GATE = (
    "gas_station",
    "fueling_station",
    "truck_gas_station",
    "convenience_store",
    "truck_stop",
    "travel_service",
    "truck_repair",
)
REST_GATE = ("parking", "parking_lot", "travel_service", "visitor_center")
PARKING = ("parking", "parking_lot")
FUEL = ("gas_station", "fueling_station", "truck_gas_station")
WAREHOUSE = (
    "warehouse",
    "distribution_service",
    "motor_freight_trucking",
    "freight_and_cargo_service",
    "freight_forwarding_agency",
)

# The spiders of All the Places the series reads (see `chicago.atp.SPIDERS`): each one is one chain.
ATP_FAMILY = {
    "pilot_flying_j": "truck_stop",
    "loves_us": "truck_stop",
    "travelcenters_of_america_us": "truck_stop",
    "road_ranger_us": "truck_stop",
    "kwik_trip": "fuel",
}

# City of Chicago business licences: the types that are stops. A garage or a valet licence says nothing about trucks.
LICENCE_FAMILY = {"Filling Station": "fuel", "Wholesale Food Establishment": "warehouse"}


def _plain(*parts):
    """Lower-case text of the non-empty parts with apostrophes removed, so Love's and Loves are one word."""
    text = " ".join(p for p in parts if p)
    return text.lower().replace("'", "").replace("\u2019", "")


def _overture(taxonomy, brand, name):
    plain = _plain(brand, name)
    if taxonomy == "truck_stop":
        return "truck_stop"
    if taxonomy in BRAND_GATE and re.search(TRUCK_BRAND_RX, plain):
        return "truck_stop"
    if taxonomy == "truck_gas_station" and re.search(SCALE_RX, plain):
        return None
    if taxonomy in REST_GATE and re.search(REST_AREA_RX, plain):
        return "rest_area"
    if taxonomy in PARKING and re.search(TRUCK_PARKING_RX, plain):
        return "truck_parking"
    if taxonomy == "ev_charging_station":
        return "ev_charging"
    if taxonomy in FUEL:
        return "fuel"
    if taxonomy in WAREHOUSE:
        return "warehouse"
    return None


def _osm(tags):
    plain = _plain(tags.get("brand"), tags.get("name"), tags.get("operator"))
    hgv = tags.get("hgv") in ("yes", "designated") or "capacity:hgv" in tags
    if tags.get("amenity") == "charging_station":
        return "ev_charging"
    if tags.get("highway") == "rest_area":
        return "rest_area"
    if tags.get("highway") == "services" or tags.get("amenity") == "fuel":
        if re.search(TRUCK_BRAND_RX, plain):
            return "truck_stop"
        return "rest_area" if tags.get("highway") == "services" else "fuel"
    if tags.get("amenity") == "parking" and hgv:
        return "truck_parking"
    return None


def family(provider, record):
    """The `category_family` of one provider record, or None. `provider` is one of the names in the module docstring."""
    if provider == "overture":
        return _overture(record.get("taxonomy"), record.get("brand"), record.get("name"))
    if provider == "osm":
        return _osm(record)
    if provider == "atp":
        return ATP_FAMILY.get(record.get("spider"))
    if provider == "chicago_licences":
        return LICENCE_FAMILY.get(record.get("license_description"))
    if provider in ("ntad", "tpims"):
        return "truck_parking"
    if provider == "afdc":
        return "ev_charging"
    raise ValueError(
        f"unknown provider {provider!r}. Fix: use overture, osm, atp, ntad, tpims, afdc or chicago_licences."
    )


def _in(col, values):
    return f"{col} IN ({', '.join(repr(v) for v in values)})"


def family_sql_overture(taxonomy="taxonomy.primary", brand="brand.names.primary", name="names.primary"):
    """The Overture rule of `family` as one SQL CASE over the Overture places columns (the defaults are their paths)."""
    plain = f"translate(lower(concat_ws(' ', {brand}, {name})), concat(chr(39), '\u2019'), '')"
    return (
        "CASE "
        f"WHEN {taxonomy} = 'truck_stop' THEN 'truck_stop' "
        f"WHEN {_in(taxonomy, BRAND_GATE)} AND {plain} RLIKE '{TRUCK_BRAND_RX}' THEN 'truck_stop' "
        f"WHEN {taxonomy} = 'truck_gas_station' AND {plain} RLIKE '{SCALE_RX}' THEN CAST(NULL AS STRING) "
        f"WHEN {_in(taxonomy, REST_GATE)} AND {plain} RLIKE '{REST_AREA_RX}' THEN 'rest_area' "
        f"WHEN {_in(taxonomy, PARKING)} AND {plain} RLIKE '{TRUCK_PARKING_RX}' THEN 'truck_parking' "
        f"WHEN {taxonomy} = 'ev_charging_station' THEN 'ev_charging' "
        f"WHEN {_in(taxonomy, FUEL)} THEN 'fuel' "
        f"WHEN {_in(taxonomy, WAREHOUSE)} THEN 'warehouse' "
        "END"
    )


# ---- normalisers ----------------------------------------------------------------------------------------------

# A brand written many ways, as its words after `_words`: the longest variant at the start of a name is the brand.
BRAND_VARIANTS = {
    "loves travel stops": "loves",
    "loves travel stop": "loves",
    "loves travel centers": "loves",
    "loves travel center": "loves",
    "loves country store": "loves",
    "pilot flying j travel centers": "pilot flying j",
    "pilot flying j travel center": "pilot flying j",
    "pilot flying j": "pilot flying j",
    "pilot travel centers": "pilot flying j",
    "pilot travel center": "pilot flying j",
    "pilot travel plaza": "pilot flying j",
    "flying j travel centers": "pilot flying j",
    "flying j travel center": "pilot flying j",
    "flying j travel plaza": "pilot flying j",
    "flying j": "pilot flying j",
    "pilot": "pilot flying j",
    "travelcenters of america": "ta",
    "travel centers of america": "ta",
    "ta travel centers": "ta",
    "ta travel center": "ta",
    "petro stopping centers": "petro",
    "petro stopping center": "petro",
    "road ranger travel centers": "road ranger",
    "road ranger travel center": "road ranger",
}
_VARIANTS_BY_LENGTH = sorted(((k.split(), v) for k, v in BRAND_VARIANTS.items()), key=lambda kv: -len(kv[0]))

_ADDRESS_WORDS = {
    "north": "n",
    "south": "s",
    "east": "e",
    "west": "w",
    "northeast": "ne",
    "northwest": "nw",
    "southeast": "se",
    "southwest": "sw",
    "street": "st",
    "avenue": "ave",
    "road": "rd",
    "boulevard": "blvd",
    "drive": "dr",
    "lane": "ln",
    "court": "ct",
    "parkway": "pkwy",
    "highway": "hwy",
    "place": "pl",
    "circle": "cir",
    "terrace": "ter",
    "trail": "trl",
}


def _words(s):
    """The words of `s`: accents folded, `&` as `and`, apostrophes dropped, anything but a letter or digit a gap."""
    if s is None:
        return []
    s = unicodedata.normalize("NFKD", str(s)).encode("ascii", "ignore").decode("ascii").lower()
    s = s.replace("&", " and ").replace("'", "").replace("`", "")
    return re.sub(r"[^a-z0-9]+", " ", s).split()


def _brand_prefix(words):
    """(canonical brand, number of words it covers) for the longest variant at the start of `words`, else (None, 0)."""
    for variant, canonical in _VARIANTS_BY_LENGTH:
        n = len(variant)
        if words[:n] == variant:
            return canonical, n
    return None, 0


def norm_name(s):
    """A name as a comparison key: the brand written one way, the place and the store number kept."""
    words = _words(s)
    if not words:
        return None
    canonical, n = _brand_prefix(words)
    if canonical:
        words = canonical.split() + words[n:]
    return " ".join(words)


def norm_brand(s):
    """A brand as a comparison key: the canonical brand when the text starts with a variant of it, else its words."""
    words = _words(s)
    if not words:
        return None
    canonical, _ = _brand_prefix(words)
    return canonical or " ".join(words)


def norm_address(s):
    """A street address as a comparison key: the part before a comma or `#`, lower case, street words abbreviated."""
    if s is None:
        return None
    s = re.split(r"[,#]|(?i:\b(?:suite|ste|unit|apt)\b)", str(s), maxsplit=1)[0]
    words = [_ADDRESS_WORDS.get(w, w) for w in _words(s)]
    return " ".join(words) or None


def house_number(s):
    """The number the address starts with (`1234` in `1234 N. Main St.`), else None."""
    m = re.match(r"\s*(\d+)\b", str(s)) if s is not None else None
    return m.group(1) if m else None
