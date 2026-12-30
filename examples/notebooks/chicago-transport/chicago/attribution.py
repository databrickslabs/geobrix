"""The credit line each source needs wherever its data appears on a map or in a figure."""

OSM = "\u00a9 OpenStreetMap contributors"
CMAP = "Source: CMAP"
NAIP = "Imagery: USDA Farm Service Agency, NAIP"
USGS_3DEP = "Elevation: USGS 3D Elevation Program (3DEP)"
NOAA_HRRR = "Weather: NOAA High-Resolution Rapid Refresh (HRRR)"
AFDC = "Charging stations: U.S. Department of Energy, Alternative Fuels Data Center"
HPMS = "Truck traffic: Federal Highway Administration, Highway Performance Monitoring System (HPMS)"
TPIMS = "Truck parking availability: state department of transportation TPIMS feeds"
CHICAGO = "Business licences: City of Chicago data portal (www.cityofchicago.org)"
CHICAGO_RIDEHAIL = "Ride-hail trips: City of Chicago data portal (www.cityofchicago.org)"
NTAD = "Bridges and freight network: U.S. DOT Bureau of Transportation Statistics, National Transportation Atlas Database (NTAD)"
OVERTURE = "Places and transportation: Overture Maps Foundation (\u00a9 OpenStreetMap contributors where OSM-derived)"

# The City of Chicago asks that anything built on its data shows this disclaimer where the data is used.
CHICAGO_DISCLAIMER = (
    "This site provides applications using data that has been modified for use from its original source, "
    "www.cityofchicago.org, the official website of the City of Chicago. The City of Chicago makes no claims as to the "
    "content, accuracy, timeliness, or completeness of any of the data provided at this site. The data provided at "
    "this site is subject to change at any time. It is understood that the data provided at this site is being used "
    "at one's own risk."
)

_KEYS = {
    "OSM": OSM,
    "CMAP": CMAP,
    "NAIP": NAIP,
    "USGS_3DEP": USGS_3DEP,
    "NOAA_HRRR": NOAA_HRRR,
    "AFDC": AFDC,
    "TPIMS": TPIMS,
    "HPMS": HPMS,
    "NTAD": NTAD,
    "OVERTURE": OVERTURE,
    "CHICAGO": CHICAGO,
    "CHICAGO_RIDEHAIL": CHICAGO_RIDEHAIL,
}


def credit(*keys):
    """One credit line for the given source keys (for example `credit("OSM", "CMAP")`), in the order given.

    A repeated source is named once. A map of Overture roads or places that come from OpenStreetMap passes
    `("OVERTURE", "OSM")`, so the OpenStreetMap line is always on it.
    """
    unknown = [k for k in keys if k not in _KEYS]
    if unknown:
        raise KeyError(f"unknown source key(s) {unknown}; known: {sorted(_KEYS)}")
    seen = []
    for k in keys:
        if _KEYS[k] not in seen:
            seen.append(_KEYS[k])
    return " | ".join(seen)
