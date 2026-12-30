"""The credit line each source needs wherever its data appears on a map or in a figure."""

OSM = "\u00a9 OpenStreetMap contributors"
CMAP = "Source: CMAP"
NAIP = "Imagery: USDA Farm Service Agency, NAIP"
USGS_3DEP = "Elevation: USGS 3D Elevation Program (3DEP)"
NOAA_HRRR = "Weather: NOAA High-Resolution Rapid Refresh (HRRR)"
AFDC = "Charging stations: U.S. Department of Energy, Alternative Fuels Data Center"
TPIMS = "Truck parking availability: state department of transportation TPIMS feeds"
OVERTURE = "Places and transportation: Overture Maps Foundation (\u00a9 OpenStreetMap contributors where OSM-derived)"

_KEYS = {"OSM": OSM, "CMAP": CMAP, "NAIP": NAIP, "USGS_3DEP": USGS_3DEP, "NOAA_HRRR": NOAA_HRRR, "AFDC": AFDC,
         "TPIMS": TPIMS, "OVERTURE": OVERTURE}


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
