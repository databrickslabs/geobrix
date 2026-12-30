"""The ring around the Loop: its bounding box, its three zones, and the UTM zone of a longitude."""
import math

LOOP = (-87.6298, 41.8781)  # (lon, lat) of the Chicago Loop
CORE_MI, STRETCH_MI, RING_MI = 40, 100, 250
EARTH_RADIUS_MI = 3958.7613  # the mean Earth radius the haversine uses
MI_TO_M = 1609.344


def ring_bbox(loop=LOOP, miles=RING_MI):
    """(west, south, east, north) in degrees of the box that holds the whole circle of `miles` around `loop`.

    The north and south edges lie `miles` from the loop along its meridian. The east and west edges sit where the
    circle is widest, so no point of the circle falls outside the box.
    """
    lon, lat = loop
    d = miles / EARTH_RADIUS_MI  # angular radius, radians
    lat_r = math.radians(lat)
    dlat = math.degrees(d)
    # the longitude half-width of a small circle on the sphere: asin(sin(d) / cos(lat))
    dlon = math.degrees(math.asin(math.sin(d) / math.cos(lat_r)))
    return (lon - dlon, lat - dlat, lon + dlon, lat + dlat)


def ring_zone(miles, core_mi=CORE_MI, stretch_mi=STRETCH_MI, ring_mi=RING_MI):
    """The zone of a distance from the Loop in miles: core, stretch, long_haul or outside."""
    if miles <= core_mi:
        return "core"
    if miles <= stretch_mi:
        return "stretch"
    if miles <= ring_mi:
        return "long_haul"
    return "outside"


def ring_zone_sql(dist_mi_col, core_mi=CORE_MI, stretch_mi=STRETCH_MI, ring_mi=RING_MI):
    """A SQL expression that gives `ring_zone` for a column of distances in miles (NULL stays NULL)."""
    return (f"CASE WHEN {dist_mi_col} IS NULL THEN NULL "
            f"WHEN {dist_mi_col} <= {core_mi} THEN 'core' "
            f"WHEN {dist_mi_col} <= {stretch_mi} THEN 'stretch' "
            f"WHEN {dist_mi_col} <= {ring_mi} THEN 'long_haul' "
            f"ELSE 'outside' END")


def utm_epsg(lon):
    """The EPSG code of the northern UTM zone of a longitude: 32600 + zone. The ring spans zones 15N to 17N."""
    zone = min(int(math.floor((lon + 180) / 6)) + 1, 60)
    return 32600 + zone


def utm_epsg_sql(lon_col):
    """A SQL expression that gives `utm_epsg` for a column of longitudes."""
    return f"(32600 + least(CAST(floor(({lon_col} + 180) / 6) AS INT) + 1, 60))"
