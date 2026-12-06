"""Every product SQL function the GeoParquet code calls, by name, in one place.

The names are the ones the probe (design appendix A) confirmed on DBR 18, DBR 19, Serverless environment 6, DBR 17.3 and
environment 5. ``st_xmin`` / ``st_ymin`` / ``st_xmax`` / ``st_ymax`` and ``st_isvalid`` exist on all five, so there is no
GeoBrix fallback for them. ``st_makevalid`` is absent on DBR 18 and 17.3: a Fix that asks for valid geometries names
``gbx_st_makevalid``.
"""

ST_GEOMFROMWKB = "st_geomfromwkb"
ST_GEOGFROMWKB = "st_geogfromwkb"
ST_SETSRID = "st_setsrid"
ST_TRANSFORM = "st_transform"
ST_ASBINARY = "st_asbinary"
ST_ISVALID = "st_isvalid"
ST_BBOX = ("st_xmin", "st_ymin", "st_xmax", "st_ymax")


def geom_from_wkb(e: str, srid: int) -> str:
    return f"{ST_GEOMFROMWKB}({e}, {int(srid)})"


def geog_from_wkb(e: str, srid: int) -> str:
    base = f"{ST_GEOGFROMWKB}({e})"
    return base if int(srid) == 4326 else f"{ST_SETSRID}({base}, {int(srid)})"


def transform(e: str, srid: int) -> str:
    return f"{ST_TRANSFORM}({e}, {int(srid)})"


def as_binary(e: str) -> str:
    return f"{ST_ASBINARY}({e})"


def is_valid(e: str) -> str:
    return f"{ST_ISVALID}({e})"


def cast(e: str, type_text: str) -> str:
    return f"CAST({e} AS {type_text})"


def bbox_struct(e: str) -> str:
    """The covering struct ``{xmin, ymin, xmax, ymax}`` of the GEOMETRY expression ``e``."""
    xmin, ymin, xmax, ymax = ST_BBOX
    return f"named_struct('xmin', {xmin}({e}), 'ymin', {ymin}({e}), 'xmax', {xmax}({e}), 'ymax', {ymax}({e}))"


def wkb_type_code(wkb: str) -> str:
    """The ISO geometry type code (1 Point ... 1003 Polygon Z) of the little-endian ISO WKB expression ``wkb``, as
    ``st_asbinary`` writes it: its bytes 2-3 read little-endian. NULL for a NULL geometry.
    """
    return f"CAST(conv(concat(hex(substring({wkb}, 3, 1)), hex(substring({wkb}, 2, 1))), 16, 10) AS INT)"
