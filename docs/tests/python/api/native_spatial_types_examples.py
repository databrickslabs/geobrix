"""Executable examples for docs/docs/api/native-spatial-types.mdx that run without native types.

test_native_spatial_types_examples.py runs each one in the default (WKB) mode, and checks that every refusal the page
quotes is the text of the code. The examples that need a runtime with GEOMETRY and GEOGRAPHY are in
docs/tests-dbr/python/api/native_spatial_types_examples.py.
Names that stand for yours: ``spark`` (the session).
"""

# One function takes every form of a geometry: EWKT and EWKB carry the SRID, WKT and WKB do not.
# The same call runs in a native session too, which also takes GEOMETRY and GEOGRAPHY.
INPUT_FORMS_SQL = """SELECT gbx_st_crs('SRID=4326;POINT (1 2)') AS ewkt,
       gbx_st_crs(unhex('0101000020E6100000000000000000F03F0000000000000040')) AS ewkb,
       gbx_st_crs('POINT (1 2)') AS wkt,
       gbx_st_crs(unhex('0101000000000000000000F03F0000000000000040')) AS wkb"""

# The mode is a session setting. Another word, and target="uc" with geometry=, are refused with a Fix.
REFUSE_MODE_PYTHON = """from databricks.labs.gbx import register

register(spark, geometry="nativ")"""

REFUSE_UC_PYTHON = """from databricks.labs.gbx import register

register(spark, target="uc", geometry="native")"""

# A runtime with no GEOMETRY type (such as open-source PySpark 4.0) refuses native mode.
REFUSE_NO_TYPES_PYTHON = """from databricks.labs.gbx import register

register(spark, geometry="native")"""

# The refusals the page quotes: (what the page says, the text of the Fix). Each text is the one in the code.
FIX_TEXTS = {
    "mode": 'Fix: pass geometry="wkb" or geometry="native".',
    "uc": "Fix: drop geometry=, or register the session with target='session'.",
    "no_types": 'Fix: register with geometry="wkb", or run on a runtime that has it.',
    "no_arrow_udf": 'Fix: register with geometry="wkb", or run on PySpark 4.2 or later or a Databricks runtime.',
    "no_srid": 'Fix: register with geometry="wkb" to keep a CRS without an SRID.',
    "nan_z": (
        "Fix: give every vertex a Z, drop Z first with st_force2d, "
        'or register with geometry="wkb" to keep partial Z.'
    ),
    "write_mixed": (
        "Fix: st_transform every geometry to one SRID first "
        "(vectorx.helpers.fix_srid then gives the column its fixed type), "
        "or write one SRID at a time (filter on st_srid)."
    ),
    "fix_srid_mixed": "Fix: st_transform(<col>, <n>) to one SRID first, or filter on st_srid(<col>).",
    "fix_srid_zero": "Fix: set the one you know with st_setsrid(<col>, <n>) with a literal n.",
    "fix_srid_null": "Fix: set one yourself with st_setsrid(<col>, <n>) with a literal n.",
    "setcrs_no_srid": "Fix: pass a CRS with an EPSG or ESRI code, such as 'EPSG:32633', or an integer SRID.",
    "bad_crs": (
        "Fix: pass EPSG:<code> (or another AUTHORITY:CODE), an integer SRID, WKT, PROJJSON "
        "or a +proj string"
    ),
    "write_two_columns": (
        "Fix: keep one geometry column, and write the others as text or bytes (st_astext, st_asbinary)."
    ),
    "write_geomcol": "Fix: pass geomCol='<column>', or drop it, or cast '<column>' with st_asbinary and add a SRID column.",
    "write_sridcol": "Fix: drop the sridCol option.",
    "write_not_native": "Fix: write a GEOMETRY or GEOGRAPHY column, or a WKB column with its SRID column.",
    "reader_no_srid": 'Fix: read with .option("geometry", "wkb") to keep a CRS without an SRID.',
    "reader_two_srids": 'Fix: read the files of each SRID separately, or read with .option("geometry", "wkb").',
    "reader_wkt": 'Fix: drop asWKB, or read with .option("geometry", "wkb").',
    "reader_option": (
        'Fix: pass .option("geometry", "wkb") or .option("geometry", "native"), or leave it out to follow '
        "the session's mode (register(spark, geometry=...))."
    ),
    "reader_crs_unresolved": 'Fix: check the PROJ data of this environment, or read with .option("geometry", "wkb").',
    "reader_unknown_srid": (
        'Fix: read with .option("geometry", "wkb"), or reproject the layer to an SRID the runtime knows.'
    ),
    "reader_nan_z": 'Fix: read with .option("geometry", "wkb") to keep partial Z.',
    "reader_no_types": 'Fix: read with .option("geometry", "wkb").',
}
