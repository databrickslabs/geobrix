"""Examples for docs/docs/api/native-spatial-types.mdx that need a runtime with GEOMETRY and GEOGRAPHY.

test_native_spatial_types_examples.py runs each one on Databricks. The page shows each constant.
Names that stand for yours: ``spark`` (the session), ``df`` (a DataFrame), ``table`` (a table name),
``path`` and ``out_path`` (a file path and an output path).
The examples that run without native types are in docs/tests/python/api/native_spatial_types_examples.py.
"""

# The mode is a setting of the session. "wkb" is the default.
REGISTER_NATIVE_PYTHON = """from databricks.labs.gbx import register

register(spark, geometry="native")"""

# Back to the default. Every function the mode changes is registered again.
REGISTER_WKB_PYTHON = """register(spark, geometry="wkb")"""

# GEOMETRY and GEOGRAPHY go in under the same name as the other forms. A GEOGRAPHY counts as a geometry in SRID 4326.
NATIVE_INPUT_FORMS_SQL = """SELECT gbx_st_crs(st_geomfromtext('POINT (1 2)', 3857)) AS geometry,
       gbx_st_crs(st_geogfromtext('POINT (1 2)')) AS geography"""

# A result is GEOMETRY(ANY): each value keeps its own SRID.
OUTPUT_TYPE_SQL = """SELECT typeof(r) AS type, st_srid(r) AS srid
FROM (SELECT gbx_st_makevalid(st_geomfromtext('POLYGON ((0 0, 1 1, 1 0, 0 1, 0 0))', 3857)) AS r)"""

# One call for each rule that sets the SRID of a result.
SRID_RULES_SQL = """SELECT st_srid(gbx_st_makevalid(g)) AS input_rule,
       st_srid(gbx_st_transformcrs(g, 'EPSG:27700')) AS target_rule,
       st_srid(gbx_bng_centroid('TQ3080')) AS bng_cell,
       st_srid(gbx_quadbin_centroid(gbx_quadbin_pointascell(-122.4194, 37.7749, 10))) AS quadbin_cell,
       st_srid(gbx_custom_centroid(360287970373976640,
               gbx_custom_grid(0, 1000000, 0, 1000000, 2, 1000, 1000, 27700))) AS grid_cell
FROM (SELECT st_geomfromtext('POINT (-0.1276 51.5072)', 4326) AS g)"""

# A name that states its format keeps it in both modes.
FORMAT_NAMES_SQL = """SELECT typeof(gbx_bng_aswkb('TQ3080')) AS aswkb, typeof(gbx_bng_aswkt('TQ3080')) AS aswkt"""

# A GEOGRAPHY in, a GEOMETRY out. st_geogfromwkb goes back to a GEOGRAPHY.
GEOGRAPHY_ROUND_TRIP_SQL = """SELECT typeof(geom) AS result_type,
       st_srid(geom) AS srid,
       st_geogfromwkb(st_asbinary(geom)) AS geography
FROM (SELECT gbx_st_makevalid(st_geogfromtext('POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))')) AS geom)"""

# A CRS with no EPSG or ESRI code has no SRID. The call is refused.
NO_SRID_SQL = """SELECT gbx_st_transformcrs(st_geomfromtext('POINT (3 50)', 4326),
       '+proj=tmerc +lat_0=0 +lon_0=3 +k=1 +x_0=0 +y_0=0 +ellps=GRS80 +units=m')"""

# A vertex with no Z cannot be a native value. The hex is LINESTRING Z (15 51 5, 16 52 NaN).
NAN_Z_SQL = """SELECT gbx_st_setcrs(unhex('0102000080020000000000000000002E400000000000804940000000000000144000000000000030400000000000004A40000000000000F87F'), 'EPSG:32633')"""

# Store a result. fix_srid reads the one SRID of the column and gives the column that fixed type.
FIX_SRID_PYTHON = """from databricks.labs.gbx.vectorx.helpers import fix_srid

fixed = fix_srid(df, "geom")   # df.geom is GEOMETRY(ANY) with one SRID in every row
fixed.write.saveAsTable(table)   # the column of the table is GEOMETRY(4326)"""

# A column with two SRIDs is refused, and the refusal names them.
MIXED_SRID_SQL = """SELECT gbx_st_makevalid(st_geomfromtext('POINT (1 2)', 4326)) AS geom
UNION ALL
SELECT gbx_st_makevalid(st_geomfromtext('POINT (1 2)', 3857)) AS geom"""

# A native read: the geometry column is GEOMETRY(<srid>) and the SRID columns are gone.
READ_NATIVE_PYTHON = """df = (spark.read.format("shapefile_gbx")
      .option("geometry", "native")
      .load(path))
df.printSchema()   # geom_0: geometry(<srid>), with no geom_0_srid and no geom_0_srid_proj"""

# A native column is a writer input. The layer takes the SRID of its values, so no SRID column is needed.
WRITE_NATIVE_PYTHON = """(df.write.format("gpkg_gbx")
   .mode("overwrite")
   .save(out_path))   # df.geom_0 is GEOMETRY(<srid>)"""

# Force a faster path for one function. register_family is in databricks.labs.gbx.manager.
FORCE_L0_PYTHON = """from databricks.labs.gbx.manager import register_family

# the built-in SQL kernel (L0) of one function
levels = register_family(spark, ("gbx_st_",), only=["gbx_st_makevalid"], level="L0", geometry="native")   # {name: Choice}"""

# One register call puts the function back at the level the manager chooses.
DEFAULT_LEVEL_PYTHON = """from databricks.labs.gbx import register

register(spark, only=["gbx_st_makevalid"])"""

# On dedicated compute with the JAR, the JVM form (L1) takes a GEOMETRY alone: wrap WKB with st_geomfromwkb.
FORCE_L1_PYTHON = """from databricks.labs.gbx.manager import register_family

levels = register_family(spark, ("gbx_bng_",), only=["gbx_bng_polyfill"], level="L1", geometry="native")"""

FORCE_L1_SQL = """SELECT gbx_bng_polyfill(st_geomfromwkb(wkb, 27700), 3) AS cells FROM shapes"""
