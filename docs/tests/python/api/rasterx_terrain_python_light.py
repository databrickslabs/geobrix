"""
Terrain analysis examples for the light-tier (pyrx) RasterX functions.

All 13 examples use the DEM fixture (SRTM elevation, NYC area, single-band).
Loaded via dem_tile_df(spark) which uses rst_fromcontent (no JAR required).

The light tier returns materialized v2 tiles (raster bytes populated, path null).
"""

from _fixtures import dem_tile_df

# ============================================================================
# Terrain Analysis Functions
# ============================================================================


def rst_slope_python_example(spark):
    """Compute slope (degrees or percent rise/run) from a DEM tile."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = dem_tile_df(spark)
    result = df.select(
        rx.rst_slope("tile", f.lit("degrees"), f.lit(1.0), f.lit(1.0)).alias("tile")
    ).first()
    return result["tile"]


rst_slope_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(slope in degrees; auto-scaled from raster CRS units)
"""


def rst_aspect_python_example(spark):
    """Compute aspect (compass direction of steepest slope) from a DEM tile."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = dem_tile_df(spark)
    result = df.select(
        rx.rst_aspect("tile", f.lit(False), f.lit(False)).alias("tile")
    ).first()
    return result["tile"]


rst_aspect_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(aspect in compass degrees: 0=N, 90=E, 180=S, 270=W)
"""


def rst_hillshade_python_example(spark):
    """Compute hillshade (8-bit shaded relief) from a DEM tile."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = dem_tile_df(spark)
    result = df.select(
        rx.rst_hillshade("tile", f.lit(315.0), f.lit(45.0), f.lit(1.0)).alias("tile")
    ).first()
    return result["tile"]


rst_hillshade_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(8-bit hillshade: 0..255, NW azimuth 45-degree altitude)
"""


def rst_tri_python_example(spark):
    """Compute Terrain Ruggedness Index (TRI) from a DEM tile."""
    from databricks.labs.gbx.rasterx import functions as rx

    df = dem_tile_df(spark)
    result = df.select(rx.rst_tri("tile").alias("tile")).first()
    return result["tile"]


rst_tri_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(TRI: mean absolute neighbour difference)
"""


def rst_tpi_python_example(spark):
    """Compute Topographic Position Index (TPI) from a DEM tile."""
    from databricks.labs.gbx.rasterx import functions as rx

    df = dem_tile_df(spark)
    result = df.select(rx.rst_tpi("tile").alias("tile")).first()
    return result["tile"]


rst_tpi_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(TPI: positive=ridge, negative=valley)
"""


def rst_roughness_python_example(spark):
    """Compute Roughness (max neighbour delta in 3x3 window) from a DEM tile."""
    from databricks.labs.gbx.rasterx import functions as rx

    df = dem_tile_df(spark)
    result = df.select(rx.rst_roughness("tile").alias("tile")).first()
    return result["tile"]


rst_roughness_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(roughness: max absolute difference in 3x3 window)
"""


def rst_color_relief_python_example(spark):
    """Apply a color relief mapping (elevation → RGBA) from a DEM tile."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api

    gbx.register(spark)
    df = dem_tile_df(spark)
    # The color table is text: "elevation R G B A" per line, "nv" for the NoData color.
    color_table = "\n".join(
        [
            "0 34 139 34 255",
            "100 144 238 144 255",
            "200 255 255 0 255",
            "311 255 255 255 128",
            "nv 0 0 0 0",
        ]
    )
    result = df.select(rx_api.rst_color_relief("tile", color_table).alias("tile")).first()
    return result["tile"]


rst_color_relief_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(4-band RGBA tile mapped via gdaldem color table)
"""


def rst_proximity_python_example(spark):
    """Compute per-pixel distance to the nearest non-NoData pixel."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = dem_tile_df(spark)
    result = df.select(
        rx.rst_proximity("tile", f.lit(""), f.lit("PIXEL"), f.lit(100.0)).alias("tile")
    ).first()
    return result["tile"]


rst_proximity_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(distance in pixels to nearest non-NoData pixel, capped at 100)
"""


def rst_contour_python_example(spark):
    """Generate contour LineStrings at equal intervals from a DEM tile."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = dem_tile_df(spark)
    result = df.select(
        rx.rst_contour("tile", f.lit([]), f.lit(50.0), f.lit(0.0), f.lit("elev")).alias(
            "contours"
        )
    ).first()
    return result["contours"]


rst_contour_python_example_output = """
+-----------------------------------------------------------------------------------------------------------------+
|contours                                                                                                         |
+-----------------------------------------------------------------------------------------------------------------+
|[{[BINARY], 50.0}, {[BINARY], 100.0}, {[BINARY], 150.0}, {[BINARY], 200.0}, {[BINARY], 250.0}, {[BINARY], 300.0}]|
+-----------------------------------------------------------------------------------------------------------------+
(array of contour features: LineString geometry + elevation)
"""


def rst_viewshed_python_example(spark):
    """Compute binary viewshed mask from a DEM and observer point."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api
    from pyspark.sql import functions as f

    gbx.register(spark)
    df = dem_tile_df(spark)
    result = df.select(
        rx_api.rst_viewshed(
            "tile",
            f.lit("POINT(500320 4500320)"),
            f.lit(100.0),
            f.lit(1.6),
            f.lit(500.0),
        ).alias("tile")
    ).first()
    return result["tile"]


rst_viewshed_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(binary viewshed: 255=visible, 0=not visible)
"""


def rst_gdal_python_example(spark):
    """Run a GDAL raster pipeline on a DEM tile: reproject, then slope in percent."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api
    from pyspark.sql import functions as f

    gbx.register(spark)
    df = dem_tile_df(spark)
    result = df.select(
        rx_api.rst_gdal(
            "tile", f.lit("reproject --output-crs=EPSG:3857 ! slope --unit=percent")
        ).alias("tile")
    ).first()
    return result["tile"]


rst_gdal_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(a GeoTIFF tile in EPSG:3857 holding the slope in percent)
"""


def rst_sample_python_example(spark):
    """Sample raster pixel values at a POINT geometry."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = dem_tile_df(spark)
    result = df.select(
        rx.rst_sample("tile", f.lit("SRID=32618;POINT(500320 4500320)")).alias("values")
    ).first()
    return result["values"]


rst_sample_python_example_output = """
+-------+
|values |
+-------+
|[302.0]|
+-------+
(array of sampled values, one per band)
"""


def rst_samplepoints_python_example(spark):
    """Sample one raster at a table of points: group the points by cell, join the tile, zip the values back to the ids."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    tiles = dem_tile_df(spark)
    wells = spark.createDataFrame(
        [("w1", 500320.0, 4500320.0), ("w2", 500105.0, 4500505.0), ("w3", 501000.0, 4500000.0)],
        "well_id string, x double, y double",
    ).select(
        "well_id",
        f.concat(f.lit("SRID=32618;POINT("), "x", f.lit(" "), "y", f.lit(")")).alias("geom"),
        # a 1 km cell of the points: each call gets the points of one cell
        f.floor(f.col("x") / 1000).alias("cx"),
        f.floor(f.col("y") / 1000).alias("cy"),
    )
    # group first, then join the tile: the tile is joined to one row per cell, not copied onto every point
    grouped = wells.groupBy("cx", "cy").agg(f.collect_list(f.struct("well_id", "geom")).alias("w")).crossJoin(tiles)
    sampled = grouped.select(
        f.col("w.well_id").alias("ids"), rx.rst_samplepoints("tile", f.col("w.geom")).alias("vals")
    )
    out = sampled.select(f.inline(f.arrays_zip("ids", "vals"))).select(
        f.col("ids").alias("well_id"), f.col("vals")[0].alias("elevation")
    )
    return {r["well_id"]: r["elevation"] for r in out.collect()}


rst_samplepoints_python_example_output = """
+-------+-----------------+
|well_id|elevation        |
+-------+-----------------+
|w1     |302.0061340332031|
|w2     |51.75143051147461|
|w3     |NULL             |
+-------+-----------------+
(w3 is outside the DEM)
"""


def rst_gridfrompoints_python_example(spark):
    """IDW (Inverse Distance Weighting) interpolation from arrays of points and values."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api  # noqa: PLC0415
    from pyspark.sql import functions as f
    from pyspark.sql.types import ArrayType, BinaryType, DoubleType

    gbx.register(spark)

    # Create a synthetic point cloud DataFrame with WKB points and values
    # Using simple WKB POINT(2.0, 2.0) and POINT(4.0, 4.0)
    point_data = [
        (
            [
                bytes.fromhex("010100000000000000000000400000000000000040"),
                bytes.fromhex("010100000000000000000008400000000000000840"),
            ],
            [100.0, 110.0],
        )
    ]
    df = spark.createDataFrame(
        point_data,
        [
            "points_wkb_array",
            "values_array",
        ],
    )

    result = df.select(
        rx_api.rst_gridfrompoints(
            f.col("points_wkb_array"),
            f.col("values_array"),
            f.lit(0.0),
            f.lit(0.0),
            f.lit(1000.0),
            f.lit(1000.0),
            f.lit(256),
            f.lit(256),
            f.lit(32633),
        ).alias("tile")
    ).first()
    return result["tile"]


rst_gridfrompoints_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(IDW-interpolated tile over specified extent)
"""


def rst_dtmfromgeoms_python_example(spark):
    """TIN (Triangulated Irregular Network) from Z-valued points via Delaunay interpolation."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api  # noqa: PLC0415
    from pyspark.sql import functions as f
    from pyspark.sql.types import StructType, StructField, ArrayType, BinaryType

    gbx.register(spark)

    # Create a synthetic survey point DataFrame with 4 points inset from the grid
    # edges (Delaunay needs the hull to cover interior cells).
    # POINT Z geometries: (100,100,50), (900,100,80), (900,900,120), (100,900,60)
    # Using explicit schema to avoid type inference errors
    survey_data = [
        (
            [
                bytes.fromhex(
                    "0101000080000000000000594000000000000059400000000000004940"
                ),
                bytes.fromhex(
                    "01010000800000000000208c4000000000000059400000000000005440"
                ),
                bytes.fromhex(
                    "01010000800000000000208c400000000000208c400000000000005e40"
                ),
                bytes.fromhex(
                    "010100008000000000000059400000000000208c400000000000004e40"
                ),
            ],
            [],
        )
    ]
    schema = StructType(
        [
            StructField("points_wkb_array", ArrayType(BinaryType()), True),
            StructField("breaklines_wkb_array", ArrayType(BinaryType()), True),
        ]
    )
    df = spark.createDataFrame(survey_data, schema=schema)

    result = df.select(
        rx_api.rst_dtmfromgeoms(
            f.col("points_wkb_array"),
            f.col("breaklines_wkb_array"),
            f.lit(0.0),
            f.lit(0.0),
            f.lit(0.0),
            f.lit(0.0),
            f.lit(1000.0),
            f.lit(1000.0),
            f.lit(100),
            f.lit(100),
            f.lit(32618),
        ).alias("tile")
    ).first()
    return result["tile"]


rst_dtmfromgeoms_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(TIN-interpolated DTM over specified extent and pixel count)
"""
