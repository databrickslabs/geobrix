"""
Coordinate transforms & tiling examples for the light-tier (pyrx) RasterX functions.

All 12 examples use the single-band fixture (nyc_sentinel2_red.tif).
- Coordinate transforms use pixel/world coordinate pairs within the raster's bounds.
- Web-Mercator and XYZ tiling functions generate display tiles (PNG bytes).
- Tessellation functions partition the raster into grid cells.

Loaded via single_band_tile_df(spark) which uses rst_fromcontent (no JAR required).

The light tier returns materialized v2 tiles (raster bytes populated, path null).
"""

from _fixtures import dem_tile_df, single_band_tile_df

# ============================================================================
# Coordinate Transforms
# ============================================================================


def rst_rastertoworldcoord_python_example(spark):
    """Convert pixel coordinates (col, row) to world coordinates (x, y)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = single_band_tile_df(spark)
    # Pixel (100, 80) → world struct {x: <easting>, y: <northing>}
    result = df.select(
        rx.rst_rastertoworldcoord("tile", f.lit(100), f.lit(80)).alias("world_coord")
    ).first()
    return result["world_coord"]


rst_rastertoworldcoord_python_example_output = """
+-----------------------------+
|world_coord                  |
+-----------------------------+
|{2122955.0, -10791275.0}     |
+-----------------------------+
(struct with x: DOUBLE, y: DOUBLE)
"""


def rst_rastertoworldcoordx_python_example(spark):
    """Convert pixel column to world X coordinate (easting)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = single_band_tile_df(spark)
    # Pixel col=100 → easting
    result = df.select(
        rx.rst_rastertoworldcoordx("tile", f.lit(100), f.lit(80)).alias("easting")
    ).first()
    return result["easting"]


rst_rastertoworldcoordx_python_example_output = """
+---------+
|easting  |
+---------+
|2122955.0|
+---------+
"""


def rst_rastertoworldcoordy_python_example(spark):
    """Convert pixel row to world Y coordinate (northing)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = single_band_tile_df(spark)
    # Pixel row=80 → northing
    result = df.select(
        rx.rst_rastertoworldcoordy("tile", f.lit(100), f.lit(80)).alias("northing")
    ).first()
    return result["northing"]


rst_rastertoworldcoordy_python_example_output = """
+------------+
|northing    |
+------------+
|-10791275.0 |
+------------+
"""


def rst_worldtorastercoord_python_example(spark):
    """Convert world coordinates (x, y) to pixel coordinates (col, row)."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = single_band_tile_df(spark)
    # World (2122955, -10791275) in the raster CRS → pixel (100, 80) — the exact
    # inverse of the rst_rastertoworldcoord example above.
    result = df.select(
        rx.rst_worldtorastercoord("tile", f.lit(2122955.0), f.lit(-10791275.0)).alias(
            "pixel_coord"
        )
    ).first()
    return result["pixel_coord"]


rst_worldtorastercoord_python_example_output = """
+-----------+
|pixel_coord|
+-----------+
|{100, 80}  |
+-----------+
(struct with x: INT, y: INT)
"""


def rst_worldtorastercoordx_python_example(spark):
    """Convert world X coordinate to pixel column."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = single_band_tile_df(spark)
    # World (2122955, -10791275) → pixel column 100
    result = df.select(
        rx.rst_worldtorastercoordx("tile", f.lit(2122955.0), f.lit(-10791275.0)).alias(
            "pixel_col"
        )
    ).first()
    return result["pixel_col"]


rst_worldtorastercoordx_python_example_output = """
+---------+
|pixel_col|
+---------+
|100      |
+---------+
"""


def rst_worldtorastercoordy_python_example(spark):
    """Convert world Y coordinate to pixel row."""
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as f

    df = single_band_tile_df(spark)
    # World (2122955, -10791275) → pixel row 80
    result = df.select(
        rx.rst_worldtorastercoordy("tile", f.lit(2122955.0), f.lit(-10791275.0)).alias(
            "pixel_row"
        )
    ).first()
    return result["pixel_row"]


rst_worldtorastercoordy_python_example_output = """
+---------+
|pixel_row|
+---------+
|80       |
+---------+
"""


# ============================================================================
# Web-Mercator Tile Output
# ============================================================================


def rst_to_webmercator_python_example(spark):
    """Transform raster from its native CRS to Web Mercator (EPSG:3857)."""
    from databricks.labs.gbx.rasterx import functions as rx

    df = single_band_tile_df(spark)
    # Reproject to Web Mercator (default bilinear resampling)
    result = df.select(rx.rst_to_webmercator("tile").alias("tile")).first()
    return result["tile"]


rst_to_webmercator_python_example_output = """
+-----------------------------------------------------------+
|tile                                                       |
+-----------------------------------------------------------+
|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+-----------------------------------------------------------+
(reprojected to Web Mercator, EPSG:3857)
"""


def rst_tilexyz_python_example(spark):
    """Render a single Web-Mercator XYZ tile (z, x, y) as PNG bytes."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api
    from pyspark.sql import functions as f

    gbx.register(spark)
    df = single_band_tile_df(spark)
    # Render z=12, x=1234, y=1523 as a 256x256 PNG. rescale="none" keeps the raw
    # dtype mapping (a slippy-map tile off the raster's footprint renders
    # transparent — rst_tilexyz never returns null).
    result = df.select(
        rx_api.rst_tilexyz(
            "tile",
            f.lit(12),
            f.lit(1234),
            f.lit(1523),
            f.lit("PNG"),
            f.lit(256),
            f.lit("bilinear"),
            f.lit("none"),
        ).alias("png_bytes")
    ).first()
    return result["png_bytes"]


rst_tilexyz_python_example_output = """
+----------+
|png_bytes |
+----------+
|[BINARY]  |
+----------+
(PNG image bytes, 256×256 pixels)
"""


def rst_xyzpyramid_python_example(spark):
    """Generate XYZ tiles across a zoom range (UDTF: one row per tile).

    rst_xyzpyramid is a Python UDTF — invoke it as a SQL LATERAL table function
    (a plain df.select would raise NotImplementedError).
    """
    from databricks.labs import gbx

    gbx.register(spark)
    single_band_tile_df(spark).createOrReplaceTempView("rasters")
    # One row per (z, x, y) tile across zoom 0..1.
    return spark.sql(
        "SELECT t.* FROM rasters, "
        "LATERAL gbx_rst_xyzpyramid(tile, 0, 1, 'PNG', 256, 'bilinear', 'none') t"
    ).take(3)


rst_xyzpyramid_python_example_output = """
+---+---+---+--------+
|z  |x  |y  |bytes   |
+---+---+---+--------+
|0  |0  |0  |[BINARY]|
+---+---+---+--------+
(one row per XYZ tile: z, x, y, and the PNG image bytes)
"""


def rst_terrainxyz_python_example(spark):
    """Render a web-mercator XYZ tile of a DEM as a terrain image (heights in the colour bytes)."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api
    from pyspark.sql import functions as f

    gbx.register(spark)
    df = dem_tile_df(spark)
    # Tile 13/2389/3081 covers the DEM. The PNG is RGB with no alpha band: a height is
    # packed in the three colour bytes. A tile with no height would be NULL, not transparent.
    result = df.select(
        rx_api.rst_terrainxyz(
            "tile", f.lit(13), f.lit(2389), f.lit(3081), f.lit("terrain-rgb")
        ).alias("terrain_png")
    ).first()
    return result["terrain_png"]


rst_terrainxyz_python_example_output = """
+-----------+
|terrain_png|
+-----------+
|[BINARY]   |
+-----------+
(RGB PNG bytes, 256×256 pixels; decode with rst_terraindecode)
"""


def rst_terrainpyramid_python_example(spark):
    """Generate terrain images across a zoom range (UDTF: one row per tile).

    rst_terrainpyramid is a Python UDTF: invoke it as a SQL LATERAL table function
    (a plain df.select would raise NotImplementedError).
    """
    from databricks.labs import gbx

    gbx.register(spark)
    dem_tile_df(spark).createOrReplaceTempView("dems")
    # One row per (z, x, y) tile of the DEM across zoom 12..13, as terrarium PNGs.
    return spark.sql(
        "SELECT t.* FROM dems, "
        "LATERAL gbx_rst_terrainpyramid(tile, 12, 13, 'terrarium') t"
    ).collect()


rst_terrainpyramid_python_example_output = """
+---+----+----+--------+
|z  |x   |y   |bytes   |
+---+----+----+--------+
|12 |1194|1540|[BINARY]|
|13 |2389|3081|[BINARY]|
+---+----+----+--------+
(one row per XYZ tile: z, x, y, and the terrain image bytes)
"""


def rst_terraindecode_python_example(spark):
    """Decode a terrain image back into a tile of heights in metres."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api
    from pyspark.sql import functions as f

    gbx.register(spark)
    df = dem_tile_df(spark)
    z, x, y = f.lit(13), f.lit(2389), f.lit(3081)
    # Render the tile, then decode it: a one-band Float32 tile in EPSG:3857 whose
    # values are heights in metres, within half a step (0.05 m) of the DEM's.
    png = df.select(rx_api.rst_terrainxyz("tile", z, x, y).alias("png"))
    result = png.select(rx_api.rst_terraindecode("png", z, x, y).alias("heights")).first()
    return result["heights"]


rst_terraindecode_python_example_output = """
+--------------------------------------------------+
|heights                                           |
+--------------------------------------------------+
|{0, <raster bytes>, null, {driver -> GTiff, ...}} |
+--------------------------------------------------+
(Float32 heights in metres, EPSG:3857, on the grid of web tile 13/2389/3081)
"""


def _pyramid_children(spark):
    """The zoom-13 web tiles of the DEM: one row per tile, with z, x, y and the PNG bytes."""
    dem_tile_df(spark).createOrReplaceTempView("dems")
    return spark.sql(
        "SELECT t.* FROM dems, LATERAL gbx_rst_xyzpyramid(tile, 13, 13) t"
    )


def rst_tileparent_agg_python_example(spark):
    """Build the zoom-12 parent tiles from the zoom-13 tiles of a DEM (an aggregate)."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api
    from pyspark.sql import functions as f

    gbx.register(spark)
    children = _pyramid_children(spark)
    # Group the children by the key of their parent; each group holds up to four tiles.
    return (
        children.groupBy(
            (f.col("z") - 1).alias("z"),
            f.shiftright("x", 1).alias("x"),
            f.shiftright("y", 1).alias("y"),
        )
        .agg(rx_api.rst_tileparent_agg("z", "x", "y", "bytes").alias("bytes"))
        .collect()
    )


rst_tileparent_agg_python_example_output = """
+---+----+----+--------+
|z  |x   |y   |bytes   |
+---+----+----+--------+
|12 |1194|1540|[BINARY]|
+---+----+----+--------+
(one PNG parent tile per group of children, in the children's format and size)
"""


def rst_tileparent_python_example(spark):
    """Build the zoom-12 parent tiles from arrays of child tiles (the array twin of the aggregate)."""
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api
    from pyspark.sql import functions as f

    gbx.register(spark)
    children = _pyramid_children(spark)
    # Collect the children of each parent into one array of (x, y, bytes) structs.
    return (
        children.groupBy(
            (f.col("z") - 1).alias("z"),
            f.shiftright("x", 1).alias("x"),
            f.shiftright("y", 1).alias("y"),
        )
        .agg(
            rx_api.rst_tileparent(
                f.collect_list(f.struct("x", "y", "bytes"))
            ).alias("bytes")
        )
        .collect()
    )


rst_tileparent_python_example_output = """
+---+----+----+--------+
|z  |x   |y   |bytes   |
+---+----+----+--------+
|12 |1194|1540|[BINARY]|
+---+----+----+--------+
(the same bytes as rst_tileparent_agg over the same children)
"""


# ============================================================================
# Grid Tessellation
# ============================================================================


def rst_h3_tessellate_python_example(spark):
    """Tessellate a raster into H3 hexagonal grid cells (resolution 3).

    rst_h3_tessellate is a Python UDTF — invoke it as a SQL LATERAL table
    function (a plain df.select would raise NotImplementedError). One v2-Tile row
    per H3 cell overlapping the raster, each carrying the H3 cellid.
    """
    from databricks.labs import gbx

    gbx.register(spark)
    single_band_tile_df(spark).createOrReplaceTempView("rasters")
    return spark.sql(
        "SELECT t.* FROM rasters, LATERAL gbx_rst_h3_tessellate(tile, 3) t"
    ).take(3)


rst_h3_tessellate_python_example_output = """
+-------------------+-----------------------------------------------------------+
|cellid             |...                                                        |
+-------------------+-----------------------------------------------------------+
|577586652210266111 |{..., <raster bytes>, ..., {driver -> GTiff, ...}}         |
+-------------------+-----------------------------------------------------------+
(one v2-Tile row per H3 cell, cellid = the H3 index)
"""


def rst_bng_tessellate_python_example(spark):
    """Tessellate a raster into British National Grid cells (resolution 3 = 1km).

    rst_bng_tessellate is a Python UDTF — invoke it as a SQL LATERAL table
    function. The raster is first warped to EPSG:27700 (British National Grid),
    so it must cover Great Britain to yield cells. We synthesize a small raster
    over central London (a 2km square around 530000,180000 in EPSG:27700, burned
    directly in that CRS) so the tessellation produces real 1km BNG cells.
    """
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api  # noqa: PLC0415
    from pyspark.sql import functions as f

    gbx.register(spark)
    # A 2km x 2km square over central London, in EPSG:27700 metres.
    london_wkt = (
        "POLYGON((529000 179000, 531000 179000, "
        "531000 181000, 529000 181000, 529000 179000))"
    )
    london = spark.range(1).select(
        rx_api.rst_rasterize(
            f.lit(london_wkt),
            f.lit(1.0),
            f.lit(529000.0),
            f.lit(179000.0),
            f.lit(531000.0),
            f.lit(181000.0),
            f.lit(200),
            f.lit(200),
            f.lit(27700),
        ).alias("tile")
    )
    london.createOrReplaceTempView("rasters")
    return spark.sql(
        "SELECT t.* FROM rasters, LATERAL gbx_rst_bng_tessellate(tile, 3) t"
    ).take(3)


rst_bng_tessellate_python_example_output = """
+------+-----------------------------------------------------------+
|cellid|...                                                        |
+------+-----------------------------------------------------------+
|TQ2979|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
|TQ2980|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
|TQ3079|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+------+-----------------------------------------------------------+
(one v2-Tile row per 1km BNG cell overlapping the London raster; cellid is the
BNG grid-square STRING)
"""


def rst_quadbin_tessellate_python_example(spark):
    """Tessellate a raster into CARTO quadbin grid cells (resolution 5).

    rst_quadbin_tessellate is a Python UDTF — invoke it as a SQL LATERAL table
    function. One v2-Tile row per quadbin cell overlapping the raster.
    """
    from databricks.labs import gbx

    gbx.register(spark)
    single_band_tile_df(spark).createOrReplaceTempView("rasters")
    return spark.sql(
        "SELECT t.* FROM rasters, LATERAL gbx_rst_quadbin_tessellate(tile, 5) t"
    ).take(3)


rst_quadbin_tessellate_python_example_output = """
+-------------------+-----------------------------------------------------------+
|cellid             |...                                                        |
+-------------------+-----------------------------------------------------------+
|5250127588525215743|{..., <raster bytes>, ..., {driver -> GTiff, ...}}         |
+-------------------+-----------------------------------------------------------+
(one v2-Tile row per quadbin cell, cellid = the quadbin index)
"""


def rst_custom_tessellate_python_example(spark):
    """Tessellate a raster into custom-grid cells (light tier UDTF via LATERAL).

    rst_custom_tessellate is a Python UDTF — invoke it as a SQL LATERAL table
    function. The raster must already be in the custom grid's native CRS — no
    automatic reprojection is performed. We synthesize a 2km x 2km raster over
    central London in EPSG:27700 (BNG), and use a matching custom grid with the
    same CRS and extent so tessellation produces real chip rows.
    """
    from databricks.labs import gbx
    from databricks.labs.gbx.rasterx import functions as rx_api  # noqa: PLC0415
    from pyspark.sql import functions as f  # noqa: PLC0415

    gbx.register(spark)
    # A 2km x 2km square over central London, in EPSG:27700 metres.
    london_wkt = (
        "POLYGON((529000 179000, 531000 179000, "
        "531000 181000, 529000 181000, 529000 179000))"
    )
    london = spark.range(1).select(
        rx_api.rst_rasterize(
            f.lit(london_wkt),
            f.lit(1.0),
            f.lit(529000.0),
            f.lit(179000.0),
            f.lit(531000.0),
            f.lit(181000.0),
            f.lit(200),
            f.lit(200),
            f.lit(27700),
        ).alias("tile")
    )
    london.createOrReplaceTempView("london_rasters")
    # Custom grid exactly covering the raster extent in EPSG:27700, resolution 1
    # (four 1km cells subdividing the 2km root cell).
    custom_grid_sql = "gbx_custom_grid(529000, 531000, 179000, 181000, 2, 2000, 2000, 27700)"
    return spark.sql(
        f"SELECT t.* FROM london_rasters, "
        f"LATERAL gbx_rst_custom_tessellate(tile, {custom_grid_sql}, 1) t"
    ).take(3)


rst_custom_tessellate_python_example_output = """
+--------------------+-----------------------------------------------------------+
|cellid              |raster                                                     |
+--------------------+-----------------------------------------------------------+
|<custom cell bigint>|{0, <raster bytes>, <virtual path>, {driver -> GTiff, ...}}|
+--------------------+-----------------------------------------------------------+
(one v2-Tile row per custom-grid cell; cellid is BIGINT encoding the custom cell)
"""
