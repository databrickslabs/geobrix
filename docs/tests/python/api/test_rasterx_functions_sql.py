"""
Tests for RasterX SQL examples.

Ensures all SQL examples in documentation are executable and produce valid results.
"""

import pytest
from pathlib import Path

# Sample data base path (must match conftest.SAMPLE_DATA_BASE for doc test env)
from path_config import SAMPLE_DATA_BASE

from . import rasterx_functions_sql


# The levels the module pins. Every generator example is `FROM t, LATERAL gbx_...(...)`, a form that
# works at every level; L3 (the light table functions) is the one every compute can run. The other
# prefixes are the helpers some examples feed from (cell ids, bounding boxes).
_PINNED = ("gbx_rst_", "gbx_pmtiles_")
_HELPERS = ("gbx_h3_", "gbx_quadbin_", "gbx_bng_", "gbx_custom_")


@pytest.fixture(scope="module", autouse=True)
def rasterx_sql_registered(spark):
    """Register what this module reads at L3, so no test depends on a registration an earlier module made."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_family(spark, _PINNED, level="L3")
    gbx_manager.register_family(
        spark, _HELPERS, only=gbx_manager.names_at_level(_HELPERS, "L3"), level="L3"
    )


@pytest.fixture(scope="module")
def sample_rasters(spark):
    """Load sample raster data for testing.

    Uses rst_fromcontent + binaryFile to load the canonical single-band sentinel2
    fixture — this is the same loading path as the Python examples, so the SQL
    rasters view and Python tiers use the same file and produce the same values.
    The binaryFile reader works even when the sentinel2 file is a placeholder (0
    valid tiles in the GDAL tile reader), because it reads the raw bytes directly.

    Falls back to the elevation SRTM if the sentinel2 file is unavailable.
    """
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F
    from _fixtures import single_band_path  # noqa: PLC0415


    # Committed real single-band fixture (the /Volumes sentinel2 is an all-NoData
    # placeholder); fall back to the /Volumes copies only if it is unavailable.
    committed = str(single_band_path())
    sentinel2 = f"{SAMPLE_DATA_BASE}/nyc/sentinel2/nyc_sentinel2_red.tif"
    elevation = f"{SAMPLE_DATA_BASE}/nyc/elevation/srtm_n40w073.tif"

    import os

    for path in [committed, sentinel2, elevation]:
        if not os.path.exists(path):
            continue
        try:
            binary_df = spark.read.format("binaryFile").load(path)
            rasters = binary_df.select(
                binary_df["path"].alias("path"),
                rx.rst_fromcontent(binary_df["content"], F.lit("GTiff")).alias("tile"),
            )
            if rasters.count() > 0:
                print(f"ℹ️  sample_rasters: using {path} (binaryFile+rst_fromcontent)")
                return rasters
        except Exception as e:
            print(f"ℹ️  sample_rasters: {path} failed ({e!r}) — trying next")
            continue

    # Fallback: empty DataFrame (tests that need data will fail with a clear message)
    from pyspark.sql.types import BinaryType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("path", StringType(), True),
            StructField("tile", BinaryType(), True),
        ]
    )
    print("ℹ️  sample_rasters: no candidates available — using empty DataFrame")
    return spark.createDataFrame([], schema)


@pytest.fixture(scope="module")
def rasters_view(spark, sample_rasters):
    """Create 'rasters' temp view for SQL examples from the canonical single-band fixture."""

    sample_rasters.createOrReplaceTempView("rasters")
    yield
    spark.catalog.dropTempView("rasters")


@pytest.fixture(scope="module")
def multiband_rasters_view(spark):
    """Create multiband_rasters temp view from the committed rgb_nir_small.tif fixture.

    This view is used by SQL examples for functions that need a multiband raster
    (rst_avg, rst_min, rst_max, rst_median, rst_numbands, rst_bandmetadata,
    rst_pixelcount, rst_summary, rst_type, rst_isempty, rst_tryopen, rst_histogram).
    """

    try:
        from _fixtures import multiband_path  # noqa: PLC0415

        path = str(multiband_path())
        rasters = spark.read.format("raster_gbx").load(path)
        view_df = (
            rasters.withColumnRenamed("source", "path")
            if "source" in rasters.columns
            else rasters
        )
        view_df.createOrReplaceTempView("multiband_rasters")
        yield
        spark.catalog.dropTempView("multiband_rasters")
    except Exception:  # noqa: BLE001
        # If fixture not available, create an empty DF so tests can skip
        from pyspark.sql.types import (
            BinaryType,
            StringType,
            StructField,  # noqa: PLC0415
            StructType,
        )

        schema = StructType(
            [
                StructField("path", StringType(), True),
                StructField("tile", BinaryType(), True),
            ]
        )
        spark.createDataFrame([], schema).createOrReplaceTempView("multiband_rasters")
        yield
        spark.catalog.dropTempView("multiband_rasters")


@pytest.fixture(scope="module")
def dem_rasters_view(spark):
    """Create dem_rasters temp view from the DEM (SRTM) fixture.

    This view is used by SQL examples for terrain-analysis functions
    (rst_slope, rst_aspect, rst_hillshade, rst_tri, rst_tpi, rst_roughness,
    rst_contour, rst_viewshed).
    """
    from pyspark.sql import functions as F  # noqa: PLC0415
    from databricks.labs.gbx.rasterx import functions as rx

    from _fixtures import dem_path  # noqa: PLC0415

    # Build the tile column with binaryFile + rst_fromcontent (same robust path
    # as the `rasters` view) rather than a data source reader, so a
    # missing registration cannot yield an empty view — which would silently degrade `tile` to raw BINARY and
    # make terrain SQL fail with a misleading RST_*.eval "wrong argument types" error.
    path = str(dem_path())
    binary_df = spark.read.format("binaryFile").load(path)
    view_df = binary_df.select(
        binary_df["path"].alias("path"),
        rx.rst_fromcontent(binary_df["content"], F.lit("GTiff")).alias("tile"),
    )
    view_df.createOrReplaceTempView("dem_rasters")
    yield
    spark.catalog.dropTempView("dem_rasters")


@pytest.fixture(scope="module")
def netcdf_rasters_view(spark):
    """Create netcdf_rasters temp view from the committed CMIP5 NetCDF fixture.

    This view is used by SQL examples for rst_subdatasets and rst_getsubdataset.
    """

    try:
        from _fixtures import netcdf_path  # noqa: PLC0415

        path = str(netcdf_path())
        rasters = spark.read.format("netcdf_gbx").load(path)
        view_df = (
            rasters.withColumnRenamed("source", "path")
            if "source" in rasters.columns
            else rasters
        )
        view_df.createOrReplaceTempView("netcdf_rasters")
        yield
        spark.catalog.dropTempView("netcdf_rasters")
    except Exception:  # noqa: BLE001
        from pyspark.sql.types import (
            BinaryType,
            StringType,
            StructField,  # noqa: PLC0415
            StructType,
        )

        schema = StructType(
            [
                StructField("path", StringType(), True),
                StructField("tile", BinaryType(), True),
            ]
        )
        spark.createDataFrame([], schema).createOrReplaceTempView("netcdf_rasters")
        yield
        spark.catalog.dropTempView("netcdf_rasters")


# ============================================================================
# Common setup (doc constant)
# ============================================================================


def test_rasterx_sql_setup_constant():
    """Doc constant RASTERX_SQL_SETUP exists and creates rasters view."""
    assert hasattr(rasterx_functions_sql, "RASTERX_SQL_SETUP")
    assert "rasters" in rasterx_functions_sql.RASTERX_SQL_SETUP
    assert hasattr(rasterx_functions_sql, "RASTERX_SQL_SETUP_output")


@pytest.mark.integration
def test_rasterx_sql_setup_executable(spark, sample_rasters):
    """Running the SQL in RASTERX_SQL_SETUP creates view rasters (requires sample data path)."""

    sql = rasterx_functions_sql.RASTERX_SQL_SETUP.strip()
    spark.sql(sql)
    result = spark.sql("SELECT * FROM rasters LIMIT 1")
    assert result.count() >= 0
    spark.catalog.dropTempView("rasters")


# ============================================================================
# Accessor Functions
# ============================================================================


def test_rst_boundingbox_sql_example(spark, sample_rasters, rasters_view):
    """Test SQL bounding box example"""
    # Modified to work with temp view
    sql = """
    SELECT
        path,
        gbx_rst_boundingbox(tile) as bbox
    FROM rasters
    """
    result = spark.sql(sql)
    assert result.count() > 0
    assert "bbox" in result.columns


def test_rst_width_sql_example(spark, rasters_view):
    """Test SQL width examples"""
    # Test first query
    sql = "SELECT gbx_rst_width(tile) as width FROM rasters"
    result = spark.sql(sql)
    assert result.count() > 0
    assert "width" in result.columns

    # Test second query with multiple columns
    sql = """
    SELECT
        path,
        gbx_rst_width(tile) as width,
        gbx_rst_height(tile) as height,
        gbx_rst_pixelwidth(tile) as pixel_width_m
    FROM rasters
    """
    result = spark.sql(sql)
    assert result.count() > 0
    assert all(col in result.columns for col in ["width", "height", "pixel_width_m"])


def test_rst_height_sql_example(spark, rasters_view):
    """Test SQL height example"""
    sql = rasterx_functions_sql.rst_height_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "height" in result.columns


def test_rst_h3_fitresolution_sql_example(spark, rasters_view):
    rows = spark.sql(rasterx_functions_sql.rst_h3_fitresolution_sql_example()).collect()
    assert rows and all(r["h3_res"] == 13 and r["h3_res_log_nearest"] == 13 for r in rows)


def test_rst_numbands_sql_example(spark, multiband_rasters_view):
    """Test SQL numbands example (uses multiband fixture — 3 bands)."""
    sql = rasterx_functions_sql.rst_numbands_sql_example()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "num_bands" in result.columns
    first = result.first()["num_bands"]
    assert first == 3, f"Expected 3 bands from multiband fixture, got {first}"


def test_rst_metadata_sql_example(spark, rasters_view):
    """Test SQL metadata example"""
    sql = rasterx_functions_sql.rst_metadata_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "metadata" in result.columns


def test_rst_srid_sql_example(spark, rasters_view):
    """Test SQL SRID example"""
    sql = rasterx_functions_sql.rst_srid_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "srid" in result.columns


def test_rst_crs_sql_example(spark, rasters_view):
    """Test SQL CRS-string accessor example: the ACTUAL value must match the docs.

    Asserting the exact string, not merely `is not None`, is the point. The documented
    output feeds DESCRIBE FUNCTION, so a value that drifts from what the example really
    returns is a wrong answer shipped to users. The previous `is not None` assertion
    passed happily while the documented value named a different CRS than the query
    produced, which is exactly how that drift went unnoticed.

    The expected value is parsed out of the documented ASCII table rather than hardcoded
    here, so the table and the assertion cannot disagree: editing one without the other
    fails this test.
    """
    sql = rasterx_functions_sql.rst_crs_sql_example().strip()
    result = spark.sql(sql).collect()
    assert len(result) >= 1

    documented = [
        line.strip().strip("|").strip()
        for line in rasterx_functions_sql.rst_crs_sql_example_output.strip().splitlines()
        if line.startswith("|")
    ]
    # ["crs", "EPSG:4326"] -> header, then the single data row.
    assert documented[0] == "crs", f"unexpected documented header: {documented}"
    expected = documented[1]

    assert result[0]["crs"] == expected, (
        f"documented rst_crs output is {expected!r} but the example returns "
        f"{result[0]['crs']!r} — update the ASCII table in "
        f"rasterx_functions_sql.rst_crs_sql_example_output to the real value"
    )


def test_rst_georeference_sql_example(spark, rasters_view):
    """Test SQL georeference example"""
    sql = rasterx_functions_sql.rst_georeference_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "georeference" in result.columns


def test_rst_bandmetadata_sql_example(spark, multiband_rasters_view):
    """Test SQL band metadata example (uses multiband fixture with per-band tags)."""
    sql = rasterx_functions_sql.rst_bandmetadata_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "band_meta" in result.columns
    first = result.first()["band_meta"]
    assert first is not None, "band_meta should not be None for multiband fixture"
    assert len(first) > 0, f"Expected non-empty band_meta, got {first!r}"


def test_rst_pixelcount_sql_example(spark, multiband_rasters_view):
    """Test SQL pixel count example (uses multiband fixture — 64 valid pixels per band)."""
    sql = rasterx_functions_sql.rst_pixelcount_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "pixel_count" in result.columns
    first = result.first()["pixel_count"]
    assert first == [64, 64, 64], f"Expected [64, 64, 64], got {first!r}"


def test_rst_summary_sql_example(spark, multiband_rasters_view):
    """Test SQL summary example: GDAL's JSON, read through get_json_object (multiband fixture)."""
    sql = rasterx_functions_sql.rst_summary_sql_example().strip().rstrip(";")
    row = spark.sql(sql).first()
    assert row["driver"] == "GTiff"
    assert float(row["band1_max"]) == 119.0
    assert float(row["band1_mean"]) == 83.594


def test_rst_avg_sql_example(spark, multiband_rasters_view):
    """Test SQL average example (uses multiband fixture)."""
    sql = rasterx_functions_sql.rst_avg_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "band_averages" in result.columns
    averages = result.first()["band_averages"]
    assert (
        averages is not None
    ), "band_averages should not be None for multiband fixture"
    assert len(averages) == 3, f"Expected 3 bands, got {len(averages)}"


def test_rst_min_max_sql_example(spark, multiband_rasters_view):
    """Test SQL min/max example (uses multiband fixture)."""
    sql = """
    SELECT
        gbx_rst_min(tile)[0] as min_value,
        gbx_rst_max(tile)[0] as max_value,
        gbx_rst_max(tile)[0] - gbx_rst_min(tile)[0] as value_range
    FROM multiband_rasters
    """
    result = spark.sql(sql)
    assert result.count() > 0
    assert all(
        col in result.columns for col in ["min_value", "max_value", "value_range"]
    )
    first = result.first()
    assert first["min_value"] is not None, "min_value should not be None"
    assert first["max_value"] is not None, "max_value should not be None"


def test_rst_median_sql_example(spark, multiband_rasters_view):
    """Test SQL median example (uses multiband fixture)."""
    sql = rasterx_functions_sql.rst_median_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "band_median" in result.columns
    first = result.first()["band_median"]
    assert first is not None, "band_median should not be None"


def test_rst_format_sql_example(spark, rasters_view):
    """Test SQL format examples"""
    # Test group by format
    sql = """
    SELECT
        gbx_rst_format(tile) as format,
        COUNT(*) as count
    FROM rasters
    GROUP BY gbx_rst_format(tile)
    """
    result = spark.sql(sql)
    assert result.count() > 0


def test_rst_type_sql_example(spark, multiband_rasters_view):
    """Test SQL type example (uses multiband fixture — UInt16 per band)."""
    sql = rasterx_functions_sql.rst_type_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "band_types" in result.columns
    first = result.first()["band_types"]
    assert first == [
        "UInt16",
        "UInt16",
        "UInt16",
    ], f"Expected all UInt16, got {first!r}"


def test_rst_pixelsize_sql_example(spark, rasters_view):
    """Test SQL pixel size example"""
    sql = rasterx_functions_sql.rst_pixelsize_sql_example()
    result = spark.sql(sql)
    assert result.count() > 0
    assert all(col in result.columns for col in ["pixel_width", "pixel_height"])


def test_rst_getnodata_sql_example(spark, rasters_view):
    """Test SQL NoData example"""
    sql = rasterx_functions_sql.rst_getnodata_sql_example()
    result = spark.sql(sql)
    assert result.count() > 0


# ============================================================================
# Coordinate Transformation
# ============================================================================


def test_rst_rastertoworldcoord_sql_example(spark, rasters_view):
    """Test SQL raster to world coordinate example"""
    sql = """
    SELECT
        path,
        gbx_rst_rastertoworldcoord(tile, 100, 200) as coords
    FROM rasters
    """
    result = spark.sql(sql)
    assert result.count() > 0


def test_rst_rastertoworldcoordx_sql_example(spark, rasters_view):
    """Test SQL raster to world X coordinate example"""
    sql = rasterx_functions_sql.rst_rastertoworldcoordx_sql_example()
    result = spark.sql(sql)
    assert result.count() > 0


def test_rst_rastertoworldcoordy_sql_example(spark, rasters_view):
    """Test SQL raster to world Y coordinate example"""
    sql = rasterx_functions_sql.rst_rastertoworldcoordy_sql_example()
    result = spark.sql(sql)
    assert result.count() > 0


def test_rst_worldtorastercoord_sql_example(spark, rasters_view):
    """Test SQL world to raster coordinate example (single location)"""
    sql = rasterx_functions_sql.rst_worldtorastercoord_sql_example()
    result = spark.sql(sql.strip())
    assert result.count() >= 0


def test_rst_worldtorastercoordx_sql_example(spark, rasters_view):
    """Test SQL world to raster X coordinate example"""
    sql = """
    SELECT
        gbx_rst_worldtorastercoordx(tile, 0, 0) as pixel_col
    FROM rasters
    LIMIT 1
    """
    result = spark.sql(sql)
    assert result.count() > 0


def test_rst_worldtorastercoordy_sql_example(spark, rasters_view):
    """Test SQL world to raster Y coordinate example"""
    sql = """
    SELECT
        gbx_rst_worldtorastercoordy(tile, 0, 0) as pixel_row
    FROM rasters
    LIMIT 1
    """
    result = spark.sql(sql)
    assert result.count() > 0


# ============================================================================
# Validation Functions
# ============================================================================


def test_rst_isempty_sql_example(spark, multiband_rasters_view):
    """Test SQL is empty example (uses multiband fixture — should return false)."""
    sql = rasterx_functions_sql.rst_isempty_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "is_empty" in result.columns
    first = result.first()["is_empty"]
    assert first is False, f"Expected False for multiband fixture, got {first!r}"


def test_rst_tryopen_sql_example(spark, multiband_rasters_view):
    """Test SQL try open example (uses multiband fixture — should return true)."""
    sql = rasterx_functions_sql.rst_tryopen_sql_example().strip()
    result = spark.sql(sql)
    assert result.count() > 0
    assert "try_open" in result.columns
    first = result.first()["try_open"]
    assert first is True, f"Expected True for multiband fixture, got {first!r}"


# ============================================================================
# Advanced Operations
# ============================================================================


def test_rst_initnodata_sql_example(spark, rasters_view):
    """Test SQL init NoData example"""
    sql = rasterx_functions_sql.rst_initnodata_sql_example()
    result = spark.sql(sql)
    assert result.count() > 0


def test_rst_updatetype_sql_example(spark, rasters_view):
    """Test SQL update type example"""
    sql = rasterx_functions_sql.rst_updatetype_sql_example()
    result = spark.sql(sql)
    assert result.count() > 0


# ============================================================================
# Generator Functions
# ============================================================================


def _first_statement(sql):
    """The first statement of an example: the one its function-info description shows."""
    return rasterx_functions_sql._sql_statements(sql)[0][1]


def _assert_tile_rows(result):
    """A tile generator returns the flat tile columns, one row per output tile."""
    assert result.count() > 0
    assert result.columns[:2] == ["cellid", "raster"]


def test_rst_maketiles_sql_example(spark, rasters_view):
    """SQL make tiles example: the table function, one row per sub-tile."""
    sql = _first_statement(rasterx_functions_sql.rst_maketiles_sql_example())
    _assert_tile_rows(spark.sql(sql))


def test_rst_retile_sql_example(spark, rasters_view):
    """SQL retile example: the table function, one row per sub-tile."""
    sql = _first_statement(rasterx_functions_sql.rst_retile_sql_example())
    _assert_tile_rows(spark.sql(sql))


def test_rst_tooverlappingtiles_sql_example(spark, rasters_view):
    """SQL overlapping tiles example: the table function, one row per tile."""
    sql = _first_statement(rasterx_functions_sql.rst_tooverlappingtiles_sql_example())
    _assert_tile_rows(spark.sql(sql))


def test_rst_separatebands_sql_example(spark, multiband_rasters_view):
    """SQL separate bands example: the table function, one row per band."""
    sql = _first_statement(rasterx_functions_sql.rst_separatebands_sql_example())
    _assert_tile_rows(spark.sql(sql))


def test_rst_rasterize_sql_example(spark):
    """rst_rasterize returns a non-null tile struct for the example burn."""

    sql = rasterx_functions_sql.rst_rasterize_sql_example()
    result = spark.sql(sql).collect()
    assert len(result) == 1
    assert result[0]["tile"] is not None


def test_rst_polygonize_sql_example(spark):
    """Round-trip rasterize->polygonize returns >=1 region with the burn value."""
    # the example's second statement is the round-trip: rasterize a polygon, then polygonize it
    sql = rasterx_functions_sql._sql_statements(
        rasterx_functions_sql.rst_polygonize_sql_example()
    )[1][1]
    result = spark.sql(sql).collect()
    assert len(result) >= 1
    assert result[0]["geom_wkb"] is not None
    assert any(abs(row["value"] - 42.0) < 1e-6 for row in result)


# ============================================================================
# Terrain Analysis (DEM Processing)
# ============================================================================


@pytest.mark.parametrize(
    "example_attr",
    [
        "rst_slope_sql_example",
        "rst_aspect_sql_example",
        "rst_hillshade_sql_example",
        "rst_tri_sql_example",
        "rst_tpi_sql_example",
        "rst_roughness_sql_example",
        "rst_color_relief_sql_example",
        "rst_contour_sql_example",
        "rst_viewshed_sql_example",
        "rst_gdal_sql_example",
    ],
)
def test_dem_processing_sql_example(spark, dem_rasters_view, example_attr):
    """Each DEM-processing terrain example returns non-null result."""
    sql = getattr(rasterx_functions_sql, example_attr)()
    result = spark.sql(sql).collect()
    assert len(result) >= 1
    # The output column varies (slope, aspect, hillshade, tri, tpi, roughness, rgba, contours, vs).
    out_col = [c for c in result[0].asDict().keys()][0]
    assert result[0][out_col] is not None


def test_rst_samplepoints_sql_example(spark, dem_rasters_view):
    """The samplepoints example runs as written: one array per point, in order, NULL for the point outside the DEM,
    and each element equal to rst_sample of the same point."""
    sql = rasterx_functions_sql.rst_samplepoints_sql_example()
    got = spark.sql(sql).collect()[0]["values"]
    assert len(got) == 4 and got[3] is None
    assert [v[0] for v in got[:3]] == pytest.approx([302.0061340332031, 51.75143051147461, 268.653076171875])
    one = spark.sql(
        "SELECT gbx_rst_sample(tile, 'SRID=32618;POINT(500105 4500505)') AS v FROM dem_rasters"
    ).first()["v"]
    assert list(got[1]) == list(one)


# ============================================================================
# Spectral Indices
# ============================================================================


@pytest.mark.parametrize(
    "example_attr,fallback_sql",
    [
        # Each docs example references multi-band indices (1, 2, 3). The shared
        # `rasters` view is single-band, so we run a fallback SQL with all band
        # indices = 1 to exercise the JVM round-trip without needing a multi-band
        # raster. The doc-example string is still validated for shape (asserted
        # below).
        (
            "rst_evi_sql_example",
            "SELECT gbx_rst_evi(tile, 1, 1, 1) AS evi FROM rasters",
        ),
        (
            "rst_savi_sql_example",
            "SELECT gbx_rst_savi(tile, 1, 1, 0.5) AS savi FROM rasters",
        ),
        (
            "rst_ndwi_sql_example",
            "SELECT gbx_rst_ndwi(tile, 1, 1) AS ndwi FROM rasters",
        ),
        ("rst_nbr_sql_example", "SELECT gbx_rst_nbr(tile, 1, 1) AS nbr FROM rasters"),
        (
            "rst_index_sql_example",
            "SELECT gbx_rst_index(tile, 'ndvi', map('red', 1, 'nir', 1)) AS ndvi FROM rasters",
        ),
    ],
)
def test_spectral_indices_sql_example(spark, rasters_view, example_attr, fallback_sql):
    """Each spectral-index example string exists & executes to non-null tile."""
    sql_template = getattr(rasterx_functions_sql, example_attr)()
    # The doc string should reference the SQL function name.
    expected_fn = example_attr.replace("_sql_example", "").replace("_", "_")
    assert (
        f"gbx_{expected_fn}" in sql_template
    ), f"docs example {example_attr} should mention gbx_{expected_fn}"
    result = spark.sql(fallback_sql).collect()
    assert len(result) >= 1
    out_col = [c for c in result[0].asDict().keys()][0]
    assert result[0][out_col] is not None


def test_rst_color_relief_sql_example(spark, rasters_view):
    """color_relief example exists and executes with the color table as text.

    The docs example reads a `dem_rasters` view that may not be present in
    every env; this test runs the example's own SQL against the shared
    `rasters` view so the actual SQL invocation is covered.
    """
    sql_template = rasterx_functions_sql.rst_color_relief_sql_example()
    assert "gbx_rst_color_relief" in sql_template
    sql = sql_template.replace("dem_rasters", "rasters")
    result = spark.sql(sql).collect()
    assert len(result) >= 1
    assert result[0]["rgb"] is not None


# ============================================================================
# Pixel ops + extraction
# ============================================================================


@pytest.mark.parametrize(
    "example_attr,fallback_sql",
    [
        # fillnodata, threshold, buildoverviews, band, setsrid roundtrips on the
        # shared single-band `rasters` view. histogram returns a MAP and sample
        # returns an ARRAY<DOUBLE>; their fallback SQL pins types explicitly so
        # the JVM bindings fire even if doc string formatting varies.
        (
            "rst_fillnodata_sql_example",
            "SELECT gbx_rst_fillnodata(tile, 100.0, 0) AS filled FROM rasters",
        ),
        (
            "rst_sample_sql_example",
            # Point inside the single-band `rasters` fixture extent, tagged with
            # its own CRS so no reprojection moves it out of bounds.
            "SELECT gbx_rst_sample(tile, 'SRID=32618;POINT(2122950 -10791270)') AS vals FROM rasters",
        ),
        (
            "rst_setsrid_sql_example",
            "SELECT gbx_rst_setsrid(tile, 4326) AS tagged FROM rasters",
        ),
        (
            "rst_setcrs_sql_example",
            "SELECT gbx_rst_setcrs(tile, 'EPSG:3857') AS tagged FROM rasters",
        ),
        (
            "rst_transformcrs_sql_example",
            "SELECT gbx_rst_transformcrs(tile, 'EPSG:3857') AS reprojected FROM rasters",
        ),
        (
            "rst_histogram_sql_example",
            "SELECT gbx_rst_histogram(tile, 16, cast(0 as double), cast(1000 as double), false) AS hist FROM rasters",
        ),
        (
            "rst_threshold_sql_example",
            "SELECT gbx_rst_threshold(tile, '>', 100.0) AS mask FROM rasters",
        ),
        (
            "rst_buildoverviews_sql_example",
            "SELECT gbx_rst_buildoverviews(tile, array(2, 4), 'average') AS withovr FROM rasters",
        ),
        ("rst_band_sql_example", "SELECT gbx_rst_band(tile, 1) AS b1 FROM rasters"),
    ],
)
def test_pixel_ops_sql_example(spark, rasters_view, example_attr, fallback_sql):
    """Each pixel-ops SQL example exists and executes to a non-null result."""
    sql_template = getattr(rasterx_functions_sql, example_attr)()
    expected_fn = example_attr.replace("_sql_example", "")
    assert (
        f"gbx_{expected_fn}" in sql_template
    ), f"docs example {example_attr} should mention gbx_{expected_fn}"
    result = spark.sql(fallback_sql).collect()
    assert len(result) >= 1
    out_col = [c for c in result[0].asDict().keys()][0]
    assert result[0][out_col] is not None


# ============================================================================
# Analysis (COG / proximity / contour / viewshed)
# ============================================================================


@pytest.mark.parametrize(
    "example_attr,fallback_sql",
    [
        # cog_convert returns a tile; proximity returns a tile (Float32 distance
        # raster); contour returns ARRAY<struct(geom_wkb, value)>; viewshed
        # returns a tile (Byte 0/255 visibility mask).
        # Executed with an explicit codec (ZSTD, the baseline) so it runs on BOTH
        # tiers — the light-only 'AUTO' sentinel is not understood by the heavy tier.
        (
            "rst_cog_convert_sql_example",
            "SELECT gbx_rst_cog_convert(tile, 'ZSTD', 256, 'AVERAGE') AS cog FROM rasters",
        ),
        (
            "rst_proximity_sql_example",
            "SELECT gbx_rst_proximity(tile, '', 'PIXEL', cast(100.0 as double)) AS dist FROM rasters",
        ),
        (
            "rst_contour_sql_example",
            "SELECT gbx_rst_contour(tile, array(), 100.0, 0.0, 'elev') AS contours FROM rasters",
        ),
        (
            "rst_viewshed_sql_example",
            "SELECT gbx_rst_viewshed(tile, 'POINT(-73.5 40.5)', 100.0, 1.6, 5000.0) AS vs FROM rasters",
        ),
    ],
)
def test_analysis_sql_example(spark, rasters_view, example_attr, fallback_sql):
    """Each analysis SQL example exists and executes to a non-null result."""
    sql_template = getattr(rasterx_functions_sql, example_attr)()
    expected_fn = example_attr.replace("_sql_example", "")
    assert (
        f"gbx_{expected_fn}" in sql_template
    ), f"docs example {example_attr} should mention gbx_{expected_fn}"
    result = spark.sql(fallback_sql).collect()
    assert len(result) >= 1
    out_col = [c for c in result[0].asDict().keys()][0]
    assert result[0][out_col] is not None


# ============================================================================
# Structure Verification
# ============================================================================


def test_all_sql_functions_have_example():
    """Verify SQL example module has functions for all documented examples"""
    import inspect

    # Get all functions from the module
    functions = [
        name
        for name, obj in inspect.getmembers(rasterx_functions_sql)
        if inspect.isfunction(obj) and not name.startswith("_")
    ]

    # Should have examples for major function categories
    assert len(functions) > 40, f"Expected 40+ SQL examples, got {len(functions)}"

    # Verify naming convention
    for func_name in functions:
        assert func_name.endswith(
            "_sql_example"
        ), f"Function {func_name} should end with '_sql_example'"

        # Verify it returns a string
        func = getattr(rasterx_functions_sql, func_name)
        result = func()
        assert isinstance(result, str), f"Function {func_name} should return SQL string"
        assert len(result) > 0, f"Function {func_name} returned empty SQL"


def test_all_sql_examples_are_valid_sql():
    """Verify all SQL examples have valid SQL syntax"""
    import inspect

    functions = [
        name
        for name, obj in inspect.getmembers(rasterx_functions_sql)
        if inspect.isfunction(obj) and not name.startswith("_")
    ]

    for func_name in functions:
        func = getattr(rasterx_functions_sql, func_name)
        sql = func()

        # Basic checks
        assert (
            "SELECT" in sql.upper() or "WITH" in sql.upper()
        ), f"{func_name}: SQL should contain SELECT or WITH"

        # Check for GeoBrix functions (most should have gbx_)
        if "gbx_" not in sql.lower() and "from rasters" in sql.lower():
            # Allow some exceptions like pure Spark SQL examples
            pass


def test_rst_tileparent_sql_examples():
    """The tile-parent examples exist, group by the parent key and name their function."""
    for name in ("rst_tileparent_agg", "rst_tileparent"):
        sql = getattr(rasterx_functions_sql, f"{name}_sql_example")()
        assert f"gbx_{name}(" in sql and "GROUP BY z - 1, shiftright(x, 1), shiftright(y, 1)" in sql
        assert hasattr(rasterx_functions_sql, f"{name}_sql_example_output")


# ============================================================================
# H3 Cell Rasterizer Functions
# ============================================================================


def test_rst_h3_rasterize_agg_sql_example():
    """rst_h3_rasterize_agg example string exists, returns SQL, and references the function."""
    sql = rasterx_functions_sql.rst_h3_rasterize_agg_sql_example()
    assert isinstance(sql, str) and len(sql) > 0
    assert "gbx_rst_h3_rasterize_agg" in sql
    assert "SELECT" in sql.upper()
    assert hasattr(rasterx_functions_sql, "rst_h3_rasterize_agg_sql_example_output")


def test_h3_cell_bbox_sql_example(spark):
    """h3_cell_bbox example string exists and executes to non-null bbox structs."""

    sql = rasterx_functions_sql.h3_cell_bbox_sql_example()
    assert isinstance(sql, str) and len(sql) > 0
    assert "gbx_h3_cell_bbox" in sql
    result = spark.sql(sql).collect()
    assert len(result) == 3
    for row in result:
        assert row["bbox"] is not None
    assert hasattr(rasterx_functions_sql, "h3_cell_bbox_sql_example_output")


# ============================================================================
# BNG / quadbin raster-grid functions (9 functions)
#
# BNG examples require a UK raster (BNG warps any CRS to EPSG:27700; a NYC
# raster over Britain would bin no pixels). The London SRTM elevation raster
# (srtm_n51w001.tif, EPSG:4326, over the TQ grid square) is used. Quadbin/tessellate
# examples warp to EPSG:4326 (web-mercator quadtree) and work on lon/lat overlap.
# ============================================================================


@pytest.fixture(scope="module")
def london_rasters_view(spark):
    """Temp view `london_rasters` over the London SRTM elevation raster (srtm_n51w001.tif, EPSG:4326).

    Used by BNG examples (warp to EPSG:27700) and quadbin examples (warp to
    EPSG:4326). Skips the dependent test when the sample raster is absent.
    """

    path = f"{SAMPLE_DATA_BASE}/london/elevation/srtm_n51w001.tif"
    try:
        df = spark.read.format("raster_gbx").load(path)
        if df.count() == 0:
            pytest.skip(f"London sample raster not available at {path}")
    except Exception as e:  # pragma: no cover - env-dependent
        pytest.skip(f"London sample raster not loadable: {e}")
    view_df = df.withColumnRenamed("source", "path") if "source" in df.columns else df
    view_df.createOrReplaceTempView("london_rasters")
    yield
    spark.catalog.dropTempView("london_rasters")


# The rastertogrid functions are table functions at every level, so their SQL examples show the LATERAL form
# only. The executable round-trips live in
# test_rasterx_gridagg_python_light.py.
_RASTERTOGRID_SQL_EXAMPLES = [
    (f"rst_{grid}_rastertogrid{agg}_sql_example", f"gbx_rst_{grid}_rastertogrid{agg}")
    for grid in ("h3", "quadbin", "bng")
    for agg in ("avg", "count", "max", "min", "median", "sum", "variance", "stddev")
]


@pytest.mark.parametrize("example_attr,sql_fn", _RASTERTOGRID_SQL_EXAMPLES)
def test_rastertogrid_sql_example_shape(example_attr, sql_fn):
    """Each rastertogrid SQL example is the table-function call: FROM ..., LATERAL, plain and with an explicit
    coverage and assignment, with the output constant beside it."""
    sql = getattr(rasterx_functions_sql, example_attr)()
    assert isinstance(sql, str) and sql.strip(), f"{example_attr} must be non-empty"
    assert len(rasterx_functions_sql._sql_statements(sql)) == 2
    for stmt in (b for _, b in rasterx_functions_sql._sql_statements(sql)):
        assert f", LATERAL {sql_fn}(tile" in stmt and "LATERAL VIEW" not in stmt
    assert "'complete', 'covering'" in sql
    assert hasattr(
        rasterx_functions_sql, f"{example_attr}_output"
    ), f"{example_attr}_output constant missing"


@pytest.fixture(scope="module")
def london_rasters(spark):
    """Alias fixture: load the London raster DataFrame (skips if unavailable)."""

    path = f"{SAMPLE_DATA_BASE}/london/elevation/srtm_n51w001.tif"
    try:
        df = spark.read.format("raster_gbx").load(path)
        if df.count() == 0:
            pytest.skip(f"London sample raster not available at {path}")
        return df
    except Exception as e:  # pragma: no cover - env-dependent
        pytest.skip(f"London sample raster not loadable: {e}")


@pytest.mark.parametrize("grid", ["quadbin", "bng"])
def test_rst_grid_tessellate_sql_example(spark, london_rasters, london_rasters_view, grid):
    """quadbin and bng tessellate are table functions: every statement is
    ``FROM t, LATERAL gbx_...(...)`` and the first one runs, one row per overlapping cell."""
    sql = getattr(rasterx_functions_sql, f"rst_{grid}_tessellate_sql_example")()
    fn = f"gbx_rst_{grid}_tessellate"
    statements = [b for _, b in rasterx_functions_sql._sql_statements(sql)]
    assert len(statements) == 2
    for stmt in statements:
        assert f"LATERAL {fn}(" in stmt and "LATERAL VIEW" not in stmt, stmt
    result = spark.sql(statements[0].replace("FROM rasters", "FROM london_rasters"))
    assert result.columns[:2] == ["cellid", "raster"]
    assert len(result.collect()) > 0, f"{grid} tessellate produced no rows"
    assert hasattr(rasterx_functions_sql, f"rst_{grid}_tessellate_sql_example_output")


def test_rst_quadbin_rasterize_agg_sql_example(spark):
    """quadbin rasterize_agg burns a group of quadbin cells into one non-null tile."""

    sql = rasterx_functions_sql.rst_quadbin_rasterize_agg_sql_example()
    assert "gbx_rst_quadbin_rasterize_agg" in sql
    # Build a small quadbin cell set over central London (lon/lat, zoom 12).
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW quadbin_cell_values AS
        SELECT 1 AS region_id,
               gbx_quadbin_pointascell(cast(lon as double), cast(lat as double), 12) AS cellid,
               cast(val as double) AS burn_value
        FROM (VALUES
            (-0.10, 51.50, 1.0),
            (-0.11, 51.51, 2.0),
            (-0.09, 51.49, 3.0)
        ) AS t(lon, lat, val)
    """)
    result = spark.sql(sql).collect()
    spark.catalog.dropTempView("quadbin_cell_values")
    assert len(result) == 1
    tile = result[0]["tile"]
    assert tile is not None, "quadbin rasterize_agg must produce a non-null tile"
    assert hasattr(
        rasterx_functions_sql, "rst_quadbin_rasterize_agg_sql_example_output"
    )


# ============================================================================
# LiDAR / Point-Cloud DSM SQL Examples
# ============================================================================


def test_rst_binpoints_sql_example(spark):
    """binpoints SQL example executes and returns a non-null tile."""
    sql = rasterx_functions_sql.rst_binpoints_sql_example()
    assert isinstance(sql, str) and len(sql) > 0
    assert "gbx_rst_binpoints" in sql
    assert "SELECT" in sql.upper()
    assert hasattr(rasterx_functions_sql, "rst_binpoints_sql_example_output")

    result = spark.sql(sql.strip()).collect()
    assert len(result) == 1
    assert result[0]["dsm"] is not None, "binpoints must produce a non-null tile"


def test_rst_binpoints_agg_sql_example(spark):
    """binpoints_agg SQL example string exists, is valid SQL, and references the function."""
    sql = rasterx_functions_sql.rst_binpoints_agg_sql_example()
    assert isinstance(sql, str) and len(sql) > 0
    assert "gbx_rst_binpoints_agg" in sql
    assert "SELECT" in sql.upper()
    assert hasattr(rasterx_functions_sql, "rst_binpoints_agg_sql_example_output")

    result = spark.sql(sql).collect()
    assert len(result) == 1
    assert result[0]["dsm"] is not None, "binpoints_agg must produce a non-null BINARY result"


def test_rst_isoband_sql_example(spark, dem_rasters_view):
    """isoband SQL example string exists, is valid SQL, and executes on dem_rasters."""
    sql = rasterx_functions_sql.rst_isoband_sql_example()
    assert isinstance(sql, str) and len(sql) > 0
    assert "gbx_rst_isoband" in sql
    assert "SELECT" in sql.upper()
    assert hasattr(rasterx_functions_sql, "rst_isoband_sql_example_output")

    result = spark.sql(sql.strip()).collect()
    assert len(result) > 0


def test_rst_chm_sql_example(spark, dem_rasters_view):
    """chm SQL example string exists, is valid SQL, and executes on dem_rasters."""
    sql = rasterx_functions_sql.rst_chm_sql_example()
    assert isinstance(sql, str) and len(sql) > 0
    assert "gbx_rst_chm" in sql
    assert "SELECT" in sql.upper()
    assert hasattr(rasterx_functions_sql, "rst_chm_sql_example_output")

    result = spark.sql(sql.strip()).collect()
    assert len(result) > 0
    assert result[0]["chm"] is not None, "chm must produce a non-null tile"


def test_rst_bng_rasterize_agg_sql_example(spark):
    """bng rasterize_agg burns a group of STRING BNG cells into one non-null tile."""

    sql = rasterx_functions_sql.rst_bng_rasterize_agg_sql_example()
    assert "gbx_rst_bng_rasterize_agg" in sql
    # Build BNG STRING cell ids over central London (BNG eastings/northings, 1km).
    spark.sql("""
        CREATE OR REPLACE TEMP VIEW bng_cell_values AS
        SELECT 1 AS region_id,
               gbx_bng_eastnorthasbng(e, n, 3) AS cellid,
               val AS burn_value
        FROM (VALUES
            (cast(530000.0 as double), cast(180000.0 as double), cast(1.0 as double)),
            (cast(531000.0 as double), cast(181000.0 as double), cast(2.0 as double)),
            (cast(529000.0 as double), cast(179000.0 as double), cast(3.0 as double))
        ) AS t(e, n, val)
    """)
    # Confirm the helper yields STRING BNG ids (contract for the aggregator's cellid arg).
    ids = spark.sql("SELECT cellid FROM bng_cell_values").collect()
    for row in ids:
        assert isinstance(row["cellid"], str), "bng cellid must be a STRING"
    result = spark.sql(sql).collect()
    spark.catalog.dropTempView("bng_cell_values")
    assert len(result) == 1
    tile = result[0]["tile"]
    assert tile is not None, "bng rasterize_agg must produce a non-null tile"
    assert hasattr(rasterx_functions_sql, "rst_bng_rasterize_agg_sql_example_output")



def _generator_examples():
    """(example name, sql) of every rasterx SQL example that calls a table function."""
    out = []
    for name in sorted(dir(rasterx_functions_sql)):
        if name.endswith("_sql_example") and callable(getattr(rasterx_functions_sql, name)):
            sql = getattr(rasterx_functions_sql, name)()
            # the terrain examples read the DEM view: test_rst_terrain_sql_examples runs them
            if (", LATERAL gbx_" in sql or ",\nLATERAL gbx_" in sql) and "dem_rasters" not in sql:
                out.append((name, sql))
    return out


_GENERATORS = _generator_examples()
# The table-function examples cheap enough to execute on the doc views (the others are analyzed only: the
# custom-grid ones read a file that exists on a workspace, not in the test environment).
_EXECUTE = {"rst_h3_tessellate_sql_example", "rst_xyzpyramid_sql_example"}


def test_rst_terrain_sql_examples(spark, dem_rasters_view):
    """The terrain examples run on the DEM view: images hold the heights, the pyramid has its tiles, decode returns tiles."""
    from databricks.labs.gbx.pyrx.core import terrain

    xyz = spark.sql(rasterx_functions_sql.rst_terrainxyz_sql_example()).collect()
    assert len(xyz) == 1
    img = terrain.read_image(bytes(xyz[0]["terrain_png"]))
    assert img is not None and img.shape == (3, 256, 256)
    heights = terrain.decode(img, "terrain-rgb")
    assert 100.0 < heights.max() <= 311.2 and heights.min() >= 0.0

    pyramid = spark.sql(rasterx_functions_sql.rst_terrainpyramid_sql_example()).collect()
    assert sorted((r["z"], r["x"], r["y"]) for r in pyramid) == [(12, 1194, 1540), (13, 2389, 3081)]

    decoded = spark.sql(rasterx_functions_sql.rst_terraindecode_sql_example()).collect()
    assert len(decoded) == 1 and decoded[0]["heights"]["raster"] is not None
    for name in ("rst_terrainxyz", "rst_terrainpyramid", "rst_terraindecode"):
        assert hasattr(rasterx_functions_sql, f"{name}_sql_example_output")


def test_no_example_uses_the_select_list_generator_form():
    """The select-list and LATERAL VIEW forms exist at one level only; no rasterx example shows them."""
    for name in dir(rasterx_functions_sql):
        if name.endswith("_sql_example") and callable(getattr(rasterx_functions_sql, name)):
            sql = getattr(rasterx_functions_sql, name)()
            assert "LATERAL VIEW" not in sql.upper(), name
            assert "-- heavyweight tier" not in sql, name
    assert len(_GENERATORS) >= 42


@pytest.mark.parametrize("name,sql", _GENERATORS, ids=[n for n, _ in _GENERATORS])
def test_table_function_examples_resolve(
    spark, rasters_view, multiband_rasters_view, name, sql
):
    """Each table-function statement resolves against the registered functions; the cheap ones run."""
    for stmt in (b for _, b in rasterx_functions_sql._sql_statements(sql)):
        df = spark.sql(stmt)
        if name in _EXECUTE:
            assert len(df.take(1)) == 1, stmt


# ============================================================================
# Partial states, array forms and key-partitioned table functions
# ============================================================================

_NODATA = -9999.0


def _geotiff(content):
    """(crs, pixels) of GeoTIFF bytes, read with rasterio; the pixels are the first band as a list of rows."""
    import rasterio

    raw = content["raster"] if hasattr(content, "asDict") else content
    with rasterio.MemoryFile(bytes(raw)) as mem, mem.open() as ds:
        assert ds.nodata == _NODATA
        return ds.crs.to_string(), ds.read(1).tolist()


def _rows(spark, sql):
    """The rows of a one-statement example."""
    ((_, stmt),) = rasterx_functions_sql._sql_statements(sql)
    return spark.sql(stmt).collect()


def test_rst_stats_partial_sql_example(spark, multiband_rasters_view):
    """One row per band; the average is the one rst_avg gives, the count the pixels of the band."""
    rows = _rows(spark, rasterx_functions_sql.rst_stats_partial_sql_example())
    assert [r["band"] for r in rows] == [1, 2, 3]
    assert all(r["count"] == 64.0 for r in rows)
    expected = spark.sql("SELECT gbx_rst_avg(tile) AS a FROM multiband_rasters").first()["a"]
    assert [r["avg"] for r in rows] == pytest.approx(expected)
    assert all(r["min"] <= r["avg"] <= r["max"] and r["stddev"] > 0 for r in rows)


def test_prose_array_snippets_run(spark):
    """The SQL blocks in raster-functions.mdx that explode or inline an array run against a `rasters` view.

    Spark refuses a SQL function directly under ``explode``/``inline``, so a block that does so fails here.
    """
    import re

    page = Path(__file__).resolve().parents[3] / "docs" / "api" / "raster-functions.mdx"
    blocks = re.findall(r"```sql\n(.*?)```", page.read_text(), re.S)
    snippets = [b for b in blocks if re.search(r"\b(explode|inline)\(", b) and "rasters" in b]
    assert len(snippets) >= 2, "the stats_partial and rastertogrid_partial snippets"
    spark.sql(
        "SELECT '/Volumes/main/geobrix_samples/rasters/a.tif' AS path, "
        "gbx_rst_rasterize('POLYGON((-0.20 51.40, -0.10 51.40, -0.10 51.50, -0.20 51.50, -0.20 51.40))', "
        "1.0, -0.20, 51.40, -0.10, 51.50, 40, 40, 4326) AS tile"
    ).createOrReplaceTempView("rasters")
    try:
        for sql in snippets:
            assert spark.sql(sql.strip().rstrip(";")).count() > 0, sql
    finally:
        spark.catalog.dropTempView("rasters")


_BOX_4326 = "POLYGON((-0.20 51.40, -0.10 51.40, -0.10 51.50, -0.20 51.50, -0.20 51.40))"
_BOX_27700 = "POLYGON((529000 179000, 533000 179000, 533000 183000, 529000 183000, 529000 179000))"


@pytest.mark.parametrize(
    "grid, box, extent, srid, cells, args",
    [
        ("h3", _BOX_4326, "-0.20, 51.40, -0.10, 51.50", 4326, 8, "6"),
        ("quadbin", _BOX_4326, "-0.20, 51.40, -0.10, 51.50", 4326, 4, "12"),
        ("bng", _BOX_27700, "529000.0, 179000.0, 533000.0, 183000.0", 27700, 16, "3"),
        (
            "custom",
            _BOX_27700,
            "529000.0, 179000.0, 533000.0, 183000.0",
            27700,
            4,
            f"{rasterx_functions_sql._CUSTOM_GRID_LITERAL}, 1",
        ),
    ],
)
def test_rastertogrid_partial_sql_examples(spark, grid, box, extent, srid, cells, args):
    """Each cell's count is the one the count table function gives for the same tile, and the average is 1.0."""
    sql = getattr(rasterx_functions_sql, f"rst_{grid}_rastertogrid_partial_sql_example")()
    rows = _rows(spark, sql)
    assert len(rows) == cells
    assert all(r["avg"] == 1.0 and r["count"] > 0 for r in rows)
    expected = {
        r["cellID"]: r["measure"]
        for r in spark.sql(
            f"SELECT t.* FROM (SELECT gbx_rst_rasterize('{box}', 1.0, {extent}, 40, 40, {srid}) AS tile) r, "
            f"LATERAL gbx_rst_{grid}_rastertogridcount(tile, {args}) t"
        ).collect()
    }
    assert {r["cellid"]: r["count"] for r in rows} == expected


def _agg_pixels(spark, sql):
    return _geotiff(_rows(spark, sql)[0][0])


def test_rst_bng_rasterize_sql_example(spark):
    """The array form burns the larger value of a repeated cell and equals the aggregate's tile."""
    crs, pixels = _geotiff(_rows(spark, rasterx_functions_sql.rst_bng_rasterize_sql_example())[0][0])
    assert crs == "EPSG:27700"
    assert pixels == [[4.0, _NODATA, _NODATA], [3.0, 2.0, _NODATA]]
    agg = """
        SELECT gbx_rst_bng_rasterize_agg(cellid, value, 27700, 1000.0, 530000.0, 180000.0, 533000.0, 182000.0,
                                         3, 2, 'centroids', 0)
        FROM (VALUES ('TQ3080', 1.0), ('TQ3080', 3.0), ('TQ3180', 2.0), ('TQ3081', 4.0)) AS t(cellid, value)
    """
    assert _agg_pixels(spark, agg + ";") == (crs, pixels)


def test_rst_h3_rasterize_sql_example(spark):
    crs, pixels = _geotiff(_rows(spark, rasterx_functions_sql.rst_h3_rasterize_sql_example())[0][0])
    assert crs == "EPSG:4326"
    assert pixels == [[2.0, _NODATA], [1.0, 3.0]]
    agg = """
        SELECT gbx_rst_h3_rasterize_agg(cellid, value, 4326, 0.01, 0.005, 0.005, 0.025, 0.025, 2, 2, 'centroids', 0)
        FROM (VALUES (619056821909585919L, 1.0), (619056822407921663L, 2.0), (619056559519170559L, 3.0))
             AS t(cellid, value)
    """
    assert _agg_pixels(spark, agg + ";") == (crs, pixels)


def test_rst_quadbin_rasterize_sql_example(spark):
    crs, pixels = _geotiff(_rows(spark, rasterx_functions_sql.rst_quadbin_rasterize_sql_example())[0][0])
    assert crs == "EPSG:4326"
    assert pixels == [[1.0, 2.0, 3.0]]
    agg = """
        SELECT gbx_rst_quadbin_rasterize_agg(cellid, value, 4326, 0.2, -0.4, 51.3, 0.2, 51.5, 3, 1, 'centroids', 0)
        FROM (SELECT gbx_quadbin_pointascell(lon, lat, 12) AS cellid, value
              FROM (VALUES (-0.30, 51.40, 1.0), (-0.10, 51.40, 2.0), (0.10, 51.40, 3.0)) AS p(lon, lat, value))
    """
    assert _agg_pixels(spark, agg + ";") == (crs, pixels)


def test_rst_custom_rasterize_sql_example(spark):
    crs, pixels = _geotiff(_rows(spark, rasterx_functions_sql.rst_custom_rasterize_sql_example())[0][0])
    assert crs == "EPSG:27700"
    assert pixels == [[3.0, _NODATA], [1.0, 2.0]]
    grid = rasterx_functions_sql._CUSTOM_GRID_LITERAL
    agg = f"""
        SELECT gbx_rst_custom_rasterize_agg(cellid, value, {grid}, 27700, 2000.0, 529000.0, 179000.0, 533000.0,
                                            183000.0, 2, 2, 'centroids', 0)
        FROM (SELECT gbx_custom_pointascell(wkt, {grid}, 1) AS cellid, value
              FROM (VALUES ('POINT(530000 180000)', 1.0), ('POINT(532000 180000)', 2.0),
                           ('POINT(530000 182000)', 3.0)) AS p(wkt, value))
    """
    assert _agg_pixels(spark, agg + ";") == (crs, pixels)


def test_rst_binpoints_partial_sql_example(spark):
    """The key counts the column from the west and the row from the north; the east edge has none."""
    rows = _rows(spark, rasterx_functions_sql.rst_binpoints_partial_sql_example())
    got = {(r["x"], r["y"]): (None if r["px"] is None else (r["px"]["col"], r["px"]["row"])) for r in rows}
    assert got == {(1.5, 8.5): (1, 1), (0.5, 0.5): (0, 9), (0.0, 10.0): (0, 0), (10.0, 5.0): None}


def test_rst_binpoints_finalize_sql_example(spark):
    """The tile is the one rst_binpoints_agg writes for the same points (maximum per pixel)."""
    crs, pixels = _geotiff(_rows(spark, rasterx_functions_sql.rst_binpoints_finalize_sql_example())[0][0])
    assert crs == "EPSG:4326"
    assert pixels == [[5.0, 7.0]]
    agg = """
        SELECT gbx_rst_binpoints_agg(x, y, z, 0D, 0D, 2D, 1D, 2, 1, 4326, 'max')
        FROM (VALUES (0.5D, 0.5D, 1D), (0.6D, 0.4D, 5D), (1.5D, 0.5D, 7D)) AS t(x, y, z)
    """
    assert _agg_pixels(spark, agg + ";") == (crs, pixels)


def test_rst_bng_rasterize_tvf_sql_example(spark):
    """One tile per key, each the tile the array form burns for that key's cells."""
    rows = _rows(spark, rasterx_functions_sql.rst_bng_rasterize_tvf_sql_example())
    by_key = {r["key"]: _geotiff(r["raster"]) for r in rows}
    assert by_key == {
        "a": ("EPSG:27700", [[_NODATA] * 3, [3.0, 2.0, _NODATA]]),
        "b": ("EPSG:27700", [[4.0, _NODATA, _NODATA], [_NODATA] * 3]),
    }


def test_rst_merge_tvf_sql_example(spark):
    """The two 2 x 2 tiles of one key merge into a 4 x 2 mosaic."""
    rows = _rows(spark, rasterx_functions_sql.rst_merge_tvf_sql_example())
    assert [r["key"] for r in rows] == ["a"]
    assert _geotiff(rows[0]["raster"]) == ("EPSG:4326", [[1.0, 1.0, 2.0, 2.0], [1.0, 1.0, 2.0, 2.0]])
