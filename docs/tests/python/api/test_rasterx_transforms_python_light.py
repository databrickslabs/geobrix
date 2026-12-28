"""
Tests for coordinate-transform & tiling light-tier examples.
Each function is called on the single-band fixture and assertions verify the return values.
"""

from pyspark.sql import functions as f
from _fixtures import single_band_tile_df
from databricks.labs.gbx.rasterx import functions as rx_api

try:
    from . import rasterx_transforms_python_light as transforms_examples
except (ModuleNotFoundError, ImportError):
    import rasterx_transforms_python_light as transforms_examples


def test_rst_rastertoworldcoord_python_example(spark):
    """Pixel (100, 80) → world (2122955.0, -10791275.0)."""
    coord = transforms_examples.rst_rastertoworldcoord_python_example(spark)
    assert coord is not None
    assert coord.x == 2122955.0 and coord.y == -10791275.0


def test_rst_rastertoworldcoordx_python_example(spark):
    """Pixel (100, 80) → world easting 2122955.0."""
    x = transforms_examples.rst_rastertoworldcoordx_python_example(spark)
    assert x == 2122955.0


def test_rst_rastertoworldcoordy_python_example(spark):
    """Pixel (100, 80) → world northing -10791275.0."""
    y = transforms_examples.rst_rastertoworldcoordy_python_example(spark)
    assert y == -10791275.0


def test_rst_worldtorastercoord_python_example(spark):
    """World (2122955, -10791275) → pixel (100, 80) — inverse round-trip."""
    coord = transforms_examples.rst_worldtorastercoord_python_example(spark)
    assert coord is not None
    assert coord.x == 100 and coord.y == 80


def test_rst_worldtorastercoordx_python_example(spark):
    """World (2122955, -10791275) → pixel column 100."""
    col = transforms_examples.rst_worldtorastercoordx_python_example(spark)
    assert col == 100


def test_rst_worldtorastercoordy_python_example(spark):
    """World (2122955, -10791275) → pixel row 80."""
    row = transforms_examples.rst_worldtorastercoordy_python_example(spark)
    assert row == 80


def test_rst_to_webmercator_python_example(spark):
    """Test reprojection to Web Mercator."""
    from databricks.labs.gbx import manager as gbx_manager

    gbx_manager.register_family(spark, ('gbx_rst_', 'gbx_pmtiles_'), level="L3")
    df = single_band_tile_df(spark)
    result = df.select(rx_api.rst_to_webmercator("tile").alias("tile")).first()
    tile = result["tile"]
    assert tile is not None
    # Light tiles have raster bytes populated
    assert tile[0] == 0  # band count
    assert tile[1] is not None  # raster bytes


def test_rst_tilexyz_python_light_example(spark):
    """rst_tilexyz renders a single XYZ tile as PNG bytes (never null)."""
    result = transforms_examples.rst_tilexyz_python_example(spark)
    assert result is not None
    assert len(bytes(result)) > 0


def test_rst_xyzpyramid_python_light_example(spark):
    """rst_xyzpyramid (UDTF via LATERAL) yields one row per XYZ tile."""
    rows = transforms_examples.rst_xyzpyramid_python_example(spark)
    assert isinstance(rows, list) and len(rows) >= 1
    assert "bytes" in rows[0].asDict()


def _decoded_heights(png):
    """The heights (metres) of a terrain-rgb PNG, read with the codec the functions use."""
    from databricks.labs.gbx.pyrx.core import terrain

    img = terrain.read_image(bytes(png))
    assert img is not None and img.shape == (3, 256, 256), "an RGB PNG, no alpha band"
    return terrain.decode(img, "terrain-rgb")


def test_rst_terrainxyz_python_light_example(spark):
    """rst_terrainxyz packs the DEM's heights (0 to 311 m) in an RGB PNG."""
    png = transforms_examples.rst_terrainxyz_python_example(spark)
    heights = _decoded_heights(png)
    # the DEM spans 640 m of a 256-pixel tile, so most of the tile is the fill (0 m)
    assert heights.max() > 100.0 and heights.max() <= 311.2
    assert heights.min() >= 0.0


def test_rst_terrainpyramid_python_light_example(spark):
    """rst_terrainpyramid (UDTF via LATERAL) yields one terrarium image per tile of the DEM."""
    rows = transforms_examples.rst_terrainpyramid_python_example(spark)
    assert sorted((r["z"], r["x"], r["y"]) for r in rows) == [
        (12, 1194, 1540),
        (13, 2389, 3081),
    ]
    assert all(r["bytes"] is not None for r in rows)


def test_rst_terraindecode_python_light_example(spark):
    """rst_terraindecode returns a Float32 tile in EPSG:3857 of the heights the image holds."""
    import rasterio

    tile = transforms_examples.rst_terraindecode_python_example(spark)
    with rasterio.MemoryFile(bytes(tile["raster"])) as mem, mem.open() as ds:
        assert (ds.crs.to_epsg(), ds.count, ds.width, ds.height) == (3857, 1, 256, 256)
        assert ds.dtypes[0] == "float32"
        heights = ds.read(1)
    assert heights.max() > 100.0 and heights.max() <= 311.2


def test_rst_tileparent_agg_python_example(spark):
    """rst_tileparent_agg gives one PNG parent of zoom 12 for the DEM's zoom-13 tiles."""
    rows = transforms_examples.rst_tileparent_agg_python_example(spark)
    assert len(rows) >= 1 and all(r["z"] == 12 for r in rows)
    assert all(bytes(r["bytes"])[:8] == b"\x89PNG\r\n\x1a\n" for r in rows)


def test_rst_tileparent_python_example(spark):
    """rst_tileparent (the array twin) gives the same parent bytes as the aggregate."""
    agg = transforms_examples.rst_tileparent_agg_python_example(spark)
    twin = transforms_examples.rst_tileparent_python_example(spark)
    key = lambda r: (r["z"], r["x"], r["y"])  # noqa: E731
    assert {key(r): bytes(r["bytes"]) for r in agg} == {
        key(r): bytes(r["bytes"]) for r in twin
    }


def test_rst_h3_tessellate_python_light_example(spark):
    """rst_h3_tessellate (UDTF via LATERAL) yields one v2-Tile row per H3 cell."""
    rows = transforms_examples.rst_h3_tessellate_python_example(spark)
    assert isinstance(rows, list) and len(rows) >= 1
    assert "cellid" in rows[0].asDict() and rows[0]["raster"] is not None


def test_rst_bng_tessellate_python_light_example(spark):
    """rst_bng_tessellate (UDTF via LATERAL) yields 1km BNG cell rows over London."""
    rows = transforms_examples.rst_bng_tessellate_python_example(spark)
    # Synthetic 2km London raster (EPSG:27700) → several overlapping 1km cells.
    assert isinstance(rows, list) and len(rows) >= 1
    assert "cellid" in rows[0].asDict() and rows[0]["raster"] is not None


def test_rst_quadbin_tessellate_python_light_example(spark):
    """rst_quadbin_tessellate (UDTF via LATERAL) yields one row per quadbin cell."""
    rows = transforms_examples.rst_quadbin_tessellate_python_example(spark)
    assert isinstance(rows, list) and len(rows) >= 1
    assert "cellid" in rows[0].asDict() and rows[0]["raster"] is not None


def test_rst_custom_tessellate_python_light_example(spark):
    """rst_custom_tessellate (UDTF via LATERAL) yields chip rows for a synthetic BNG raster.

    Synthesizes a 2km London raster (EPSG:27700) and tessellates it into four
    1km custom-grid cells. Expects at least one chip row with [cellid, raster].
    """
    rows = transforms_examples.rst_custom_tessellate_python_example(spark)
    assert isinstance(rows, list) and len(rows) >= 1, (
        "rst_custom_tessellate should yield >=1 chip row for a 2km London raster at res=1"
    )
    first = rows[0].asDict()
    assert "cellid" in first, "rst_custom_tessellate result must have 'cellid' column"
    assert first["raster"] is not None, "chip raster must be non-null"
