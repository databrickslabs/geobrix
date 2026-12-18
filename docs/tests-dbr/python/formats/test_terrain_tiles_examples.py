"""Runs every example of docs/docs/writers/terrain-tiles.mdx on Databricks."""

import io
import json
import os
import shutil
import sys
from pathlib import Path

import numpy as np
import pytest
import rasterio
from PIL import Image
from rasterio.transform import from_bounds

sys.path.insert(0, str(Path(__file__).parent))
import terrain_tiles_examples as ex  # noqa: E402

from databricks.labs.gbx.pyrx.core import terrain  # noqa: E402
from databricks.labs.gbx.tiles.errors import TileTableError  # noqa: E402
from databricks.labs.gbx.tiles.functions import gbx_tiles_write  # noqa: E402

pytestmark = [pytest.mark.tiles, pytest.mark.terrain]

PEAK = 3000.0  # the height of the hill at its centre, in metres
NODATA = -32768.0


def hill(width=512, height=512):
    """The DEM the page uses: a smooth hill at (7.5, 46.5), 500 m at its foot, with a NoData patch at a corner."""
    west, south, east, north = ex.DEM_BOUNDS
    lon = west + (np.arange(width) + 0.5) * (east - west) / width
    lat = north - (np.arange(height) + 0.5) * (north - south) / height
    dx, dy = np.meshgrid(lon - 7.5, lat - 46.5)
    heights = (500.0 + (PEAK - 500.0) * np.exp(-(dx**2 + dy**2) / 0.04)).astype("float32")
    heights[:20, :20] = NODATA
    return heights


def _dem(gpq, tmp_path, name="dem"):
    """Write the DEM as a GeoTIFF in a Volume folder and expose it as the view ``dem``, as the page's SETUP does.

    The file is written to a local folder and copied: a Volume mount does not take the seeks of a GeoTIFF write.
    """
    from databricks.labs.gbx.manager import register_sources

    register_sources(gpq.spark, only=["gtiff_gbx"])  # a test run alone has not registered the reader the page's SETUP uses
    folder = f"{gpq.volume}/{name}"
    os.makedirs(folder, exist_ok=True)
    data = hill()
    transform = from_bounds(*ex.DEM_BOUNDS, data.shape[1], data.shape[0])
    local = str(tmp_path / "alps.tif")
    with rasterio.open(
        local, "w", driver="GTiff", width=data.shape[1], height=data.shape[0], count=1,
        dtype="float32", crs="EPSG:4326", transform=transform, nodata=NODATA,
    ) as dst:  # fmt: skip
        dst.write(data, 1)
    shutil.copyfile(local, folder + "/alps.tif")  # sequential copy to the FUSE mount
    gpq.spark.read.format("gtiff_gbx").load(folder).createOrReplaceTempView("dem")
    return folder


def _name(gpq, short):
    return f"{gpq.catalog}.{gpq.schema}.{short}"


def _exports(gpq):
    os.makedirs(gpq.volume + "/exports", exist_ok=True)
    return gpq.volume + "/exports"


def _props(gpq, table):
    return {r.key: r.value for r in gpq.spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}


def _heights(blob, encoding):
    """The heights of a terrain image, decoded here from its colour bytes."""
    return terrain.decode(terrain.read_image(bytes(blob)), encoding)


def test_render_tile(gpq, tmp_path):
    _dem(gpq, tmp_path)
    png = ex.render_tile(gpq.spark)
    assert bytes(png)[:8] == b"\x89PNG\r\n\x1a\n"
    image = Image.open(io.BytesIO(bytes(png)))
    assert image.mode == "RGB" and image.size == (256, 256)  # three colour bytes, no alpha
    heights = _heights(png, "terrain-rgb")
    # beyond the DEM a pixel takes nodata_height (0 m); no valid height blends toward it
    assert abs(heights.max() - PEAK) < 3.0 and heights[heights > 0].min() > 490.0


def test_render_options(gpq, tmp_path):
    _dem(gpq, tmp_path, "dem_options")
    webp = bytes(ex.render_options(gpq.spark))
    assert webp[:4] == b"RIFF" and webp[8:12] == b"WEBP"
    image = Image.open(io.BytesIO(webp))
    assert image.size == (512, 512)
    # a DEM in feet: the heights are scaled by 0.3048
    assert abs(_heights(webp, "terrarium").max() - PEAK * 0.3048) < 3.0 * 0.3048


def test_a_tile_outside_the_dem_is_null_not_transparent(gpq, tmp_path):
    _dem(gpq, tmp_path, "dem_outside")
    from databricks.labs.gbx import register

    register(gpq.spark, only=["gbx_rst_terrainxyz", "gbx_rst_tilexyz"])
    row = gpq.spark.sql(
        "SELECT gbx_rst_terrainxyz(tile, 8, 10, 10) AS terrain, gbx_rst_tilexyz(tile, 8, 10, 10) AS imagery FROM dem"
    ).first()
    assert row.terrain is None  # the page: terrain gives NULL
    assert row.imagery is not None  # imagery gives a transparent image


def test_write_terrain_tiles(gpq, tmp_path):
    _dem(gpq, tmp_path, "dem_write")
    table = _name(gpq, "terrain_tiles")
    assert ex.write_terrain_tiles(gpq.spark, table) == table
    df = gpq.spark.table(table)
    assert df.columns == ["tile_id", "z", "x", "y", "tile"] and df.count() == 6
    props = _props(gpq, table)
    assert props["gbx.tiles.encoding"] == "terrain-rgb" and props["gbx.tiles.tile_type"] == "png"
    assert (props["gbx.tiles.minzoom"], props["gbx.tiles.maxzoom"]) == ("6", "8")
    assert df.where("z = 8").count() == 4
    top = ex.decode_tile_table(gpq.spark, table)
    assert abs(top - PEAK) < 3.0
    # a terrain table does not mix with imagery tiles of the same type
    frame = gpq.spark.table(table).select("z", "x", "y", "tile")
    with pytest.raises(TileTableError, match="Fix:"):
        gbx_tiles_write(frame, table, mode="append")


def test_write_terrarium_tiles(gpq, tmp_path):
    _dem(gpq, tmp_path, "dem_terrarium")
    table = _name(gpq, "terrarium_tiles")
    assert ex.write_terrarium_tiles(gpq.spark, table) == table
    props = _props(gpq, table)
    assert props["gbx.tiles.encoding"] == "terrarium" and props["gbx.tiles.tile_type"] == "webp"
    row = gpq.spark.table(table).where("z = 8 AND x = 133 AND y = 90").first()
    assert abs(_heights(row.tile, "terrarium").max() - PEAK) < 3.0


def test_a_terrain_table_refuses_a_lossy_or_mismatched_format(gpq, tmp_path):
    _dem(gpq, tmp_path, "dem_refusals")
    from databricks.labs.gbx import register

    register(gpq.spark, only=["gbx_rst_terrainxyz"])
    with pytest.raises(Exception, match="Fix:"):
        gpq.spark.sql("SELECT gbx_rst_terrainxyz(tile, 8, 133, 90, 'terrain-rgb', 'JPEG') FROM dem").collect()
    with pytest.raises(Exception, match="Fix:"):
        gpq.spark.sql("SELECT gbx_rst_terrainxyz(tile, 8, 133, 90, 'mapbox') FROM dem").collect()


def test_tilejson(gpq, tmp_path):
    _dem(gpq, tmp_path, "dem_json")
    rgb, terrarium = _name(gpq, "terrain_json"), _name(gpq, "terrarium_json")
    ex.write_terrain_tiles(gpq.spark, rgb)
    ex.write_terrarium_tiles(gpq.spark, terrarium)
    doc = ex.tilejson(gpq.spark, rgb)
    assert doc["tilejson"] == "3.0.0" and doc["encoding"] == "mapbox" and doc["name"] == "terrain"
    assert doc["tiles"] == ["https://tiles.example.com/terrain/{z}/{x}/{y}.png"]
    assert (doc["minzoom"], doc["maxzoom"]) == (6, 8)
    assert ex.tilejson(gpq.spark, terrarium)["encoding"] == "terrarium"
    json.dumps(doc)  # a document a server can return


def test_to_pmtiles_and_decode_the_archive(gpq, tmp_path):
    _dem(gpq, tmp_path, "dem_pm")
    table = _name(gpq, "terrain_pm")
    ex.write_terrain_tiles(gpq.spark, table)
    archive = _exports(gpq) + "/terrain.pmtiles"
    assert ex.to_pmtiles(gpq.spark, table, archive) == archive
    assert Path(archive).stat().st_size > 0
    assert abs(ex.decode_archive(gpq.spark, archive) - PEAK) < 3.0
    # and the archive loads back into a table with its encoding
    from databricks.labs.gbx.tiles.functions import gbx_tiles_from_pmtiles

    back = _name(gpq, "terrain_pm_back")
    gbx_tiles_from_pmtiles(gpq.spark, archive, back)
    assert _props(gpq, back)["gbx.tiles.encoding"] == "terrain-rgb"
