"""Small rasters and tile frames for the folder-writer and overview doc tests (Docker only).

The pages show the examples, not these helpers. ``imagery_view`` and ``dem_view`` register the view the examples
read (``rasters`` and ``dem``) from a GeoTIFF this module writes.
"""

from pathlib import Path

import numpy as np

# Imagery: lon 0.5 to 11.5 and lat 44.5 to 47.5, so zoom 6 holds 3 x 2 web tiles (x 32 to 34, y 22 to 23).
IMAGERY_BOUNDS = (0.5, 44.5, 11.5, 47.5)
# A DEM: lon 6 to 10, lat 45 to 48, so zoom 8 holds a few tiles.
DEM_BOUNDS = (6.0, 45.0, 10.0, 48.0)


def _write(path: Path, data, bounds, dtype, nodata=None) -> Path:
    import rasterio
    from rasterio.crs import CRS
    from rasterio.transform import from_bounds

    bands, height, width = data.shape
    profile = {
        "driver": "GTiff",
        "dtype": dtype,
        "width": width,
        "height": height,
        "count": bands,
        "crs": CRS.from_epsg(4326),
        "transform": from_bounds(*bounds, width, height),
    }
    if nodata is not None:
        profile["nodata"] = nodata
    path.parent.mkdir(parents=True, exist_ok=True)
    with rasterio.open(path, "w", **profile) as ds:
        ds.write(data)
    return path


def imagery_tif(folder: Path) -> Path:
    """An 8-bit RGB GeoTIFF with a smooth colour field, so a parent differs from a copy of one child."""
    rows, cols = np.mgrid[0:512, 0:1024]
    bands = [
        (cols / 4.0 + 13 * k + 40 * np.sin(rows / 37.0 + k)) % 256 for k in range(3)
    ]
    data = np.stack(bands).astype(np.uint8)
    return _write(folder / "imagery.tif", data, IMAGERY_BOUNDS, "uint8")


def dem_tif(folder: Path) -> Path:
    """A Float32 DEM with a hill, in metres."""
    rows, cols = np.mgrid[0:384, 0:512]
    hill = 1500 * np.exp(-(((cols - 256) / 120.0) ** 2 + ((rows - 192) / 90.0) ** 2))
    data = (400 + hill + 0.2 * cols)[None].astype(np.float32)
    return _write(folder / "dem.tif", data, DEM_BOUNDS, "float32", nodata=-9999.0)


def view_of(spark, folder: Path, name: str) -> None:
    """Register the GeoTIFFs of ``folder`` as the view ``name`` (one row per file, the tile in ``tile``)."""
    from databricks.labs.gbx import register

    register(spark)
    spark.read.format("gtiff_gbx").load(str(folder)).createOrReplaceTempView(name)
