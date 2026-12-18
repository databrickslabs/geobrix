"""Build the terrain fixture for the MapLibre client check, without Spark.

Writes one PNG archive per encoding (z 8..12) for two synthetic DEMs whose height is a known function of longitude and
latitude: ``out/<enc>.pmtiles`` (gentle slope, the decode check) and ``out/placement-<enc>.pmtiles`` (steep plane, the
placement check), plus ``out/scenic-terrain-rgb.pmtiles`` for the documentation screenshot. ``expected.json`` holds the
height of each DEM at a set of test points. Run with the repo's Python: ``python build_fixture.py``.
"""

import json
import math
import os
import sys
import tempfile
from pathlib import Path

import numpy as np
import rasterio
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer
from rasterio.transform import from_origin
from rasterio.warp import transform as warp_transform

from databricks.labs.gbx.pyrx.core import terrain

HERE = Path(__file__).resolve().parent
OUT = HERE / "out"
WEST, SOUTH, EAST, NORTH = 7.10, 46.10, 7.30, 46.30  # degrees, the DEM extent
MIN_Z, MAX_Z, SIZE = 8, 12, 256
PX = 20.0  # DEM pixel size in metres (finer than a z12 tile pixel, about 38 m)
R = 6378137.0
ENCODINGS = {"terrain-rgb": "mapbox", "terrarium": "terrarium"}


def height(lon, lat):
    """Analytic height in metres: a gently tilted plane that crosses 0 m, with a small swell.

    The slope stays below about 0.01 m/m, so a half-pixel difference in how a client places a DEM pixel moves a
    sample by less than a metre; the check is about decoding, not about sampling conventions.
    """
    lon = np.asarray(lon, dtype="float64")
    lat = np.asarray(lat, dtype="float64")
    return (
        20.0
        + 400.0 * (lon - 7.2)
        + 500.0 * (lat - 46.2)
        + 6.0
        * np.sin(2 * math.pi * (lon - 7.1) / 0.2)
        * np.cos(2 * math.pi * (lat - 46.1) / 0.2)
    )


def scenic(lon, lat):
    """A rugged surface for the documentation screenshot only (the height check does not use it).

    Heights fall to about 0 m at the DEM edge, so the terrain has no cliff where the tiles end.
    """
    lon = np.asarray(lon, dtype="float64")
    lat = np.asarray(lat, dtype="float64")
    peaks = [
        (7.16, 46.24, 1500.0, 0.022),
        (7.23, 46.19, 1900.0, 0.028),
        (7.19, 46.13, 1100.0, 0.020),
        (7.26, 46.26, 800.0, 0.018),
    ]
    out = 0.0 * lon
    for plon, plat, amp, wid in peaks:
        out = out + amp * np.exp(
            -((lon - plon) ** 2 + (lat - plat) ** 2) / (2 * wid**2)
        )
    # broken ridges: waves of unrelated wavelengths, strongest on the high ground
    rough = (
        0.5 * np.sin(2 * math.pi * (lon * 0.83 + lat * 0.55) / 0.0173 + 1.3)
        + 0.3 * np.sin(2 * math.pi * (lon * 0.35 - lat * 0.94) / 0.0291 + 0.4)
        + 0.2 * np.sin(2 * math.pi * (lon * 0.96 + lat * 0.28) / 0.0089)
    )
    return out * (1.0 + 0.12 * rough)


# The placement DEM is a steep plane in web mercator metres, zero at the centre of the extent. MapLibre queries heights at
# z11, where one DEM pixel is 76.4 m. Half a pixel (38.2 m) east moves a height by 38.2 x 0.4 = 15 m and half a pixel north
# by 38.2 x 0.25 = 9.6 m, so a half-pixel placement error is far above the check's tolerance (step + 1 m).
# The corners stay inside the terrain-rgb range (-10000 m): 0.4 x 11.1 km + 0.25 x 16 km = 8.4 km.
PLACEMENT_SLOPE_X = 0.4  # metres of height per metre eastwards
PLACEMENT_SLOPE_Y = 0.25  # metres of height per metre northwards


def placement(lon, lat):
    """Analytic height in metres of the steep plane, for scalars or arrays."""
    lon = np.asarray(lon, dtype="float64")
    lat = np.asarray(lat, dtype="float64")
    x = R * np.radians(lon)
    y = R * np.log(np.tan(np.pi / 4 + np.radians(lat) / 2))
    cx, cy = mercator((WEST + EAST) / 2, (SOUTH + NORTH) / 2)
    return PLACEMENT_SLOPE_X * (x - cx) + PLACEMENT_SLOPE_Y * (y - cy)


def mercator(lon, lat):
    x = R * math.radians(lon)
    y = R * math.log(math.tan(math.pi / 4 + math.radians(lat) / 2))
    return x, y


def write_dem(path, fn=None):
    fn = fn or height
    x0, y0 = mercator(WEST, NORTH)
    x1, y1 = mercator(EAST, SOUTH)
    cols = int(math.ceil((x1 - x0) / PX))
    rows = int(math.ceil((y0 - y1) / PX))
    xs = x0 + (np.arange(cols) + 0.5) * PX
    ys = y0 - (np.arange(rows) + 0.5) * PX
    xx, yy = np.meshgrid(xs, ys)
    lon, lat = warp_transform(
        "EPSG:3857", "EPSG:4326", xx.ravel().tolist(), yy.ravel().tolist()
    )
    arr = fn(np.array(lon), np.array(lat)).reshape(rows, cols).astype("float32")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=cols,
        height=rows,
        count=1,
        dtype="float32",
        crs="EPSG:3857",
        transform=from_origin(x0, y0, PX, PX),
    ) as dst:
        dst.write(arr, 1)


def write_archive(dem_path, encoding, out_path):
    """One PNG archive of z MIN_Z..MAX_Z for ``encoding``; returns the tile count."""
    writer_path = out_path.with_suffix(".tmp")
    tiles = []
    with rasterio.open(dem_path) as ds:
        for z, x, y, data in terrain.iter_terrain_pyramid(
            ds, MIN_Z, MAX_Z, encoding, "PNG", SIZE, "bilinear", 0.0, 1.0
        ):
            tiles.append((zxy_to_tileid(z, x, y), z, data))
    tiles.sort()
    with open(writer_path, "wb") as f:
        w = Writer(f)
        for tid, _z, data in tiles:
            w.write_tile(tid, data)
        w.finalize(
            {
                "tile_type": TileType.PNG,
                "tile_compression": Compression.NONE,
                "min_lon_e7": int(WEST * 1e7),
                "min_lat_e7": int(SOUTH * 1e7),
                "max_lon_e7": int(EAST * 1e7),
                "max_lat_e7": int(NORTH * 1e7),
                "center_zoom": 11,
                "center_lon_e7": int((WEST + EAST) / 2 * 1e7),
                "center_lat_e7": int((SOUTH + NORTH) / 2 * 1e7),
            },
            {
                "name": f"gbx terrain check ({encoding})",
                "format": "png",
                "minzoom": MIN_Z,
                "maxzoom": MAX_Z,
                "tile_size": SIZE,
                "encoding": ENCODINGS[encoding],
            },
        )
    os.replace(writer_path, out_path)
    return len(tiles)


def main():
    OUT.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        dem = os.path.join(tmp, "dem.tif")
        write_dem(dem)
        for enc in ENCODINGS:
            n = write_archive(dem, enc, OUT / f"{enc}.pmtiles")
            print(f"{enc}: {n} tiles")
        steep_dem = os.path.join(tmp, "placement.tif")
        write_dem(steep_dem, placement)
        for enc in ENCODINGS:
            n = write_archive(steep_dem, enc, OUT / f"placement-{enc}.pmtiles")
            print(f"placement-{enc}: {n} tiles")
        scenic_dem = os.path.join(tmp, "scenic.tif")
        write_dem(scenic_dem, scenic)
        n = write_archive(scenic_dem, "terrain-rgb", OUT / "scenic-terrain-rgb.pmtiles")
        print(f"scenic-terrain-rgb (screenshot only): {n} tiles")
    # test points: inside the extent, away from tile edges at every zoom (the grid offsets are irregular on purpose)
    pts = [
        (7.1371, 46.1423),
        (7.1688, 46.2217),
        (7.2043, 46.1576),
        (7.2379, 46.2641),
        (7.2864, 46.1859),
        (7.1594, 46.2763),
        (7.2517, 46.1304),
        (7.1932, 46.2049),
        (7.2236, 46.2312),
        (7.1219, 46.1892),
    ]
    expected = {
        "extent": [WEST, SOUTH, EAST, NORTH],
        "minzoom": MIN_Z,
        "maxzoom": MAX_Z,
        "center": [(WEST + EAST) / 2, (SOUTH + NORTH) / 2],
        "step": terrain.STEP,
        "points": [
            {"lon": lo, "lat": la, "expected": float(height(lo, la))} for lo, la in pts
        ],
        "placement": {
            "slope_x": PLACEMENT_SLOPE_X,
            "slope_y": PLACEMENT_SLOPE_Y,
            "points": [
                {"lon": lo, "lat": la, "expected": float(placement(lo, la))}
                for lo, la in pts
            ],
        },
    }
    (HERE / "expected.json").write_text(json.dumps(expected, indent=2) + "\n")
    print(f"expected.json: {len(pts)} points x 2 DEMs")


if __name__ == "__main__":
    sys.exit(main())
