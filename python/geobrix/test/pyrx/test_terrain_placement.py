"""Terrain tiles put every height at the right place (pyrx/core/terrain.py), on both xyz backends.

The decode tests elsewhere use gentle slopes, where a half-pixel placement error moves a height by less than a step.
Here the DEM is a steep plane, so a half-pixel error is far larger than the tolerance. The test decodes each output
pixel of one tile and compares it with the plane's height at that pixel's centre, in longitude and latitude.

Arithmetic (z 14, 256 px: one output pixel is 9.55 m of web mercator; heights rise ``A`` = 2.0 m per m eastwards and
``B`` = 1.5 m per m northwards):

* A shift of half an output pixel moves a height by 0.5 x 9.55 x 1.5 = 7.2 m at the least (northwards), 9.6 m eastwards.
* bilinear, 3857 source: exact for a plane, so the tolerance is one encoding step + 0.1 m (0.2 / 0.104 m): 35x below 7.2 m.
* nearest, 3857 source (1 m pixels): a nearest pick is off by up to half a source pixel, 0.5 x 1 x (2.0 + 1.5) = 1.75 m,
  so the tolerance is 1.75 m + step + 0.1 m (about 1.9 m): 3.8x below 7.2 m.
* bilinear, 4326 source: the warp is exact for a plane up to its approximate transformer, so the tolerance is 0.1 of an
  output pixel's height change (1.43 m) + step: 4.7x below 7.2 m.

Each test also shifts the expected heights by half an output pixel and asserts the tolerance would reject that, so the
test cannot pass on a placement error. Fixtures are built with rasterio into a temporary directory.
"""

import math

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_bounds
from rasterio.warp import transform as warp_transform

from databricks.labs.gbx.pyrx.core import terrain as T
from databricks.labs.gbx.pyrx.core import xyz

ENCODINGS = ("terrain-rgb", "terrarium")
Z = 14
SIZE = 256
SLOPE_X = 2.0  # metres of height per metre eastwards (web mercator)
SLOPE_Y = 1.5  # metres of height per metre northwards (web mercator)
MARGIN_M = 100.0  # source margin around the tile, wider than any resampling kernel
SRC_PX = 1.0  # source pixel of the 3857 plane, metres
DEG_PX = 1e-5  # source pixel of the 4326 plane, degrees
HALF_PIXEL_FACTOR = (
    3.0  # a half-pixel placement error must exceed the tolerance by at least this much
)
M_PER_DEG = 111319.49079327357


@pytest.fixture(params=["riotiler", "rasterio"])
def backend(request, monkeypatch):
    if request.param == "riotiler" and not xyz._riotiler_available():
        pytest.skip("rio-tiler is not importable here")
    monkeypatch.setattr(xyz, "_riotiler_available", lambda: request.param == "riotiler")
    return request.param


@pytest.fixture(scope="module")
def tile():
    t = xyz._TMS.tile(7.2, 46.2, Z)
    b = xyz._TMS.xy_bounds(t)
    return t, b


def _centres(b):
    """Mercator x (columns) and y (rows) of the output pixel centres of the tile."""
    px = (b.right - b.left) / SIZE
    xs = b.left + (np.arange(SIZE) + 0.5) * px
    ys = b.top - (np.arange(SIZE) + 0.5) * px
    return xs, ys, px


def _plane_3857(b):
    """``h(x, y)`` in web mercator metres: zero at the tile centre."""
    cx, cy = (b.left + b.right) / 2, (b.bottom + b.top) / 2
    return lambda x, y: SLOPE_X * (x - cx) + SLOPE_Y * (y - cy)


@pytest.fixture(scope="module")
def dem_3857(tmp_path_factory, tile):
    _, b = tile
    h = _plane_3857(b)
    w, s, e, n = (
        b.left - MARGIN_M,
        b.bottom - MARGIN_M,
        b.right + MARGIN_M,
        b.top + MARGIN_M,
    )
    cols, rows = int(round((e - w) / SRC_PX)), int(round((n - s) / SRC_PX))
    xs = w + (np.arange(cols) + 0.5) * SRC_PX
    ys = n - (np.arange(rows) + 0.5) * SRC_PX
    arr = h(xs[None, :], ys[:, None]).astype("float32")
    path = tmp_path_factory.mktemp("placement") / "plane3857.tif"
    _write(path, arr, "EPSG:3857", from_bounds(w, s, e, n, cols, rows))
    return path


def _lonlat(xs, ys):
    xx, yy = np.meshgrid(xs, ys)
    lon, lat = warp_transform("EPSG:3857", "EPSG:4326", xx.ravel(), yy.ravel())
    return np.array(lon).reshape(xx.shape), np.array(lat).reshape(xx.shape)


def _plane_4326(b):
    """``h(lon, lat)``: the same slopes as the 3857 plane at the tile centre, linear in degrees."""
    cx, cy = (b.left + b.right) / 2, (b.bottom + b.top) / 2
    (lon0,), (lat0,) = warp_transform("EPSG:3857", "EPSG:4326", [cx], [cy])
    a = SLOPE_X * M_PER_DEG  # metres of height per degree of longitude
    bb = SLOPE_Y * M_PER_DEG / math.cos(math.radians(lat0))  # per degree of latitude
    return lambda lon, lat: a * (lon - lon0) + bb * (lat - lat0)


@pytest.fixture(scope="module")
def dem_4326(tmp_path_factory, tile):
    _, b = tile
    h = _plane_4326(b)
    corners_x = [b.left - MARGIN_M, b.right + MARGIN_M]
    corners_y = [b.bottom - MARGIN_M, b.top + MARGIN_M]
    lons, lats = warp_transform(
        "EPSG:3857",
        "EPSG:4326",
        [corners_x[0], corners_x[1]] * 2,
        [corners_y[0]] * 2 + [corners_y[1]] * 2,
    )
    w, e, s, n = min(lons), max(lons), min(lats), max(lats)
    cols, rows = int(round((e - w) / DEG_PX)), int(round((n - s) / DEG_PX))
    lon = w + (np.arange(cols) + 0.5) * DEG_PX
    lat = n - (np.arange(rows) + 0.5) * DEG_PX
    arr = h(lon[None, :], lat[:, None]).astype("float32")
    path = tmp_path_factory.mktemp("placement") / "plane4326.tif"
    _write(
        path,
        arr,
        "EPSG:4326",
        from_bounds(w, s, w + cols * DEG_PX, s + rows * DEG_PX, cols, rows),
    )
    return path


def _write(path, arr, crs, transform):
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        width=arr.shape[1],
        height=arr.shape[0],
        count=1,
        dtype="float32",
        crs=crs,
        transform=transform,
    ) as dst:
        dst.write(arr, 1)


def _render(path, tile_xy, enc, resampling):
    t, _ = tile_xy
    with rasterio.open(path) as ds:
        data, clamped = T.render_terrain_tile(
            ds, t.z, t.x, t.y, enc, "PNG", SIZE, resampling, 0.0, 1.0
        )
    assert data is not None and clamped == 0
    return T.decode(T.read_image(data), enc)


def _check(got, expected, shifted_x, shifted_y, tol):
    err = np.abs(got - expected).max()
    assert err <= tol, f"placement error {err:.3f} m exceeds {tol:.3f} m"
    # the tolerance must reject a half-pixel placement error along either axis, or the test proves nothing
    for name, shifted in (("east-west", shifted_x), ("north-south", shifted_y)):
        moved = np.abs(shifted - expected).min()
        assert moved >= HALF_PIXEL_FACTOR * tol, (
            f"a half-pixel {name} shift moves heights {moved:.2f} m, "
            f"under {HALF_PIXEL_FACTOR}x the {tol:.2f} m tolerance"
        )


@pytest.mark.parametrize("resampling", ["nearest", "bilinear"])
@pytest.mark.parametrize("enc", ENCODINGS)
def test_steep_plane_3857_lands_on_pixel_centres(
    backend, dem_3857, tile, enc, resampling
):
    _, b = tile
    xs, ys, px = _centres(b)
    h = _plane_3857(b)
    expected = h(xs[None, :], ys[:, None])
    shifted_x = h((xs + px / 2)[None, :], ys[:, None])  # half an output pixel east
    shifted_y = h(xs[None, :], (ys + px / 2)[:, None])  # half an output pixel north
    tol = T.STEP[enc] + 0.1
    if resampling == "nearest":
        tol += 0.5 * SRC_PX * (SLOPE_X + SLOPE_Y)
    got = _render(dem_3857, tile, enc, resampling)
    _check(got, expected, shifted_x, shifted_y, tol)


@pytest.mark.parametrize("enc", ENCODINGS)
def test_steep_plane_4326_lands_on_pixel_centres(backend, dem_4326, tile, enc):
    _, b = tile
    xs, ys, px = _centres(b)
    h = _plane_4326(b)
    lon, lat = _lonlat(xs, ys)
    expected = h(lon, lat)
    shifted_x = h(*_lonlat(xs + px / 2, ys))
    shifted_y = h(*_lonlat(xs, ys + px / 2))
    # 0.1 of the height change across one output pixel (the smaller of the two axes), plus an encoding step
    step_y = SLOPE_Y * px
    tol = 0.1 * step_y + T.STEP[enc]
    got = _render(dem_4326, tile, enc, "bilinear")
    _check(got, expected, shifted_x, shifted_y, tol)
