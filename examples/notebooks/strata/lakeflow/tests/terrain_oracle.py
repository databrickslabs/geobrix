"""Horn's 3x3 slope and hillshade in numpy: the ORACLE the tests check GeoBrix's terrain functions against.

The bundle makes its slope and hillshade with `gbx_rst_slope` and `gbx_rst_hillshade` on overlapping tiles. This is an
independent statement of the same method (and GDAL's scale), small enough to read, so a test can compare means and the area
over a grade on a window. It is not used by the job.
"""

import math

import numpy as np

NODATA = -9999.0
CORAL = (255, 138, 115)
THRESHOLD = 10  # percent: a grade of 10 or more is coral, the one comparison (>=) everywhere


def _bad(z, nodata):
    return (z == nodata) | ~np.isfinite(z)


def _any3x3(bad):
    rows = bad[:-2] | bad[1:-1] | bad[2:]
    return rows[:, :-2] | rows[:, 1:-1] | rows[:, 2:]


def _gradients(z, xres, yres):
    """Horn's `dz/dx` (east minus west) and `dz/dy` (south minus north) of the interior of `z`, in rise per run."""
    z = z.astype("float64")
    a, b, c = z[:-2, :-2], z[:-2, 1:-1], z[:-2, 2:]
    d, f = z[1:-1, :-2], z[1:-1, 2:]
    g, h, i = z[2:, :-2], z[2:, 1:-1], z[2:, 2:]
    dzdx = ((c + 2 * f + i) - (a + 2 * d + g)) / (8 * xres)
    dzdy = ((g + 2 * h + i) - (a + 2 * b + c)) / (8 * yres)
    return dzdx, dzdy


def horn_slope_pct(z, xres, yres, nodata=NODATA):
    """The slope of `z` as a percent grade (float32). The edge pixels and the neighbours of a NoData pixel are NoData."""
    dzdx, dzdy = _gradients(z, xres, yres)
    out = np.full(z.shape, nodata, dtype="float32")
    inner = (100.0 * np.hypot(dzdx, dzdy)).astype("float32")
    inner[_any3x3(_bad(z, nodata))] = nodata
    out[1:-1, 1:-1] = inner
    return out


def horn_hillshade(z, xres, yres, nodata=NODATA, azimuth=315.0, altitude=45.0, z_factor=1.0):
    """The hillshade of `z` as uint8, 1 to 255, with GDAL's scale; 0 on the edge and next to NoData."""
    dzdx, dzdy = _gradients(z, xres, yres)
    slope = np.arctan(z_factor * np.hypot(dzdx, dzdy))
    aspect = np.arctan2(dzdy, -dzdx)  # the direction the ground faces, as a maths angle
    az = math.radians((360.0 - azimuth + 90.0) % 360.0)
    zen = math.radians(90.0 - altitude)
    light = math.cos(zen) * np.cos(slope) + math.sin(zen) * np.sin(slope) * np.cos(az - aspect)
    inner = np.where(light <= 0, 1.0, 1.0 + 254.0 * light).clip(1, 255).astype("uint8")
    inner[_any3x3(_bad(z, nodata))] = 0
    out = np.zeros(z.shape, dtype="uint8")
    out[1:-1, 1:-1] = inner
    return out


def slope_overlay_rgba(slope, nodata=NODATA):
    """The slope as a `(4, h, w)` uint8 picture, the oracle of `gbx_rst_color_relief` with `raster.slope_color_table()`.

    Clear below a grade of 10; coral from 10 (`>=`) with an alpha of 110 that grows 14 for each percent to 236 at 19. A
    NoData pixel is clear. The colour is coral everywhere, so only the alpha varies.
    """
    s = np.asarray(slope, dtype="float64")
    valid = (s != nodata) & np.isfinite(s)
    alpha = np.where(valid & (s >= THRESHOLD), np.clip(110 + (s - THRESHOLD) * 14, 110, 236), 0)
    out = np.zeros((4,) + s.shape, dtype="uint8")
    out[0], out[1], out[2] = CORAL
    out[3] = np.round(alpha).astype("uint8")
    return out
