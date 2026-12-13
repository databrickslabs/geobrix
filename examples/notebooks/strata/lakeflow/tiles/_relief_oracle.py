"""The numpy ORACLE of the relief task: independent statements of what GeoBrix computed, used by its `check` step and the tests.

No output is made here. Each function restates one method from its definition, small enough to read:

- `hillshade_multi`: Horn's gradients and Mark's multidirectional weighting (USGS Open-File Report 92-422): four suns at 225, 270,
  315 and 360 degrees, each incidence clamped at 0 and weighted by the sine squared of the angle between the sun and the way the
  slope faces; GDAL's byte scale 1 + 254 * cos. `hillshade_one` is the single sun, the control a check must tell apart.
- `colour_of`: a `gdaldem` colour table, interpolated linearly between its stops, clamped outside them.
- `relief_of`: the soft multiply of `_relief.blend_coefficients` on those.
- `ndvi_of`: (NIR - red) / (NIR + red).
- `best_band`: which source band each output band follows (Pearson correlation), for the band order of a composite.
"""

import math

import numpy as np


def _gradients(z, xres, yres):
    z = z.astype("float64")
    a, b, c = z[:-2, :-2], z[:-2, 1:-1], z[:-2, 2:]
    d, f = z[1:-1, :-2], z[1:-1, 2:]
    g, h, i = z[2:, :-2], z[2:, 1:-1], z[2:, 2:]
    return ((c + 2 * f + i) - (a + 2 * d + g)) / (8 * xres), ((g + 2 * h + i) - (a + 2 * b + c)) / (8 * yres)


def _incidence(dzdx, dzdy, altitude, z_factor, azimuth):
    slope = np.arctan(z_factor * np.hypot(dzdx, dzdy))
    asp = np.arctan2(dzdy, -dzdx)
    zen = math.radians(90.0 - altitude)
    sun = math.radians((360.0 - azimuth + 90.0) % 360.0)
    return np.cos(zen) * np.cos(slope) + np.sin(zen) * np.sin(slope) * np.cos(sun - asp), sun, asp


def hillshade_multi(z, xres, yres, altitude=45.0, z_factor=1.0):
    """The multidirectional hillshade of the interior of `z` (shape less 2 each way), 1-255 as float."""
    dzdx, dzdy = _gradients(z, xres, yres)
    acc = np.zeros(dzdx.shape)
    wsum = np.zeros(dzdx.shape)
    for az in (225.0, 270.0, 315.0, 360.0):
        cang, sun, asp = _incidence(dzdx, dzdy, altitude, z_factor, az)
        w = np.cos(sun - asp) ** 2
        acc += w * np.maximum(cang, 0.0)
        wsum += w
    flat = (dzdx == 0) & (dzdy == 0)
    return 1.0 + 254.0 * np.where(flat, math.sin(math.radians(altitude)), acc / np.where(wsum == 0, 1.0, wsum))


def hillshade_one(z, xres, yres, azimuth=315.0, altitude=45.0, z_factor=1.0):
    """The single-sun hillshade of the interior of `z`: the control of a check of the multidirectional one."""
    dzdx, dzdy = _gradients(z, xres, yres)
    return 1.0 + 254.0 * np.maximum(_incidence(dzdx, dzdy, altitude, z_factor, azimuth)[0], 0.0)


def colour_of(values, stops):
    """`(..., 3)` float RGB of `values` through `stops` ((value, (r, g, b)), ...), linear between stops, clamped outside."""
    xs = [float(v) for v, _ in stops]
    return np.stack([np.interp(values, xs, [float(c[k]) for _, c in stops]) for k in range(3)], axis=-1)


def relief_of(colour, shade, a, k):
    """The soft multiply of a colour by a hillshade (`colour * (a + k * shade)`), kept in 1-255 as the blend expression does."""
    return np.clip(colour * (a + k * shade[..., None]), 1.0, 255.0)


def ndvi_of(red, nir):
    red, nir = red.astype("float64"), nir.astype("float64")
    s = nir + red
    return np.where(s == 0, np.nan, (nir - red) / np.where(s == 0, 1.0, s))


def best_band(out, src):
    """For each band of `out` (n, k_out) the 1-based band of `src` (n, k_src) it correlates with most, and that correlation."""
    res = []
    for i in range(out.shape[1]):
        r = [float(np.corrcoef(out[:, i], src[:, j])[0, 1]) for j in range(src.shape[1])]
        j = int(np.nanargmax(r))
        res.append((j + 1, r[j]))
    return res


def within(diff, tol, share):
    """True when at least `share` of `abs(diff)` is within `tol`; with the share found."""
    d = np.abs(np.asarray(diff, dtype="float64")).ravel()
    got = float((d <= tol).mean()) if d.size else 0.0
    return got >= share, got
