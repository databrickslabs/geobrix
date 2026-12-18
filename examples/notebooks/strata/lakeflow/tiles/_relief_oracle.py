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


def stretch_of(v, lo, hi):
    """A band stretched linearly from `lo` to `hi` onto 1-255, as `_relief.stretch_expression` does."""
    return np.clip((np.asarray(v, "float64") - lo) * 255.0 / (hi - lo), 1, 255)


def channel_error(channel, band, lo_hi):
    """The median distance, in levels, between a channel and the stretch of a band."""
    return float(np.median(np.abs(np.asarray(channel, "float64") - stretch_of(band, *lo_hi))))


def band_by_value(out, src, stretch, bands):
    """For each channel k of `out` (n, k_out), the 1-based band of `src` (n, k_src) whose stretch for that channel
    (`stretch[bands[k]]`) is closest to it, and that median error in levels."""
    res = []
    for k in range(out.shape[1]):
        errs = [channel_error(out[:, k], src[:, j], stretch[bands[k]]) for j in range(src.shape[1])]
        j = int(np.argmin(errs))
        res.append((j + 1, errs[j]))
    return res


def flat_bands(a):
    """The 1-based bands of `a` (n, k) that hold one value at every point (no correlation can be taken of them)."""
    return [i + 1 for i in range(a.shape[1]) if np.ptp(a[:, i]) == 0]


def best_band(out, src):
    """For each band of `out` (n, k_out) the 1-based band of `src` (n, k_src) it correlates with most, and that correlation.
    A band of either that is flat (`flat_bands`) has no correlation: a band of `out` with none gives (None, nan)."""
    res = []
    flat = set(flat_bands(src))
    for i in range(out.shape[1]):
        if np.ptp(out[:, i]) == 0:
            res.append((None, float("nan")))
            continue
        r = [float("nan") if j + 1 in flat else float(np.corrcoef(out[:, i], src[:, j])[0, 1]) for j in range(src.shape[1])]
        if all(np.isnan(r)):
            res.append((None, float("nan")))
            continue
        j = int(np.nanargmax(r))
        res.append((j + 1, r[j]))
    return res


def within(diff, tol, share):
    """True when at least `share` of `abs(diff)` is within `tol`; with the share found."""
    d = np.abs(np.asarray(diff, dtype="float64")).ravel()
    got = float((d <= tol).mean()) if d.size else 0.0
    return got >= share, got


def lrm_of(z, z_transform, smooth_transform, res):
    """The local relief of `z` (a 1 m DEM window, its rasterio transform): `z` less the block means of `res` metres on the grid of
    `smooth_transform` (the GeoBrix smooth's), taken back to the 1 m pixel centres with bilinear. NaN where a block is not
    wholly inside `z` or the interpolation needs a block outside it."""
    from scipy import ndimage

    k = int(round(res / abs(z_transform.a)))
    # the offset of z's origin on the block grid, in 1 m pixels
    ox = int(round((smooth_transform.c - z_transform.c) / abs(z_transform.a))) % k
    oy = int(round((z_transform.f - smooth_transform.f) / abs(z_transform.e))) % k
    h, w = (z.shape[0] - oy) // k, (z.shape[1] - ox) // k
    blocks = z[oy:oy + h * k, ox:ox + w * k].reshape(h, k, w, k).mean(axis=(1, 3))
    yy, xx = np.mgrid[0:z.shape[0], 0:z.shape[1]].astype("float64")
    by, bx = (yy + 0.5 - oy) / k - 0.5, (xx + 0.5 - ox) / k - 0.5
    smooth = ndimage.map_coordinates(blocks, [by, bx], order=1, mode="nearest")
    out = z - smooth
    out[(by < 0) | (bx < 0) | (by > h - 1) | (bx > w - 1)] = np.nan
    return out
