"""Independent numpy references for the oracle rows of the DEM and band-math functions (no GDAL): what each
algorithm computes, written from its definition, with GDAL's no-edges rule (a pixel whose 3 x 3 window holds
NoData or crosses the raster's border is NoData). Each returns ``(values float64, mask bool)``, the mask True
where the output is NoData."""

from __future__ import annotations

import numpy as np


def _windows(z: np.ndarray, nodata):
    """(the 8 neighbours stacked (8, h-2, w-2), the centres, the output mask (h, w)) of a 2-D array."""
    h, w = z.shape
    bad = ~np.isfinite(z) if nodata is None else (z == nodata) | ~np.isfinite(z)
    mask = np.ones((h, w), bool)
    win_bad = np.zeros((h - 2, w - 2), bool)
    nbrs = []
    for dy in (0, 1, 2):
        for dx in (0, 1, 2):
            win_bad |= bad[dy : dy + h - 2, dx : dx + w - 2]
            if (dy, dx) != (1, 1):
                nbrs.append(z[dy : dy + h - 2, dx : dx + w - 2])
    mask[1:-1, 1:-1] = win_bad
    return np.stack(nbrs).astype("float64"), z[1:-1, 1:-1].astype("float64"), mask


def _place(inner: np.ndarray, mask: np.ndarray) -> np.ndarray:
    out = np.zeros(mask.shape, "float64")
    out[1:-1, 1:-1] = inner
    return out


def riley_tri(z, nodata):
    """Riley's Terrain Ruggedness Index: the root of the summed squared differences to the 8 neighbours."""
    n, c, mask = _windows(z, nodata)
    return _place(np.sqrt(((n - c) ** 2).sum(axis=0)), mask), mask


def tpi(z, nodata):
    """Topographic Position Index: the centre minus the mean of its 8 neighbours."""
    n, c, mask = _windows(z, nodata)
    return _place(c - n.mean(axis=0), mask), mask


def roughness(z, nodata):
    """Roughness: the largest minus the smallest value of the 3 x 3 window, centre included."""
    n, c, mask = _windows(z, nodata)
    allv = np.concatenate([n, c[np.newaxis]])
    return _place(allv.max(axis=0) - allv.min(axis=0), mask), mask


def horn(z, nodata, xres, yres, xscale=1.0, yscale=1.0):
    """Horn's gradients (rise per unit run, along x to the east and along y to the south) and the NoData mask."""
    _, _, mask = _windows(z, nodata)
    z = z.astype("float64")
    a, b, c = z[:-2, :-2], z[:-2, 1:-1], z[:-2, 2:]
    d, f = z[1:-1, :-2], z[1:-1, 2:]
    g, h, i = z[2:, :-2], z[2:, 1:-1], z[2:, 2:]
    dzdx = ((c + 2 * f + i) - (a + 2 * d + g)) / (8 * xres * xscale)
    dzdy = ((g + 2 * h + i) - (a + 2 * b + c)) / (8 * yres * yscale)
    return _place(dzdx, mask), _place(dzdy, mask), mask


def slope(z, nodata, xres, yres, unit="degrees", xscale=1.0, yscale=1.0):
    """The slope of Horn's gradients: degrees from the horizontal, or ``percent`` (100 x rise over run), the unit in any
    case. ``xscale`` and ``yscale`` are the vertical units in one horizontal unit, as GDAL's options.
    """
    word = str(unit).strip().lower()
    if word not in ("degrees", "percent"):
        raise ValueError(f"the slope reference takes degrees or percent, not {unit!r}")
    dzdx, dzdy, mask = horn(z, nodata, xres, yres, xscale, yscale)
    rise = np.hypot(dzdx, dzdy)
    if word == "percent":
        return rise * 100.0, mask
    return np.degrees(np.arctan(rise)), mask


def aspect(z, nodata, xres, yres, trigonometric=False, zero_for_flat=False):
    """The direction of steepest descent, in degrees: clockwise from north, or counter-clockwise from east
    (both in [0, 360)). A flat cell is NoData, or 0 with ``zero_for_flat``."""
    dzdx, dzdy, mask = horn(z, nodata, xres, yres)
    deg = np.degrees(np.arctan2(dzdy, -dzdx))
    out = deg % 360.0 if trigonometric else (90.0 - deg) % 360.0
    flat = (dzdx == 0) & (dzdy == 0) & ~mask
    if zero_for_flat:
        out = np.where(flat, 0.0, out)
    else:
        mask = mask | flat
    return out, mask


def hillshade(
    z,
    nodata,
    xres,
    yres,
    azimuth=315.0,
    altitude=45.0,
    z_factor=1.0,
    xscale=1.0,
    yscale=1.0,
    variant="regular",
):
    """The cosine of the sun's incidence angle on the surface (the standard shaded-relief formula), as GDAL's
    byte scale: 1 + 254 * max(cos, 0).

    ``variant="multidirectional"`` is the oblique-weighted blend of Mark (USGS Open-File Report 92-422, 1992): four suns at
    225, 270, 315 and 360 degrees (``azimuth`` is not used), each incidence clamped at 0 and weighted by the square of the
    sine of the angle between the sun and the direction the slope faces, so a sun that grazes a slope across its fall line
    shades it most. A flat cell takes the value of a flat surface under any sun, 1 + 254 * sin(altitude).
    """
    word = str(variant).strip().lower()
    if word not in ("regular", "multidirectional"):
        raise ValueError(
            f"the hillshade reference takes regular or multidirectional, not {variant!r}"
        )
    dzdx, dzdy, mask = horn(z, nodata, xres, yres, xscale, yscale)
    slope = np.arctan(z_factor * np.hypot(dzdx, dzdy))
    asp = np.arctan2(dzdy, -dzdx)
    zenith = np.radians(90.0 - altitude)

    def incidence(az):
        sun = np.radians((360.0 - az + 90.0) % 360.0)
        return sun, np.cos(zenith) * np.cos(slope) + np.sin(zenith) * np.sin(
            slope
        ) * np.cos(sun - asp)

    if word == "regular":
        return 1.0 + 254.0 * np.maximum(incidence(azimuth)[1], 0.0), mask
    acc = np.zeros(z.shape, "float64")
    weights = np.zeros(z.shape, "float64")
    for az in (225.0, 270.0, 315.0, 360.0):
        sun, cang = incidence(az)
        # `asp` is the uphill direction of the gradient as a math angle, so cos^2(sun - asp) is the sine squared of the
        # angle between the sun and the way the slope faces (both as compass bearings)
        w = np.cos(sun - asp) ** 2
        acc += w * np.maximum(cang, 0.0)
        weights += w
    flat = (dzdx == 0) & (dzdy == 0)
    blend = np.where(flat, np.cos(zenith), acc / np.where(weights == 0, 1.0, weights))
    return 1.0 + 254.0 * blend, mask


def block_mean(z, k):
    """The mean of every k x k block of a 2-D array (its sides a multiple of k): what an average downsample by 1/k is."""
    h, w = z.shape
    return z.reshape(h // k, k, w // k, k).mean(axis=(1, 3))


def proximity(source, px, py, max_distance=None, pixel_units=False):
    """The distance from every pixel to the nearest source pixel (exact Euclidean, scipy), and the mask of pixels
    farther than ``max_distance`` (NoData). ``source`` is a boolean array; the distance is in ground units, or in
    pixels with ``pixel_units``."""
    from scipy import ndimage

    sampling = (1.0, 1.0) if pixel_units else (float(py), float(px))
    dist = ndimage.distance_transform_edt(~source, sampling=sampling)
    mask = np.zeros(dist.shape, dtype=bool)
    if max_distance is not None:
        mask = dist > float(max_distance)
    return dist, mask


def focal(z, valid, size, op):
    """A focal filter written out pixel by pixel: ``op`` (``min``, ``max``, ``mean`` or ``median``) over the valid
    pixels of the ``size`` x ``size`` window around each pixel, the window cut at the edges. ``(values, mask)``,
    the mask True where the window holds no valid pixel."""
    h, w = z.shape
    r = size // 2
    out = np.zeros((h, w), "float64")
    mask = np.zeros((h, w), bool)
    pick = {"min": np.min, "max": np.max, "mean": np.mean, "median": np.median}[op]
    for y in range(h):
        for x in range(w):
            ys, xs = slice(max(0, y - r), y + r + 1), slice(max(0, x - r), x + r + 1)
            win = z[ys, xs][valid[ys, xs]]
            if win.size == 0:
                mask[y, x] = True
            else:
                out[y, x] = pick(win)
    return out, mask


def correlate(z, valid, kernel):
    """The kernel laid over each pixel, not flipped: the sum of ``kernel[i][j]`` times the pixel ``i - kh // 2``
    rows and ``j - kw // 2`` columns away, a pixel off the raster or not valid adding 0.
    """
    k = np.asarray(kernel, dtype="float64")
    zz = np.where(valid, z, 0.0).astype("float64")
    h, w = zz.shape
    ry, rx = k.shape[0] // 2, k.shape[1] // 2
    out = np.zeros((h, w), "float64")
    for y in range(h):
        for x in range(w):
            acc = 0.0
            for i in range(k.shape[0]):
                for j in range(k.shape[1]):
                    yy, xx = y + i - ry, x + j - rx
                    if 0 <= yy < h and 0 <= xx < w:
                        acc += zz[yy, xx] * k[i, j]
            out[y, x] = acc
    return out


def percentile_scale(z, valid, lo_pct, hi_pct):
    """A band stretched to 0..255 between two percentiles of its valid pixels (before the cast to 8 bits): the value
    at the low percentile is 0, at the high one 255, the rest linear and clipped; an invalid pixel is 0.
    """
    lo, hi = np.percentile(z[valid], (lo_pct, hi_pct))
    out = np.clip((z.astype("float64") - lo) / (hi - lo) * 255.0, 0.0, 255.0)
    out[~valid] = 0.0
    return out


# --- the constructors that build a raster from vectors or points (what each is defined to compute) ---------------


def pixel_centres(xmin, ymin, xmax, ymax, width, height):
    """The world coordinates of every pixel centre of a north-up grid: two (height, width) arrays (x, y)."""
    xs = xmin + (np.arange(width) + 0.5) * (xmax - xmin) / width
    ys = ymax - (np.arange(height) + 0.5) * (ymax - ymin) / height
    return np.meshgrid(xs, ys)


def burn(geom, value, grid, nodata=-9999.0):
    """A geometry burned in: ``value`` where the pixel centre is inside it, else ``nodata`` (values, mask)."""
    import shapely

    gx, gy = pixel_centres(*grid)
    inside = shapely.contains_xy(geom, gx, gy)
    return np.where(inside, float(value), nodata), ~inside


def idw(points, values, grid, power=2.0, max_pts=12, nodata=-9999.0):
    """Inverse-distance weighting: each pixel centre takes the weighted mean (weight 1 / distance ** power) of its
    ``max_pts`` nearest points; a point on the centre gives its value. No points: every pixel NoData.
    """
    gx, gy = pixel_centres(*grid)
    h, w = gx.shape
    if len(points) == 0:
        return np.full((h, w), nodata), np.ones((h, w), bool)
    pts = np.asarray(points, "float64")
    vals = np.asarray(values, "float64")
    dist = np.hypot(gx[..., None] - pts[:, 0], gy[..., None] - pts[:, 1])
    near = np.argsort(dist, axis=-1, kind="stable")[..., : min(int(max_pts), len(pts))]
    d = np.take_along_axis(dist, near, axis=-1)
    v = vals[near]
    out = np.empty((h, w), "float64")
    hit = d[..., 0] == 0.0
    with np.errstate(divide="ignore"):
        wt = 1.0 / d**power
    out[~hit] = ((wt * v).sum(-1) / wt.sum(-1))[~hit]
    out[hit] = v[..., 0][hit]
    return out, np.zeros((h, w), bool)


def bin_statistic(x, y, z, grid, statistic):
    """Points binned into the grid's pixels by a statistic of their z values. A point on the east or south edge, or
    outside, is left out; an empty pixel is NoData (values, mask)."""
    xmin, ymin, xmax, ymax, w, h = grid
    cells = {}
    for xi, yi, zi in zip(x, y, z):
        col = int(np.floor((xi - xmin) / (xmax - xmin) * w))
        row = int(np.floor((ymax - yi) / (ymax - ymin) * h))
        if 0 <= col < w and 0 <= row < h:
            cells.setdefault((row, col), []).append(zi)
    word = statistic.lower()
    out = np.full((h, w), -9999.0)
    mask = np.ones((h, w), bool)
    for (row, col), vals in cells.items():
        if word == "count":
            r = float(len(vals))
        elif word == "mean":
            r = float(np.mean(vals))
        elif word == "median":
            r = float(np.median(vals))
        elif word.startswith("percentile:"):
            r = float(np.percentile(vals, float(word.split(":")[1])))
        else:
            r = float({"max": np.max, "min": np.min}[word](vals))
        out[row, col] = r
        mask[row, col] = False
    return out, mask


def plane(coeffs, hull, grid, nodata=-9999.0):
    """A plane ``z = a x + b y`` over the pixel centres inside the rectangle ``hull`` = (x0, y0, x1, y1): the height
    where a triangulation of points on that plane interpolates exactly; NoData outside the hull.
    """
    gx, gy = pixel_centres(*grid)
    inside = (gx >= hull[0]) & (gx <= hull[2]) & (gy >= hull[1]) & (gy <= hull[3])
    return np.where(inside, coeffs[0] * gx + coeffs[1] * gy, nodata), ~inside


def combine(stat: str, members):
    """The per-pixel statistic of the valid values across the masked 2-D arrays `members`, written from its
    definition: the mean, sum, minimum, maximum, count of valid values, median (the mean of the two middle values for
    an even count) or population standard deviation (divisor n). A pixel that is NoData in every member is NoData,
    also for the count. Returns ``(values float64, mask bool)``."""
    stack = np.ma.stack([np.ma.asarray(m, dtype="float64") for m in members])
    if stat == "count":
        res = np.ma.masked_equal(stack.count(axis=0), 0)
    elif stat == "median":
        res = np.ma.median(stack, axis=0)
    else:
        res = getattr(stack, {"avg": "mean", "stddev": "std"}.get(stat, stat))(axis=0)
    res = np.ma.asarray(res)
    return res.filled(0.0).astype("float64"), np.ma.getmaskarray(res)


# The color names gdaldem reads in place of R G B (case-insensitive).
_COLOR_NAMES = {
    "white": (255, 255, 255),
    "black": (0, 0, 0),
    "red": (255, 0, 0),
    "green": (0, 255, 0),
    "blue": (0, 0, 255),
    "yellow": (255, 255, 0),
    "magenta": (255, 0, 255),
    "cyan": (0, 255, 255),
    "grey": (191, 191, 191),
    "gray": (191, 191, 191),
    "orange": (255, 127, 0),
    "purple": (127, 0, 255),
    "brown": (191, 127, 63),
    "aqua": (0, 191, 191),
    "violet": (127, 0, 255),
    "indigo": (0, 127, 255),
}


def color_relief(z, nodata, table_text: str):
    """gdaldem colour-relief written from its definition. Each line of `table_text` is ``value R G B [A]``, ``value
    <name>`` or the NoData colour ``nv ...`` (blank lines and ``#`` comments skipped, commas as spaces); ``N%`` is a
    share of the range of the valid pixels. Each channel is linear between the entries sorted by value and clamped
    to the first and last colour outside them. A NoData pixel takes the ``nv`` colour, else it is transparent (a
    table with an alpha column) or black. The table is RGBA when any entry has an alpha column, and an entry without
    one is opaque. Returns ``(bands float64 (n, h, w), mask)``: the output declares no NoData, and the mask of an RGBA output is its
    transparent pixels."""
    import re

    entries, nv = [], None
    for line in table_text.splitlines():
        parts = [p for p in re.split(r"[\s,]+", line.strip()) if p]
        if not parts or parts[0].startswith("#"):
            continue
        key, rest = parts[0].lower(), parts[1:]
        color = (
            list(_COLOR_NAMES[rest[0].lower()])
            if len(rest) == 1
            else [int(c) for c in rest]
        )
        if key in ("nv", "nodata"):
            nv = color
        else:
            entries.append((key, color))
    alpha = any(len(c) == 4 for _, c in entries + ([("nv", nv)] if nv else []))
    n = 4 if alpha else 3
    bad = ~np.isfinite(z) if nodata is None else (z == nodata) | ~np.isfinite(z)
    lo, hi = (
        (float(z[~bad].min()), float(z[~bad].max())) if (~bad).any() else (0.0, 1.0)
    )
    stops = sorted(
        (
            lo + float(k[:-1]) / 100.0 * (hi - lo) if k.endswith("%") else float(k),
            c + [255] * (n - len(c)),
        )
        for k, c in entries
    )
    elev = [e for e, _ in stops]
    fill = (nv + [255] * (n - len(nv))) if nv is not None else [0] * n
    out = np.stack(
        [
            np.where(bad, fill[ch], np.interp(z, elev, [c[ch] for _, c in stops]))
            for ch in range(n)
        ]
    ).astype("float64")
    # a transparent pixel (alpha 0) is masked in the colour bands when the output is read (the alpha band is the
    # dataset's mask); the alpha band itself is never masked
    mask = np.zeros(out.shape, bool)
    if n == 4:
        mask[:3] = np.rint(out[3]) == 0
    return out, mask
