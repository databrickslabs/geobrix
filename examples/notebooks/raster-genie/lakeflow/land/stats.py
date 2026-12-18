"""Index summaries from raster statistics: percentiles read off a histogram, the share of an area a scene covers, and the
row of the `index_summary` table. Pure Python (shapely for the footprint); no Spark."""

import math
from typing import Optional, Sequence, Tuple


def percentile_from_buckets(
    counts: Sequence[int], lo: float, hi: float, q: float
) -> Optional[float]:
    """The `q` quantile (0 to 1) of values binned into `len(counts)` equal buckets across `[lo, hi]`.

    Walk the buckets from `lo` upward, adding their counts, until the running count reaches `q` of the total; inside that
    bucket the value is placed linearly. The answer is exact to one bucket width: 200 buckets over `[-1, 1]` give
    percentiles to 0.01. Values outside `[lo, hi]` are not in `counts` and so not in the percentile. None when there
    are no counts.
    """
    if not 0.0 <= q <= 1.0:
        raise ValueError(f"percentile_from_buckets: q must be between 0 and 1, got {q}")
    total = sum(counts)
    if total <= 0:
        return None
    width = (hi - lo) / len(counts)
    target = q * total
    seen = 0
    for i, c in enumerate(counts):
        if c > 0 and seen + c >= target:
            return lo + (i + (target - seen) / c) * width
        seen += c
    return hi  # unreachable: the last populated bucket always reaches the target


def savi_scale(soil: float = 0.5, scale: float = 10000.0) -> Tuple[float, float]:
    """`(l_scaled, k)` for taking SAVI on reflectance from a tile that holds reflectance times `scale`.

    `gbx_rst_savi` computes `(N - R) / (N + R + L) * (1 + L)` on the pixel values as they are. On values scaled by
    `scale` the soil factor `L` is lost against `N + R`, so pass `l_scaled = soil * scale` instead. Then
    `(N - R) / (N + R + soil*s) * (1 + soil*s)` equals the reflectance SAVI divided by `k = (1 + soil) / (1 + soil*s)`.
    Every statistic of that tile except a count (mean, minimum, maximum, a percentile) is the reflectance statistic
    divided by `k`: multiply by `k` to get it back. The reflectance SAVI runs from `-(1 + soil)` to `1 + soil`, so the
    tile's values run from `-(1 + soil) / k` to `(1 + soil) / k`, which is `+-(1 + soil*s)`.
    """
    l_scaled = soil * scale
    return l_scaled, (1.0 + soil) / (1.0 + l_scaled)


def focus_cover_pct(footprint_wkt: str, bbox: Sequence[float]) -> float:
    """The percent of the box `bbox` (west, south, east, north) that the footprint (WKT, lon/lat) covers."""
    from shapely import wkt
    from shapely.geometry import box

    area = box(*bbox)
    return 100.0 * area.intersection(wkt.loads(footprint_wkt)).area / area.area


def _clean(value) -> Optional[float]:
    """`value` as a float, or None when it is missing or not a finite number."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def index_summary_row(
    asset_id: str,
    aoi_id: str,
    date,
    index: str,
    mean,
    counts: Sequence[int],
    valid_px,
    total_px,
    cover_pct: float,
    lo: float = -1.0,
    hi: float = 1.0,
    scale: float = 1.0,
) -> dict:
    """One `index_summary` row: the mean, the 10th and 90th percentiles (from the histogram `counts` over `[lo, hi]`), the
    valid-pixel percent (`valid_px` of `total_px`) and the percent of the focus area the scene covers.

    `scale` multiplies the mean and the percentiles: 1 for NDVI and NBR, `k` of `savi_scale` for SAVI, whose tile and
    histogram are in the units of the scaled reflectance.
    """
    p10 = percentile_from_buckets(counts or [], lo, hi, 0.10)
    p90 = percentile_from_buckets(counts or [], lo, hi, 0.90)
    valid, total = _clean(valid_px), _clean(total_px)
    m = _clean(mean)
    if m is not None:
        m *= scale
    p10 = None if p10 is None else p10 * scale
    p90 = None if p90 is None else p90 * scale
    return {
        "asset_id": asset_id,
        "aoi_id": aoi_id,
        "date": date,
        "index": index,
        "mean": None if m is None else round(m, 4),
        "p10": None if p10 is None else round(p10, 4),
        "p90": None if p90 is None else round(p90, 4),
        "valid_pct": (
            round(100.0 * valid / total, 1) if valid is not None and total else None
        ),
        "focus_cover_pct": round(cover_pct, 1),
    }
