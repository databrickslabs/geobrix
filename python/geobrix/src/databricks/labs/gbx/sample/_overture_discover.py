"""Overture static-STAC discovery helpers (driver-side, network-free when injected).

Kept separate from overture.py so the catalog traversal / bbox-intersect / CLI
fast-path logic is unit-testable in isolation, with no Spark and no network. The
catalog opener is injected by OvertureClient (_catalog_opener) for offline tests,
exactly like StacClient's seam.
"""

from __future__ import annotations

import time
from typing import Callable, List, Optional, Tuple, TypeVar

Bbox = Tuple[float, float, float, float]
_T = TypeVar("_T")

THROTTLE_TRIES = 5  # tries in all, so 4 waits
THROTTLE_BACKOFF_S = 2.0  # waits 2, 4, 8, 16 s unless the server asks for longer
THROTTLE_MAX_WAIT_S = 120.0
_sleep = time.sleep  # a test replaces it to skip the waits


def _throttled(exc: BaseException) -> bool:
    """Whether a catalog read failed with HTTP 429. pystac reads over urllib, whose error carries ``code``; a
    ``requests``-style error carries ``response.status_code``."""
    status = getattr(exc, "code", None)
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    return status == 429


def _retry_after(exc: BaseException) -> float:
    """The seconds a 429 asked to wait (``Retry-After``, at most 2 minutes), or 0."""
    headers = getattr(exc, "headers", None) or getattr(
        getattr(exc, "response", None), "headers", None
    )
    try:
        return min(THROTTLE_MAX_WAIT_S, float(headers.get("Retry-After")))
    except (AttributeError, TypeError, ValueError):
        return 0.0


def _unthrottled(fn: Callable[[], _T]) -> _T:
    """Run a catalog read, trying again with a backoff on HTTP 429 (``Retry-After`` honoured), up to
    ``THROTTLE_TRIES`` in all. Any other error, and a 429 that does not clear, is raised.
    """
    for attempt in range(1, THROTTLE_TRIES + 1):
        try:
            return fn()
        except Exception as exc:  # noqa: BLE001
            if not _throttled(exc) or attempt == THROTTLE_TRIES:
                raise
            _sleep(
                max(
                    THROTTLE_BACKOFF_S * 2 ** (attempt - 1),
                    _retry_after(exc),
                )
            )
    raise AssertionError("unreachable")  # pragma: no cover


def normalize_bbox(bbox) -> Bbox:
    """Validate and float-cast a (minx, miny, maxx, maxy) bbox."""
    if bbox is None or len(bbox) != 4:
        raise ValueError(f"bbox must be (minx, miny, maxx, maxy); got {bbox!r}")
    minx, miny, maxx, maxy = (float(v) for v in bbox)
    if minx > maxx or miny > maxy:
        raise ValueError(f"bbox is inverted (min > max): {bbox!r}")
    return (minx, miny, maxx, maxy)


def bbox_intersects(a, b) -> bool:
    """Axis-aligned overlap test; touching edges count as intersecting."""
    ax0, ay0, ax1, ay1 = a
    bx0, by0, bx1, by1 = b
    return ax0 <= bx1 and bx0 <= ax1 and ay0 <= by1 and by0 <= ay1


OVERTURE_THEMES = {
    "addresses": ["address"],
    "base": ["infrastructure", "land", "land_cover", "land_use", "water", "bathymetry"],
    "buildings": ["building", "building_part"],
    "divisions": ["division", "division_area", "division_boundary"],
    "places": ["place"],
    "transportation": ["connector", "segment"],
}


def expand_themes(themes: Optional[List[str]]) -> List[Tuple[str, str]]:
    """themes=None -> every (theme, type) pair; a list -> that subset's pairs."""
    names = list(OVERTURE_THEMES) if themes is None else list(themes)
    pairs: List[Tuple[str, str]] = []
    for name in names:
        if name not in OVERTURE_THEMES:
            raise ValueError(
                f"unknown Overture theme {name!r}; valid: {sorted(OVERTURE_THEMES)}"
            )
        pairs.extend((name, t) for t in OVERTURE_THEMES[name])
    return pairs


def release_child(children, release: Optional[str] = None):
    """The release catalog to read: `release` by id, else the one flagged `latest`, else the newest id.

    Release ids are dates, so the newest is the greatest. A catalog that flags no release `latest` must not fall back to
    the first child: that is the oldest release.
    """
    children = list(children)
    if release is not None:
        for child in children:
            if getattr(child, "id", None) == release:
                return child
        ids = sorted(str(getattr(c, "id", "")) for c in children)
        raise ValueError(
            f"Overture release {release!r} is not in the catalog; releases: {ids}"
        )
    flagged = next(
        (c for c in children if (getattr(c, "extra_fields", None) or {}).get("latest")),
        None,
    )
    if flagged is not None:
        return flagged
    return max(children, key=lambda c: str(getattr(c, "id", ""))) if children else None


def traverse_catalog(opener, bbox, theme_pairs, _item_loader=None, release=None):
    """Walk a nested static STAC catalog and return one dict per intersecting GeoParquet asset.

    The real Overture catalog is nested: root → release child (extra_fields={"latest":True})
    → theme Catalog → type Catalog → item links (rel="item"). Items are loaded via
    _item_loader (default: pystac.Item.from_file) and filtered by AOI bbox intersection
    and the requested (theme, type) pairs.

    _item_loader is an injectable seam for offline tests (avoids network calls to pystac).
    """
    import pystac as _pystac

    if _item_loader is None:
        _item_loader = _pystac.Item.from_file

    aoi = normalize_bbox(bbox)
    wanted = set(theme_pairs)
    rows = []
    catalog = _unthrottled(opener)

    # Navigate to the release child: the one asked for, else the latest.
    release_cat = release_child(_unthrottled(catalog.get_children), release)
    if release_cat is None:
        return rows

    for theme, type_ in wanted:
        theme_cat = _unthrottled(lambda: release_cat.get_child(theme))
        if theme_cat is None:
            continue
        type_cat = _unthrottled(lambda: theme_cat.get_child(type_))
        if type_cat is None:
            continue
        for link in type_cat.links:
            if link.rel != "item":
                continue
            item_href = (
                link.get_absolute_href()
                if hasattr(link, "get_absolute_href")
                else getattr(link, "href", None)
            )
            if not item_href:
                continue
            try:
                item = _unthrottled(lambda: _item_loader(item_href))
            except Exception as exc:  # noqa: BLE001
                if _throttled(exc):
                    raise  # a catalog that keeps saying 429 must not yield a short list that looks complete
                continue
            if item.bbox is None:
                continue
            item_bbox = [float(v) for v in item.bbox]
            if not bbox_intersects(aoi, tuple(item_bbox)):
                continue
            for asset in item.assets.values():
                rows.append(
                    {
                        "theme": theme,
                        "type": type_,
                        "href": asset.href,
                        "asset_bbox": item_bbox,
                    }
                )
    return rows


def resolve_release(opener, release: Optional[str] = None) -> str:
    """release=None -> latest release id from the catalog; an explicit string passes through."""
    if release is not None:
        return release
    catalog = _unthrottled(opener)
    latest = release_child(_unthrottled(catalog.get_children))
    if latest is not None and getattr(latest, "id", None) is not None:
        return latest.id
    raise ValueError(
        "could not resolve latest Overture release from the catalog; pass release=... explicitly"
    )
