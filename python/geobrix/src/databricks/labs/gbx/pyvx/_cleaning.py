"""Geometry cleaning / normalization ops (distributed shapely, light tier).

These operate on ALREADY-VALID geometry to improve quality/precision — a
distinct capability from validity (see geometry-validity). WKB in/out, CRS
preserved. See docs/docs/api/geometry-cleaning.mdx.
"""

import math
from typing import Optional

from shapely import (
    difference,
    get_parts,
    get_srid,
    make_valid,
    node,
    orient_polygons,
    remove_repeated_points,
    set_precision,
    set_srid,
    simplify,
    snap,
    to_wkb,
    union_all,
)
from shapely.geometry import Polygon

from ._geom import parse_geom


def _finish(g, srid: int) -> bytes:
    """Re-stamp original SRID and emit EWKB (SRID preserved, no reprojection)."""
    if srid:
        g = set_srid(g, srid)
    return to_wkb(g, include_srid=True)


def _size(fn: str, name: str, value) -> float:
    """A distance or grid size: a finite number, 0 or more. Anything else raises naming the value."""
    try:
        v = float(value)
    except (TypeError, ValueError):
        v = math.nan
    if not math.isfinite(v) or v < 0.0:
        raise ValueError(
            f"gbx_st_{fn}: {name} must be a finite number, 0 or more; got {value!r}"
        )
    return v


def _repair_simplified(g):
    """A valid geometry from a simplification result GEOS left invalid.

    Douglas-Peucker with topology preservation can move a polygon's shell across one
    of its holes at a coarse tolerance ("Hole lies outside shell"). ``make_valid``
    would turn that stray hole into a filled polygon, so a polygon is rebuilt as its
    shell minus its holes: a hole outside the shell vanishes and a crossing one is
    cut out. Orientation follows ``gbx_st_makevalid`` (exterior CCW). Anything this
    leaves invalid goes through ``make_valid``.
    """
    parts = []
    for part in get_parts(g):
        if not isinstance(part, Polygon) or part.is_empty:
            parts.append(part)
            continue
        area = make_valid(Polygon(part.exterior), method="structure")
        holes = [make_valid(Polygon(r), method="structure") for r in part.interiors]
        parts.append(difference(area, union_all(holes)) if holes else area)
    fixed = union_all(parts) if len(parts) != 1 else parts[0]
    if not fixed.is_valid:
        fixed = make_valid(fixed, method="linework", keep_collapsed=True)
    return orient_polygons(fixed, exterior_cw=False)


def st_simplifypreservetopology(geom, tolerance) -> Optional[bytes]:
    """Douglas-Peucker simplify that preserves topology (shapely preserve_topology=True).

    The topology-preserving counterpart to the product's `st_simplify` (which can
    split or collapse a geometry). BINARY out, SRID preserved. The result is always
    valid: where GEOS returns an invalid polygon (a shell pushed across a hole at a
    coarse tolerance) it is rebuilt as shell minus holes (see ``_repair_simplified``).
    """
    g = parse_geom(geom)
    if g is None:
        return None
    srid = get_srid(g)
    out = simplify(
        g,
        _size("simplifypreservetopology", "tolerance", tolerance),
        preserve_topology=True,
    )
    if not out.is_valid:
        out = _repair_simplified(out)
    return _finish(out, srid)


def st_removerepeatedpoints(geom, tolerance=0.0) -> Optional[bytes]:
    """Remove consecutive duplicate (or within-tolerance near-duplicate) vertices."""
    g = parse_geom(geom)
    if g is None:
        return None
    srid = get_srid(g)
    return _finish(
        remove_repeated_points(
            g, _size("removerepeatedpoints", "tolerance", tolerance)
        ),
        srid,
    )


def st_reduceprecision(geom, grid_size) -> Optional[bytes]:
    """Snap coordinates to a grid of `grid_size` (GEOS precision model; a.k.a. snap-to-grid).

    Uses shapely set_precision(mode="valid_output") so the result stays valid.
    """
    g = parse_geom(geom)
    if g is None:
        return None
    srid = get_srid(g)
    return _finish(
        set_precision(
            g, _size("reduceprecision", "grid_size", grid_size), mode="valid_output"
        ),
        srid,
    )


def st_node(geom) -> Optional[bytes]:
    """Node a linework: split at all self/pairwise intersections (returns noded lines)."""
    g = parse_geom(geom)
    if g is None:
        return None
    srid = get_srid(g)
    return _finish(node(g), srid)


def st_snap(geom, reference, tolerance) -> Optional[bytes]:
    """Snap `geom`'s vertices onto `reference` where within `tolerance`."""
    g = parse_geom(geom)
    ref = parse_geom(reference)
    if g is None or ref is None:
        return None
    srid = get_srid(g)
    return _finish(snap(g, ref, _size("snap", "tolerance", tolerance)), srid)


def _udf_st_simplifypreservetopology(geom, tolerance) -> Optional[bytes]:
    if tolerance is None:
        return None
    return st_simplifypreservetopology(geom, tolerance)


def _udf_st_removerepeatedpoints(geom, tolerance=None) -> Optional[bytes]:
    return st_removerepeatedpoints(geom, tolerance if tolerance is not None else 0.0)


def _udf_st_reduceprecision(geom, grid_size) -> Optional[bytes]:
    if grid_size is None:
        return None
    return st_reduceprecision(geom, grid_size)


def _udf_st_node(geom) -> Optional[bytes]:
    return st_node(geom)


def _udf_st_snap(geom, reference, tolerance) -> Optional[bytes]:
    if tolerance is None:
        return None
    return st_snap(geom, reference, tolerance)
