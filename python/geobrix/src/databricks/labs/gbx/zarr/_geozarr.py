"""GeoZarr 1.0 attributes: the conventions GeoBrix writes, and the proj:/spatial: attributes of a gridded array.

The conventions are registered by UUID, the identity that holds across versions. The URLs are the v0.1 tags of the
zarr-conventions repos, the only tags they publish (spec 3.1.1). When v1 tags appear, CONVENTION_TAG moves to "v1"
with a changed note; the release checklist runs `git ls-remote --tags` on the three repos.
"""

from __future__ import annotations

import json
import logging
from typing import Sequence

import numpy as np

_LOG = logging.getLogger(__name__)

CONVENTION_TAG = "v0.1"
_ORG = "zarr-conventions"
UUIDS = {
    "proj": "f17cb550-5864-4468-aeb7-f3180cfb622f",
    "spatial": "689b58e2-cf7b-45e0-9fff-9cfc0883d6b4",
    "multiscales": "d35379db-88df-4056-af3a-620245f8e347",
}
# The v0.1 schemas fix these values exactly (const, additionalProperties: false); names carry no colon at v0.1.
_NAMES = {"proj": "proj", "spatial": "spatial", "multiscales": "multiscales"}
_DESCRIPTIONS = {
    "proj": "Coordinate reference system information for geospatial data",
    "spatial": "Spatial coordinate information",
    "multiscales": "Multiscale layout of zarr datasets",
}


def convention(key: str) -> dict:
    return {
        "uuid": UUIDS[key],
        "name": _NAMES[key],
        "schema_url": f"https://raw.githubusercontent.com/{_ORG}/{key}/refs/tags/{CONVENTION_TAG}/schema.json",
        "spec_url": f"https://github.com/{_ORG}/{key}/blob/{CONVENTION_TAG}/README.md",
        "description": _DESCRIPTIONS[key],
    }


def merge_conventions(existing, keys: Sequence[str]) -> list[dict]:
    """``existing`` (a ``zarr_conventions`` list or None) with ours set by UUID: one entry per UUID, others kept."""
    out = [dict(c) for c in (existing or []) if isinstance(c, dict)]
    for key in keys:
        ours = convention(key)
        at = next((i for i, c in enumerate(out) if c.get("uuid") == ours["uuid"]), None)
        if at is None:
            out.append(ours)
        else:
            out[at] = ours
    return out


def spatial_transform(y, x) -> list[float] | None:
    """``[a, b, c, d, e, f]`` (Rasterio/Affine) from cell-centre labels with half-cell edges; None when irregular."""
    from databricks.labs.gbx.zarr._tiles import affine_of

    y, x = np.asarray(y, dtype=np.float64), np.asarray(x, dtype=np.float64)
    if affine_of(y, x) is None:
        return None
    dx = (x[-1] - x[0]) / (x.size - 1)
    dy = (y[-1] - y[0]) / (y.size - 1)
    return [
        float(dx),
        0.0,
        float(x[0] - dx / 2.0),
        0.0,
        float(dy),
        float(y[0] - dy / 2.0),
    ]


def _exact_code(crs) -> str | None:
    """The authority code of the resolved ``crs`` when it names this CRS exactly, else None.

    ``crs_to_canonical`` takes the first PROJ match at 70% confidence, so a custom CRS can come back as the code of a
    near neighbour (a UTM zone with a shifted false easting is "EPSG:32633"). A code beside an exact ``proj:wkt2``
    that names another CRS is worse than none, so the code is kept only where it round-trips to an equal CRS. A CRS
    whose text ``crs_text_kind`` refuses (a grid file named by path) has no code either; the write goes on.
    """
    from databricks.labs.gbx.core.crs import crs_equal, crs_text_kind, crs_to_canonical

    code = crs_to_canonical(crs)
    try:
        if crs_text_kind(code) != "auth":
            return None
    except ValueError:
        return None
    return code if crs_equal(code, crs) else None


def array_attributes(y, x, dims, crs) -> dict | None:
    """The proj:/spatial: attributes of a gridded array whose spatial labels are ``y`` and ``x``; None when irregular.
    ``crs`` None (unknown) writes spatial: only. proj:code only for a CRS an authority code names exactly.
    """
    from databricks.labs.gbx.core.crs import crs_to_wkt2, resolve_crs

    t = spatial_transform(y, x)
    if t is None:
        return None
    ny, nx = int(np.size(y)), int(np.size(x))
    xs = sorted((t[2], t[2] + t[0] * nx))
    ys = sorted((t[5], t[5] + t[4] * ny))
    out: dict = {}
    keys = ["spatial"]
    if crs is not None:
        code = _exact_code(resolve_crs(crs))
        if code is not None:
            out["proj:code"] = code
        out["proj:wkt2"] = crs_to_wkt2(crs)
        keys = ["proj", "spatial"]
    out.update(
        {
            "spatial:dimensions": [str(dims[0]), str(dims[1])],
            "spatial:transform_type": "affine",
            "spatial:transform": t,
            "spatial:shape": [ny, nx],
            "spatial:bbox": [xs[0], ys[0], xs[1], ys[1]],
            "spatial:registration": "pixel",
        }
    )
    return {"zarr_conventions": merge_conventions(None, keys), **out}


def merge_attributes(attrs: dict, geo: dict) -> dict:
    """``attrs`` with ``geo`` merged: conventions by UUID, every key GeoBrix computed replaced, the rest kept."""
    out = dict(attrs)
    keys = [
        k
        for k, u in UUIDS.items()
        if u in {c["uuid"] for c in geo.get("zarr_conventions", [])}
    ]
    out["zarr_conventions"] = merge_conventions(attrs.get("zarr_conventions"), keys)
    out.update({k: v for k, v in geo.items() if k != "zarr_conventions"})
    return out


def check_geozarr_arg(value) -> None:
    """``geozarr`` is True, False or None (the default: write them where they apply)."""
    if value is not None and not isinstance(value, bool):
        raise ValueError(
            f"geozarr must be True, False or None, got {value!r}. "
            "Fix: pass True, False or leave it unset."
        )


def _array_docs(metas) -> dict[str, dict]:
    """``path -> document`` of each Zarr v3 array document in ``metas`` (``<path>/zarr.json``)."""
    out = {}
    for key, raw in metas.items():
        if not key.endswith("/zarr.json"):
            continue
        doc = json.loads(raw)
        if doc.get("node_type") == "array":
            out[key[: -len("/zarr.json")]] = doc
    return out


def coordinate_paths(metas) -> list[str]:
    """The 1-D arrays of ``metas`` that label a dimension of an array of rank 2 or more: the ones ``geo_for`` reads."""
    docs = _array_docs(metas)
    dims = {
        d
        for doc in docs.values()
        if len(doc.get("shape", ())) >= 2
        for d in doc.get("dimension_names") or ()
        if d
    }
    return sorted(
        p
        for p, doc in docs.items()
        if len(doc.get("shape", ())) == 1 and p.rpartition("/")[2] in dims
    )


def _mapping_of(metas, path, attrs):
    """The attributes of the CF grid_mapping variable the array at ``path`` names, if present."""
    name = attrs.get("grid_mapping")
    if not isinstance(name, str):
        return None
    parent = path.rpartition("/")[0]
    for p in ([f"{parent}/{name}"] if parent else []) + [name]:
        raw = metas.get(f"{p}/zarr.json")
        if raw is not None:
            return json.loads(raw).get("attributes") or {}
    return None


def geo_for(metas, coords) -> tuple[dict[str, dict], dict[str, str]]:
    """``(geo, skipped)``: the GeoZarr attributes of each gridded Zarr v3 array of ``metas``, from the 1-D coordinate
    values in ``coords`` (path -> array); and the reason each other array of rank 2 or more has none. A Zarr v2
    store has no ``zarr.json`` array documents, so it gives ``({}, {})``; the callers refuse ``geozarr=True`` on it.
    Each skipped array is logged once at INFO, naming the array and why.
    """
    from databricks.labs.gbx.zarr._meta import parse_v3
    from databricks.labs.gbx.zarr._tiles import _grid_crs, _is_geographic, _spatial_dims
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    geo, skipped = {}, {}
    for path, doc in _array_docs(metas).items():
        if len(doc.get("shape", ())) < 2:
            continue
        meta = parse_v3(path, doc)
        parent = path.rpartition("/")[0]

        def coord(dim, parent=parent):
            for p in ([f"{parent}/{dim}"] if parent else []) + [dim]:
                if p in coords:
                    return p
            return None

        cattrs = {
            d: json.loads(metas[f"{coord(d)}/zarr.json"]).get("attributes") or {}
            for d in meta.dims
            if coord(d) and f"{coord(d)}/zarr.json" in metas
        }
        try:
            yp, xp = _spatial_dims(meta, cattrs)
        except ZarrUnsupported:
            skipped[path] = "no spatial dimensions"
            continue
        ydim, xdim = meta.dims[yp], meta.dims[xp]
        if coord(ydim) is None or coord(xdim) is None:
            skipped[path] = "no coordinate arrays for its spatial dimensions"
            continue
        try:
            crs = _grid_crs(
                meta,
                _mapping_of(metas, path, meta.attrs),
                _is_geographic(ydim, cattrs.get(ydim))
                and _is_geographic(xdim, cattrs.get(xdim)),
            )
        except ZarrUnsupported:
            crs = None  # unknown CRS: spatial: only
        a = array_attributes(
            coords[coord(ydim)], coords[coord(xdim)], (ydim, xdim), crs
        )
        if a is None:
            skipped[path] = "irregular grid"
        else:
            geo[path] = a
    for path, why in sorted(skipped.items()):
        _LOG.info("GeoZarr attributes not written for %s: %s", path, why)
    return geo, skipped


def require_all(geozarr, skipped: dict[str, str]) -> None:
    """``geozarr=True`` raises when an array of rank 2 or more got no attributes."""
    if geozarr is True and skipped:
        why = "; ".join(f"{p}: {r}" for p, r in sorted(skipped.items()))
        raise ValueError(
            f"geozarr=True but {sorted(skipped)} get no GeoZarr attributes ({why}). "
            "Fix: leave geozarr unset to write them where they apply."
        )
