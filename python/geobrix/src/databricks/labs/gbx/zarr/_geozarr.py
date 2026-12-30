"""GeoZarr 1.0 attributes: the conventions GeoBrix writes, and the proj:/spatial: attributes of a gridded array.

The conventions are registered by UUID, the identity that holds across versions. The URLs are the v0.1 tags of the
zarr-conventions repos, the only tags they publish (spec 3.1.1). When v1 tags appear, CONVENTION_TAG moves to "v1"
with a changed note; the release checklist runs `git ls-remote --tags` on the three repos.
"""

from __future__ import annotations

from typing import Sequence

import numpy as np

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


def array_attributes(y, x, dims, crs) -> dict | None:
    """The proj:/spatial: attributes of a gridded array whose spatial labels are ``y`` and ``x``; None when irregular.
    ``crs`` None (unknown) writes spatial: only. proj:code only for a CRS with an authority code.
    """
    from databricks.labs.gbx.core.crs import (
        crs_text_kind,
        crs_to_canonical,
        crs_to_wkt2,
        resolve_crs,
    )

    t = spatial_transform(y, x)
    if t is None:
        return None
    ny, nx = int(np.size(y)), int(np.size(x))
    xs = sorted((t[2], t[2] + t[0] * nx))
    ys = sorted((t[5], t[5] + t[4] * ny))
    out: dict = {}
    keys = ["spatial"]
    if crs is not None:
        code = crs_to_canonical(resolve_crs(crs))
        if crs_text_kind(code) == "auth":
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
