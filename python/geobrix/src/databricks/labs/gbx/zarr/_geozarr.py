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

    ``crs_to_exact_canonical`` keeps PROJ's candidate code only where that code's CRS is equivalent to ``crs`` (or PROJ identifies ``crs`` at 100%), so a
    custom CRS that is the code of a near neighbour (Dutch RD with a null datum shift is "EPSG:28992" at 70%)
    gets none: a code beside an exact ``proj:wkt2`` that names another CRS is worse than none. A CRS whose text
    ``crs_text_kind`` refuses (a grid file named by path) has no code either; the write goes on.
    """
    from databricks.labs.gbx.core.crs import crs_text_kind, crs_to_exact_canonical

    code = crs_to_exact_canonical(crs)
    try:
        return code if crs_text_kind(code) == "auth" else None
    except ValueError:
        return None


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


def _describes(value, wkt2: str) -> bool:
    """Whether a foreign ``proj:code`` or ``proj:projjson`` ``value`` names the CRS ``wkt2`` does; anything unreadable
    does not."""
    from databricks.labs.gbx.core.crs import crs_equal

    try:
        text = value if isinstance(value, str) else json.dumps(value)
        return crs_equal(text, wkt2)
    except Exception:  # noqa: BLE001 - an unreadable description is not the same CRS
        return False


def merge_attributes(attrs: dict, geo: dict) -> dict:
    """``attrs`` with ``geo`` merged: conventions by UUID, every key GeoBrix computed replaced, the rest kept.
    Where ``geo`` sets ``proj:wkt2`` GeoBrix owns the CRS description: a foreign ``proj:code`` or ``proj:projjson``
    that does not describe that CRS is dropped, one that does is kept."""
    out = dict(attrs)
    keys = [
        k
        for k, u in UUIDS.items()
        if u in {c["uuid"] for c in geo.get("zarr_conventions", [])}
    ]
    out["zarr_conventions"] = merge_conventions(attrs.get("zarr_conventions"), keys)
    if "proj:wkt2" in geo:
        for k in ("proj:code", "proj:projjson"):
            if k in out and k not in geo and not _describes(out[k], geo["proj:wkt2"]):
                del out[k]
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


def _spatial_axes(metas) -> tuple[dict[str, tuple], dict[str, str]]:
    """``(axes, skipped)`` for the arrays of rank 2 or more in ``metas``: ``axes`` maps an array path to
    ``(meta, ydim, xdim, ypath, xpath)``, the paths of the 1-D coordinate arrays labelling its spatial dimensions (None
    where the store has none); ``skipped`` maps a path to why it has no spatial dimensions.
    """
    from databricks.labs.gbx.zarr._meta import parse_v3
    from databricks.labs.gbx.zarr._tiles import _spatial_dims
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    docs = _array_docs(metas)
    ones = {p for p, d in docs.items() if len(d.get("shape", ())) == 1}
    axes, skipped = {}, {}
    for path, doc in docs.items():
        if len(doc.get("shape", ())) < 2:
            continue
        try:
            meta = parse_v3(path, doc)
        except ZarrUnsupported as e:
            # the real reason (its data type, its chunk grid, ...), without the nested Fix:
            skipped[path] = e.message
            continue
        parent = path.rpartition("/")[0]

        def coord(dim, parent=parent):
            return next(
                (
                    p
                    for p in ([f"{parent}/{dim}"] if parent else []) + [dim]
                    if p in ones
                ),
                None,
            )

        cattrs = {
            d: docs[coord(d)].get("attributes") or {} for d in meta.dims if coord(d)
        }
        try:
            yp, xp = _spatial_dims(meta, cattrs)
        except ZarrUnsupported:
            skipped[path] = "no spatial dimensions"
            continue
        ydim, xdim = meta.dims[yp], meta.dims[xp]
        axes[path] = (meta, ydim, xdim, coord(ydim), coord(xdim), cattrs)
    return axes, skipped


def coordinate_paths(metas) -> list[str]:
    """The 1-D arrays of ``metas`` that label the two spatial dimensions of a gridded array: the ones ``geo_for``
    reads (an export reads no other coordinate)."""
    axes, _ = _spatial_axes(metas)
    return sorted({p for a in axes.values() for p in a[3:5] if p})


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
    The CRS is the array's own (its grid_mapping as written, or EPSG:4326 for a latitude/longitude grid), never a
    nearest EPSG code. Each skipped array is logged once at INFO, naming the array and why.
    """
    from databricks.labs.gbx.zarr._tiles import _grid_crs, _is_geographic
    from databricks.labs.gbx.zarr.errors import ZarrUnsupported

    axes, skipped = _spatial_axes(metas)
    geo = {}
    for path, (meta, ydim, xdim, ypath, xpath, cattrs) in axes.items():
        if ypath not in coords or xpath not in coords:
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
        a = array_attributes(coords[ypath], coords[xpath], (ydim, xdim), crs)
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


# --- the pyramid's root: multiscales, the tile offsets and the cube descriptor ---------------------------


def coarse_method(method: str) -> str:
    """The name a coarser level is made with: ``bilinear`` is a warp-only method, so its coarser levels average."""
    return "average" if method == "bilinear" else method


def multiscales_attr(levels, resampling: dict[str, str]) -> dict:
    """The root ``multiscales`` attribute of a pyramid: ``layout`` lists the levels finest first. The finest item has
    no ``derived_from``; each other one is the 2x reduction of the item before it, and names the one method the
    variables share (``average`` when they differ)."""
    methods = {coarse_method(m) for m in resampling.values()}
    method = next(iter(methods)) if len(methods) == 1 else "average"
    layout = []
    for i, lv in enumerate(levels):
        item = {
            "asset": lv.name,
            "spatial:transform": list(lv.transform),
            "spatial:shape": list(lv.shape),
        }
        if i > 0:
            item["derived_from"] = levels[i - 1].name
            item["transform"] = {"scale": [2.0, 2.0]}
            item["resampling_method"] = method
        layout.append(item)
    return {"layout": layout}


def _lead_block(plan) -> dict | None:
    """The descriptor's ``lead`` block: the lead dimension's name, its values as ISO 8601 durations and its ``period``
    (the one step between consecutive values, ``None`` when they are not evenly spaced), or ``None`` with no lead.
    """
    from databricks.labs.gbx.tiles import _time

    names = [d for d in plan.dims[:-2] if plan.roles[d] == "lead"]
    if not names:
        return None
    us = plan.durations[names[0]]
    steps = {b - a for a, b in zip(us, us[1:])}
    period = (
        _time.Period(micros=next(iter(steps))).iso()
        if len(steps) == 1 and next(iter(steps)) > 0
        else None
    )
    return {
        "name": names[0],
        "values": [_time.duration_iso(v) for v in us],
        "period": period,
    }


def _valid_block(plan) -> dict | None:
    """The descriptor's ``valid`` block, ``{"min", "max"}``: valid time is the run time plus the lead, so the least is
    the first run plus the first lead and the greatest the last run plus the last lead. Only a cube with run times
    (the ``init`` role) and leads has one."""
    import datetime as dt

    from databricks.labs.gbx.tiles import _time

    lead = _lead_block(plan)
    if lead is None or plan.time_dim is None or plan.roles[plan.time_dim] != "init":
        return None
    us = plan.durations[lead["name"]]
    first = min(plan.steps) + dt.timedelta(microseconds=min(us))
    last = max(plan.steps) + dt.timedelta(microseconds=max(us))
    return {"min": _time.iso(first), "max": _time.iso(last)}


def extent_box_in(extent, crs) -> list[float] | None:
    """The ``bbox`` of a recorded ``extent`` (``{"crs", "bbox"}``) in ``crs``, or ``None`` when it cannot be told
    (since 0.6.2): a box that is not four finite numbers, a CRS that does not resolve, or a move that gives no
    finite box. An extent with no ``crs`` is taken to be in ``crs`` already. A box in another CRS is moved with
    its edges densified (``transform_bounds``), not just its corners, so a curved edge is not cut off.
    """
    import math

    from databricks.labs.gbx.core.crs import crs_equal, get_transformer, resolve_crs

    if not isinstance(extent, dict):
        return None
    bbox = extent.get("bbox")
    if not (
        isinstance(bbox, (list, tuple))
        and len(bbox) == 4
        and all(
            isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
            for v in bbox
        )
    ):
        return None
    box = [float(v) for v in bbox]
    given = extent.get("crs")
    if given is None:
        return box
    try:
        if crs_equal(resolve_crs(given), resolve_crs(crs)):
            return box
        moved = get_transformer(given, crs).transform_bounds(*box, densify_pts=21)
    except Exception:  # noqa: BLE001 - an extent another tool wrote: not guessed at
        return None
    if not all(math.isfinite(v) for v in moved):
        return None
    return [float(v) for v in moved]


def data_extent(plan, recorded=None) -> dict:
    """The box of the source's cells, in the CRS of the pyramid's levels (since 0.6.2): ``{"crs", "bbox"}`` with
    ``bbox`` ``[minx, miny, maxx, maxy]``. The levels are whole tiles and wider than the data; a viewer reads this
    box to cut the padding off without opening a frame.

    A web mercator or CRS84 pyramid takes it from the catalog's EPSG:4326 bounds (poles capped as the levels are),
    moved to the level CRS; a native one from the source grid itself. A source that crosses 180 is the whole circle
    (the catalog's rule), so the box spans the full width and only the rows are cut.

    ``recorded`` is the extent the pyramid holds before an append: the box written is the union of it (moved to the
    level CRS by ``extent_box_in``) and the source's, so an append never shrinks the box over cells already written.
    A recorded extent that cannot be read is left out of the union.
    """
    from databricks.labs.gbx.core.crs import get_transformer
    from databricks.labs.gbx.zarr._catalog import _bounds

    crs = plan.levels[0].crs
    if plan.tms == "native":
        a, _, c, _, e, f = plan.src_transform
        rows, cols = plan.src_shape
        xs, ys = (c, c + a * cols), (f, f + e * rows)
        box = [min(xs), min(ys), max(xs), max(ys)]
    else:
        w, s, e_, n = _bounds(plan)
        if plan.tms == "WebMercatorQuad":
            xs, ys = get_transformer("EPSG:4326", crs).transform([w, e_], [s, n])
            box = [xs[0], ys[0], xs[1], ys[1]]
        else:
            box = [w, s, e_, n]
    held = extent_box_in(recorded, crs) if recorded is not None else None
    if held is not None:
        box = [
            min(box[0], held[0]),
            min(box[1], held[1]),
            max(box[2], held[2]),
            max(box[3], held[3]),
        ]
    return {"crs": crs, "bbox": [float(v) for v in box]}


def cube_descriptor(
    plan,
    *,
    mode: str,
    source_info: dict,
    build_id: str | None = None,
    name: str | None = None,
    labels: dict | None = None,
    recorded_extent: dict | None = None,
) -> dict:
    """The ``gbx:cube`` root attribute (``version`` 1): the data contract mapbase and the viewer read. ``source_info``
    is ``{kind, table, version, tag, path}``; ``plan`` is the build's ``PyramidPlan``.

    ``dimensions`` lists the non-spatial dimensions in source order, each with its ``role``, ``size`` and ``kind``
    (``time``, ``duration``, ``label`` or ``number``) and, for a label or number dimension (members, scenarios,
    percentiles, return periods, levels), its ``values``: the labels, or the numbers. A forecast cube (a ``lead``
    dimension) has ``lead``, its leads as ISO 8601 durations and their ``period``; one with run times too has
    ``valid``, the first and last valid time. Both are ``None`` otherwise.

    ``build_id`` (the create's uuid; an append keeps it) and ``name`` (the logical pyramid) identify the build for the
    catalog table; a descriptor made without them has neither key. ``labels`` (a dict of strings) are the catalog's
    row-filter tags; the key is absent when there are none (a missing key means no labels).

    ``extent`` (since 0.6.2) is ``data_extent``: the box of the source's cells in the levels' CRS, which a viewer uses to
    cut the tile padding off the levels without reading a frame. ``recorded_extent`` (since 0.6.2) is the extent an
    append finds in the pyramid; the one written is the union of it and the appended source's box.

    The descriptor reaches SQL in the catalog's ``descriptor`` and ``dims`` columns (a build writes files in a notebook
    or job; a warehouse reads the catalog table)."""
    import datetime as dt

    from databricks.labs.gbx import __version__
    from databricks.labs.gbx.tiles import _time

    variables = {}
    for v in plan.variables:
        attrs = plan.attrs.get(v, {})
        variables[v] = {
            "units": attrs.get("units"),
            "long_name": attrs.get("long_name"),
            "dtype": plan.dtypes[v],
            "resampling": plan.resampling[v],
        }
    dimensions = []
    for d in plan.dims[:-2]:
        entry = {
            "name": d,
            "role": plan.roles[d],
            "size": int(len(plan.positions[d])),
            "kind": plan.kinds[d],
        }
        if d in plan.labels:
            entry["values"] = plan.labels[d]
        dimensions.append(entry)
    identity = {}
    if build_id is not None:
        identity["build_id"] = build_id
    if name is not None:
        identity["name"] = name
    if labels is not None:
        identity["labels"] = dict(labels)
    return {
        "version": 1,
        **identity,
        "source": {
            "kind": source_info["kind"],
            "table": source_info.get("table"),
            "version": source_info.get("version"),
            "tag": source_info.get("tag"),
            "path": source_info.get("path"),
        },
        "built": {
            "at": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "mode": mode,
            "geobrix": __version__,
            "tms": plan.tms,
        },
        "variables": variables,
        "dimensions": dimensions,
        "extent": data_extent(plan, recorded_extent),
        "time": _time.time_block(plan.steps) if plan.steps else None,
        "lead": _lead_block(plan),
        "valid": _valid_block(plan),
    }


def root_attributes(
    plan,
    *,
    mode: str,
    source_info: dict,
    build_id: str | None = None,
    name: str | None = None,
    labels: dict | None = None,
    recorded_extent: dict | None = None,
) -> dict:
    """The root group's attributes: the multiscales convention and layout, ``gbx:tms`` (the tile offsets of each
    level) and ``gbx:cube`` (the descriptor; ``recorded_extent`` as ``cube_descriptor`` takes it).
    """
    from databricks.labs.gbx.zarr._tms import gbx_tms_attr

    return {
        "zarr_conventions": merge_conventions(None, ["multiscales"]),
        "multiscales": multiscales_attr(plan.levels, plan.resampling),
        "gbx:tms": gbx_tms_attr(plan.tms, plan.levels),
        "gbx:cube": cube_descriptor(
            plan,
            mode=mode,
            source_info=source_info,
            build_id=build_id,
            name=name,
            labels=labels,
            recorded_extent=recorded_extent,
        ),
    }
