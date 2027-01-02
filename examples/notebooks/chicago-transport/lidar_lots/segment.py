"""Lots, canopies and parked vehicles on a site's 0.5 m LiDAR grids (numpy and scipy; one site at a time).

Heights are the normalised surface, nDSM = surface less terrain. The rules, from the Alsip truck stop in the 2017 Cook
County flight:

- The lot is the polygon prior (an OpenStreetMap or Overture lot) cut to the cells that are flat, not green, and either at
  ground level or under a parked vehicle. The prior is required: without it the paved mask runs on into the roads.
- A canopy (the roof over fuel pumps or chargers) is a flat patch 4 to 7 m above ground, 60 to 600 m2, whose points the
  3DEP classifier mostly calls building (class 6). Trailer roofs make a plateau near 4.1 m (the 13 ft 6 in legal height)
  with no class 6, so the class share keeps them out. A store roof is class 6 too; when the ground seen under each patch
  is known, a patch with no ground return under it (walls, not posts) is a building, not a canopy.
- Vehicles are patches 2.4 to 4.8 m high; trucks parked side by side merge into one patch, which `split_rows` cuts at the
  stall pitch (3.5 m).

Every per-patch figure comes from `scipy.ndimage` labelled reductions over the whole grid, not a Python loop over cells.
"""
import math

import numpy as np
from scipy import ndimage as ndi

CELL_M = 0.5
GROUND_M = 0.6                      # at most this high is ground level (pavement, grass)
VEHICLE_M = (1.8, 4.8)              # a parked vehicle's roof, for the lot mask
TRUCK_BAND_M = (2.4, 4.8)           # a truck or trailer roof, for the stall count
BUILDING_MIN_M = 2.5
LOT_MAX_SLOPE_PCT = 8.0
LOT_MAX_NDVI = 0.12
GREEN_NDVI = 0.2                    # landscaping
CANOPY_RADIUS_M = 75.0              # with no lot prior, a canopy this close to the site point belongs to the site
EV_CLASSES = ("ev_dc", "ev_l2")
FUEL_CLASSES = ("truck_stop", "fuel")

SITE_SCHEMA = ("site_id bigint, rec string, canopy_id int, kind string, area_m2 double, height_m double, class6_share double, "
               "wkb binary, lot_area_m2 double, usable_area_m2 double, building_m2 double, canopy_m2 double, landscaping_m2 double, "
               "prior_area_m2 double, layout double, lot_wkb binary, prior_source string, note string")
_COLS = [c.split()[0] for c in SITE_SCHEMA.split(", ")]


def _fill_nearest(a):
    """`a` with each NaN replaced by the value of the nearest finite cell (all NaN stays all NaN)."""
    a = np.asarray(a, dtype="float64")
    gap = ~np.isfinite(a)
    if gap.all() or not gap.any():
        return a
    idx = ndi.distance_transform_edt(gap, return_distances=False, return_indices=True)
    return a[tuple(idx)]


def ndsm(dsm, dtm):
    """Surface less terrain, never below 0. A terrain gap (no ground return under a roof) takes the nearest terrain cell;
    a cell with no surface stays NaN."""
    dsm = np.asarray(dsm, dtype="float64")
    out = np.maximum(dsm - _fill_nearest(dtm), 0.0)
    return np.where(np.isfinite(dsm), out, np.nan)


def slope_pct(dtm, cell_m=CELL_M):
    """The terrain slope in percent (rise over run, times 100), gaps filled from the nearest cell first."""
    gy, gx = np.gradient(_fill_nearest(dtm), cell_m)
    return 100.0 * np.hypot(gx, gy)


def _idx(n):
    return np.arange(1, n + 1)


def _moments(lab, n, cell_m):
    """Per label: the centre (`x` east, `y` south, metres from the grid's top-left corner), the extents along the principal
    axes (`length_m` >= `width_m`, the side of a filled rectangle) and the angle of the long axis in degrees from east."""
    idx = _idx(n)
    rr, cc = np.indices(lab.shape, dtype="float64")
    one = np.ones(lab.shape)
    cnt = np.asarray(ndi.sum(one, lab, idx))
    sr, sc = np.asarray(ndi.sum(rr, lab, idx)), np.asarray(ndi.sum(cc, lab, idx))
    mr, mc = sr / cnt, sc / cnt
    vr = np.asarray(ndi.sum(rr * rr, lab, idx)) / cnt - mr ** 2
    vc = np.asarray(ndi.sum(cc * cc, lab, idx)) / cnt - mc ** 2
    cv = np.asarray(ndi.sum(rr * cc, lab, idx)) / cnt - mr * mc
    a, b, c = vc * cell_m ** 2, vr * cell_m ** 2, cv * cell_m ** 2        # variance along x, along y, covariance
    mid, rad = (a + b) / 2, np.sqrt(((a - b) / 2) ** 2 + c ** 2)
    l1, l2 = mid + rad, np.maximum(mid - rad, 0.0)
    return {"n": cnt, "x": (mc + 0.5) * cell_m, "y": (mr + 0.5) * cell_m,
            "length_m": np.sqrt(12 * l1 + cell_m ** 2), "width_m": np.sqrt(12 * l2 + cell_m ** 2),
            "angle_deg": np.degrees(0.5 * np.arctan2(2 * c, a - b))}


def lot(ndsm, ndvi, slope, ground, prior_mask, *, max_slope_pct=LOT_MAX_SLOPE_PCT, max_ndvi=LOT_MAX_NDVI, vehicle=VEHICLE_M,
        close_iter=2):
    """The lot cells: inside `prior_mask`, flat, not green, and at ground level (`ground`) or under a parked vehicle.

    Small gaps are closed and the holes (a building, an island, a canopy) filled, so the lot is the paved area with what
    stands on it; `usable` area is worked out from it. The result never reaches past the prior.
    """
    prior = np.asarray(prior_mask, dtype=bool)
    nd = np.nan_to_num(np.asarray(ndsm, dtype="float64"), nan=0.0)
    green = np.zeros(nd.shape, dtype=bool) if ndvi is None else (np.isfinite(ndvi) & (np.asarray(ndvi) >= max_ndvi))
    flat = np.nan_to_num(np.asarray(slope, dtype="float64"), nan=0.0) <= max_slope_pct
    veh = (nd >= vehicle[0]) & (nd <= vehicle[1])
    cand = prior & flat & ~green & (np.asarray(ground, dtype=bool) | veh)
    if close_iter:
        cand = ndi.binary_closing(cand, structure=np.ones((3, 3), bool), iterations=close_iter) | cand
    return ndi.binary_fill_holes(cand & prior) & prior


def canopies(ndsm, class6_share, ndvi, cell_m=CELL_M, h=(4.0, 7.0), area=(60, 1500), *, min_class6=0.5, max_ndvi=0.25,
             max_rough_m=0.8, ground_seen=None, min_under=0.25):
    """The canopy patches: 4-connected cells of nDSM in `h`, not green; a patch is kept when its area is in `area` (m2), its
    median height in `h`, at least `min_class6` of its points are class 6, its surface is flat (standard deviation at most
    `max_rough_m`) and, when `ground_seen` (cells with a ground return) is given, at least `min_under` of it sees ground.

    The defaults come from the Alsip truck stop of the 2017 Cook County flight. Its two fuel canopies (585 and 369 m2) have a
    rough top (0.47 and 0.58 m: the trucks at their edges merge with them) and ground seen under 38% and 54% of their cells;
    its store (912 m2) sees ground under 12%; the trailers in its lot are 4.1 m high with no class 6 at all.

    Each canopy is a dict: `canopy_id` (1, 2, ...), `area_m2`, `height_m` (median), `class6_share`, `rough_m`, `under_share`,
    the centre `x`, `y` and axes `length_m`, `width_m` (metres from the top-left corner, `y` to the south), and `mask` (its
    cells in the window `offset`, the row and column of the mask's corner).
    """
    nd = np.nan_to_num(np.asarray(ndsm, dtype="float64"), nan=0.0)
    m = (nd >= h[0]) & (nd <= h[1])
    if ndvi is not None:
        m &= ~(np.isfinite(ndvi) & (np.asarray(ndvi) >= max_ndvi))
    lab, n = ndi.label(m)
    if n == 0:
        return []
    idx = _idx(n)
    mo = _moments(lab, n, cell_m)
    a_m2 = mo["n"] * cell_m ** 2
    med = np.asarray(ndi.median(nd, lab, idx))
    c6 = np.asarray(ndi.mean(np.nan_to_num(np.asarray(class6_share, dtype="float64"), nan=0.0), lab, idx))
    rough = np.asarray(ndi.standard_deviation(nd, lab, idx))
    under = (np.asarray(ndi.mean(np.asarray(ground_seen, dtype="float64"), lab, idx)) if ground_seen is not None
             else np.full(n, np.nan))
    keep = (a_m2 >= area[0]) & (a_m2 <= area[1]) & (med >= h[0]) & (med <= h[1]) & (c6 >= min_class6) & (rough <= max_rough_m)
    if ground_seen is not None:
        keep &= under >= min_under
    objs = ndi.find_objects(lab)
    out = []
    for k in np.flatnonzero(keep):                    # one iteration per kept patch (a handful a site), not per cell
        sl = objs[k]
        out.append({"canopy_id": len(out) + 1, "area_m2": float(a_m2[k]), "height_m": float(med[k]), "class6_share": float(c6[k]),
                    "rough_m": float(rough[k]), "under_share": float(under[k]), "x": float(mo["x"][k]), "y": float(mo["y"][k]),
                    "length_m": float(mo["length_m"][k]), "width_m": float(mo["width_m"][k]),
                    "mask": lab[sl] == k + 1, "offset": (sl[0].start, sl[1].start)})
    return out


def vehicle_blobs(ndsm, band=TRUCK_BAND_M, cell_m=CELL_M, min_area_m2=6.0):
    """The patches of nDSM in `band` (truck and trailer roofs), each a dict: `x`, `y` (metres from the top-left corner, `y`
    to the south), `length_m`, `width_m`, `angle_deg` (the long axis, from east), `area_m2` and `height_m` (median)."""
    nd = np.nan_to_num(np.asarray(ndsm, dtype="float64"), nan=0.0)
    lab, n = ndi.label((nd >= band[0]) & (nd <= band[1]))
    if n == 0:
        return []
    mo = _moments(lab, n, cell_m)
    med = np.asarray(ndi.median(nd, lab, _idx(n)))
    keys = ("x", "y", "length_m", "width_m", "angle_deg")
    return [dict({k: float(mo[k][i]) for k in keys}, area_m2=float(mo["n"][i] * cell_m ** 2), height_m=float(med[i]))
            for i in range(n) if mo["n"][i] * cell_m ** 2 >= min_area_m2]


def split_rows(blob, pitch_m=3.5, vehicle_m=16.0):
    """The stall centres of a vehicle patch: trucks parked side by side merge, so the patch is cut at the stall pitch.

    The depth of a row is the axis nearer a trailer's length (`vehicle_m`, 16 m for a 53 ft trailer); the row runs along the
    other axis, and `round(row length / pitch)` stalls (at least one) are spaced along it about the centre. Returns `(x, y)`
    pairs in the patch's frame (metres from the grid's top-left corner, `y` to the south).
    """
    th = math.radians(blob["angle_deg"])
    major, minor = (math.cos(th), math.sin(th)), (-math.sin(th), math.cos(th))
    if abs(blob["width_m"] - vehicle_m) <= abs(blob["length_m"] - vehicle_m):
        run, u = blob["length_m"], major
    else:
        run, u = blob["width_m"], minor
    n = max(1, int(round(run / pitch_m)))
    offs = (np.arange(n) - (n - 1) / 2.0) * pitch_m
    return [(blob["x"] + o * u[0], blob["y"] + o * u[1]) for o in offs]


# ---- one site, for applyInPandas ------------------------------------------------------------------------------------------

def _read(raw, like=None):
    """A single-band GeoTIFF (bytes) as (float array with NaN for NoData, transform, CRS); warped onto `like` when given."""
    import rasterio
    from rasterio.warp import Resampling, reproject

    with rasterio.MemoryFile(bytes(raw)) as mf, mf.open() as ds:
        arr = ds.read(1, masked=True).astype("float64").filled(np.nan)
        tr, crs = ds.transform, ds.crs
    if like is not None and (arr.shape != like[0].shape or tr != like[1]):
        out = np.full(like[0].shape, np.nan)
        reproject(arr, out, src_transform=tr, src_crs=crs, dst_transform=like[1], dst_crs=like[2], src_nodata=np.nan,
                  dst_nodata=np.nan, resampling=Resampling.nearest)
        return out, like[1], like[2]
    return arr, tr, crs


def _polygon(mask, transform, to_ll, offset=(0, 0)):
    """The cells of `mask` as one polygon (WKB, EPSG:4326); `offset` is the row and column of the mask's corner."""
    import shapely
    from rasterio.features import shapes
    from rasterio.transform import Affine

    tr = transform * Affine.translation(offset[1], offset[0])
    parts = [shapely.geometry.shape(g) for g, v in shapes(mask.astype("uint8"), mask=mask, transform=tr) if v == 1]
    if not parts:
        return None
    geom = shapely.union_all(parts)
    return shapely.to_wkb(shapely.transform(geom, lambda xy: np.column_stack(to_ll.transform(xy[:, 0], xy[:, 1]))))


def _kind(site_class, c):
    """The kind of a canopy from the class of its site: `ev` at a charging site, `fuel` at a truck stop or fuel site, else `car`."""
    if site_class in EV_CLASSES:
        return "ev"
    if site_class in FUEL_CLASSES:
        return "fuel"
    return "car"


def _one_site(r):
    import shapely
    from pyproj import Transformer
    from rasterio.features import rasterize

    nd, tr, crs = _read(r["ndsm"])
    like = (nd, tr, crs)
    dtm = _read(r["dtm"], like)[0]
    c6 = _read(r["class6"], like)[0]
    gnd = _read(r["ground_n"], like)[0]
    ndvi = _read(r["ndvi"], like)[0] if r.get("ndvi") is not None else None
    cell = abs(tr.a)
    a1 = cell * cell
    epsg = int(r["utm_epsg"])
    to_utm = Transformer.from_crs(4326, epsg, always_xy=True)
    to_ll = Transformer.from_crs(epsg, 4326, always_xy=True)
    prior, prior_area, prior_mask = None, None, None
    if r.get("prior_wkb") is not None:
        prior = shapely.transform(shapely.from_wkb(bytes(r["prior_wkb"])), lambda xy: np.column_stack(to_utm.transform(xy[:, 0], xy[:, 1])))
        prior_area = float(prior.area)
        prior_mask = rasterize([prior], out_shape=nd.shape, transform=tr, fill=0, default_value=1, dtype="uint8").astype(bool)

    found = canopies(nd, c6, ndvi, cell_m=cell, ground_seen=np.nan_to_num(gnd, nan=0.0) > 0)
    sx, sy = to_utm.transform(float(r["site_lon"]), float(r["site_lat"]))
    px, py = (sx - tr.c), (tr.f - sy)                  # the site point in the grid frame (metres east and south of the corner)
    site_can = []
    for c in found:
        r0, c0 = c["offset"]
        inside = prior_mask is not None and bool(prior_mask[r0:r0 + c["mask"].shape[0], c0:c0 + c["mask"].shape[1]][c["mask"]].any())
        if inside or math.hypot(c["x"] - px, c["y"] - py) <= CANOPY_RADIUS_M:
            site_can.append(c)
    can_mask = np.zeros(nd.shape, dtype=bool)
    for c in site_can:
        r0, c0 = c["offset"]
        can_mask[r0:r0 + c["mask"].shape[0], c0:c0 + c["mask"].shape[1]] |= c["mask"]

    rows = []
    for k, c in enumerate(site_can, 1):
        rows.append(dict(site_id=int(r["site_id"]), rec="canopy", canopy_id=k, kind=_kind(r.get("site_class"), c), area_m2=c["area_m2"],
                         height_m=c["height_m"], class6_share=c["class6_share"], wkb=_polygon(c["mask"], tr, to_ll, c["offset"])))
    lot_row = dict(site_id=int(r["site_id"]), rec="lot", canopy_m2=float(sum(c["area_m2"] for c in site_can)), prior_area_m2=prior_area,
                   prior_source=r.get("prior_source"))
    if prior_mask is not None:
        lm = lot(nd, ndvi, slope_pct(dtm, cell), np.nan_to_num(nd, nan=0.0) <= GROUND_M, prior_mask)
        tall = (np.nan_to_num(nd, nan=0.0) >= BUILDING_MIN_M) & (np.nan_to_num(c6, nan=0.0) >= 0.5) & ~can_mask
        blab, nb = ndi.label(tall)
        big = np.zeros(nb + 1, dtype=bool)
        if nb:
            big[1:] = np.asarray(ndi.sum(np.ones(nd.shape), blab, _idx(nb))) * a1 >= 20.0
        bld = lm & big[blab]
        green = lm & ~bld & ~can_mask & (np.isfinite(ndvi) & (ndvi >= GREEN_NDVI) if ndvi is not None else False)
        usable = lm & ~bld & ~can_mask & ~green
        layout = math.nan
        if lm.any():
            mo = _moments(lm.astype(int), 1, cell)
            layout = float(math.log(mo["length_m"][0] / mo["width_m"][0]))
        lot_row.update(lot_area_m2=float(lm.sum() * a1), usable_area_m2=float(usable.sum() * a1), building_m2=float(bld.sum() * a1),
                       landscaping_m2=float(green.sum() * a1), layout=layout, lot_wkb=_polygon(lm, tr, to_ll) if lm.any() else None)
    else:
        lot_row["note"] = "no lot prior: canopies only"
    return rows + [lot_row]


def site_udf(pdf):
    """The `applyInPandas` function of Part 4: the lot row and the canopy rows of each site in `pdf`, in `SITE_SCHEMA`.

    `pdf` has one row per site: `site_id`, `site_class`, `utm_epsg`, `site_lon`, `site_lat`, `prior_wkb` (the lot prior,
    EPSG:4326 WKB, or None), `prior_source`, and the GeoTIFF bytes of the grids `dsm`, `dtm`, `ndsm`, `class6` (the share of
    class 6 or unclassified points), `ground_n` (ground points per cell) and `ndvi` (or None). A site that fails gives one
    lot row whose `note` holds the error, so one bad window does not stop the others; the notebook checks the notes.
    """
    import pandas as pd

    out = []
    for r in pdf.to_dict("records"):
        try:
            out.extend(_one_site(r))
        except Exception as e:  # noqa: BLE001 - reported per site in `note`, checked by the notebook
            out.append(dict(site_id=int(r["site_id"]), rec="lot", note=f"error: {type(e).__name__}: {str(e)[:300]}"))
    frame = pd.DataFrame(out).reindex(columns=_COLS)
    frame["canopy_id"] = frame["canopy_id"].astype("Int32")
    for c in ("rec", "kind", "wkb", "lot_wkb", "prior_source", "note"):   # text and bytes columns: None, not NaN, for Arrow
        frame[c] = frame[c].astype(object).where(frame[c].notna(), None)
    return frame
