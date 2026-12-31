"""The two-tier road network of the series: edges and nodes from Overture segments, turns, truck access, travel times.

An **edge** is the stretch of an Overture road segment between two consecutive connectors (the segment's `connectors`
list gives each connector's position `at` as a fraction of the segment's length). An edge runs from its `source` node to
its `target` node along its own geometry. A two-way edge can be driven both ways; a one-way edge only from source to
target (a segment that is one-way against its digitised direction is stored reversed, so the rule is always the same).

A **signed arc** names one way of driving an edge: `+id` is source to target, `-id` is target to source. Turns and link
volumes are keyed by signed arcs, so every row of `turns` has one meaning and its probabilities sum to 1 per `from_edge`.

Every public function works on pandas frames, so a notebook can run them on the driver or inside `applyInPandas`.
"""

import hashlib
import math

import numpy as np
import pandas as pd

from . import ring

MPH = 0.44704  # metres per second in one mile per hour
CAP_S = 3600.0  # a trip slower than this (one hour of free-flow driving) is left out of `tt_cell_site`

# Free-flow speeds (m/s) where a segment has no posted speed limit: urban values by Overture road class.
DEFAULT_SPEED_MS = {
    "motorway": 55 * MPH,
    "trunk": 45 * MPH,
    "primary": 35 * MPH,
    "secondary": 30 * MPH,
    "tertiary": 30 * MPH,
    "unclassified": 25 * MPH,
    "residential": 25 * MPH,
    "living_street": 10 * MPH,
    "service": 15 * MPH,
    "link": 30 * MPH,
}
FALLBACK_SPEED_MS = 25 * MPH

EDGE_COLUMNS = [
    "id", "segment_id", "source", "target", "length", "speed_ms", "tt_ff_s", "class", "ref", "name", "oneway", "level",
    "wkb",
]  # fmt: skip


def node_id(key):
    """A stable positive 63-bit id of a text key (a connector id, an entry point): the same key gives the same id on any run."""
    return (
        int.from_bytes(hashlib.blake2b(str(key).encode("utf-8"), digest_size=8).digest(), "big") & 0x7FFFFFFFFFFFFFFF
        or 1
    )


def _utm_codes(lons):
    return 32600 + np.minimum(np.floor((np.asarray(lons, dtype=float) + 180.0) / 6.0).astype(int) + 1, 60)


def _utm_lengths(geoms):
    """The length in metres of each line, measured in the UTM zone of its first point."""
    import geopandas as gpd
    import shapely

    first = shapely.get_coordinates(shapely.get_point(geoms, 0))
    codes = _utm_codes(first[:, 0])
    out = np.zeros(len(geoms))
    for code in np.unique(codes):
        idx = np.where(codes == code)[0]
        out[idx] = gpd.GeoSeries(geoms[idx], crs=4326).to_crs(int(code)).length.to_numpy()
    return out


def _get(row, name, default=None):
    try:
        v = row[name]
    except (KeyError, IndexError, TypeError):
        return default
    return default if v is None or (isinstance(v, float) and math.isnan(v)) else v


def speed_ms(speed_limits, road_class):
    """Free-flow speed in m/s: the segment's unconditional posted maximum, else the default of its road class.

    `speed_limits` is Overture's list of `{max_speed: {value, unit}, when: {...}, between: [...]}`. A limit that holds only
    for one kind of vehicle or time, or for part of the segment, is not the segment's speed and is skipped.
    """
    for lim in speed_limits if speed_limits is not None and not _isnan(speed_limits) else []:
        when = _get(lim, "when")
        if when is not None and any(
            _get(when, k) is not None for k in ("during", "heading", "using", "recognized", "mode", "vehicle")
        ):
            continue
        if _get(lim, "between") is not None:
            continue
        ms = _get(lim, "max_speed")
        value = _get(ms, "value") if ms is not None else None
        if value is None:
            continue
        unit = str(_get(ms, "unit", "km/h")).lower()
        return float(value) * (MPH if unit == "mph" else 1 / 3.6)
    return DEFAULT_SPEED_MS.get(road_class, FALLBACK_SPEED_MS)


def _isnan(v):
    return isinstance(v, float) and math.isnan(v)


def _plain_restriction(a):
    """True for a restriction that holds for the whole segment, at all times, for every vehicle except what `mode` names."""
    when = _get(a, "when")
    if _get(a, "between") is not None:
        return False
    if when is None:
        return True
    return all(_get(when, k) is None for k in ("during", "using", "recognized", "vehicle"))


def direction_of(access_restrictions):
    """`both`, `forward` or `backward`: the headings of a segment that a whole-segment, all-vehicle `denied` rule leaves open."""
    denied = set()
    for a in access_restrictions if access_restrictions is not None and not _isnan(access_restrictions) else []:
        when = _get(a, "when")
        if _get(a, "access_type") != "denied" or not _plain_restriction(a) or when is None:
            continue
        if _get(when, "mode") is None and _get(when, "heading") in ("forward", "backward"):
            denied.add(_get(when, "heading"))
    if denied == {"backward"}:
        return "forward"
    if denied == {"forward"}:
        return "backward"
    return "both"


def hgv_denied(access_restrictions):
    """True when a whole-segment rule denies heavy goods vehicles (`mode` holds `hgv`) in both directions."""
    for a in access_restrictions if access_restrictions is not None and not _isnan(access_restrictions) else []:
        when = _get(a, "when")
        if _get(a, "access_type") == "denied" and when is not None and _plain_restriction(a):
            modes = _get(when, "mode")
            if modes is not None and "hgv" in list(modes) and _get(when, "heading") is None:
                return True
    return False


def _level(level_rules):
    """The level of a segment (0 on the ground, 1 on a bridge): its first whole-segment level rule."""
    for r in level_rules if level_rules is not None and not _isnan(level_rules) else []:
        if _get(r, "between") is None and _get(r, "value") is not None:
            return int(r["value"])
    return 0


def _first(items, key):
    for r in items if items is not None and not _isnan(items) else []:
        v = _get(r, key)
        if v:
            return str(v)
    return None


def segments_frame(overture_pdf):
    """The columns `split_at_connectors` reads, from rows of the Overture `transportation/segment` table.

    Takes `id`, `class`, `geometry` (WKB), `connectors`, `speed_limits`, `access_restrictions`, `level_rules`, `routes`
    and `names`; returns `id`, `class`, `wkb`, `connectors`, `speed_ms`, `direction`, `hgv_denied` (a rule denies heavy
    goods vehicles), `level`, `ref` (the first route number) and `name`.
    """
    o = overture_pdf.reset_index(drop=True)
    cls = o["class"].to_numpy()
    return pd.DataFrame(
        {
            "id": o["id"].to_numpy(),
            "class": cls,
            "wkb": o["geometry"].to_numpy(),
            "connectors": o["connectors"].to_numpy(),
            "speed_ms": [speed_ms(sl, c) for sl, c in zip(o["speed_limits"], cls)],
            "direction": [direction_of(a) for a in o["access_restrictions"]],
            "hgv_denied": [hgv_denied(a) for a in o["access_restrictions"]],
            "level": [_level(lr) for lr in o["level_rules"]],
            "ref": [_first(r, "ref") for r in o["routes"]],
            "name": [(_get(n, "primary") if n is not None and not _isnan(n) else None) for n in o["names"]],
        }
    )


def split_at_connectors(segments_pdf):
    """Nodes and edges from Overture segments, cut where the segment's connectors are.

    `segments_pdf` columns: `id`, `wkb` (a LineString in EPSG:4326), `connectors` (a list of `{connector_id, at}`) and,
    optionally, `class`, `speed_ms` (m/s), `ref`, `name`, `direction` (`both`, `forward`, `backward`), `level`.
    Returns `(nodes_pdf, edges_pdf)`. A node is a connector (`id`, `lon`, `lat`, placed at `at` along its segment). An edge
    is the piece between two consecutive connectors; its `length` is `(at_b - at_a)` times the length of the segment in its
    UTM zone. Pieces before the first connector or after the last one belong to no edge. Two connectors at the same position
    make no zero-length edge.
    """
    import shapely
    from shapely.ops import substring

    seg = segments_pdf.reset_index(drop=True)
    n = len(seg)
    geoms = shapely.from_wkb(seg["wkb"].to_numpy())
    total = _utm_lengths(geoms) if n else np.zeros(0)
    cls = seg["class"].to_numpy() if "class" in seg else np.array([None] * n)
    idx, cid, at = [], [], []
    for i, cons in enumerate(seg["connectors"]):
        for c in cons if cons is not None else []:
            a = _get(c, "at")
            if a is not None:
                idx.append(i)
                cid.append(c["connector_id"])
                at.append(float(a))
    cons = pd.DataFrame({"i": idx, "cid": cid, "at": at}).sort_values(["i", "at"], kind="stable").reset_index(drop=True)
    same = (cons["i"].to_numpy()[1:] == cons["i"].to_numpy()[:-1]) & (np.diff(cons["at"].to_numpy()) > 1e-9)
    a_pos = np.where(same)[0]
    b_pos = a_pos + 1
    ei = cons["i"].to_numpy()[a_pos]
    at_a, at_b = cons["at"].to_numpy()[a_pos], cons["at"].to_numpy()[b_pos]
    cid_a, cid_b = cons["cid"].to_numpy()[a_pos], cons["cid"].to_numpy()[b_pos]
    direction = seg["direction"].to_numpy()[ei] if "direction" in seg else np.array(["both"] * len(ei), dtype=object)

    pieces = np.empty(len(ei), dtype=object)
    for k in range(len(ei)):
        g = geoms[ei[k]]
        if at_a[k] <= 1e-9 and at_b[k] >= 1 - 1e-9:
            pieces[k] = g
        else:
            pieces[k] = substring(g, at_a[k], at_b[k], normalized=True)
    back = direction == "backward"
    if back.any():
        pieces[back] = shapely.reverse(pieces[back])
    src_cid = np.where(back, cid_b, cid_a)
    tgt_cid = np.where(back, cid_a, cid_b)
    seg_ids = seg["id"].to_numpy()[ei]
    default = np.array([DEFAULT_SPEED_MS.get(c, FALLBACK_SPEED_MS) for c in cls])
    speed = seg["speed_ms"].to_numpy(dtype=float) if "speed_ms" in seg else np.full(n, np.nan)
    speed = np.where(np.isnan(speed), default, speed)[ei]
    length = (at_b - at_a) * total[ei]
    edges = pd.DataFrame(
        {
            "id": [node_id(f"{s}@{a:.9f}") for s, a in zip(seg_ids, at_a)],
            "segment_id": seg_ids,
            "source": [node_id(c) for c in src_cid],
            "target": [node_id(c) for c in tgt_cid],
            "length": length,
            "speed_ms": speed,
            "tt_ff_s": length / speed,
            "class": cls[ei],
            "ref": seg["ref"].to_numpy()[ei] if "ref" in seg else None,
            "name": seg["name"].to_numpy()[ei] if "name" in seg else None,
            "oneway": direction != "both",
            "level": (
                seg["level"].to_numpy()[ei].astype("int32") if "level" in seg else np.zeros(len(ei), dtype="int32")
            ),
            "wkb": shapely.to_wkb(pieces),
        }
    )[EDGE_COLUMNS]

    used = pd.DataFrame(
        {"cid": np.concatenate([cid_a, cid_b]), "i": np.concatenate([ei, ei]), "at": np.concatenate([at_a, at_b])}
    )
    used = used.drop_duplicates("cid")
    pts = shapely.line_interpolate_point(geoms[used["i"].to_numpy()], used["at"].to_numpy(), normalized=True)
    xy = shapely.get_coordinates(pts)
    nodes = pd.DataFrame({"id": [node_id(c) for c in used["cid"]], "lon": xy[:, 0], "lat": xy[:, 1]})
    return nodes.drop_duplicates("id").reset_index(drop=True), edges


# ---- turns --------------------------------------------------------------------------------------------------------


def _arcs(edges_pdf):
    """One row per way of driving an edge: `arc` (signed id), `tail`, `head`."""
    e = edges_pdf
    fwd = pd.DataFrame({"arc": e["id"].to_numpy(), "tail": e["source"].to_numpy(), "head": e["target"].to_numpy()})
    two = e[~e["oneway"].astype(bool)]
    rev = pd.DataFrame(
        {"arc": -two["id"].to_numpy(), "tail": two["target"].to_numpy(), "head": two["source"].to_numpy()}
    )
    return pd.concat([fwd, rev], ignore_index=True)


def turn_table(edges_pdf, link_volumes_pdf):
    """The probability of each turn: rows `from_edge`, `to_edge` (signed arcs), `p`; `p` sums to 1 per `from_edge`.

    Arriving at a node along an arc, a vehicle leaves along any other arc that starts there, in proportion to the volume of
    that arc (`link_volumes_pdf`: columns `arc`, `vol`, from the CMAP assigned link volumes). An arc with no volume counts as
    one vehicle a day, so it keeps a small chance and a node where no arc has a volume has uniform turns. A U-turn is only
    taken at a dead end (an arc with nothing else to take); a one-way dead end has no turn at all.
    """
    arcs = _arcs(edges_pdf)
    vol = pd.Series(link_volumes_pdf["vol"].to_numpy(dtype=float), index=link_volumes_pdf["arc"].to_numpy())
    vol = vol[~vol.index.duplicated()]
    out = arcs.rename(columns={"arc": "from_edge", "tail": "from_tail"}).merge(
        arcs.rename(columns={"arc": "to_edge", "head": "to_head"}), left_on="head", right_on="tail"
    )
    out = out[out["to_edge"] != -out["from_edge"]][["from_edge", "to_edge"]]
    dead = arcs[~arcs["arc"].isin(out["from_edge"]) & arcs["arc"].isin(-arcs["arc"])]
    if len(dead):
        out = pd.concat(
            [out, pd.DataFrame({"from_edge": dead["arc"].to_numpy(), "to_edge": -dead["arc"].to_numpy()})],
            ignore_index=True,
        )
    w = np.maximum(out["to_edge"].map(vol).fillna(0.0).to_numpy(), 1.0)
    out["p"] = w / pd.Series(w).groupby(out["from_edge"].to_numpy()).transform("sum").to_numpy()
    return out.reset_index(drop=True)


# ---- truck access -------------------------------------------------------------------------------------------------


def _local_xy(geoms_wgs84, epsg=32616):
    import geopandas as gpd

    return gpd.GeoSeries(geoms_wgs84, crs=4326).to_crs(epsg).to_numpy()


def truck_ok(edges_pdf, nbi_pdf, heights_pdf, truckres_pdf, min_clear_m=4.27, snap_m=15.0):
    """Whether a truck of `min_clear_m` (14 ft) may drive each edge: a boolean Series with the index of `edges_pdf`.

    An edge is closed to the truck when

    * a bridge of `nbi_pdf` (`lon`, `lat`, `clearance_m`: the vertical clearance of the road under the bridge) with less than
      `min_clear_m` lies within `snap_m` of it and the edge is at ground level (an edge on the bridge itself, `level` above 0,
      is not what the clearance limits),
    * a posted height limit of `heights_pdf` (`lon`, `lat`, `clearance_m`) lies within `snap_m` of it, same level rule, or
    * `truckres_pdf` (`edge_id`, `heavy_ok`: the heavy-truck permission of the CMAP link that matches the edge, from its
      `MODES` field) says `heavy_ok` is False.

    Positions are measured in UTM zone 16N, which holds the core.
    """
    import shapely
    from shapely import STRtree

    n = len(edges_pdf)
    ok = np.ones(n, dtype=bool)
    if n == 0:
        return pd.Series(ok, index=edges_pdf.index)
    geoms = _local_xy(shapely.from_wkb(edges_pdf["wkb"].to_numpy()))
    level = edges_pdf["level"].to_numpy() if "level" in edges_pdf else np.zeros(n)
    ground = np.nan_to_num(level.astype(float)) <= 0
    tree = STRtree(geoms)
    for pts in (nbi_pdf, heights_pdf):
        low = pts[pts["clearance_m"] < min_clear_m]
        if low.empty:
            continue
        xy = _local_xy(shapely.points(low["lon"].to_numpy(), low["lat"].to_numpy()))
        hit = tree.query(shapely.buffer(xy, snap_m), predicate="intersects")[1]
        ok[np.unique(hit[ground[hit]])] = False
    if len(truckres_pdf):
        banned = truckres_pdf.loc[~truckres_pdf["heavy_ok"].astype(bool), "edge_id"]
        ok &= ~edges_pdf["id"].isin(banned).to_numpy()
    return pd.Series(ok, index=edges_pdf.index)


# ---- CMAP link volumes on edges ----------------------------------------------------------------------------------


def _bearing_vectors(geoms, s, half_m=5.0):
    """Unit direction vectors of lines at distance `s` along them (the chord from `s - half_m` to `s + half_m`)."""
    import shapely

    length = shapely.length(geoms)
    a = shapely.get_coordinates(shapely.line_interpolate_point(geoms, np.clip(s - half_m, 0, length)))
    b = shapely.get_coordinates(shapely.line_interpolate_point(geoms, np.clip(s + half_m, 0, length)))
    v = b - a
    norm = np.hypot(v[:, 0], v[:, 1])
    norm[norm == 0] = 1.0
    return v / norm[:, None]


def match_link_volumes(edges_pdf, links_gdf, column, max_m=25.0, min_cos=0.866, epsg=32616):
    """The volume of the link beside each edge, for each way of driving it: a frame of `arc` (signed edge id) and `vol`.

    `links_gdf` holds directed links (a line from their start node to their end node, any CRS) with the volume in `column`.
    A link belongs to an edge when it lies within `max_m` of the edge's midpoint and runs within about 30 degrees of the edge
    (`min_cos` of the angle): in the edge's direction it gives the volume of `+id`, against it of `-id`. Of several links
    the nearest wins. An edge no link matches has no row.
    """
    import shapely
    from shapely import STRtree

    empty = pd.DataFrame({"arc": np.zeros(0, dtype="int64"), "vol": np.zeros(0)})
    if len(edges_pdf) == 0 or len(links_gdf) == 0:
        return empty
    egeom = _local_xy(shapely.from_wkb(edges_pdf["wkb"].to_numpy()), epsg)
    lgeom = links_gdf.to_crs(epsg).geometry.to_numpy()
    mid_s = shapely.length(egeom) / 2
    mid = shapely.line_interpolate_point(egeom, mid_s)
    edir = _bearing_vectors(egeom, mid_s)
    hit_e, hit_l = STRtree(lgeom).query(shapely.buffer(mid, max_m), predicate="intersects")
    if len(hit_e) == 0:
        return empty
    s_on = shapely.line_locate_point(lgeom[hit_l], mid[hit_e])
    ldir = _bearing_vectors(lgeom[hit_l], s_on)
    cos = (edir[hit_e] * ldir).sum(axis=1)
    dist = shapely.distance(lgeom[hit_l], mid[hit_e])
    vol = links_gdf[column].to_numpy(dtype=float)[hit_l]
    oneway = edges_pdf["oneway"].to_numpy(dtype=bool)
    frames = []
    for sign, keep in ((1, cos >= min_cos), (-1, cos <= -min_cos)):
        if sign == -1:
            keep = keep & ~oneway[hit_e]
        if not keep.any():
            continue
        d = (
            pd.DataFrame({"e": hit_e[keep], "dist": dist[keep], "vol": vol[keep]})
            .sort_values("dist")
            .drop_duplicates("e")
        )
        frames.append(
            pd.DataFrame({"arc": sign * edges_pdf["id"].to_numpy()[d["e"].to_numpy()], "vol": d["vol"].to_numpy()})
        )
    return pd.concat(frames, ignore_index=True) if frames else empty


# ---- tier two and the stitch -------------------------------------------------------------------------------------


def faf5_links(pdf):
    """Tier-two links from rows of the FAF5 network layer: `id`, `wkb`, `class`, `direction`, `speed_ms`, `ref`, `name`.

    `F_Class` 1 is an interstate (`motorway`), 2 another freeway or expressway (`trunk`). `DIR` 1 is one-way in the
    digitised direction, -1 one-way against it, 0 two-way. Speeds are the layer's final speeds in miles an hour (the mean of
    both directions for a two-way link).
    """
    d = pdf.reset_index(drop=True)
    ab, ba = d["AB_FinalSpeed"].to_numpy(dtype=float), d["BA_FinalSpeed"].to_numpy(dtype=float)
    dr = d["DIR"].to_numpy()
    mph = np.where(dr == 1, ab, np.where(dr == -1, ba, np.nanmean(np.vstack([ab, ba]), axis=0)))
    return pd.DataFrame(
        {
            "id": d["ID"].astype(str).to_numpy(),
            "wkb": d["wkb"].to_numpy(),
            "class": np.where(d["F_Class"].to_numpy() == 1, "motorway", "trunk"),
            "direction": np.where(dr == 1, "forward", np.where(dr == -1, "backward", "both")),
            "speed_ms": mph * MPH,
            "ref": d["Sign_Rte"].to_numpy() if "Sign_Rte" in d else None,
            "name": d["Road_Name"].to_numpy() if "Road_Name" in d else None,
        }
    )


def snap(lon, lat, nodes_pdf, max_m=1000.0):
    """The id of the nearest node (`id`, `lon`, `lat`) of each point, or -1 where none lies within `max_m`."""
    lat0 = float(np.mean(nodes_pdf["lat"]))
    d, i = _nearest(_plane(lon, lat, lat0), _plane(nodes_pdf["lon"], nodes_pdf["lat"], lat0))
    ids = nodes_pdf["id"].to_numpy()[i]
    return np.where(d * 1000.0 <= max_m, ids, -1)


def largest_component(edges_pdf):
    """The node ids of the largest strongly connected part of the graph: a vehicle can drive from any of them to any other."""
    from scipy.sparse import csr_matrix
    from scipy.sparse.csgraph import connected_components

    one = edges_pdf["oneway"].to_numpy(dtype=bool)
    src, tgt = edges_pdf["source"].to_numpy(), edges_pdf["target"].to_numpy()
    u, v = np.concatenate([src, tgt[~one]]), np.concatenate([tgt, src[~one]])
    nodes, inv = np.unique(np.concatenate([u, v]), return_inverse=True)
    n = len(nodes)
    m = csr_matrix((np.ones(len(u)), (inv[: len(u)], inv[len(u) :])), shape=(n, n))
    _, label = connected_components(m, directed=True, connection="strong")
    return nodes[label == np.bincount(label).argmax()]


def tiles_under(bbox, count, limit=1500, min_deg=0.05):
    """Boxes that cover `bbox`, each holding at most `limit` features (`count(box)` says how many a box holds).

    A box over the limit is cut into four until each part is small enough or is `min_deg` wide (a box that dense is
    returned as it is). A box whose count fails is cut the same way (the layer times out counting a very large box and answers
    400; a box that is already `min_deg` wide raises the error). The FAF5 layer answers a single page of up to its 2,000-feature limit reliably but sometimes
    refuses a later page of a long paged query, so the notebook asks tile by tile, one page each.
    """
    w, s, e, n = bbox
    small = (e - w) / 2 < min_deg or (n - s) / 2 < min_deg
    try:
        n_in = count(bbox)
    except Exception:  # noqa: BLE001 - the layer times out on a count over a huge box and answers 400: that box is too big, cut it
        if small:
            raise
        n_in = limit + 1
    if n_in <= limit or small:
        return [tuple(bbox)]
    xm, ym = (w + e) / 2, (s + n) / 2
    out = []
    for box in ((w, s, xm, ym), (xm, s, e, ym), (w, ym, xm, n), (xm, ym, e, n)):
        out += tiles_under(box, count, limit, min_deg)
    return out


def _nearest(xy_from, xy_to):
    from scipy.spatial import cKDTree

    d, i = cKDTree(xy_to).query(xy_from)
    return d, i


def _plane(lon, lat, lat0):
    """Longitude and latitude as kilometres on a plane that is exact at latitude `lat0` (good for a nearest-node search)."""
    return np.column_stack([np.asarray(lon) * 111.32 * math.cos(math.radians(lat0)), np.asarray(lat) * 110.57])


def stitch(
    tier1_nodes, tier2_links, entry_points, speed_join_ms=30 * MPH, max_join_km=25.0, boundary_km=8.0, tier1_edges=None
):
    """Tier two (FAF5 links) and the stitch to tier one at the points of entry: `(nodes_pdf, edges_pdf)` to add to tier one.

    `tier2_links` columns: `id`, `wkb` (EPSG:4326 line), `class`, `direction` (`both`, `forward`, `backward`), `speed_ms`.
    Links of the national network share their end points, so a node is an end point rounded to 1e-5 degrees (about a
    metre). Each entry point (`name`, `lon`, `lat`) becomes a node (with `entry_name`) joined by a two-way edge to the nearest
    tier-one node (a node with `major` True when `tier1_nodes` has that column) and by another to the nearest tier-two node;
    a join longer than `max_join_km` is left out unless it is the nearer of the two.
    Tier two is cut where tier one begins, so a tier-two end that no other link shares (a dangling end) within `boundary_km`
    of a tier-one node is joined to that node: the freeways of the ring run into the roads of the core. Tier-one nodes
    with `freeway` True (when `tier1_nodes` has that column) are the targets, else the `major` ones.
    With `tier1_edges` (`source`, `target`, `oneway`), an entry point joins only the nodes of the largest part of the graph
    that is connected both ways (tier one, tier two and the boundary joins together), so a vehicle that enters can also leave.
    Edges of tier two have `tier` 2; the edges that join to tier one have `tier` 1.
    """
    import shapely

    e = tier2_links.reset_index(drop=True)
    geoms = shapely.from_wkb(e["wkb"].to_numpy())
    ends = shapely.get_coordinates(shapely.get_point(geoms, 0)), shapely.get_coordinates(shapely.get_point(geoms, -1))
    key = [[f"faf5:{x:.5f},{y:.5f}" for x, y in end] for end in ends]
    length = _utm_lengths(geoms)
    direction = e["direction"].to_numpy() if "direction" in e else np.array(["both"] * len(e), dtype=object)
    back = direction == "backward"
    src_key = np.where(back, key[1], key[0])
    tgt_key = np.where(back, key[0], key[1])
    speed = e["speed_ms"].to_numpy(dtype=float) if "speed_ms" in e else np.full(len(e), np.nan)
    speed = np.where(np.isnan(speed), [DEFAULT_SPEED_MS.get(c, FALLBACK_SPEED_MS) for c in e["class"]], speed)
    if back.any():
        geoms = geoms.copy()
        geoms[back] = shapely.reverse(geoms[back])
    link_edges = pd.DataFrame(
        {
            "id": [node_id(f"{i}|faf5") for i in e["id"]],
            "segment_id": e["id"].astype(str).to_numpy(),
            "source": [node_id(k) for k in src_key],
            "target": [node_id(k) for k in tgt_key],
            "length": length,
            "speed_ms": speed,
            "tt_ff_s": length / speed,
            "class": e["class"].to_numpy(),
            "ref": e["ref"].to_numpy() if "ref" in e else None,
            "name": e["name"].to_numpy() if "name" in e else None,
            "oneway": direction != "both",
            "level": np.zeros(len(e), dtype="int32"),
            "wkb": shapely.to_wkb(geoms),
            "tier": 2,
        }
    )
    pos = {}
    for end, ks in zip(ends, key):
        for (x, y), k in zip(end, ks):
            pos.setdefault(k, (x, y))
    nodes2 = pd.DataFrame(
        {"id": [node_id(k) for k in pos], "lon": [p[0] for p in pos.values()], "lat": [p[1] for p in pos.values()]}
    )
    nodes2["tier"] = 2
    nodes2["entry_name"] = None

    t1 = tier1_nodes[tier1_nodes["major"]] if "major" in tier1_nodes and tier1_nodes["major"].any() else tier1_nodes
    if "freeway" in t1 and t1["freeway"].any():  # a freeway of tier two runs into a freeway of tier one
        t1 = t1[t1["freeway"]]
    lat0 = float(entry_points["lat"].mean()) if len(entry_points) else ring.LOOP[1]

    def _join(seg_id, source, target, a_lon, a_lat, b_lon, b_lat, dist_km, tier):
        m = max(float(dist_km) * 1000.0, 1.0)
        return {
            "id": node_id(seg_id),
            "segment_id": seg_id,
            "source": int(source),
            "target": int(target),
            "length": m,
            "speed_ms": speed_join_ms,
            "tt_ff_s": m / speed_join_ms,
            "class": "link",
            "ref": None,
            "name": None,
            "oneway": False,
            "level": 0,
            "wkb": shapely.to_wkb(shapely.linestrings([[a_lon, a_lat], [b_lon, b_lat]])),
            "tier": tier,
        }

    join = []
    ends_all = pd.Series(list(src_key) + list(tgt_key)).value_counts()
    dangling = nodes2[[ends_all[k] == 1 for k in pos]].reset_index(drop=True)
    if len(dangling) and len(t1):
        d3, i3 = _nearest(_plane(dangling["lon"], dangling["lat"], lat0), _plane(t1["lon"], t1["lat"], lat0))
        for r, dist_km, j in zip(dangling.itertuples(), d3, i3):
            if dist_km <= boundary_km:
                join.append(
                    _join(
                        f"join:{r.id}",
                        r.id,
                        t1["id"].iloc[j],
                        r.lon,
                        r.lat,
                        t1["lon"].iloc[j],
                        t1["lat"].iloc[j],
                        dist_km,
                        1,
                    )
                )

    # a point of entry joins the part of the graph a vehicle can drive both into and out of, not a spur or a one-way ramp
    t1c, nodes2c = t1, nodes2
    if tier1_edges is not None and len(entry_points):
        base = pd.concat(
            [
                tier1_edges[["source", "target", "oneway"]],
                link_edges[["source", "target", "oneway"]],
                pd.DataFrame(join, columns=["source", "target", "oneway"]),
            ],
            ignore_index=True,
        )
        comp = set(largest_component(base).tolist())
        t1c = t1[t1["id"].isin(comp)] if t1["id"].isin(comp).any() else t1
        nodes2c = nodes2[nodes2["id"].isin(comp)] if nodes2["id"].isin(comp).any() else nodes2
    entry_nodes = []
    if len(entry_points):
        d1, i1 = _nearest(_plane(entry_points["lon"], entry_points["lat"], lat0), _plane(t1c["lon"], t1c["lat"], lat0))
        d2, i2 = _nearest(
            _plane(entry_points["lon"], entry_points["lat"], lat0), _plane(nodes2c["lon"], nodes2c["lat"], lat0)
        )
    for k, row in enumerate(entry_points.itertuples()):
        nid = node_id(f"entry:{row.name}")
        entry_nodes.append({"id": nid, "lon": row.lon, "lat": row.lat, "tier": 1, "entry_name": row.name})
        sides = (("t1", t1c.iloc[i1[k]], d1[k], 1), ("t2", nodes2c.iloc[i2[k]], d2[k], 2))
        nearer = min(sides, key=lambda x: x[2])[0]
        for side, other, dist_km, tier in sides:
            if dist_km <= max_join_km or side == nearer:
                join.append(
                    _join(
                        f"entry:{row.name}:{side}",
                        nid,
                        other["id"],
                        row.lon,
                        row.lat,
                        other["lon"],
                        other["lat"],
                        dist_km,
                        tier,
                    )
                )
    nodes = pd.concat([nodes2, pd.DataFrame(entry_nodes)], ignore_index=True)
    edges = pd.concat([link_edges, pd.DataFrame(join)], ignore_index=True)
    return nodes, edges


# ---- travel times --------------------------------------------------------------------------------------------------


class Graph:
    """The directed graph of a frame of edges, built once for one or more weight columns.

    The structure (which node pairs have an arc, as a csr matrix layout) is made once; `matrix(weight)` gives the csr
    matrix of the cheapest arc per pair for a weight and the length of that arc, and is kept for the next call. A frame
    of `weights` is named at the start so that a weight that was not built for is an error (a `KeyError`), not a silent
    rebuild. A two-way edge makes two arcs, a one-way edge one (source to target).
    """

    def __init__(self, edges_pdf, weights=("tt_ff_s",)):
        src, tgt = edges_pdf["source"].to_numpy(), edges_pdf["target"].to_numpy()
        two = ~edges_pdf["oneway"].to_numpy(dtype=bool)
        u = np.concatenate([src, tgt[two]])
        v = np.concatenate([tgt, src[two]])
        self.nodes, inv = np.unique(np.concatenate([u, v]), return_inverse=True)
        n = self.n = len(self.nodes)
        ui, vi = inv[: len(u)], inv[len(u) :]
        order = np.lexsort((vi, ui))
        ui, vi = ui[order], vi[order]
        new = np.ones(len(ui), dtype=bool)
        new[1:] = (ui[1:] != ui[:-1]) | (vi[1:] != vi[:-1])
        self._starts = np.flatnonzero(new)
        self._sizes = np.diff(np.append(self._starts, len(ui)))
        self._parallel = bool((self._sizes > 1).any())
        gu, gv = ui[self._starts], vi[self._starts]
        self.indices = gv.astype(np.int32)
        self.indptr = np.concatenate([[0], np.cumsum(np.bincount(gu, minlength=n))]).astype(np.int32)
        self.keys = gu.astype(np.int64) * n + gv  # sorted: gu is the primary key of the order
        ln = edges_pdf["length"].to_numpy(dtype=float)
        self._length = np.concatenate([ln, ln[two]])[order]
        self._arc_w = {}
        for w in weights:
            x = edges_pdf[w].to_numpy(dtype=float)
            self._arc_w[w] = np.concatenate([x, x[two]])[order]
        self._cache = {}

    def matrix(self, weight):
        """`(csr matrix, length of the arc behind each entry)` for `weight`, the cheapest arc of each node pair."""
        from scipy.sparse import csr_matrix

        if weight not in self._arc_w:
            raise KeyError(f"the graph was built for the weights {sorted(self._arc_w)}, not {weight!r}")
        if weight not in self._cache:
            w = self._arc_w[weight]
            if self._parallel:
                group = np.repeat(np.arange(len(self._starts)), self._sizes)
                pick = np.lexsort((w, group))[self._starts]  # the cheapest arc of each group
                data, ln = w[pick], self._length[pick]
            else:
                data, ln = w, self._length
            mat = csr_matrix((np.maximum(data, 1e-6), self.indices, self.indptr), shape=(self.n, self.n))
            self._cache[weight] = (mat, ln)
        return self._cache[weight]


def _graph(edges_pdf, weight):
    """The directed graph of the edges: node ids, the csr matrix of the cheapest arc per pair, keys, and a length lookup."""
    g = Graph(edges_pdf, [weight])
    mat, ln = g.matrix(weight)
    return g.nodes, mat, g.keys, ln


def travel_times(edges_pdf, origins, sites, weight="tt_ff_s", cap_s=CAP_S, batch=64, site_groups=None, k=None):
    """Shortest travel times from `origins` to `sites` (node ids): a frame of `origin`, `site`, `tt_s`, `dist_m`
    (and `group` when `site_groups` is given).

    Dijkstra (`scipy.sparse.csgraph`) runs from the origins in batches of `batch` (`indices=`), stops at `cap_s`, and
    leaves out pairs that are slower or unreachable. `dist_m` is the length of that fastest route. Parallel edges count as
    the cheapest one; a two-way edge is driven both ways, a one-way edge from source to target only.
    With `site_groups` (one label per site) and `k`, each origin keeps only its `k` fastest sites in each group.
    An origin or site that is not a node of the graph is skipped. `edges_pdf` can be a `Graph` made once for several weights.
    """
    from scipy.sparse.csgraph import dijkstra

    if isinstance(edges_pdf, Graph):  # a graph built once for several weights
        nodes, keys = edges_pdf.nodes, edges_pdf.keys
        mat, arc_len = edges_pdf.matrix(weight)
    else:
        nodes, mat, keys, arc_len = _graph(edges_pdf, weight)
    n = len(nodes)
    pos = {int(x): i for i, x in enumerate(nodes)}
    o_ids = np.array([int(o) for o in origins if int(o) in pos], dtype=np.int64)
    sites = np.asarray(list(sites), dtype=np.int64)
    groups = np.asarray(list(site_groups)) if site_groups is not None else np.zeros(len(sites), dtype=int)
    keep_site = np.array([int(s) in pos for s in sites], dtype=bool)
    s_ids, s_groups = sites[keep_site], groups[keep_site]
    s_idx = np.array([pos[int(s)] for s in s_ids], dtype=np.int64)
    out = []
    for lo in range(0, len(o_ids), batch):
        b_ids = o_ids[lo : lo + batch]
        b_idx = np.array([pos[int(o)] for o in b_ids], dtype=np.int64)
        dist, pred = dijkstra(mat, directed=True, indices=b_idx, limit=cap_s, return_predecessors=True)
        d = dist[:, s_idx]  # (batch, sites)
        for r in range(len(b_idx)):
            row = d[r]
            ok = np.isfinite(row)
            if k is not None:
                ok &= _k_fastest(row, s_groups, k)
            cols = np.where(ok)[0]
            if not len(cols):
                continue
            dm = _route_lengths(pred[r], s_idx[cols], b_idx[r], keys, arc_len, n)
            frame = pd.DataFrame({"origin": b_ids[r], "site": s_ids[cols], "tt_s": row[cols], "dist_m": dm})
            if site_groups is not None:
                frame["group"] = s_groups[cols]
            out.append(frame)
    cols = ["origin", "site", "tt_s", "dist_m"] + (["group"] if site_groups is not None else [])
    return pd.concat(out, ignore_index=True)[cols] if out else pd.DataFrame({c: [] for c in cols})


def _k_fastest(row, groups, k):
    """A mask of the `k` smallest finite times of `row` within each group."""
    keep = np.zeros(len(row), dtype=bool)
    for g in np.unique(groups):
        cols = np.where((groups == g) & np.isfinite(row))[0]
        if len(cols) > k:
            cols = cols[np.argpartition(row[cols], k - 1)[:k]]
        keep[cols] = True
    return keep


def _route_lengths(pred, targets, root, keys, arc_len, n):
    """Metres along the predecessor tree from `root` to each of `targets` (walks all the targets back together)."""
    cur = targets.copy()
    total = np.zeros(len(targets))
    active = cur != root
    while active.any():
        c = cur[active]
        p = pred[c]
        pos = np.searchsorted(keys, p.astype(np.int64) * n + c)
        total[active] += arc_len[pos]
        cur[active] = p
        active = cur != root
    return total


def cell_site_times(graph, cells_pdf, sites_pdf, periods, k, cap_s=CAP_S, batch=32):
    """The fastest `k` sites of each class for each cell, in each period: `h3_r9`, `site_id`, `site_class`, `period`, `tt_s`, `dist_m`.

    `cells_pdf` has `h3_r9` and `node` (the graph node the cell sits on), `sites_pdf` has `site_id`, `site_class` and `node`;
    `periods` maps a period number to the weight column of `graph`. Times come from Dijkstra from each distinct origin node
    (`travel_times`, capped at `cap_s`). Sites that share a node all count: of a class, a cell keeps its `k` fastest sites,
    not the sites of its `k` nearest nodes.
    """
    cols = ["h3_r9", "site_id", "site_class", "period", "tt_s", "dist_m"]
    pairs = sites_pdf[["node", "site_class"]].drop_duplicates()
    origins = cells_pdf["node"].drop_duplicates()
    out = []
    for period, weight in periods.items():
        # `k` nodes per class is enough to hold `k` sites per class; the cut to `k` sites follows the join below
        tt = travel_times(graph, origins, pairs["node"], weight=weight, cap_s=cap_s, batch=batch, site_groups=pairs["site_class"], k=k)
        if tt.empty:
            continue
        tt = tt.merge(cells_pdf[["node", "h3_r9"]].rename(columns={"node": "origin"}), on="origin")
        tt = tt.merge(
            sites_pdf[["node", "site_class", "site_id"]].rename(columns={"node": "site", "site_class": "group"}), on=["site", "group"]
        )
        tt = tt.rename(columns={"group": "site_class"}).assign(period=period)
        tt = tt.sort_values(["h3_r9", "site_class", "tt_s", "site_id"]).groupby(["h3_r9", "site_class"], sort=False).head(k)
        out.append(tt[cols])
    if not out:
        return pd.DataFrame({c: [] for c in cols})
    return pd.concat(out, ignore_index=True)


def landing_record(folder):
    """The path of the record of a landed download: beside the folder (`<folder>.json`), never in it, so a read of the folder does not see it."""
    return str(folder).rstrip("/") + ".json"


def record_landing(folder, bbox, release):
    """Write what a download of `folder` holds: the box it was fetched for and the release."""
    import json

    with open(landing_record(folder), "w") as f:
        json.dump({"bbox": [float(x) for x in bbox], "release": release}, f)


def landed_release(folder, bbox):
    """The release of the files in `folder` when its record says they were fetched for a box that holds `bbox`, else None."""
    import json
    import os

    path = landing_record(folder)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        rec = json.load(f)
    w, s, e, n = rec["bbox"]
    covers = w <= bbox[0] and s <= bbox[1] and e >= bbox[2] and n >= bbox[3]
    return rec["release"] if covers else None


def component_shares(edges_pdf):
    """How connected a graph is: `nodes`, `weak` (the share of nodes in the largest part when one-way edges are read as
    two-way), `strong` (the share in the largest part a vehicle can drive both into and out of) and `strong_parts` (how many
    such parts there are, a single node counts as one)."""
    from scipy.sparse import csr_matrix
    from scipy.sparse.csgraph import connected_components

    one = edges_pdf["oneway"].to_numpy(dtype=bool)
    src, tgt = edges_pdf["source"].to_numpy(), edges_pdf["target"].to_numpy()
    nodes, inv = np.unique(np.concatenate([src, tgt]), return_inverse=True)
    n, m = len(nodes), len(src)
    a, b = inv[:m], inv[m:]
    u, v = np.concatenate([a, b[~one]]), np.concatenate([b, a[~one]])
    mat = csr_matrix((np.ones(len(u)), (u, v)), shape=(n, n))
    _, weak = connected_components(mat, directed=True, connection="weak")
    parts, strong = connected_components(mat, directed=True, connection="strong")
    return {
        "nodes": n,
        "weak": float(np.bincount(weak).max() / n),
        "strong": float(np.bincount(strong).max() / n),
        "strong_parts": int(parts),
    }


def route(edges_pdf, origin, site, weight="tt_ff_s"):
    """`(tt_s, arcs)` of the fastest path between two nodes: the time and the signed edges in driving order.

    `(None, [])` when `site` cannot be reached from `origin`.
    """
    from scipy.sparse.csgraph import dijkstra

    nodes, mat, _, _ = _graph(edges_pdf, weight)
    pos = {int(x): i for i, x in enumerate(nodes)}
    if int(origin) not in pos or int(site) not in pos:
        return None, []
    o, t = pos[int(origin)], pos[int(site)]
    dist, pred = dijkstra(mat, directed=True, indices=o, return_predecessors=True)
    if not np.isfinite(dist[t]):
        return None, []
    # the cheapest edge for each driven pair, as a signed arc
    w = edges_pdf[weight].to_numpy(dtype=float)
    one = edges_pdf["oneway"].to_numpy(dtype=bool)
    ids = edges_pdf["id"].to_numpy()
    src = np.array([pos.get(int(x), -1) for x in edges_pdf["source"]])
    tgt = np.array([pos.get(int(x), -1) for x in edges_pdf["target"]])
    cost = {}
    for u, v, wi, a in list(zip(src, tgt, w, ids)) + [
        (v, u, wi, -a) for u, v, wi, a, o1 in zip(src, tgt, w, ids, one) if not o1
    ]:
        if (u, v) not in cost or wi < cost[(u, v)][0]:
            cost[(u, v)] = (wi, int(a))
    path, cur = [], t
    while cur != o:
        p = int(pred[cur])
        path.append(cost[(p, cur)][1])
        cur = p
    return float(dist[t]), path[::-1]


# ---- Lakebase ----------------------------------------------------------------------------------------------------


def pgr_edges(edges_pdf):
    """The edge table pgRouting reads: `id`, `source`, `target`, `cost`, `reverse_cost`, `wkb`.

    `cost` is the free-flow time of driving source to target, `reverse_cost` of driving back; a one-way edge has
    `reverse_cost = -1`, which pgRouting reads as "not allowed".
    """
    out = pd.DataFrame(
        {
            "id": edges_pdf["id"].to_numpy(),
            "source": edges_pdf["source"].to_numpy(),
            "target": edges_pdf["target"].to_numpy(),
            "cost": edges_pdf["tt_ff_s"].to_numpy(dtype=float),
            "reverse_cost": np.where(
                edges_pdf["oneway"].to_numpy(dtype=bool), -1.0, edges_pdf["tt_ff_s"].to_numpy(dtype=float)
            ),
            "wkb": edges_pdf["wkb"].to_numpy(),
        }
    )
    return out
