"""Local timing of the vector pyramids: the cost of one tile of ``gbx_st_asmvt_pyramid`` against its peers.

The shape is the tile-series notebook 03: points over New York, cut over z10-14 one point at a time, as the row UDTF
does (``eval`` takes one feature, so a point is five tiles, one for each zoom). The data is synthetic (seeded; no one
looks at the output). Forms, each timed over the same points, the work of the UDTF's ``eval`` without Spark:

* ``floor``   -- parse the WKB, make the properties and count the tiles (``tile_spans``): no clip, no encode;
* ``mvt_per_tile`` -- the pyramid as it stood before the batching: one tile at a time, a ``shapely.ops.transform``
  callback for each (kept here as the A side of the A/B);
* ``mvt``     -- ``pyvx._mvt.pyramid_tiles``;
* ``geojson`` -- ``pyvx._geojson.pyramid_tiles`` (the peer the MVT cost is held against).

``--stages`` times the steps of one MVT tile on a sample of the points, for the one-tile-at-a-time pyramid (tile box,
GEOS clip, move into tile pixels, MVT encode) and for the batched one, so a change shows which step it took the time from.

# RUST-REVISIT: ``_mvt.pyramid_tiles``; this module measures its cost per tile and the floor. Clip is GEOS (C); the
# MVT encode is ``mapbox_vector_tile`` (pure Python over protobuf).

Usage::

    python -m databricks.labs.gbx.bench.mvt_pyramid_timing [--points 100000] [--min-z 10] [--max-z 14]
        [--repeats 3] [--stages 2000] [--seed 7] [--max-ratio 1.0]
    PYTHONHASHSEED=0 python -m databricks.labs.gbx.bench.mvt_pyramid_timing --rss old|unbounded|bounded [--vertices 200000]
        [--radius 0.3]   (peak RSS of one big polygon over z11-15, one mode a process)

``--max-ratio`` is the wall-clock guard on the MVT cost against GeoJSON: it lives here, not in the unit tests, because a
loaded CI host moves a ratio of two clocks.

One process, no Spark, so the figures are approximate. Prints a table and one line, ``RESULT <json>``.
"""

from __future__ import annotations

import argparse
import json
import statistics
import time
from typing import Callable, Dict, List, Tuple

import numpy as np
import shapely

LON = (-74.3, -73.6)
LAT = (40.4, 41.0)
# the centres the points cluster round (Manhattan, JFK, LaGuardia, Brooklyn): taxi pickups are not uniform
CENTRES = (
    (-73.985, 40.755, 0.02),
    (-73.78, 40.645, 0.01),
    (-73.87, 40.775, 0.01),
    (-73.95, 40.68, 0.03),
)


def synth_points(n: int, seed: int = 7) -> List[bytes]:
    """``n`` WKB points, clustered over New York, from a seeded generator."""
    rng = np.random.default_rng(seed)
    pick = rng.integers(0, len(CENTRES), n)
    cx, cy, sd = (np.array([c[i] for c in CENTRES]) for i in range(3))
    lon = np.clip(rng.normal(cx[pick], sd[pick]), *LON)
    lat = np.clip(rng.normal(cy[pick], sd[pick]), *LAT)
    return list(shapely.to_wkb(shapely.points(lon, lat)))


def synth_props(n: int, seed: int = 7) -> List[dict]:
    """The notebook's properties: the pickup time as epoch milliseconds and the fare."""
    rng = np.random.default_rng(seed + 1)
    t = 1_421_280_000_000 + rng.integers(0, 86_400_000, n)
    fare = np.round(rng.uniform(3.0, 60.0, n), 2)
    return [{"time": int(a), "fare": float(b)} for a, b in zip(t, fare)]


def _run(
    fn: Callable[[bytes, dict], int], wkbs: List[bytes], props: List[dict]
) -> Tuple[float, int]:
    """(seconds, tiles) of ``fn`` over every point."""
    tiles = 0
    t0 = time.perf_counter()
    for g, p in zip(wkbs, props):
        tiles += fn(g, p)
    return time.perf_counter() - t0, tiles


def forms(min_z: int, max_z: int) -> Dict[str, Callable[[bytes, dict], int]]:
    from databricks.labs.gbx.pyvx import _geojson, _geom, _mvt
    from databricks.labs.gbx.pyvx._props import to_native_props

    def floor(g, p):
        shp = _geom.parse_geom(g)
        to_native_props(p)
        spans = _mvt.tile_spans(shp, min_z, max_z)
        return sum(len(xr) * len(yr) for xr, yr in spans.values())

    def mvt(g, p):
        return sum(1 for _ in _mvt.pyramid_tiles(g, p, min_z, max_z, "pickups"))

    def geojson(g, p):
        return sum(1 for _ in _geojson.pyramid_tiles(g, p, min_z, max_z))

    def mvt_per_tile(g, p):
        return sum(1 for _ in _legacy_pyramid_tiles(g, p, min_z, max_z, "pickups"))

    return {
        "floor": floor,
        "mvt_per_tile": mvt_per_tile,
        "mvt": mvt,
        "geojson": geojson,
    }


def _legacy_project(geom, z, x, y, extent):
    """The per-tile projection as it stood before the batching: a ``shapely.ops.transform`` callback."""
    import warnings

    from shapely.ops import transform

    from databricks.labs.gbx.pyvx import _mvt

    n = 2**z
    lon_min = x / n * 360.0 - 180.0
    lon_scale = extent * n / 360.0

    def _tx(xs, ys, zs=None):
        xs = np.asarray(xs, dtype=float)
        lat = np.clip(
            np.asarray(ys, dtype=float), -_mvt._MAX_MERC_LAT, _mvt._MAX_MERC_LAT
        )
        s = np.sin(np.radians(lat))
        merc = 0.5 - np.log((1.0 + s) / (1.0 - s)) / (4.0 * np.pi)
        return (xs - lon_min) * lon_scale, (merc * n - y) * extent

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DeprecationWarning)
        return transform(_tx, geom)


def _legacy_pyramid_tiles(
    geom, attrs, min_z, max_z, layer_name, extent=4096, buffer=64
):
    """``pyramid_tiles`` as it stood before the batching (the same loop the identity test holds the new one to)."""
    from shapely.geometry import box

    from databricks.labs.gbx.pyvx import _mvt
    from databricks.labs.gbx.pyvx._geom import parse_geom
    from databricks.labs.gbx.pyvx._props import to_native_props

    shp = parse_geom(geom)
    props = to_native_props(attrs)
    spans = _mvt.tile_spans(shp, min_z, max_z)
    for z in range(min_z, max_z + 1):
        xr, yr = spans[z]
        for x in xr:
            for y in yr:
                x0, y0, x1, y1 = _mvt._tile_bounds(z, x, y)
                bx, by = (x1 - x0) * (buffer / extent), (y1 - y0) * (buffer / extent)
                clipped = shp.intersection(box(x0 - bx, y0 - by, x1 + bx, y1 + by))
                if clipped.is_empty:
                    continue
                local = _legacy_project(clipped, z, x, y, extent)
                yield (
                    z,
                    x,
                    y,
                    _mvt.encode_layer(
                        [{"geometry": local, "properties": props}], layer_name, extent
                    ),
                )


def legacy_stage_split(wkbs, props, min_z, max_z, extent=4096, buffer=64):
    """Seconds of each step of the one-tile-at-a-time MVT pyramid over the points: ``({step: seconds}, tiles)``."""
    from shapely.geometry import box

    from databricks.labs.gbx.pyvx import _mvt
    from databricks.labs.gbx.pyvx._geom import parse_geom
    from databricks.labs.gbx.pyvx._props import to_native_props

    acc = {"parse+spans": 0.0, "box": 0.0, "clip": 0.0, "project": 0.0, "encode": 0.0}
    tiles = 0
    pc = time.perf_counter
    for g, p in zip(wkbs, props):
        t0 = pc()
        shp = parse_geom(g)
        pr = to_native_props(p)
        spans = _mvt.tile_spans(shp, min_z, max_z)
        acc["parse+spans"] += pc() - t0
        for z in range(min_z, max_z + 1):
            xr, yr = spans[z]
            for x in xr:
                for y in yr:
                    t0 = pc()
                    x0, y0, x1, y1 = _mvt._tile_bounds(z, x, y)
                    bx, by = (x1 - x0) * (buffer / extent), (y1 - y0) * (
                        buffer / extent
                    )
                    tb = box(x0 - bx, y0 - by, x1 + bx, y1 + by)
                    t1 = pc()
                    clipped = shp.intersection(tb)
                    t2 = pc()
                    if clipped.is_empty:
                        continue
                    local = _legacy_project(clipped, z, x, y, extent)
                    t3 = pc()
                    _mvt.encode_layer(
                        [{"geometry": local, "properties": pr}], "pickups", extent
                    )
                    t4 = pc()
                    acc["box"] += t1 - t0
                    acc["clip"] += t2 - t1
                    acc["project"] += t3 - t2
                    acc["encode"] += t4 - t3
                    tiles += 1
    return acc, tiles


def stage_split(wkbs, props, min_z, max_z, extent=4096, buffer=64):
    """Seconds of each step of the batched MVT pyramid over the points: ``({step: seconds}, tiles)``.

    The steps are the ones ``pyramid_tiles`` runs, each timed over one feature's batch.
    """
    from databricks.labs.gbx.pyvx import _mvt
    from databricks.labs.gbx.pyvx._geom import parse_geom
    from databricks.labs.gbx.pyvx._props import to_native_props

    acc = {"parse+spans": 0.0, "boxes": 0.0, "clip": 0.0, "project": 0.0, "encode": 0.0}
    tiles = 0
    pc = time.perf_counter
    for g, p in zip(wkbs, props):
        t0 = pc()
        shp = parse_geom(g)
        pr = to_native_props(p)
        spans = _mvt.tile_spans(shp, min_z, max_z)
        acc["parse+spans"] += pc() - t0
        gen = _mvt._tile_batches(spans, min_z, max_z, buffer / extent)
        while True:
            t0 = pc()
            batch = next(gen, None)
            acc["boxes"] += pc() - t0
            if batch is None:
                break
            z, x, y, boxes = batch
            t1 = pc()
            clipped = shapely.intersection(shp, boxes)
            keep = ~shapely.is_empty(clipped)
            clipped, z, x, y = clipped[keep], z[keep], x[keep], y[keep]
            t2 = pc()
            local = _mvt._project_batch(clipped, z, x, y, extent)
            t3 = pc()
            for gg in local:
                _mvt._encode([{"geometry": gg, "properties": pr}], "pickups", extent)
            t4 = pc()
            acc["clip"] += t2 - t1
            acc["project"] += t3 - t2
            acc["encode"] += t4 - t3
            tiles += len(local)
    return acc, tiles


def rss_case(mode: str, vertices: int, radius: float, min_z: int, max_z: int) -> dict:
    """Peak RSS of one big polygon cut over ``min_z``-``max_z`` in this process (run one mode a process).

    ``mode``: ``old`` is the one-tile-at-a-time loop; ``unbounded`` is the batched pyramid with every batch at BATCH
    tiles (the memory of the first batched version); ``bounded`` is the pyramid as shipped (the batch sized from the
    vertices and the task budget). The tiles are hashed, so equal ``hash`` across modes is equal bytes (run them with
    ``PYTHONHASHSEED=0``).
    """
    import resource

    from databricks.labs.gbx.pyvx import _mvt

    t = np.linspace(0, 2 * np.pi, vertices, endpoint=False)
    r = radius * (1 + 0.05 * np.sin(37 * t))
    g = shapely.Polygon(
        np.column_stack((-73.98 + r * np.cos(t), 40.75 + r * np.sin(t)))
    ).wkb
    base = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024  # Linux: KiB
    if mode == "old":
        fn, batch = _legacy_pyramid_tiles, None
    else:
        if mode == "unbounded":
            _mvt.batch_for = lambda n: _mvt.BATCH  # type: ignore[assignment]
        fn, batch = _mvt.pyramid_tiles, _mvt.batch_for(vertices)
    t0, n, h = time.perf_counter(), 0, 0
    for _z, _x, _y, blob in fn(g, {"a": 1}, min_z, max_z, "l"):
        n += 1
        h ^= hash(blob)
    out = {
        "mode": mode,
        "vertices": vertices,
        "tiles": n,
        "batch": batch,
        "seconds": round(time.perf_counter() - t0, 1),
        "base_rss_mb": round(base),
        "peak_rss_mb": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024),
        "hash": h,
    }
    print("RESULT " + json.dumps(out))
    return out


def main(argv=None) -> dict:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--points", type=int, default=100_000)
    ap.add_argument("--min-z", type=int, default=10)
    ap.add_argument("--max-z", type=int, default=14)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument(
        "--stages",
        type=int,
        default=2000,
        help="points in the stage split (0 skips it)",
    )
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument(
        "--max-ratio",
        type=float,
        default=None,
        help="exit 1 when mvt / geojson per tile is over this",
    )
    ap.add_argument(
        "--rss",
        choices=("old", "unbounded", "bounded"),
        help="peak RSS of one big polygon instead",
    )
    ap.add_argument(
        "--vertices", type=int, default=200_000, help="--rss: polygon vertices"
    )
    ap.add_argument(
        "--radius", type=float, default=0.3, help="--rss: polygon radius in degrees"
    )
    a = ap.parse_args(argv)
    if a.rss:
        return rss_case(
            a.rss,
            a.vertices,
            a.radius,
            11 if a.min_z == 10 else a.min_z,
            15 if a.max_z == 14 else a.max_z,
        )

    wkbs, props = synth_points(a.points, a.seed), synth_props(a.points, a.seed)
    fns = forms(a.min_z, a.max_z)
    fns["mvt"](wkbs[0], props[0])  # warm the imports and caches
    out: dict = {"points": a.points, "zooms": [a.min_z, a.max_z], "forms": {}}
    print(f"{a.points:,} points, z{a.min_z}-{a.max_z}, median of {a.repeats}")
    print(f"{'form':12} {'tiles':>9} {'seconds':>9} {'ms/tile':>9}")
    # the repeats are the outer loop, so a host that slows down during the run slows every form alike
    runs: Dict[str, list] = {name: [] for name in fns}
    for _ in range(a.repeats):
        for name, fn in fns.items():
            runs[name].append(_run(fn, wkbs, props))
    for name in fns:
        secs = statistics.median(r[0] for r in runs[name])
        tiles = runs[name][0][1]
        out["forms"][name] = {
            "tiles": tiles,
            "seconds": round(secs, 3),
            "ms_per_tile": round(secs / tiles * 1000, 5),
        }
        print(f"{name:12} {tiles:>9,} {secs:>9.2f} {secs / tiles * 1000:>9.4f}")
    mv, gj = out["forms"]["mvt"]["ms_per_tile"], out["forms"]["geojson"]["ms_per_tile"]
    out["mvt_over_geojson"] = round(mv / gj, 2)
    print(
        f"mvt / geojson per tile: {mv / gj:.2f}; mvt_per_tile / mvt: {out['forms']['mvt_per_tile']['ms_per_tile'] / mv:.2f}"
    )
    if a.stages:
        n = min(a.stages, a.points)
        for key, label, split in (
            ("legacy_stages_ms_per_tile", "one tile at a time", legacy_stage_split),
            ("stages_ms_per_tile", "batched", stage_split),
        ):
            acc, tiles = split(wkbs[:n], props[:n], a.min_z, a.max_z)
            total = sum(acc.values())
            out[key] = {k: round(v / tiles * 1000, 5) for k, v in acc.items()}
            print(
                f"MVT tile split, {label}, over {n:,} points ({tiles:,} tiles, {total / tiles * 1000:.4f} ms a tile):"
            )
            for k, v in acc.items():
                print(f"  {k:12} {v / tiles * 1000:8.4f} ms  {v / total * 100:5.1f}%")
    print("RESULT " + json.dumps(out))
    if a.max_ratio is not None and out["mvt_over_geojson"] > a.max_ratio:
        raise SystemExit(
            f"mvt / geojson per tile {out['mvt_over_geojson']} is over --max-ratio {a.max_ratio}"
        )
    return out


if __name__ == "__main__":
    main()
