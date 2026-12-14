"""Build the map fixtures the workshop app develops against: small PMTiles archives and their query results.

Run it on the host from the repo root, with the spatial venv:

    .venv-spatial/bin/python examples/apps/strata/scripts/make_fixtures.py

It writes examples/apps/strata/fixtures/ (each file under 2 MB):

  vector_basin.pmtiles   MVT, z5-12, layers watersheds, federal_land, pipelines, roads, wells_density (z5-10), wells (z10-12), over the basin
  naip.pmtiles           WebP, z12-14 around the pad and the escarpment lease
  naip_2012.pmtiles      WebP, z12-14 around the pad: the older flight, without the new pads (synthetic: refresh at integration)
  products/<lease>_<kind>.tif   a 64 x 64 GeoTIFF for each row of queries/aoi_products.json: the stand-in the dev server streams for a product download
                         (the real files are 0.3 to 185 MB on a Volume: **refresh at integration**)
  contours.pmtiles       MVT, z8-12: contour lines (contour_50m, contour_10m) and elevation bands (isoband_200m, isoband_50m) of the synthetic DEM over the
                         escarpment lease (stand-in for gbx_rst_contour and gbx_rst_isoband on the real DEM: **refresh at integration**)
  viewshed.pmtiles       PNG, z8-12: where a 10 m structure on the proposed pad can be seen, by line of sight over the synthetic DEM (a stand-in for
                         gbx_rst_viewshed on the real DEM: **refresh at integration**)
  change.pmtiles         MVT, z10-16, layer change: one polygon for each row of queries/change_polygons.json, placed around the hero lease
                         (synthetic geometry, the real ids and acres: refresh at integration)
  hillshade.pmtiles      WebP, z8-14 around the pad and the escarpment lease
  slope.pmtiles          PNG, z8-14 around the pad and the escarpment lease
  tile_ids.json          (z, x, y, tile id) pairs from the GeoBrix Hilbert kernel, for the TypeScript port
  queries/*.json         recorded results of config/queries/*.sql
  engines/*.json         the screening report of each preset AOI (queries/aoi_wells.json holds the wells of both leases)

The raster archives (naip, naip_2012, terrain, viewshed, hillshade, slope), change and contours, and the product files, are cut
from the real tiles of a workspace by scripts/fixtures_from_tiles.py; this script keeps them (their metadata says strata_fixture). A
raster archive with no real cut is left out, never made up: the app hides that layer. `--synthetic` makes every archive and product
again from the stand-ins, for an offline dev machine only; such files are not committed (a test fails on a raster fixture with no
record of its real source).

The vector tiles follow the pipeline's level-of-detail bands: a coarser copy of the big polygon at low zoom, the
original from zoom 14. The archives are written with the PMTiles Python writer. The tile ids are checked against the
GeoBrix kernel (databricks.labs.gbx.tiles._hilbert) while writing.
"""

from __future__ import annotations

import gzip
import warnings
import io
import json
import re
import math
import sys
from pathlib import Path

import mapbox_vector_tile
import mercantile
import numpy as np
from PIL import Image
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer
from shapely import affinity
from shapely.geometry import LineString, Point, Polygon, box, mapping
from shapely.ops import transform

warnings.filterwarnings("ignore", category=DeprecationWarning)

# The PMTiles writer gzips its directories and metadata with the current time in the gzip header. Fix the time at 0
# so that a rerun writes the same bytes.
_gzip_compress = gzip.compress


def _gzip_compress_fixed(data, compresslevel=9, *, mtime=None):
    return _gzip_compress(data, compresslevel, mtime=0)


gzip.compress = _gzip_compress_fixed
ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "fixtures"

def _box(name):
    """The bounding box (west, south, east, north) and the centre of a preset AOI, read from config/<name>_aoi.json: the fixtures follow the lease."""
    ring = json.loads((ROOT / "config" / f"{name}_aoi.json").read_text())["coordinates"][0]
    xs, ys = [p[0] for p in ring], [p[1] for p in ring]
    return (min(xs), min(ys), max(xs), max(ys)), ((min(xs) + max(xs)) / 2, (min(ys) + max(ys)) / 2)


HERO_BOX, HERO_C = _box("hero")
ESC_BOX, ESC_C = _box("escarpment")

BASIN = (-104.9, 30.6, -102.8, 32.9)
# The pad the Act 1 flight lands on (acts.yaml) and the hero AOI, as one raster window; and the escarpment lease (the
# second preset AOI, config/escarpment_aoi.json) with some margin, as another.
RASTER_BBOX = (HERO_BOX[0] - 0.1, HERO_BOX[1] - 0.1, HERO_BOX[2] + 0.1, HERO_BOX[3] + 0.1)
# The escarpment's window holds every frame the talk shows over Lease B at the biggest stage size (the closest view is about 0.15 degrees wide, the viewshed's
# ring and the 3D view about 0.5): tests (e2e/tilewindows.spec.ts) fail if a frame runs past a window.
ESC_WINDOW = 0.2
ESCARPMENT_BBOX = (ESC_BOX[0] - ESC_WINDOW, ESC_BOX[1] - ESC_WINDOW, ESC_BOX[2] + ESC_WINDOW, ESC_BOX[3] + ESC_WINDOW)
# The terrain (the 3D view, the shaded relief under the viewshed) and the viewshed are cheap per degree, and their steps frame the 10 km ring: a wider window.
ESC_WIDE = 0.3
ESCARPMENT_WIDE = (ESC_BOX[0] - ESC_WIDE, ESC_BOX[1] - ESC_WIDE, ESC_BOX[2] + ESC_WIDE, ESC_BOX[3] + ESC_WIDE)
RASTER_BBOXES = (RASTER_BBOX, ESCARPMENT_BBOX)
VECTOR_ZOOMS = range(5, 13)
EXTENT = 4096
RNG = np.random.default_rng(20261211)


# ---------- geometry ----------


def mercator(lon, lat, z=None):
    x = np.asarray(lon) * 20037508.342789244 / 180.0
    y = np.log(np.tan((90.0 + np.asarray(lat)) * math.pi / 360.0)) * 20037508.342789244 / math.pi
    return x, y


def to_merc(geom):
    return transform(mercator, geom)


def wobbly_ring(cx, cy, rx, ry, n, seed, roughness=0.18):
    """A closed outline with detail at several scales, so simplification at each band removes real vertices."""
    rng = np.random.default_rng(seed)
    t = np.linspace(0, 2 * math.pi, n, endpoint=False)
    r = np.ones(n)
    for octave, amp in ((3, 0.18), (7, 0.08), (19, 0.035), (53, 0.012), (151, 0.004)):
        r += amp * roughness / 0.18 * np.sin(octave * t + rng.uniform(0, 6.28))
    r += rng.normal(0, 0.0008, n)
    xs = cx + rx * r * np.cos(t)
    ys = cy + ry * r * np.sin(t)
    return Polygon(np.column_stack([xs, ys])).buffer(0)


# Level-of-detail bands: z<=7, 8-10, 11-13, 14+ (the original), as the pipeline cuts them.
BAND_TOLERANCE = (0.01, 0.001, 0.0001, None)


def band_for_zoom(z: int) -> int:
    return 0 if z <= 7 else 1 if z <= 10 else 2 if z <= 13 else 3


def banded(geom, band):
    tol = BAND_TOLERANCE[band]
    return geom if tol is None else geom.simplify(tol, preserve_topology=True)


def npoints(geom) -> int:
    if geom.geom_type == "Polygon":
        return len(geom.exterior.coords) + sum(len(r.coords) for r in geom.interiors)
    return sum(npoints(g) for g in geom.geoms)


MONSTER = wobbly_ring(-103.62, 31.86, 0.55, 0.42, 60000, seed=7)
MONSTER_BANDS = [banded(MONSTER, b) for b in range(4)]


def build_features():
    other_land = [
        wobbly_ring(-104.45, 32.35, 0.22, 0.17, 400, seed=11),
        wobbly_ring(-103.15, 32.55, 0.18, 0.14, 300, seed=12),
    ]
    watersheds = [
        wobbly_ring(-103.9, 31.55, 0.5, 0.35, 900, seed=21),
        wobbly_ring(-103.2, 32.2, 0.4, 0.4, 700, seed=22),
        wobbly_ring(-104.4, 31.2, 0.35, 0.3, 500, seed=23),
    ]
    pipelines = []
    for i in range(6):
        x0, y0 = -104.8 + i * 0.3, 30.7 + i * 0.12
        pts = [(x0 + k * 0.18, y0 + math.sin(k * 0.7 + i) * 0.08 + k * 0.05) for k in range(11)]
        pipelines.append(LineString(pts))
    # One line crosses the hero AOI, as the real gas pipeline does.
    hx, hy = HERO_C
    pipelines.append(LineString([(hx - 0.2, hy - 0.06), (hx - 0.05, hy - 0.01), (hx + 0.06, hy + 0.01), (hx + 0.3, hy - 0.05)]))
    # Wells: clustered pads near the hero AOI and the landing pad, plus a scatter over the basin.
    wells = []
    for cx, cy, n, s in ((hx, hy, 70, 0.012), (hx + 0.1, hy - 0.13, 60, 0.015), (hx - 0.1, hy - 0.3, 40, 0.05)):
        for p in RNG.normal([cx, cy], s, size=(n, 2)):
            wells.append(Point(*p))
    for p in RNG.uniform([BASIN[0], BASIN[1]], [BASIN[2], BASIN[3]], size=(260, 2)):
        wells.append(Point(*p))
    # Roads: a few through the hero AOI and across the basin, with the Overture classes the real tiles carry.
    roads = [
        (LineString([(hx - 0.35, hy - 0.04), (hx - 0.1, hy + 0.02), (hx + 0.12, hy - 0.01), (hx + 0.4, hy + 0.05)]), "secondary"),
        (LineString([(hx - 0.02, hy - 0.3), (hx + 0.01, hy - 0.1), (hx - 0.01, hy + 0.12), (hx + 0.03, hy + 0.3)]), "tertiary"),
        (LineString([(-104.7, 31.3), (-104.2, 31.6), (-103.7, 31.8), (-103.2, 32.1), (-102.9, 32.3)]), "primary"),
        (LineString([(hx + 0.02, hy + 0.01), (hx + 0.05, hy - 0.05), (hx + 0.09, hy - 0.06)]), "track"),
    ]
    return other_land, watersheds, pipelines, wells, roads


OTHER_LAND, WATERSHEDS, PIPELINES, WELLS, ROADS = build_features()
OPERATORS = ["Permian Ridge", "Delaware Basin Energy", "Red Bluff Oil", "Pecos Valley Resources", "Mesa Verde Petroleum"]


def _real_tile_fields():
    """The tile properties of each vector layer, read from the tile builder (`lakeflow/tiles/_vector.py`), so the fixture carries the real
    tiles' fields and no others. Federal land also carries `hero` (1 for the hero polygon)."""
    import re

    src = (Path(__file__).resolve().parents[4] / "examples/notebooks/strata/lakeflow/tiles/_vector.py").read_text()
    block = src[src.index("LAYERS = ("): src.index("BY_NAME")]
    out = {}
    for m in re.finditer(r'Layer\("(\w+)",[^\n]*?\((\(.*?\),?)\)\)', block):
        out[m.group(1)] = re.findall(r'\("(\w+)",\s*"\w+"\)', m.group(2))
    surface = "public_land" if "public_land" in out else "federal_land"
    out[surface].append("hero")
    assert set(out) == {"watersheds", surface, "pipelines", "roads", "wells_density", "wells"}, out
    return out


TILE_FIELDS = _real_tile_fields()
# The first zoom the tile builder draws a well as a dot (`WELL_DOT_ZOOM` of lakeflow/tiles/_vector.py).
WELL_DOT_ZOOM = int(re.search(r"^WELL_DOT_ZOOM = (\d+)", (Path(__file__).resolve().parents[4] / "examples/notebooks/strata/lakeflow/tiles/_vector.py").read_text(), re.M).group(1))
# The surface layer as the tile builder names it: `public_land` once the trust land is built in, `federal_land` before.
LAND = "public_land" if "public_land" in TILE_FIELDS else "federal_land"


def _props(layer: str, **values):
    """The values of a feature, keeping only the fields the real tile of this layer has (a field with no value is left out, as in a tile)."""
    return {k: v for k, v in values.items() if k in TILE_FIELDS[layer] and v is not None}


def layers_for_zoom(z: int):
    band = band_for_zoom(z)
    land = [{"geom": MONSTER_BANDS[band], "props": _props(LAND, name="BLM surface (hero)", hero=1, mang_name="Bureau of Land Management", owner_class="BLM", owner_name="Bureau of Land Management", acres=31250.5)}]
    land += [
        {"geom": banded(g, band), "props": _props(LAND, name=f"Federal parcel {i + 1}", hero=0, mang_name=("Bureau of Land Management", "Forest Service")[i % 2], owner_class=("BLM", "Other federal")[i % 2], owner_name=("Bureau of Land Management", "Forest Service")[i % 2], acres=1800.0 + 410.5 * i)}
        for i, g in enumerate(OTHER_LAND)
    ]
    return {
        LAND: land,
        "watersheds": [{"geom": banded(g, band), "props": _props("watersheds", name=f"HUC {i + 1}", huc=f"13070001{i + 1:04d}", huc_level=12)} for i, g in enumerate(WATERSHEDS)],
        "pipelines": [{"geom": g, "props": _props("pipelines", operator=OPERATORS[i % len(OPERATORS)], pipeline_type=("gas_transmission", "gas_gathering")[i % 2])} for i, g in enumerate(PIPELINES)],
        "roads": [{"geom": g, "props": _props("roads", road_class=c)} for g, c in ROADS],
        # The tile builder's `wells` layer starts at WELL_DOT_ZOOM; below it the wells are `wells_density` hexagons (the real ones, `real_wells_density`).
        "wells": [] if z < WELL_DOT_ZOOM else [
            {
                "geom": g,
                "props": _props(
                    "wells",
                    well_id=f"W{i:04d}" if z >= 12 else None,  # the real tile carries the id from z12 up
                    operator=OPERATORS[i % len(OPERATORS)] if i % 7 else None,
                    status=("Active", "Permitted", "Plugged")[i % 3],
                    spud_year=2012 + i % 12 if i % 3 == 0 else None,
                    state=("NM", "TX")[i % 2],
                ),
            }
            for i, g in enumerate(WELLS)
        ],
    }


# ---------- vector pyramid ----------


def mvt_tile(z, x, y, layers_merc):
    bounds = mercantile.xy_bounds(x, y, z)
    pad = (bounds.right - bounds.left) * 64 / EXTENT
    clip = box(bounds.left - pad, bounds.bottom - pad, bounds.right + pad, bounds.top + pad)
    out = []
    for name, feats in layers_merc.items():
        items = []
        for f in feats:
            g = f["geom"]
            if not g.intersects(clip):
                continue
            g = g.intersection(clip)
            if g.is_empty:
                continue
            items.append({"geometry": g, "properties": f["props"]})
        if items:
            out.append({"name": name, "features": items})
    if not out:
        return None
    return mapbox_vector_tile.encode(
        out,
        quantize_bounds=(bounds.left, bounds.bottom, bounds.right, bounds.top),
        default_options={"extents": EXTENT, "y_coord_down": False},
    )


def write_archive(path: Path, tiles: dict, tile_type, compression, minzoom, maxzoom, bbox, metadata):
    # Every archive here but the basin's own is a window of a bigger one: its header box is where it has tiles, and the metadata says so (`strata_window`).
    metadata = dict(metadata) if path.name == "vector_basin.pmtiles" else {**metadata, "strata_window": "1"}
    with path.open("wb") as f:
        w = Writer(f)
        for tid in sorted(tiles):
            w.write_tile(tid, tiles[tid])
        lon0, lat0, lon1, lat1 = bbox
        header = {
            "version": 3,
            "tile_type": tile_type,
            "tile_compression": compression,
            "min_lon_e7": int(lon0 * 1e7),
            "min_lat_e7": int(lat0 * 1e7),
            "max_lon_e7": int(lon1 * 1e7),
            "max_lat_e7": int(lat1 * 1e7),
            "center_zoom": minzoom,
            "center_lon_e7": int((lon0 + lon1) / 2 * 1e7),
            "center_lat_e7": int((lat0 + lat1) / 2 * 1e7),
        }
        w.finalize(header, {**metadata, "minzoom": str(minzoom), "maxzoom": str(maxzoom)})
    size = path.stat().st_size
    # The basin's own archive carries the real surface land (eight classes of owner, about 6,000 parcels in every tile of the Permian): 3 MB.
    budget = 3_000_000 if path.name == "vector_basin.pmtiles" else 2_000_000
    assert size < budget, f"{path.name} is {size} bytes, over the {budget // 1_000_000} MB budget"
    return size


def real_federal_land():
    """`{(z, x, y): features}` of the real `federal_land` layer (fixtures/federal_land.pmtiles, cut from the basin tiles the pipeline built by
    scripts/extract_federal_land.py), in tile units; empty when the file is absent, and the synthetic parcels stay."""
    path = OUT / "federal_land.pmtiles"
    if not path.exists():
        return {}
    from pmtiles.reader import MmapSource, all_tiles

    out = {}
    with path.open("rb") as f:
        for (z, x, y), data in all_tiles(MmapSource(f)):
            decoded = mapbox_vector_tile.decode(gzip.decompress(data))
            name = next(n for n in ("public_land", "federal_land") if n in decoded)
            out[(z, x, y)] = (name, decoded[name]["features"])
    return out


def real_wells():
    """`{(z, x, y): features}` of the real `wells` layer round the strongest methane plume (fixtures/wells_plume.pmtiles, cut from the basin tiles by
    scripts/extract_layer_window.py), in tile units; empty when the file is absent. Where it has a tile, the real wells replace the synthetic ones."""
    path = OUT / "wells_plume.pmtiles"
    if not path.exists():
        return {}
    from pmtiles.reader import MmapSource, all_tiles

    out = {}
    with path.open("rb") as f:
        for (z, x, y), data in all_tiles(MmapSource(f)):
            out[(z, x, y)] = mapbox_vector_tile.decode(gzip.decompress(data))["wells"]["features"]
    return out


def real_wells_density():
    """`{(z, x, y): features}` of the `wells_density` layer: the hexagons of the real wells (fixtures/wells_density.pmtiles, cut by
    scripts/extract_wells_density.py from the real `wells` layer with the tile builder's own resolutions); empty when the file is absent."""
    path = OUT / "wells_density.pmtiles"
    if not path.exists():
        return {}
    from pmtiles.reader import MmapSource, all_tiles

    out = {}
    with path.open("rb") as f:
        for (z, x, y), data in all_tiles(MmapSource(f)):
            out[(z, x, y)] = mapbox_vector_tile.decode(gzip.decompress(data))["wells_density"]["features"]
    return out


def with_real_wells(z, x, y, data, wells, density=None):
    """The tile's bytes with its wells the pipeline's own (the dots and the hexagons), the other layers kept."""
    density = density or {}
    if (z, x, y) not in wells and (z, x, y) not in density:
        return data
    layers = mapbox_vector_tile.decode(data) if data else {}
    for name, real in (("wells", wells), ("wells_density", density)):
        if (z, x, y) in real:
            layers.pop(name, None)
    out = [{"name": n, "features": v["features"]} for n, v in layers.items()]
    out += [{"name": n, "features": real[(z, x, y)]} for n, real in (("wells", wells), ("wells_density", density)) if (z, x, y) in real]
    return mapbox_vector_tile.encode(out, default_options={"extents": EXTENT})


def with_real_land(z, x, y, data, real):
    """The tile's bytes with its federal land the pipeline's own: the synthetic parcels are taken out and the real features put in, the other layers kept."""
    layers = mapbox_vector_tile.decode(data) if data else {}
    layers.pop("federal_land", None)
    layers.pop("public_land", None)
    out = [{"name": n, "features": v["features"]} for n, v in layers.items()]
    if (z, x, y) in real:
        name, features = real[(z, x, y)]
        out.append({"name": name, "features": features})
    return mapbox_vector_tile.encode(out, default_options={"extents": EXTENT}) if out else None


def build_vector():
    tiles = {}
    per_zoom = {}
    real = real_federal_land()
    wells = real_wells()
    density = real_wells_density()
    land_layer = next(iter(real.values()))[0] if real else LAND
    for z in VECTOR_ZOOMS:
        layers = layers_for_zoom(z)
        merc = {n: [{"geom": to_merc(f["geom"]), "props": f["props"]} for f in fs] for n, fs in layers.items()}
        count = 0
        coords = {(t.z, t.x, t.y) for t in mercantile.tiles(BASIN[0], BASIN[1], BASIN[2], BASIN[3], [z])}
        coords |= {k for k in real if k[0] == z}
        coords |= {k for k in wells if k[0] == z}
        coords |= {k for k in density if k[0] == z}
        for (tz, tx, ty) in sorted(coords):
            data = mvt_tile(tz, tx, ty, merc)
            if real:
                data = with_real_land(tz, tx, ty, data, real)
            if wells or density:
                data = with_real_wells(tz, tx, ty, data, wells, density)
            if data is None:
                continue
            tiles[zxy_to_tileid(tz, tx, ty)] = gzip.compress(data, 9)
            count += 1
        per_zoom[z] = count
        print(f"  vector z{z}: {count} tiles")
    meta = {
        "name": "vector_basin",
        "format": "pbf",
        # The surface layer is named as the real cut names it (`public_land` once the pipeline has built the trust land in, `federal_land` before).
        "vector_layers": [{"id": n, "fields": {}} for n in ("watersheds", land_layer, "pipelines", "roads", "wells_density", "wells")],
    }
    (OUT / "vector_fields.json").write_text(json.dumps(TILE_FIELDS, indent=1) + "\n")
    size = write_archive(OUT / "vector_basin.pmtiles", tiles, TileType.MVT, Compression.GZIP, min(VECTOR_ZOOMS), max(VECTOR_ZOOMS), BASIN, meta)
    print(f"vector_basin.pmtiles {size} bytes, {len(tiles)} tiles")
    return per_zoom


# ---------- raster pyramids ----------


def escarpment_ramp(lon, lat):
    """0 on the basin floor, up to 1 along the foot of the mountains in the north-east corner of the escarpment lease.
    About a quarter of the lease sits on the ramp, which is the share the data lane measures over a 10% grade."""
    u = (lon - ESC_BOX[0]) / (ESC_BOX[2] - ESC_BOX[0])
    v = (lat - ESC_BOX[1]) / (ESC_BOX[3] - ESC_BOX[1])
    ramp = np.clip((u + v - 1.25) * 2.5, 0, 1)
    return np.where((u > -1.0) & (u < 2.0) & (v > -1.0) & (v < 2.0), ramp, 0.0)


def dem(lon, lat, fine=True):
    """A smooth synthetic terrain, in metres. `fine=False` leaves out the small-scale texture."""
    h = 900 + 80 * np.sin(lon * 55 + 1.3) * np.cos(lat * 47) + 35 * np.sin(lon * 190 + lat * 160) + 260 * escarpment_ramp(lon, lat)
    if fine:
        h = h + 12 * np.sin(lon * 620 - lat * 480) + 4 * np.sin(lon * 2100 + lat * 1700)
    return h


def tile_grid(t, size=256):
    b = mercantile.bounds(t)
    lons = np.linspace(b.west, b.east, size)
    lats = np.linspace(b.north, b.south, size)
    return np.meshgrid(lons, lats)


def hillshade_array(t, fine=True):
    lon, lat = tile_grid(t)
    h = dem(lon, lat, fine)
    res = 156543.03 * math.cos(math.radians(lat.mean())) / (2 ** t.z) * (256 / 256)
    gy, gx = np.gradient(h, res)
    slope = np.arctan(np.hypot(gx, gy))
    aspect = np.arctan2(-gx, gy)
    az, alt = math.radians(315), math.radians(45)
    shade = np.sin(alt) * np.cos(slope) + np.cos(alt) * np.sin(slope) * np.cos(az - aspect)
    return np.clip(shade, 0, 1), slope


def png_bytes(arr, mode):
    buf = io.BytesIO()
    Image.fromarray(arr, mode).save(buf, "PNG", optimize=True)
    return buf.getvalue()


def webp_bytes(arr, mode, quality):
    buf = io.BytesIO()
    Image.fromarray(arr, mode).save(buf, "WEBP", quality=quality, method=6)
    return buf.getvalue()


def hillshade_webp(t):
    """The hillshade, grey, as lossy WebP (the data lane writes it so)."""
    shade, _ = hillshade_array(t)
    grey = (np.clip(shade, 0, 1) * 255).astype(np.uint8)
    return webp_bytes(np.stack([grey] * 3, axis=-1), "RGB", 55)


SLOPE_THRESHOLD_PCT = 10.0
CORAL = (255, 138, 115)


def slope_pct(lon, lat):
    """A smooth synthetic slope field as a percent grade (rise over run x 100): the basin floor is nearly flat (the hero
    AOI), and the foot of the mountains climbs to about 22% (the escarpment AOI)."""
    v = 1.6 + 0.9 * np.sin(lon * 420 - lat * 260) + 20 * escarpment_ramp(lon, lat)
    return np.clip(v, 0, None)


def slope_png(t):
    """The slope tile: coral where the grade is over 10%, clear below, stronger as it steepens."""
    lon, lat = tile_grid(t)
    pct = slope_pct(lon, lat)
    alpha = np.where(pct >= SLOPE_THRESHOLD_PCT, np.clip(110 + (pct - SLOPE_THRESHOLD_PCT) * 14, 0, 235), 0)
    alpha = (np.round(alpha / 32) * 32).clip(0, 255).astype(np.uint8)
    rgba = np.zeros(pct.shape + (4,), dtype=np.uint8)
    rgba[..., 0], rgba[..., 1], rgba[..., 2], rgba[..., 3] = CORAL[0], CORAL[1], CORAL[2], alpha
    return png_bytes(rgba, "RGBA")


# The change polygons: a box for each row of the real change_polygons table (its id, acres, pad flag and well flag), placed around the
# hero lease. The geometry is synthetic (the real polygons come from the pipeline's pixels); the tile fields are the real tile's.
CHANGE_LAYER = "change"
CHANGE_ZOOMS = range(10, 17)
CHANGE_FIELDS = {"id": "String", "acres": "Number", "is_pad": "Boolean", "has_well_100m": "Boolean"}


def change_features():
    rows = json.loads((OUT / "queries" / "change_polygons.json").read_text())
    rng = np.random.default_rng(20261212)
    margin = 0.05
    feats = []
    for r in sorted(rows, key=lambda r: r["id"]):
        side = math.sqrt(float(r["acres"]) * 4046.86)
        cx = rng.uniform(HERO_BOX[0] - margin, HERO_BOX[2] + margin)
        cy = rng.uniform(HERO_BOX[1] - margin, HERO_BOX[3] + margin)
        dlat = side / 110574 / 2
        dlon = side / (111320 * math.cos(math.radians(cy))) / 2
        feats.append({"geom": box(cx - dlon, cy - dlat, cx + dlon, cy + dlat), "props": {"id": r["id"], "acres": round(float(r["acres"]), 3), "is_pad": bool(r["is_pad"]), "has_well_100m": bool(r["has_well_100m"])}})
    return feats


CHANGE = change_features()


def _check_change_fields():
    """The change tile's properties are the change task's (`lakeflow/tiles/_change.py` CHANGE_ATTRS): the fixture carries those and no others."""
    import re

    src = (Path(__file__).resolve().parents[4] / "examples/notebooks/strata/lakeflow/tiles/_change.py").read_text()
    block = src[src.index("CHANGE_ATTRS = ("):]
    block = block[: block.index("\n\n")]
    real = dict(re.findall(r'\("(\w+)",\s*"\w+",\s*"(\w+)"\)', block))
    assert real == CHANGE_FIELDS, (real, CHANGE_FIELDS)


_check_change_fields()


def naip_webp(t, flight=2024):
    lon, lat = tile_grid(t)
    h = dem(lon, lat)
    shade, _ = hillshade_array(t)
    veg = 0.5 + 0.5 * np.sin(lon * 700 + lat * 330) * np.sin(lon * 430 - lat * 610)
    r = 0.55 + 0.20 * veg - 0.10 * (h - 900) / 100
    g = 0.50 + 0.12 * veg
    b = 0.38 - 0.08 * veg
    rgb = np.stack([r, g, b], axis=-1) * (0.65 + 0.45 * shade[..., None])
    # Well pads and lease roads near the hero AOI read as pale rectangles and lines.
    hx, hy = HERO_C
    for cx, cy in ((hx, hy), (hx - 0.01, hy - 0.008), (hx + 0.012, hy + 0.008), (hx + 0.1, hy - 0.13), (hx + 0.09, hy - 0.122)):
        mask = (abs(lon - cx) < 0.0006) & (abs(lat - cy) < 0.0005)
        rgb[mask] = [0.78, 0.74, 0.68]
    road = abs(lat - (hy + 0.4 * (lon - hx))) < 0.00012
    rgb[road] = [0.82, 0.8, 0.76]
    if flight >= 2024:
        # The new pads are bare pale ground in the newer flight, and not there in the older one.
        west, south, east, north = lon.min(), lat.min(), lon.max(), lat.max()
        for f in CHANGE:
            if not f["props"]["is_pad"]:
                continue
            x0, y0, x1, y1 = f["geom"].bounds
            if x1 < west or x0 > east or y1 < south or y0 > north:
                continue
            rgb[(lon >= x0) & (lon <= x1) & (lat >= y0) & (lat <= y1)] = [0.80, 0.76, 0.69]
    return webp_bytes((np.clip(rgb, 0, 1) * 255).astype(np.uint8), "RGB", 40)


def terrain_png(t):
    """Terrain-RGB (mapbox encoding) of the synthetic DEM: height = -10000 + (R*65536 + G*256 + B) * 0.1."""
    lon, lat = tile_grid(t)
    h = np.round(dem(lon, lat, fine=False) * 2) / 2  # smooth, to the half metre: the fixture is small
    v = np.round((h + 10000.0) * 10.0).astype(np.int64)
    rgb = np.stack([(v >> 16) & 255, (v >> 8) & 255, v & 255], axis=-1).astype(np.uint8)
    return png_bytes(rgb, "RGB")


def build_terrain():
    """terrain.pmtiles: terrain-RGB tiles z8-11 over the escarpment window (the real archive is z8-14, 30 MB). The map draws z11 tiles closer in, as a coarser ground."""
    box = ESCARPMENT_WIDE
    tiles = {}
    for z in range(8, 12):
        for t in mercantile.tiles(*box, [z]):
            tiles[zxy_to_tileid(t.z, t.x, t.y)] = terrain_png(t)
    meta = {"name": "terrain", "format": "png", "encoding": "mapbox"}
    size = write_archive(OUT / "terrain.pmtiles", tiles, TileType.PNG, Compression.NONE, 8, 11, box, meta)
    print(f"terrain.pmtiles {size} bytes, {len(tiles)} tiles")


def build_change():
    """change.pmtiles: the change polygons as one MVT layer, gzip, z10-16 (as the pipeline's tiles_mvt writes them)."""
    merc = {CHANGE_LAYER: [{"geom": to_merc(f["geom"]), "props": f["props"]} for f in CHANGE]}
    # The window is the hero lease and 0.1 degrees round it (the frames of the Lease A step at any stage size); a tile where no polygon is has no tile.
    west, south, east, north = HERO_BOX[0] - 0.1, HERO_BOX[1] - 0.1, HERO_BOX[2] + 0.1, HERO_BOX[3] + 0.1
    tiles = {}
    for z in CHANGE_ZOOMS:
        for t in mercantile.tiles(west, south, east, north, [z]):
            data = mvt_tile(t.z, t.x, t.y, merc)
            if data is not None:
                tiles[zxy_to_tileid(t.z, t.x, t.y)] = gzip.compress(data, 9)
    meta = {"name": "change", "format": "pbf", "vector_layers": [{"id": CHANGE_LAYER, "fields": CHANGE_FIELDS}]}
    size = write_archive(OUT / "change.pmtiles", tiles, TileType.MVT, Compression.GZIP, min(CHANGE_ZOOMS), max(CHANGE_ZOOMS), (west, south, east, north), meta)
    print(f"change.pmtiles {size} bytes, {len(tiles)} tiles")


# The viewshed: the pad of queries/viewshed_summary.json, a 10 m structure on it, a 1.6 m target, 10 km. Line of sight over the synthetic DEM, on a grid of
# 0.0005 degrees (about 50 m), looked up for each pixel of a tile. The colour is the real tiles' (blue-violet, 150 of 255).
VIEWSHED_RGB, VIEWSHED_ALPHA = (94, 129, 255), 150
VIEWSHED_ZOOMS = range(8, 13)


def viewshed_grid():
    row = json.loads((OUT / "queries" / "viewshed_summary.json").read_text())[0]
    plon, plat = float(row["pad_lon"]), float(row["pad_lat"])
    obs_h, tgt_h, radius_m = float(row["observer_height_m"]), float(row["target_height_m"]), float(row["radius_km"]) * 1000
    step = 0.0005
    dlat = radius_m / 110574
    dlon = radius_m / (111320 * math.cos(math.radians(plat)))
    lons = np.arange(plon - dlon, plon + dlon + step, step)
    lats = np.arange(plat - dlat, plat + dlat + step, step)
    lon, lat = np.meshgrid(lons, lats)
    ground = dem(lon, lat, fine=False)
    eye = float(dem(np.array(plon), np.array(plat), fine=False)) + obs_h
    dist = np.hypot((lon - plon) * 111320 * math.cos(math.radians(plat)), (lat - plat) * 110574)
    target = ground + tgt_h
    visible = dist <= radius_m
    n = 48
    for k in range(1, n):
        f = k / n
        h = dem(plon + (lon - plon) * f, plat + (lat - plat) * f, fine=False)
        line = eye + (target - eye) * f
        visible &= h <= line
    return (plon - dlon, plat - dlat, step), visible, (plon - dlon, plat - dlat, plon + dlon, plat + dlat)


def viewshed_png(t, grid):
    (west, south, step), visible, _ = grid
    lon, lat = tile_grid(t)
    i = np.clip(np.round((lon - west) / step).astype(int), 0, visible.shape[1] - 1)
    j = np.clip(np.round((lat - south) / step).astype(int), 0, visible.shape[0] - 1)
    inside = (lon >= west) & (lon <= west + step * (visible.shape[1] - 1)) & (lat >= south) & (lat <= south + step * (visible.shape[0] - 1))
    on = visible[j, i] & inside
    rgba = np.zeros(on.shape + (4,), dtype=np.uint8)
    rgba[..., 0], rgba[..., 1], rgba[..., 2] = VIEWSHED_RGB
    rgba[..., 3] = np.where(on, VIEWSHED_ALPHA, 0)
    return png_bytes(rgba, "RGBA")


def build_viewshed():
    grid = viewshed_grid()
    bbox = grid[2]
    tiles = {}
    for z in VIEWSHED_ZOOMS:
        for t in mercantile.tiles(*bbox, [z]):
            tiles[zxy_to_tileid(t.z, t.x, t.y)] = viewshed_png(t, grid)
    size = write_archive(OUT / "viewshed.pmtiles", tiles, TileType.PNG, Compression.NONE, min(VIEWSHED_ZOOMS), max(VIEWSHED_ZOOMS), ESCARPMENT_WIDE, {"name": "viewshed", "format": "png"})
    print(f"viewshed.pmtiles {size} bytes, {len(tiles)} tiles, {int(grid[1].sum())} of {grid[1].size} cells visible")


# The contours: lines and bands of the synthetic DEM, with the real tiles' layers and fields (the names are `MVT_LAYERS` of lakeflow/tiles/_terrain.py).
CONTOUR_ZOOMS = range(8, 13)
CONTOUR_LAYERS = (
    # name, kind, step in metres, zooms
    ("contour_50m", "line", 50, range(8, 13)),
    ("contour_10m", "line", 10, range(12, 13)),
    ("isoband_200m", "polygon", 200, range(8, 13)),
    ("isoband_50m", "polygon", 50, range(12, 13)),
)
CONTOUR_FIELDS = {"line": {"elev": "Number", "interval": "Number", "major": "Number"}, "polygon": {"lower": "Number", "upper": "Number", "band": "Number"}}


def contour_features():
    import contourpy
    from shapely.geometry import MultiLineString

    pad = 0.05
    west, south, east, north = ESCARPMENT_BBOX[0] - pad, ESCARPMENT_BBOX[1] - pad, ESCARPMENT_BBOX[2] + pad, ESCARPMENT_BBOX[3] + pad
    step = 0.0004
    lons, lats = np.arange(west, east, step), np.arange(south, north, step)
    lon, lat = np.meshgrid(lons, lats)
    z = dem(lon, lat, fine=False)
    gen = contourpy.contour_generator(lons, lats, z, line_type=contourpy.LineType.Separate, fill_type=contourpy.FillType.OuterOffset)
    lo, hi = float(z.min()), float(z.max())
    out = {}
    for name, kind, interval, _ in CONTOUR_LAYERS:
        feats = []
        if kind == "line":
            first = math.ceil(lo / interval) * interval
            for elev in np.arange(first, hi, interval):
                lines = [ln for ln in gen.lines(float(elev)) if len(ln) > 1]
                if lines:
                    major = 1 if (elev % 250 == 0 if interval == 50 else elev % 50 == 0) else 0
                    feats.append({"geom": MultiLineString(lines), "props": {"elev": int(elev), "interval": interval, "major": major}})
        else:
            first = math.floor(lo / interval) * interval
            for k, lower in enumerate(np.arange(first, hi, interval)):
                pts, offs = gen.filled(float(lower), float(lower + interval))
                polys = []
                for p, o in zip(pts, offs):
                    rings = [p[o[i] : o[i + 1]] for i in range(len(o) - 1)]
                    if rings and len(rings[0]) >= 4:
                        polys.append(Polygon(rings[0], [r for r in rings[1:] if len(r) >= 4]))
                polys = [p.buffer(0) for p in polys if p.is_valid or p.buffer(0).area > 0]
                if polys:
                    from shapely.ops import unary_union

                    feats.append({"geom": unary_union(polys), "props": {"lower": int(lower), "upper": int(lower + interval), "band": k}})
        out[name] = feats
    return out, (west, south, east, north)


def build_contours():
    feats, bbox = contour_features()
    merc = {n: [{"geom": to_merc(f["geom"].simplify(0.0002)), "props": f["props"]} for f in fs] for n, fs in feats.items()}
    tiles = {}
    for z in CONTOUR_ZOOMS:
        layers = {n: merc[n] for n, _, _, zooms in CONTOUR_LAYERS if z in zooms}
        for t in mercantile.tiles(*bbox, [z]):
            data = mvt_tile(t.z, t.x, t.y, layers)
            if data is not None:
                tiles[zxy_to_tileid(t.z, t.x, t.y)] = gzip.compress(data, 9)
    meta = {"name": "contours", "format": "pbf", "vector_layers": [{"id": n, "fields": CONTOUR_FIELDS[k], "minzoom": min(zs), "maxzoom": max(zs)} for n, k, _, zs in CONTOUR_LAYERS]}
    size = write_archive(OUT / "contours.pmtiles", tiles, TileType.MVT, Compression.GZIP, min(CONTOUR_ZOOMS), max(CONTOUR_ZOOMS), bbox, meta)
    print(f"contours.pmtiles {size} bytes, {len(tiles)} tiles, " + ", ".join(f"{n}: {len(fs)}" for n, fs in feats.items()))


def build_products(keep_existing=False):
    """A tiny GeoTIFF for each product row (the stand-in a fixture run streams for the download): the lease's box, a smooth surface of the synthetic DEM.
    With `keep_existing` a file that is there (a real product copied by fixtures_from_tiles.py, or an earlier stand-in) is kept."""
    import rasterio
    from rasterio.transform import from_bounds

    rows = json.loads((OUT / "queries" / "aoi_products.json").read_text())
    folder = OUT / "products"
    folder.mkdir(exist_ok=True)
    kept = 0
    for r in rows:
        if keep_existing and (folder / f"{r['aoi_name']}_{r['kind']}.tif").exists():
            kept += 1
            continue
        west, south, east, north = HERO_BOX if r["aoi_name"] == "hero" else ESC_BOX
        lons = np.linspace(west, east, 64)
        lats = np.linspace(north, south, 64)
        lon, lat = np.meshgrid(lons, lats)
        z = dem(lon, lat, fine=False).astype("float32")
        with rasterio.open(folder / f"{r['aoi_name']}_{r['kind']}.tif", "w", driver="GTiff", width=64, height=64, count=1, dtype="float32", crs="EPSG:4326", transform=from_bounds(west, south, east, north, 64, 64), compress="deflate") as d:
            d.write(z, 1)
    print(f"products: {len(rows) - kept} stand-in tifs written, {kept} kept")


def build_raster(name, zooms, tile_type, render, bboxes=RASTER_BBOXES):
    tiles = {}
    for z in zooms:
        for bbox in bboxes:
            for t in mercantile.tiles(*bbox, [z]):
                tiles[zxy_to_tileid(t.z, t.x, t.y)] = render(t)
    meta = {"name": name, "format": "webp" if tile_type == TileType.WEBP else "png"}
    union = (min(b[0] for b in bboxes), min(b[1] for b in bboxes), max(b[2] for b in bboxes), max(b[3] for b in bboxes))
    size = write_archive(OUT / f"{name}.pmtiles", tiles, tile_type, Compression.NONE, min(zooms), max(zooms), union, meta)
    print(f"{name}.pmtiles {size} bytes, {len(tiles)} tiles")


# ---------- the tile-id check and the recorded query results ----------


def write_tile_ids():
    sys.path.insert(0, str(ROOT.parents[2] / "python" / "geobrix" / "src"))
    from databricks.labs.gbx.tiles import _hilbert as H

    rows = []
    for z, x, y in ((0, 0, 0), (1, 0, 0), (1, 1, 0), (1, 1, 1), (1, 0, 1), (2, 1, 1), (3, 5, 2), (10, 210, 410), (12, 840, 1650), (15, 6700, 13300), (20, 524288, 524288), (31, 2147483647, 1)):
        ours = int(H.tile_id(z, x, y))
        theirs = zxy_to_tileid(z, x, y)
        assert ours == theirs, (z, x, y, ours, theirs)
        rows.append({"z": z, "x": x, "y": y, "id": str(ours)})
    (OUT / "tile_ids.json").write_text(json.dumps(rows, indent=1) + "\n")


# The three raster metrics of each preset AOI come from the screening report fixtures (fixtures/engines, written by
# fixtures_from_dev.py from the dev workspace), so the card and the report agree. The imagery here is a stand-in; these numbers are not.
def _raster_metrics(name):
    f = OUT / "engines" / ("screen_aoi.json" if name == "hero" else "screen_aoi_escarpment.json")
    by = {r["metric"]: r["value"] for r in json.loads(f.read_text())}
    return by["slope_gt_10pct_acres"], by["disturbed_acres"], by["mean_slope_pct"]


def aoi_stats_rows(name, slope_acres, disturbed_acres, mean_slope):
    return [
        {"aoi_name": name, "metric": "slope_gt_10pct_acres", "value": slope_acres, "unit": "acre"},
        {"aoi_name": name, "metric": "disturbed_acres", "value": disturbed_acres, "unit": "acre"},
        {"aoi_name": name, "metric": "mean_slope_pct", "value": mean_slope, "unit": "pct"},
    ]


def aoi_stats_preset():
    """The rows of aoi_raster_stats_preset (the three metrics the app shows) for both preset AOIs."""
    return [row for name in ("hero", "escarpment") for row in aoi_stats_rows(name, *_raster_metrics(name))]


def write_queries(per_zoom):
    q = OUT / "queries"
    q.mkdir(exist_ok=True)

    def dump(name, rows):
        (q / f"{name}.json").write_text(json.dumps(rows, indent=1) + "\n")

    # The recorded numbers of the hero polygon (blm_surface_nm) as the pipeline measured it. The polygon drawn in the
    # fixture tiles is a smaller stand-in; the card and the registry quote the real source.
    hero_vertices, hero_parts = 229_791, 4_338
    layers = [
        ("watersheds", "FileGDB", "EPSG:4269", 4269, 4125, 1820, 3900, 9210, 14),
        ("federal_land", "FileGDB", "ESRI:102039", 102039, 4893, 2100, 9800, hero_vertices, hero_parts),
        ("wells_nm", "Shapefile", "EPSG:4269", 4269, 41200, 1, 1, 1, 1),
        ("wells_tx", "GeoJSON", "EPSG:4326", 4326, 63800, 1, 1, 1, 1),
        ("pipelines", "GeoJSON", "EPSG:3857", 3857, 9340, 38, 210, 1900, 4),
    ]
    registry = []
    for i, (layer, fmt, crs, srid, rows, p50, p95, vmax, parts) in enumerate(layers):
        registry.append({
            "asset_id": f"strata.{layer}", "layer": layer, "format": fmt, "source_crs": crs, "source_srid": srid,
            "rows": rows, "vertices_p50": p50, "vertices_p95": p95, "vertices_max": vmax, "parts_max": parts,
            "invalid_rows": 12 if layer == "federal_land" else 0,
            "fixes": "st_makevalid" if layer == "federal_land" else "",
            "bbox_wkt": "POLYGON((-104.9 30.6,-102.8 30.6,-102.8 32.9,-104.9 32.9,-104.9 30.6))",
            "version": 1, "source_path": f"/Volumes/<catalog>/strata/raw/{layer}", "refreshed_at": "2026-12-11T09:00:00Z",
        })
    # registry.json and monster.json are the pipeline's own rows, read from the workspace (fixtures_from_dev.py --only registry): they are not written here.


    dump("aoi_stats_preset", aoi_stats_preset())

    # The wells of both leases, one file: aoi_wells.sql returns the ones inside the AOI asked for, and the fake Lakebase counts
    # in the same file. They are the real wells, as aoi_wells returned them on a workspace (fixture_wells.json, written by
    # fixtures_from_dev.py); the screening report counts the same wells.
    wells = json.loads((Path(__file__).parent / "fixture_wells.json").read_text())
    dump("aoi_wells", wells)


def real_cut(name):
    """Whether fixtures/<name>.pmtiles is a window cut from a real archive by fixtures_from_tiles.py (its metadata says so)."""
    from pmtiles.reader import MmapSource, Reader

    path = OUT / f"{name}.pmtiles"
    if not path.exists():
        return False
    with path.open("rb") as f:
        return "strata_fixture" in Reader(MmapSource(f)).metadata()


def main():
    # A raster archive cut from the real tiles (scripts/fixtures_from_tiles.py) is kept; --synthetic makes every one again from the stand-in.
    synthetic = "--synthetic" in sys.argv[1:]

    def keep(name):
        if not synthetic and real_cut(name):
            print(f"{name}.pmtiles: a real window (fixtures_from_tiles.py), kept")
            return True
        return False

    def raster(name, build):
        """A raster archive: the real cut is kept; a synthetic stand-in only with --synthetic (an offline dev run), and with no
        real cut and no --synthetic the archive is left out, so the app hides the layer rather than draw made-up pixels."""
        if keep(name):
            return
        if synthetic:
            build()
            return
        (OUT / f"{name}.pmtiles").unlink(missing_ok=True)
        print(f"{name}.pmtiles: no real cut (scripts/fixtures_from_tiles.py); left out")

    OUT.mkdir(exist_ok=True)
    per_zoom = build_vector()
    raster("hillshade", lambda: build_raster("hillshade", range(8, 15), TileType.WEBP, hillshade_webp))
    raster("slope", lambda: build_raster("slope", range(8, 15), TileType.PNG, slope_png))
    raster("naip", lambda: build_raster("naip", range(12, 15), TileType.WEBP, naip_webp))
    raster("naip_2012", lambda: build_raster("naip_2012", range(12, 15), TileType.WEBP, lambda t: naip_webp(t, 2012), (RASTER_BBOX,)))
    if not keep("change"):
        build_change()
    raster("viewshed", build_viewshed)
    if not keep("contours"):
        build_contours()
    if synthetic:
        build_products()  # stand-ins; a real run copies the products with fixtures_from_tiles.py
    raster("terrain", build_terrain)
    write_tile_ids()
    write_queries(per_zoom)
    print("vertices per band of the hero polygon:", [npoints(g) for g in MONSTER_BANDS])


if __name__ == "__main__":
    main()
