"""Cut the raster fixture archives out of the real tile archives of a workspace, read-only: a sample window around every view that shows them.

    .venv-spatial/bin/python examples/apps/strata/scripts/fixtures_from_tiles.py --profile <cli profile> [--volume /Volumes/<catalog>/<schema>/data]

For each tileset below it reads the real archive (`<volume>/tiles/<name>.pmtiles`, copied with the Databricks CLI) and writes
`fixtures/<name>.pmtiles` with the tiles that meet the window of every step of `content/acts.yaml` that draws the tileset: the step's
planned view and its `zoom_in` at 1920 x 1080 (the `fit` bounds when it has them), three times as wide for a pitched view, and a margin
of one tile.
The window keeps the archive's own zooms from its lowest up to two past the view's; while the cut is over the 2 MB budget its
highest zoom is dropped. The tiles are the archive's own bytes. The metadata says it is a sample window (`strata_window`, which the app
reads, and `strata_fixture`, which tells `make_fixtures.py` it is a real cut), so a fixture run that pans past it shows the app's
sample-window note, not a fault.

It also copies the product downloads, `fixtures/products/<aoi>_<kind>.tif`, from `<products>/<aoi>/<kind>.tif` for each row of
`fixtures/queries/aoi_products.json` whose real file is under `--products-max-mb` (default 2), records each in `products/PROVENANCE.json`,
and leaves a product over it out (no stand-in). `scripts/make_fixtures.py`
does not overwrite a cut archive (see its `--synthetic`).
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import tempfile
from pathlib import Path

import mercantile
import yaml
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import zxy_to_tileid
from pmtiles.writer import Writer

ROOT = Path(__file__).resolve().parents[1]
BUDGET = 2_000_000
VIEWPORT = (1920, 1080)
# The tilesets cut from the real archives, and the layer ids of content/acts.yaml that draw each (client/src/map/layers.ts).
TILESETS = {
    "terrain": ("terrain", "relief"),
    "naip": ("imagery",),
    # The NAIP of the two counties of the scale tier (z8-18, 2.6 GB): the photo under the per-window one, so it is cut around every view that draws the photo.
    "naip_aoi_s": ("imagery",),
    "naip_2012": ("naip2012",),
    "change": ("change",),
    "viewshed": ("viewshed",),
    "contours": ("contours", "isobands"),
    "hillshade": ("hillshade",),
    "slope": ("slope",),
    # The raster lane's tilesets, cut once they are on the Volume (a missing archive is skipped, never made up): the app lists them as building until then.
    # NASA EMIT methane (the emit task of the tiles job: on the workspace where the plumes are made, `--volume` of that workspace)
    "emit_ch4": ("emit_ch4",),
    "emit_plumes": ("emit_plumes",),
    "cir_2012": ("cir_2012",),
    "cir_2024": ("cir_2024",),
    "ndvi_2012": ("ndvi_2012",),
    "ndvi_2024": ("ndvi_2024",),
    "lrm": ("lrm",),
    "lrm_naip": ("lrm_naip",),
    "relief_basin": ("relief_basin",),
    **{f"naip_lease_a_{y}": (f"tl_{y}",) for y in (2012, 2014, 2016, 2018, 2020, 2022, 2024)},
}
# The products copied whole, with where each came from: the record a test reads to tell a real raster fixture from a stand-in.
PROVENANCE = ROOT / "fixtures" / "products" / "PROVENANCE.json"
MARK = "strata_fixture"


def view_bounds(view: dict) -> tuple[float, float, float, float]:
    """The ground a step's view shows at 1920 x 1080 (MapLibre zoom: 512-pixel tiles), its `fit` bounds when it has them."""
    if "fit" in view:
        w, s, e, n = view["fit"]["bounds"]
    else:
        lon, lat = view["center"]
        z = float(view["zoom"])
        world = 512 * 2**z
        half_w = VIEWPORT[0] / 2 / world * 360
        y = math.log(math.tan(math.pi / 4 + math.radians(lat) / 2))
        dy = VIEWPORT[1] / 2 / world * 2 * math.pi
        w, e = lon - half_w, lon + half_w
        s, n = math.degrees(2 * math.atan(math.exp(y - dy)) - math.pi / 2), math.degrees(2 * math.atan(math.exp(y + dy)) - math.pi / 2)
    if view.get("pitch"):
        cx, cy, hw, hh = (w + e) / 2, (s + n) / 2, (e - w) / 2, (n - s) / 2
        w, e, s, n = cx - 3 * hw, cx + 3 * hw, cy - 3 * hh, cy + 3 * hh
    return w, s, e, n


def step_layers_own(step: dict) -> list[str]:
    """The layers a step names, those its switch can show and the frames of its timelapse: what it makes much of."""
    out = list(step.get("layers") or [])
    sw = step.get("switch")
    if sw:
        for o in sw["options"]:
            out += [o["layer"].replace("{year}", str(y)) for y in (sw.get("years") or [""])]
    if step.get("timelapse"):
        out += [f"tl_{y}" for y in (2012, 2014, 2016, 2018, 2020, 2022, 2024)]
    return out


def step_layers(step: dict) -> list[str]:
    """The layers a step can draw: its own (see `step_layers_own`), and what the app adds to them."""
    out = step_layers_own(step)
    # What a lease holds is drawn on every step about a lease, and the photo of the two counties lies under the photo (client/src/map/layers.ts: stepLayers).
    if step.get("lease") or step.get("aoi_switch"):
        v = step.get("view") or {}
        far = bool(v) and (float(v.get("zoom", 99)) < 12 or bool(v.get("pitch")))  # the new pads are drawn from zoom 12, square on (client/src/map/layers.ts: PADS_FROM_ZOOM)
        out += ["lease_wells", "pipelines"] + ([] if far else ["change"])
    if "imagery" in out:
        out.append("imagery_aoi_s")
    return out


def windows(acts: list, layer_ids: tuple) -> list[tuple[tuple[float, float, float, float], float]]:
    """`(bounds, zoom)` of every step view that draws one of `layer_ids`.

    A step that names the layer itself is cut two zooms past its view (the deepest the map asks for); a step that draws it only as what a lease holds (its wells,
    its pipelines, its new pads) is cut to the zoom of its view, which keeps the sample small: a deeper zoom is drawn from the level above, and the touching tiles
    of the frame are all there.
    """
    out = []
    for a in acts:
        for s in a["steps"]:
            if s.get("view") and set(step_layers(s)) & set(layer_ids):
                own = bool(set(step_layers_own(s)) & set(layer_ids))
                for v in (s["view"], s.get("zoom_in")):
                    if v:
                        out.append((view_bounds(v), float(v.get("fit", {}).get("maxZoom", v["zoom"])) - (0 if own else 2)))
    return out


def cut(src: Path, wins: list, name: str) -> tuple[dict, dict, dict, int]:
    """The tiles of `src` inside the windows, the header and metadata, and the highest zoom kept."""
    with src.open("rb") as f:
        r = Reader(MmapSource(f))
        header, meta = r.header(), r.metadata()
        zmin, zmax = header["min_zoom"], header["max_zoom"]
        want = set()
        for (w, s, e, n), vz in wins:
            top = min(zmax, int(math.ceil(vz)) + 2)
            for z in range(zmin, top + 1):
                for t in mercantile.tiles(w, s, e, n, [z]):
                    for dx in (-1, 0, 1):  # a margin of one tile
                        for dy in (-1, 0, 1):
                            x, y = t.x + dx, t.y + dy
                            if 0 <= x < 2**z and 0 <= y < 2**z:
                                want.add((z, x, y))
        # Streamed: an archive of the counties is gigabytes, and only the tiles of the windows are kept.
        tiles, total = {}, 0
        for k, v in all_tiles(MmapSource(f)):
            total += 1
            if k in want:
                tiles[k] = v
        whole = len(tiles) == total
    top = max((k[0] for k in tiles), default=zmin)
    while sum(len(v) for v in tiles.values()) > BUDGET * 0.97 and top > zmin:
        tiles = {k: v for k, v in tiles.items() if k[0] < top}
        top -= 1
    # A cut that kept every tile of the archive is the archive, not a sample window: the app does not say it ends mid-frame, because it does not.
    meta = {**meta, "_whole": whole and top == zmax}
    return tiles, header, meta, top


def write(path: Path, tiles: dict, header: dict, meta: dict, top: int, wins: list) -> int:
    boxes = [mercantile.bounds(x, y, z) for z, x, y in tiles]
    west, south = min(b.west for b in boxes), min(b.south for b in boxes)
    east, north = max(b.east for b in boxes), max(b.north for b in boxes)
    # A window holds every tile of the archive that touches a frame it was cut for, so its box is the frames' as well as the tiles': where the real archive has no
    # tile inside a frame, the sample is not short there, the data is not there.
    for (w0, s0, e0, n0), _z in wins:
        west, south, east, north = min(west, w0), min(south, s0), max(east, e0), max(north, n0)
    zmin = min(k[0] for k in tiles)
    with path.open("wb") as f:
        w = Writer(f)
        for (z, x, y), data in sorted(tiles.items(), key=lambda kv: zxy_to_tileid(*kv[0])):
            w.write_tile(zxy_to_tileid(z, x, y), data)
        w.finalize(
            {
                "version": 3,
                "tile_type": header["tile_type"],
                "tile_compression": header["tile_compression"],
                "min_lon_e7": int(west * 1e7),
                "min_lat_e7": int(south * 1e7),
                "max_lon_e7": int(east * 1e7),
                "max_lat_e7": int(north * 1e7),
                "center_zoom": zmin,
                "center_lon_e7": int((west + east) / 2 * 1e7),
                "center_lat_e7": int((south + north) / 2 * 1e7),
            },
            {
                **{k: v for k, v in meta.items() if k not in ("minzoom", "maxzoom", "bounds", "_whole")},
                "minzoom": str(zmin),
                "maxzoom": str(top),
                **({} if meta.get("_whole") else {"strata_window": "1"}),
                MARK: (f"the whole real archive, z{zmin}-{top}" if meta.get("_whole") else f"a sample window of the real archive around the {len(wins)} planned view(s) that draw it, z{zmin}-{top}; the live app serves the whole archive"),
            },
        )
    size = path.stat().st_size
    assert size < BUDGET, f"{path.name} is {size} bytes, over the 2 MB budget"
    return size


def cp(profile: str, remote: str, local: Path) -> None:
    subprocess.run(["databricks", "fs", "cp", f"dbfs:{remote}", str(local), "--overwrite", "--profile", profile], check=True, capture_output=True)


def cut_window(profile: str, remote: str, dest: Path, aoi: str, pixels: int = 600) -> dict:
    """A `pixels` square window of a real COG on the Volume, centred on the lease, written as a tiled, compressed GeoTIFF. The COG is read in place with
    ranged reads of the Files API (the workspace host and token come from the CLI profile); nothing is downloaded whole and nothing is changed."""
    import rasterio
    from rasterio.windows import Window
    from rasterio.warp import transform as warp_transform

    env = json.loads(subprocess.run(["databricks", "auth", "env", "--profile", profile], check=True, capture_output=True, text=True).stdout)["env"]
    token = json.loads(subprocess.run(["databricks", "auth", "token", "--profile", profile], check=True, capture_output=True, text=True).stdout)["access_token"]
    url = f"/vsicurl/{env['DATABRICKS_HOST'].rstrip('/')}/api/2.0/fs/files{remote}"
    cfg = json.loads((ROOT / "config" / f"{aoi}_aoi.json").read_text())
    ring = cfg["coordinates"][0]
    lon = sum(p[0] for p in ring) / len(ring)
    lat = sum(p[1] for p in ring) / len(ring)
    with rasterio.Env(GDAL_HTTP_HEADERS=f"Authorization: Bearer {token}", GDAL_DISABLE_READDIR_ON_OPEN="EMPTY_DIR", CPL_VSIL_CURL_ALLOWED_EXTENSIONS=".tif"):
        with rasterio.open(url) as src:
            xs, ys = warp_transform("EPSG:4326", src.crs, [lon], [lat])
            row, col = src.index(xs[0], ys[0])
            w = Window(max(0, col - pixels // 2), max(0, row - pixels // 2), pixels, pixels).intersection(Window(0, 0, src.width, src.height))
            data = src.read(window=w)
            profile_out = src.profile | {"driver": "GTiff", "width": int(w.width), "height": int(w.height), "transform": src.window_transform(w), "tiled": True, "blockxsize": 256, "blockysize": 256, "compress": "deflate", "predictor": 2}
            profile_out.pop("blockysize", None) if False else None
            with rasterio.open(dest, "w", **profile_out) as out:
                out.write(data)
            return {"pixels": f"{int(w.width)}x{int(w.height)}", "col": int(w.col_off), "row": int(w.row_off), "crs": str(src.crs), "bounds": [round(v, 2) for v in rasterio.windows.bounds(w, src.transform)]}


def products(profile: str, root: str, max_mb: float) -> list[str]:
    """Copy each product under `max_mb` whole and record it in `PROVENANCE`; a product over it is left out (no stand-in: a
    fixture raster is real or absent), and the app says it is too big to ship."""
    import hashlib

    said, record = [], {}
    rows = json.loads((ROOT / "fixtures" / "queries" / "aoi_products.json").read_text())
    for r in rows:
        dest = ROOT / "fixtures" / "products" / f"{r['aoi_name']}_{r['kind']}.tif"
        path = f"{root}/{r['aoi_name']}/{r['kind']}.tif"
        if r["bytes"] > max_mb * 1e6:
            # A product over the budget is a real window of the real COG, read in place (ranged reads, read-only), never a stand-in; it is recorded as a window.
            try:
                window = cut_window(profile, path, dest, r["aoi_name"])
            except Exception as e:  # noqa: BLE001 - the file may not be on the Volume (a lease being rebuilt): no stand-in, the app says it is building
                dest.unlink(missing_ok=True)
                said.append(f"{dest.name}: not cut ({type(e).__name__}: {str(e)[:120]}); left out")
                continue
            record[dest.name] = {"source": path, "bytes": dest.stat().st_size, "sha256": hashlib.sha256(dest.read_bytes()).hexdigest(), "window": window, "full_bytes": r["bytes"]}
            said.append(f"{dest.name}: a real {window['pixels']} px window of the {r['bytes'] / 1e6:.0f} MB file, {dest.stat().st_size} bytes")
        else:
            cp(profile, path, dest)
            record[dest.name] = {"source": path, "bytes": dest.stat().st_size, "sha256": hashlib.sha256(dest.read_bytes()).hexdigest()}
            said.append(f"{dest.name}: real, {dest.stat().st_size} bytes")
    PROVENANCE.write_text(json.dumps(record, indent=1, sort_keys=True) + "\n")
    return said


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--profile", required=True)
    ap.add_argument("--volume", default="/Volumes/geospatial_docs/strata/data")
    ap.add_argument("--only", default="", help="comma list of tilesets and `products` (default all)")
    ap.add_argument("--products", default="/Volumes/geospatial_docs/strata/products", help="the Volume folder of the product files")
    ap.add_argument("--products-max-mb", type=float, default=2.0)
    a = ap.parse_args()
    acts = yaml.safe_load((ROOT / "content" / "acts.yaml").read_text())["acts"]
    names = [n for n in a.only.split(",") if n] or [*TILESETS, "products"]
    want_products = "products" in names
    names = [n for n in names if n != "products"]
    with tempfile.TemporaryDirectory() as tmp:
        for name in names:
            wins = windows(acts, TILESETS[name])
            src = Path(tmp) / f"{name}.pmtiles"
            try:
                cp(a.profile, f"{a.volume}/tiles/{name}.pmtiles", src)
            except subprocess.CalledProcessError:
                # Not on the Volume yet (the raster lane has not made it): no stand-in; the app lists the layer as building.
                (ROOT / "fixtures" / f"{name}.pmtiles").unlink(missing_ok=True)
                print(f"{name}.pmtiles: not on the Volume; left out (the app says it is building)")
                continue
            tiles, header, meta, top = cut(src, wins, name)
            if not tiles:
                raise SystemExit(f"{name}: no tile of the real archive meets its {len(wins)} view(s). Fix: check the archive's bounds against content/acts.yaml.")
            size = write(ROOT / "fixtures" / f"{name}.pmtiles", tiles, header, meta, top, wins)
            per = {}
            for z, _, _ in tiles:
                per[z] = per.get(z, 0) + 1
            print(f"{name}.pmtiles {size} bytes, {len(tiles)} tiles {dict(sorted(per.items()))} of a {src.stat().st_size} byte archive; {len(wins)} view(s)")
    if want_products:
        for line in products(a.profile, a.products, a.products_max_mb):
            print(line)


if __name__ == "__main__":
    main()
