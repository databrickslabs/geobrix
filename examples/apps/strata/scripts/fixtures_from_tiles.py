"""Cut the fixture archives out of the real tile archives of a workspace, read-only, by the touch rule.

    .venv-spatial/bin/python examples/apps/strata/scripts/fixtures_from_tiles.py --profile <cli profile> [--volume /Volumes/<catalog>/<schema>/data] [--cache DIR]

For each tileset below it reads the real archive (`<volume>/tiles/<name>.pmtiles`, copied with the Databricks CLI) and writes `fixtures/<name>.pmtiles`.
Which tiles it keeps is the touch rule of `client/src/map/fixturePlan.ts` (run here through `scripts/fixture_plan.ts`): for every map step that draws the
tileset, at both stage sizes, for each view of the step (its own, its zoom_in, each lease of the switch) and each tile level the map asks for from the archive's
first up to the view's, every tile that touches the frame plus a buffer of whole tiles. Each tile is the archive's own bytes, copied whole; a tile the real archive
has not is recorded as absent, never made up.

`fixtures/cut_record.json` is the record of the cut (the source, the zooms, every tile kept with its size, every tile the rule needs that the archive lacks), and
`server/__tests__/fixtures.coverage.test.ts` holds the fixtures and the record to the rule.

The metadata says it is a sample window (`strata_window`, which the app reads, and `strata_fixture`, which tells `make_fixtures.py` it is a real cut), so a run
that pans past it shows the app's sample-window note, not a fault.

It also copies the product downloads, `fixtures/products/<aoi>_<kind>.tif`, from `<products>/<aoi>/<kind>.tif` for each row of
`fixtures/queries/aoi_products.json` whose real file is under `--products-max-mb` (default 2), records each in `products/PROVENANCE.json`,
and leaves a product over it out (no stand-in). `scripts/make_fixtures.py`
does not overwrite a cut archive (see its `--synthetic`).
"""

from __future__ import annotations

import argparse
import gzip
import json
import subprocess
import tempfile
from pathlib import Path

import mercantile
from pmtiles.reader import MmapSource, Reader
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures"
RECORD = FIXTURES / "cut_record.json"
# A cut over this is not committed without asking: the fixtures are in the repo and the clone.
MAX_BYTES = 6_000_000
# The tilesets cut from the real archives. Which tiles each keeps is decided by the steps that draw it (fixture_plan.ts), not listed here.
TILESETS = (
    "vector_basin",
    "terrain",
    "naip",
    # The NAIP of the two counties of the scale tier (z8-18, 2.6 GB): the photo under the per-window one.
    "naip_aoi_s",
    "naip_2012",
    "change",
    "change_aoi_s",
    "viewshed",
    "contours",
    "hillshade",
    "slope",
    "emit_ch4",
    "emit_plumes",
    "cir_2012",
    "cir_2024",
    "ndvi_2012",
    "ndvi_2024",
    "lrm",
    "lrm_naip",
    # The bands step draws the first and the last NAIP flight over Lease A.
    "naip_lease_a_2012",
    "naip_lease_a_2024",
)
# The products copied whole, with where each came from: the record a test reads to tell a real raster fixture from a stand-in.
PROVENANCE = ROOT / "fixtures" / "products" / "PROVENANCE.json"
MARK = "strata_fixture"


def archive_info(src: Path) -> dict:
    """The levels and tile size of a real archive, as `fixturePlan.ts` takes them (512 px for vector tiles, 256 px for the rest)."""
    with src.open("rb") as f:
        h = Reader(MmapSource(f)).header()
    return {"minzoom": h["min_zoom"], "maxzoom": h["max_zoom"], "tileSize": 512 if h["tile_type"] == TileType.MVT else 256}


def plan_for(archives: dict) -> dict:
    """The tiles each archive must hold, by the one rule of `client/src/map/fixturePlan.ts`."""
    out = subprocess.run(["pnpm", "exec", "tsx", "scripts/fixture_plan.ts"], cwd=ROOT, input=json.dumps(archives), capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def cut(src: Path, name: str, need: dict) -> tuple[dict, dict, dict, dict, dict]:
    """The tiles of `src` the plan names, copied whole: `(tiles, absent, header, meta, whole)`; tiles by `(z, x, y)`, absent by level."""
    tiles, absent = {}, {}
    with src.open("rb") as f:
        r = Reader(MmapSource(f))
        header, meta = r.header(), r.metadata()
        for z, xys in sorted((int(k), v) for k, v in need.items()):
            for xy in xys:
                x, y = (int(v) for v in xy.split("/"))
                data = r.get(z, x, y)
                if data:
                    tiles[(z, x, y)] = data
                else:
                    absent.setdefault(z, []).append(xy)
    return tiles, absent, header, meta, {"real_tiles": header["addressed_tiles_count"]}


def window_tiles(tiles: dict) -> dict:
    """The tiles kept, by level then row, as runs of columns: what the app outlines in a fixture run."""
    rows: dict[int, dict[int, list[int]]] = {}
    for z, x, y in tiles:
        rows.setdefault(z, {}).setdefault(y, []).append(x)
    out: dict[str, dict[str, list[list[int]]]] = {}
    for z, ys in sorted(rows.items()):
        out[str(z)] = {}
        for y, xs in sorted(ys.items()):
            runs: list[list[int]] = []
            for x in sorted(xs):
                if runs and x == runs[-1][1] + 1:
                    runs[-1][1] = x
                else:
                    runs.append([x, x])
            out[str(z)][str(y)] = runs
    return out


def write(path: Path, tiles: dict, header: dict, meta: dict, frames: list, name: str, real_tiles: int) -> tuple[int, bool]:
    boxes = [mercantile.bounds(x, y, z) for z, x, y in tiles]
    west, south = min(b.west for b in boxes), min(b.south for b in boxes)
    east, north = max(b.east for b in boxes), max(b.north for b in boxes)
    # A window holds every tile of the archive that touches a frame it was cut for, so its box is the frames' as well as the tiles': where the real archive has no
    # tile inside a frame, the sample is not short there, the data is not there.
    for w0, s0, e0, n0 in frames:
        west, south, east, north = min(west, w0), min(south, s0), max(east, e0), max(north, n0)
    zmin, top = min(k[0] for k in tiles), max(k[0] for k in tiles)
    whole = len(tiles) == real_tiles and top == header["max_zoom"]
    meta = {k: v for k, v in meta.items() if k not in ("minzoom", "maxzoom", "bounds")}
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
                **meta,
                "minzoom": str(zmin),
                "maxzoom": str(top),
                **({} if whole else {"strata_window": "1", "strata_window_tiles": window_tiles(tiles)}),
                MARK: (f"the whole real archive, z{zmin}-{top}" if whole else f"a sample window of the real archive: every tile the planned views touch (and a buffer), z{zmin}-{top}; the live app serves the whole archive"),
            },
        )
    return path.stat().st_size, whole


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
    ap.add_argument("--cache", default="", help="a folder that keeps the copied archives between runs (a large one is copied once)")
    ap.add_argument("--max-mb", type=float, default=MAX_BYTES / 1e6, help="the size an archive is kept to: the first reach that fits is taken")
    ap.add_argument("--hard-mb", type=float, default=12.0, help="the narrowest reach over --max-mb is still written, and named to ask about, up to this size")
    ap.add_argument("--allow", default="", help="name=MB,...: a size for one archive in place of --max-mb (an archive the user has said may be larger)")
    ap.add_argument("--products", default="/Volumes/geospatial_docs/strata/products", help="the Volume folder of the product files")
    ap.add_argument("--products-max-mb", type=float, default=2.0)
    a = ap.parse_args()
    names = [n for n in a.only.split(",") if n] or [*TILESETS, "products"]
    want_products = "products" in names
    names = [n for n in names if n != "products"]
    record = json.loads(RECORD.read_text()) if RECORD.exists() else {"tilesets": {}}
    # A tileset no step draws any more is not in the record (nor a fixture).
    record["tilesets"] = {k: v for k, v in record["tilesets"].items() if k in TILESETS}
    with tempfile.TemporaryDirectory() as tmp:
        cache = Path(a.cache) if a.cache else Path(tmp)
        cache.mkdir(parents=True, exist_ok=True)
        srcs: dict[str, Path] = {}
        for name in names:
            src = cache / f"{name}.pmtiles"
            if not src.exists():
                try:
                    cp(a.profile, f"{a.volume}/tiles/{name}.pmtiles", src)
                except subprocess.CalledProcessError:
                    # Not on this Volume (the raster lane has not made it, or it lives on another workspace: the methane tiles): no stand-in, and a fixture cut
                    # from another workspace is left as it is. With none, the app lists the layer as building.
                    print(f"{name}.pmtiles: not on the Volume; {'the committed cut is kept' if (FIXTURES / f'{name}.pmtiles').exists() else 'left out (the app says it is building)'}")
                    continue
            srcs[name] = src
        allow = {k: float(v) for k, v in (kv.split("=") for kv in a.allow.split(",") if kv)}
        for name, src in srcs.items():
            info = archive_info(src)
            limit = allow.get(name, a.max_mb)
            # The rule is one for all archives; how far each reaches is the widest of `REACHES` whose cut fits the size the fixtures are kept to.
            for reach in plan_for({name: info})["reaches"]:
                plan = plan_for({name: {**info, "reach": reach}})
                need = plan["tiles"].get(name)
                if not need:
                    raise SystemExit(f"{name}: no step of content/acts.yaml draws it. Fix: remove it from TILESETS or give a step its layer.")
                tiles, absent, header, meta, extra = cut(src, name, need)
                if not tiles:
                    raise SystemExit(f"{name}: no tile of the real archive meets the rule. Fix: check the archive's bounds against content/acts.yaml.")
                size, whole = write(FIXTURES / f"{name}.pmtiles", tiles, header, meta, plan["frames"].get(name, []), name, extra["real_tiles"])
                if size <= limit * 1e6:
                    break
                print(f"{name}: {size / 1e6:.1f} MB at reach {reach}; trying a narrower one")
            else:
                if size > a.hard_mb * 1e6:
                    raise SystemExit(f"{name}.pmtiles is {size / 1e6:.1f} MB at the narrowest reach, over {a.hard_mb} MB: not written.")
                print(f"ASK: {name}.pmtiles is {size / 1e6:.1f} MB at the narrowest reach, over its {limit} MB: ask before committing it")
            by_z: dict[int, dict[str, int]] = {}
            for (z, x, y), d in sorted(tiles.items()):
                # The size a reader sees: the tile as it is once its compression is taken off.
                by_z.setdefault(z, {})[f"{x}/{y}"] = len(gzip.decompress(d)) if header["tile_compression"] == Compression.GZIP else len(d)
            record["tilesets"][name] = {
                "source": f"{a.volume}/tiles/{name}.pmtiles",
                "source_bytes": src.stat().st_size,
                "minzoom": info["minzoom"],
                "maxzoom": info["maxzoom"],
                "tileSize": info["tileSize"],
                "reach": reach,
                "bytes": size,
                "whole": whole,
                "tiles": {str(z): v for z, v in by_z.items()},
                "absent": {str(z): sorted(v) for z, v in sorted(absent.items())},
            }
            if name == "change_aoi_s":
                # The box of the change tiles kept at the closest level: `fixtures_from_dev.py --only scale-change` reads the table rows of the polygons inside it.
                top = max(z for z, _, _ in tiles)
                boxes = [mercantile.bounds(x, y, z) for z, x, y in tiles if z == top]
                bbox = [min(b.west for b in boxes), min(b.south for b in boxes), max(b.east for b in boxes), max(b.north for b in boxes)]
                (FIXTURES / "change_aoi_s_window.json").write_text(json.dumps({"bbox": bbox, "level": top}, indent=1) + "\n")
            print(f"{name}.pmtiles {size} bytes, reach {reach}, {len(tiles)} tiles {dict((z, len(v)) for z, v in by_z.items())}, {sum(len(v) for v in absent.values())} tiles the archive lacks; of a {src.stat().st_size} byte archive")
    record["rule"] = "client/src/map/fixturePlan.ts: every tile a step's frame touches, from the archive's first level to the view's and past it by the reach; both stage sizes; each view, zoom_in and lease"
    record["stages"] = [[1280, 620], [1920, 960]]
    record["tilesets"] = dict(sorted(record["tilesets"].items()))
    RECORD.write_text(json.dumps(record, separators=(",", ":"), sort_keys=True) + "\n")
    print(f"cut_record.json {RECORD.stat().st_size} bytes")
    if want_products:
        for line in products(a.profile, a.products, a.products_max_mb):
            print(line)


if __name__ == "__main__":
    main()
