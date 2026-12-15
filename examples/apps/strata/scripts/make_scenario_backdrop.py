#!/usr/bin/env python3
"""Draws the two masks behind the scenario step from the app's own fixture tiles (nothing is made up):

  client/src/assets/scenario-relief.webp  the shaded relief of the basin, from the real terrain tiles (3DEP 10 m, terrain-RGB, z11)
  client/src/assets/scenario-wells.webp   the real wells-density hexes of `vector_basin` (z8), as one coloured hex for each cell

Both are alpha masks: the stylesheet tints them with the theme's own colours, so one picture serves both themes.
Re-run, from examples/apps/strata (the fixtures are read, the two files are rewritten in place, and the same fixtures give the same bytes):

  uv run --with pmtiles --with mapbox-vector-tile --with pillow --with numpy python scripts/make_scenario_backdrop.py

The files are committed, so they are kept small (about 200 KB together): each is drawn at the size it needs and saved at a low WebP quality, because the
stylesheet shows them faint. Change SAVE below if a mask needs more detail, and say the new sizes in the commit.
"""
import gzip
import io
from pathlib import Path

import mapbox_vector_tile as mvt
import numpy as np
from PIL import Image, ImageDraw
from pmtiles.reader import MmapSource, Reader

APP = Path(__file__).resolve().parent.parent
OUT = APP / "client" / "src" / "assets"
W, H = 1600, 1000  # the size each mask is drawn at, before it is saved at SAVE's size
# For each file: the size it is saved at (the page scales it to cover the step), the WebP quality and the quality of its alpha channel.
SAVE = {
    "scenario-relief": ((1024, 640), 20, 30),  # soft shading: it takes the smallest size
    "scenario-wells": ((1280, 800), 20, 30),  # the hex edges need more pixels
}


def tile(reader: Reader, z: int, x: int, y: int) -> bytes | None:
    data = reader.get(z, x, y)
    if data is None:
        return None
    try:
        return gzip.decompress(data)
    except OSError:
        return data


def relief() -> Image.Image:
    z, x0, x1, y0, y1 = 11, 429, 436, 830, 834
    with open(APP / "fixtures" / "terrain.pmtiles", "rb") as f:
        r = Reader(MmapSource(f))
        rows = []
        for y in range(y0, y1 + 1):
            row = []
            for x in range(x0, x1 + 1):
                png = tile(r, z, x, y)
                if png is None:
                    raise SystemExit(f"terrain tile {z}/{x}/{y} is missing from the fixture")
                row.append(np.asarray(Image.open(io.BytesIO(png)).convert("RGB")).astype(np.float64))
            rows.append(np.concatenate(row, axis=1))
    rgb = np.concatenate(rows, axis=0)
    elev = -10000 + (rgb[..., 0] * 65536 + rgb[..., 1] * 256 + rgb[..., 2]) * 0.1
    size = elev.shape[1] / (x1 - x0 + 1)  # pixels in one tile
    cell = 156543.03 * np.cos(np.radians(32.0)) / (2**z) * (256 / size)  # metres in one pixel
    kern = np.array([1, 4, 6, 4, 1], np.float64) / 16  # a light blur takes the 0.1 m quantising steps out of the slopes
    for axis in (0, 1):
        elev = np.apply_along_axis(lambda v: np.convolve(np.pad(v, 2, mode="edge"), kern, mode="valid"), axis, elev)
    gy, gx = np.gradient(elev * 4.0, cell)  # the relief of the basin is gentle: exaggerated 4 x
    az, alt = np.radians(315), np.radians(38)
    slope = np.arctan(np.hypot(gx, gy))
    aspect = np.arctan2(gy, -gx)
    shade = np.sin(alt) * np.cos(slope) + np.cos(alt) * np.sin(slope) * np.cos(az - aspect)
    flat = np.sin(alt)
    a = np.clip(np.abs(shade - flat) * 5.0, 0, 1)  # lit and shaded slopes both show; flat ground is clear
    a = np.asarray(Image.fromarray((a * 255).astype(np.uint8)).resize((W, H), Image.LANCZOS))
    out = np.zeros((H, W, 4), np.uint8)
    out[..., :3] = 255
    out[..., 3] = a
    return Image.fromarray(out, "RGBA")


def wells() -> Image.Image:
    z, x0, x1, y0, y1 = 8, 53, 54, 103, 104
    k = 2 ** (11 - z)  # z11 mosaic pixels (256 a tile) in one z8 pixel
    mx0, my0 = 429 * 256, 830 * 256
    mw, mh = 8 * 256, 5 * 256
    ss = 2
    img = Image.new("L", (W * ss, H * ss), 0)
    d = ImageDraw.Draw(img)
    cells = []
    with open(APP / "fixtures" / "vector_basin.pmtiles", "rb") as f:
        r = Reader(MmapSource(f))
        for tx in range(x0 - 1, x1 + 2):
            for ty in range(y0 - 1, y1 + 2):
                mvt_bytes = tile(r, z, tx, ty)
                if mvt_bytes is None:
                    continue
                for ft in mvt.decode(mvt_bytes).get("wells_density", {}).get("features", []):
                    ring = ft["geometry"]["coordinates"][0]
                    pts = [(((tx + cx / 4096) * 256 * k - mx0) / mw * W * ss, ((ty + (4096 - cy) / 4096) * 256 * k - my0) / mh * H * ss) for cx, cy in ring]
                    cells.append((pts, ft["properties"]["n"]))
    nmax = max(n for _, n in cells)
    for pts, n in cells:
        cx = sum(p[0] for p in pts) / len(pts)
        cy = sum(p[1] for p in pts) / len(pts)
        pts = [(cx + (px - cx) * 0.82, cy + (py - cy) * 0.82) for px, py in pts]  # the gap between cells
        v = (n / nmax) ** 0.6  # a cell with few wells is nearly clear, the dense fields stand out
        if v < 0.04:
            continue
        d.polygon(pts, fill=int(255 * v))
    a = np.asarray(img.resize((W, H), Image.LANCZOS))
    out = np.zeros((H, W, 4), np.uint8)
    out[..., :3] = 255
    out[..., 3] = a
    print("wells percentiles 50/90/99:", np.percentile([n for _, n in cells], [50, 90, 99]))
    print(f"wells: {len(cells)} hexes, up to {nmax} wells in one")
    return Image.fromarray(out, "RGBA")


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for name, make in (("scenario-relief", relief), ("scenario-wells", wells)):
        size, quality, alpha_quality = SAVE[name]
        im = make().resize(size, Image.LANCZOS)
        p = OUT / f"{name}.webp"
        im.save(p, "WEBP", quality=quality, alpha_quality=alpha_quality, method=6)  # shown at a low strength: the mask can be coarse
        print(p.relative_to(APP), p.stat().st_size // 1024, "KB")
