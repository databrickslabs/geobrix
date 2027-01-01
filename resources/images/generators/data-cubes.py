#!/usr/bin/env python3
"""Generate the diagrams of the data cubes example series.

Renders two SVGs and their PNGs under resources/images/diagrams/data-cubes/:

    data-cubes-overview     the path every notebook of the series takes (series README, docs page, first notebook)
    01-energy-assets-hrrr   notebook 01, University Lands wells and pipelines in Winter Storm Uri

Re-render after editing:

    python3 resources/images/generators/data-cubes.py

The PNGs come from headless Chrome and are auto-cropped. Set CHROME to the browser binary if it is not at the macOS
default; --svg-only skips the PNGs.
"""
import importlib.util
import os
import subprocess
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("example_diagrams", os.path.join(_HERE, "example-diagrams.py"))
ex = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ex)
eo, Stage = ex.eo, ex.Stage

_hspec = importlib.util.spec_from_file_location("helios_gen", os.path.join(_HERE, "helios.py"))
hel = importlib.util.module_from_spec(_hspec)
_hspec.loader.exec_module(hel)

OUT = os.path.normpath(os.path.join(_HERE, "..", "diagrams", "data-cubes"))
CHROME = os.environ.get("CHROME", "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")
MONO = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"

ACCENT, TINT = "#7A5AA6", "#ECE5F5"  # the Zarr purple of the other cube diagrams


def g_pyramid_z0_z6(cx, cy, color, tint):
    """The HRRR pyramid glyph with the zoom range the notebook measures, z0 to z6 (the shared glyph reads z0 to z16)."""
    return (
        hel.g_xyz_pyramid(cx, cy, color, tint)
        .replace(">z16<", ">z6<")
        .replace(">z14<", ">z4<")
        .replace(">z12<", ">z2<")
    )


def g_assets_on_grid(cx, cy, color, tint):
    """A grid of cells with wells as dots and a pipeline as a line through it."""
    w, h, n = 132, 92, 6
    x0, y0 = cx - w / 2, cy - h / 2
    out = [f'<rect x="{x0}" y="{y0}" width="{w}" height="{h}" rx="4" fill="{tint}" fill-opacity="0.55" stroke="{color}" stroke-width="2"/>']
    for i in range(1, n):
        out.append(f'<line x1="{x0 + w * i / n}" y1="{y0}" x2="{x0 + w * i / n}" y2="{y0 + h}" stroke="{color}" stroke-opacity="0.35" stroke-width="1"/>')
    for j in range(1, 4):
        out.append(f'<line x1="{x0}" y1="{y0 + h * j / 4}" x2="{x0 + w}" y2="{y0 + h * j / 4}" stroke="{color}" stroke-opacity="0.35" stroke-width="1"/>')
    pts = [(22, 70), (52, 50), (84, 56), (112, 24)]
    out.append(
        f'<polyline points="{" ".join(f"{x0 + px},{y0 + py}" for px, py in pts)}" fill="none" stroke="{color}" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"/>'
    )
    for px, py in [(30, 22), (64, 30), (96, 78), (40, 40), (108, 52), (74, 12), (18, 44)]:
        out.append(f'<circle cx="{x0 + px}" cy="{y0 + py}" r="4.5" fill="#FFFFFF" stroke="{color}" stroke-width="2.2"/>')
    return "".join(out)


def g_cold_hours(cx, cy, color, tint):
    """A row of hourly bars that dip below a freezing line."""
    w, h = 132, 84
    x0, y0 = cx - w / 2, cy - h / 2
    vals = [0.62, 0.55, 0.42, 0.3, 0.18, 0.1, 0.16, 0.3, 0.5, 0.66]
    bw = w / len(vals)
    out = [f'<rect x="{x0}" y="{y0}" width="{w}" height="{h}" rx="4" fill="#FFFFFF" stroke="{color}" stroke-width="2"/>']
    for i, v in enumerate(vals):
        bh = h * 0.8 * v
        cold = v < 0.4
        out.append(
            f'<rect x="{x0 + i * bw + 3}" y="{y0 + h - 6 - bh}" width="{bw - 6}" height="{bh}" rx="2" '
            f'fill="{color if cold else tint}" fill-opacity="{0.95 if cold else 0.9}" stroke="{color}" stroke-width="1.4"/>'
        )
    ly = y0 + h - 6 - h * 0.8 * 0.4
    out.append(f'<line x1="{x0 + 2}" y1="{ly}" x2="{x0 + w - 2}" y2="{ly}" stroke="{color}" stroke-width="1.6" stroke-dasharray="5 4"/>')
    return "".join(out)


OVERVIEW = dict(
    badge_label="Zr",
    title="Data cubes with Zarr as the lens",
    subtitle="Stage a real cube, read it at real places, keep the result as a table, map the cube",
    series_text="Data cubes",
    accent=ACCENT,
    tint=TINT,
    stages=[
        Stage(
            title="Stage a cube",
            subtitle="Hours of a public weather archive, cut to a box, as one Zarr cube on a Volume",
            glyph=ex.g_zarr_cube,
            chip_text="HrrrZarrDownloader",
        ),
        Stage(
            title="Register and tag",
            subtitle="The cube becomes a table in place, and a tag names the version every result reads",
            glyph=lambda cx, cy, c, t: eo.g_delta_table(cx, cy, c, t, label="tag:uri"),
            chip_text="gbx_zarr_register",
        ),
        Stage(
            title="Sample at assets",
            subtitle="Every hour at each point, and along each line, with the version on every row",
            glyph=g_assets_on_grid,
            chip_text="gbx_zarr_sample",
        ),
        Stage(
            title="Tables for SQL",
            subtitle="A warehouse reads the samples as Delta tables and runs the recipes",
            glyph=lambda cx, cy, c, t: eo.g_delta_table(cx, cy, c, t, label="well_hours"),
            chip_text="saveAsTable",
        ),
        Stage(
            title="Pyramid and map",
            subtitle="The cube at every zoom, and a map with a slider for the hours",
            glyph=g_pyramid_z0_z6,
            chip_text="gbx_zarr_pyramid",
        ),
    ],
    footer_chips=["gbx_zarr_register", "gbx_zarr_tag", "gbx_zarr_sample", "gbx_zarr_sample_lines", "gbx_zarr_pyramid", "zarr_cube_layer"],
    footer_note="databrickslabs/geobrix · Zarr data cubes",
)

ENERGY_ASSETS = dict(
    badge_label="01",
    title="University Lands wells and pipelines in Winter Storm Uri",
    subtitle="HRRR hourly analyses → a Zarr cube → 28,700 wells and 1,500 pipeline segments → two SQL recipes → two pyramids",
    series_text="Data cubes · Part 1",
    accent=ACCENT,
    tint=TINT,
    stages=[
        Stage(
            title="Stage HRRR",
            subtitle="192 hourly NOAA analyses over the Permian Basin, read on threads, written as one cube",
            glyph=ex.g_zarr_cube,
            chip_text="HrrrZarrDownloader",
        ),
        Stage(
            title="Wells and pipelines",
            subtitle="University Lands wells and EIA pipeline segments for the same box, the lines cut to it",
            glyph=g_assets_on_grid,
            chip_text="WellsDownloader",
        ),
        Stage(
            title="Register, tag, sample",
            subtitle="Bilinear at each well, cell by cell along each segment, the cube version on every row",
            glyph=ex.g_sites_series,
            chip_text="gbx_zarr_sample",
        ),
        Stage(
            title="Two SQL recipes",
            subtitle="Wells below minus 10 C for six hours, and the mean temperature along each pipeline segment",
            glyph=g_cold_hours,
            chip_text="%sql",
        ),
        Stage(
            title="Two pyramids",
            subtitle="The HRRR grid and the web map grid, each on a map with an hour slider",
            glyph=g_pyramid_z0_z6,
            chip_text="gbx_zarr_pyramid",
        ),
    ],
    footer_chips=["gbx_zarr_register", "gbx_zarr_tag", "gbx_zarr_sample", "gbx_zarr_sample_lines", "gbx_zarr_pyramid", "zarr_cube_layer"],
    footer_note="NOAA HRRR · EIA · University Lands",
)


def render_png(svg_path, png_path):
    subprocess.run(
        [CHROME, "--headless", "--disable-gpu", "--hide-scrollbars", "--force-device-scale-factor=2",
         "--window-size=1500,820", f"--screenshot={png_path}", svg_path],
        check=True, capture_output=True,
    )  # fmt: skip
    from PIL import Image, ImageChops

    img = Image.open(png_path).convert("RGB")
    box = ImageChops.difference(img, Image.new("RGB", img.size, (255, 255, 255))).getbbox()
    if box:
        img.crop(box).save(png_path)


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for name, spec in (("data-cubes-overview", OVERVIEW), ("01-energy-assets-hrrr", ENERGY_ASSETS)):
        svg_path, png_path = os.path.join(OUT, f"{name}.svg"), os.path.join(OUT, f"{name}.png")
        with open(svg_path, "w", encoding="utf-8") as fh:
            fh.write(ex.render_diagram(**spec))
        print("wrote", svg_path)
        if "--svg-only" not in sys.argv:
            render_png(svg_path, png_path)
            print("wrote", png_path)
