#!/usr/bin/env python3
"""Generate the bigdata-formats example diagram: six steps, GeoBrix steps against Databricks built-in steps.

GeoBrix steps use the teal accent. The steps Databricks does natively (tables, spatial SQL) use the Databricks blue that
the wireless-coverage series uses for product built-ins (DBX_FG, DBX_BG). The query step lists real Databricks ST
function names.

Re-render after editing:

    python3 resources/images/generators/bigdata-formats.py
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless --disable-gpu --hide-scrollbars \
        --force-device-scale-factor=2 --window-size=1500,820 \
        --screenshot=resources/images/diagrams/bigdata-formats/bigdata-formats.png \
        resources/images/diagrams/bigdata-formats/bigdata-formats.svg
    python3 -c "
    from PIL import Image, ImageChops
    p = 'resources/images/diagrams/bigdata-formats/bigdata-formats.png'
    img = Image.open(p).convert('RGB')
    bbox = ImageChops.difference(img, Image.new('RGB', img.size, (255, 255, 255))).getbbox()
    img.crop(bbox).save(p)
    "
"""
import importlib.util
import os
from textwrap import dedent

_HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("eo_series", os.path.join(_HERE, "eo-series.py"))
eo = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(eo)

GBX_FG, GBX_BG = "#1B7F8C", "#DDF0F2"  # GeoBrix
DBX_FG, DBX_BG = "#1F6FB5", "#E3EEF8"  # Databricks built-in (as in the wireless-coverage series)
C_INK, C_MUTED, C_MUTED_3, C_BORDER = eo.C_INK, eo.C_MUTED, eo.C_MUTED_3, eo.C_BORDER
CANVAS_W, CANVAS_H, PAD = eo.CANVAS_W, eo.CANVAS_H, eo.PAD

# The ST functions named on the query card: Databricks built-ins, each of them callable in SQL or Python.
ST_FUNCTIONS = ["ST_Intersects", "ST_Contains", "ST_Area", "ST_Distance", "ST_Buffer", "…"]


def small_chip(x, y, label, fg, bg, *, mono=True, h=20):
    char_w = 6.3 if mono else 5.9
    w = int(len(label) * char_w) + 16
    family = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace" if mono else "Inter, sans-serif"
    return (
        f'<rect x="{x}" y="{y}" rx="{h // 2}" ry="{h // 2}" width="{w}" height="{h}" fill="{bg}"/>'
        f'<text x="{x + w / 2}" y="{y + h / 2 + 4}" text-anchor="middle" font-family="{family}" font-size="11" '
        f'font-weight="700" fill="{fg}">{eo.esc(label)}</text>'
    ), w


def wrap(x, y, w, s, *, size=12, fill=C_MUTED, line_h=16, lines=4):
    return "".join(eo._wrap_text(x, y, w, s, size=size, fill=fill, line_h=line_h)[:lines])


def side_pill(x, y, w, side):
    label, fg = ("GeoBrix", GBX_FG) if side == "geobrix" else ("Databricks built-in", DBX_FG)
    return (
        f'<text x="{x + w / 2}" y="{y + 27}" text-anchor="middle" font-family="Inter, sans-serif" font-size="10" '
        f'font-weight="800" letter-spacing="1.2" fill="{fg}">{label.upper()}</text>'
    )


def stage_card(x, y, w, h, step, title, side, sub, chip_text=None, glyph=None, chips=None, caption=None, optional=None):
    fg, bg = (GBX_FG, GBX_BG) if side == "geobrix" else (DBX_FG, DBX_BG)
    out = [eo.card(x, y, w, h, stroke=fg if side == "databricks" else C_BORDER, fill=bg if side == "databricks" and chips else "#FFFFFF"), eo.top_stripe(x, y, w, fg)]
    out.append(side_pill(x, y, w, side))
    out.append(eo.text(x + 14, y + 52, f"{step}", size=22, weight=900, fill=fg))
    ty = y + 82
    if glyph:
        out.append(glyph(x + w / 2, y + 125, fg, bg))
        ty = y + 205
    words, lines, cur = title.split(), [], ""
    for word in words:  # at most 24 characters a line
        if cur and len(cur) + len(word) + 1 > 24:
            lines.append(cur)
            cur = word
        else:
            cur = f"{cur} {word}".strip()
    lines.append(cur)
    for k, line in enumerate(lines):
        out.append(eo.text(x + w / 2, ty + 19 * k, line, size=15, weight=800, fill=C_INK, anchor="middle"))
    ty += 19 * (len(lines) - 1)
    cy = ty + 16
    if chip_text:
        svg, cw = small_chip(0, 0, chip_text, fg, bg)
        out.append(f'<g transform="translate({x + (w - cw) / 2}, {cy})">{svg}</g>')
        cy += 40
    if chips:
        rows, row, row_w = [], [], 0
        for label in chips:
            _, cw = small_chip(0, 0, label, fg, bg)
            if row and row_w + cw + 6 > w - 24:
                rows.append(row)
                row, row_w = [], 0
            row.append((label, cw))
            row_w += cw + 6
        rows.append(row)
        for r in rows:
            total = sum(cw for _, cw in r) + 6 * (len(r) - 1)
            cx = x + (w - total) / 2
            for label, cw in r:
                svg, _ = small_chip(cx, cy, label, fg, "#FFFFFF")
                out.append(svg)
                cx += cw + 6
            cy += 26
        cy += 8
    if caption:
        out.append(wrap(x + 10, cy + 6, w - 20, caption, size=11, fill=fg, lines=4))
        cy += 62
    out.append(wrap(x + 10, cy + 4, w - 20, sub, size=12))
    if optional:
        # A dashed box round the optional part of the step: a label, the chips and a line of explanation.
        label, items, note = optional
        bx, by, bw, bh = x + 10, y + h - 128, w - 20, 112
        out.append(
            f'<rect x="{bx}" y="{by}" width="{bw}" height="{bh}" rx="10" ry="10" fill="none" stroke="{fg}" '
            f'stroke-width="1.6" stroke-dasharray="6 5"/>'
        )
        out.append(eo.text(bx + bw / 2, by + 20, label, size=11, weight=800, fill=fg, anchor="middle"))
        total = sum(small_chip(0, 0, t, fg, bg)[1] for t in items) + 6 * (len(items) - 1)
        cx = bx + (bw - total) / 2
        for t in items:
            svg, cw = small_chip(cx, by + 30, t, fg, bg)
            out.append(svg)
            cx += cw + 6
        out.append(wrap(bx + 4, by + 76, bw - 8, note, size=11, fill=fg, lines=3, line_h=14))
    return "".join(out)


def g_blank(cx, cy, color, tint):
    return ""


def render():
    n, gap = 6, 34
    inner = CANVAS_W - 2 * PAD
    w = (inner - gap * (n - 1)) // n
    y, h = PAD + eo.HEADER_H + 20, 400
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {CANVAS_W} {CANVAS_H}" width="{CANVAS_W}" '
        f'height="{CANVAS_H}" style="font-family: Inter, -apple-system, system-ui, sans-serif;">',
        dedent(
            """\
        <defs>
          <filter id="card-shadow" x="-5%" y="-5%" width="110%" height="115%">
            <feDropShadow dx="0" dy="2" stdDeviation="6" flood-color="#0F1B2A" flood-opacity="0.08"/>
          </filter>
          <linearGradient id="bg" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0" stop-color="#FAFBFC"/><stop offset="1" stop-color="#F1F4F8"/>
          </linearGradient>
        </defs>"""
        ),
        f'<rect x="0" y="0" width="{CANVAS_W}" height="{CANVAS_H}" fill="url(#bg)"/>',
        # header
        f'<rect x="{PAD}" y="{PAD + 4}" rx="14" ry="14" width="60" height="60" fill="{GBX_FG}"/>',
        f'<text x="{PAD + 30}" y="{PAD + 43}" text-anchor="middle" font-family="Inter, sans-serif" font-size="24" '
        f'font-weight="900" fill="#FFFFFF">BD</text>',
        eo.text(PAD + 78, PAD + 32, "Big data formats: GeoParquet to tables to tiles", size=28, weight=800),
        eo.text(
            PAD + 78,
            PAD + 58,
            "GeoBrix gets data in and out and prepares it for maps; Databricks queries it natively",
            size=14,
            fill=C_MUTED,
        ),
    ]
    pill = "Big data formats · Overture Maps"
    pw = int(len(pill) * 6.6) + 24
    parts.append(
        f'<rect x="{CANVAS_W - PAD - pw}" y="{PAD + 12}" rx="13" ry="13" width="{pw}" height="26" fill="{C_INK}"/>'
        f'<text x="{CANVAS_W - PAD - pw / 2}" y="{PAD + 30}" text-anchor="middle" font-family="Inter, sans-serif" '
        f'font-size="12" font-weight="700" fill="#FFFFFF">{eo.esc(pill)}</text>'
    )
    cards = [
        dict(step="1", title="Find and evaluate", side="geobrix", glyph=eo.g_stac_cloud,
             chip_text="gbx_geoparquet_evaluate", sub="Overture part files for the area; footers checked before any load"),
        dict(step="2", title="Load native", side="geobrix",
             glyph=lambda cx, cy, c, t: eo.g_delta_table(cx, cy, c, t, label="GEOMETRY"),
             chip_text="gbx_geoparquet_read", sub="Native mode: every theme lands as GEOMETRY(4326)"),
        dict(step="3", title="Govern as tables", side="databricks",
             glyph=lambda cx, cy, c, t: eo.g_delta_table(cx, cy, c, t, label="Delta"),
             sub="Delta and managed Iceberg tables in Unity Catalog, with time travel",
             optional=("Optional: table layout", ["xmin", "ymin", "xmax", "ymax"], "CLUSTER BY the bbox columns, made with st_xmin, st_ymin, st_xmax, st_ymax")),
        dict(step="4", title="Query with Databricks spatial SQL", side="databricks", chips=ST_FUNCTIONS,
             caption="Databricks ST functions on native GEOMETRY: any of them, in SQL or Python",
             sub="Built-in functions only: no GeoBrix function in the query path"),
        dict(step="5", title="Exchange out", side="geobrix",
             glyph=lambda cx, cy, c, t: eo.g_delta_table(cx, cy, c, t, label=".parquet"),
             chip_text="gbx_geoparquet_write", sub="GeoParquet 1.1 and an ArcGIS-compatible variant, read back"),
        dict(step="6", title="Serve tiles from a table", side="geobrix", glyph=lambda cx, cy, c, t: eo.g_hex_grid(cx, cy, c, t, R=16, rows=3, cols=4),
             chip_text="gbx_tiles_write", sub="MVT tile table, served from a SQL warehouse; Lakehouse//RT and Lakebase noted"),
    ]
    x = PAD
    for i, c in enumerate(cards):
        c = dict(c)
        parts.append(stage_card(x, y, w, h, c.pop("step"), c.pop("title"), c.pop("side"), c.pop("sub"), **c))
        x += w
        if i < n - 1:
            side = cards[i + 1]["side"]
            parts.append(eo.arrow(x + 6, y + h / 2, x + gap - 4, color=DBX_FG if side == "databricks" else GBX_FG))
            x += gap
    # legend and footer
    fy = CANVAS_H - PAD - 30
    parts.append(eo.text(PAD, fy + 4, "KEY", size=10, weight=700, fill=C_MUTED_3, letter_spacing="1.6"))
    cx = PAD + 40
    for label, fg, bg in (("GeoBrix", GBX_FG, GBX_BG), ("Databricks built-in", DBX_FG, DBX_BG)):
        svg, cw = small_chip(cx, fy - 12, label, fg, bg, mono=False, h=24)
        parts.append(svg)
        cx += cw + 10
    cx += 20
    for label in ("gbx_geoparquet_read", "gbx_geoparquet_write", "gbx_tiles_write"):
        svg, cw = small_chip(cx, fy - 12, label, GBX_FG, GBX_BG, h=24)
        parts.append(svg)
        cx += cw + 8
    parts.append(eo.text(CANVAS_W - PAD, fy + 4, "databrickslabs/geobrix · Overture Maps", size=11, fill=C_MUTED_3, anchor="end"))
    parts.append("</svg>")
    return "\n".join(parts)


if __name__ == "__main__":
    out_dir = os.path.join(_HERE, "..", "diagrams", "bigdata-formats")
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, "bigdata-formats.svg")
    with open(path, "w", encoding="utf-8") as f:
        f.write(render())
    print("wrote", path)
