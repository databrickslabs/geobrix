"""Shared drawing primitives for the GeoBrix diagram generators.

The layout helpers the example and docs diagram generators reuse: the eo-series
and helios primitives, the five-accent theme progression, the header, footer and
stage-row renderers, and the free-form node and arrow helpers. A generator loads
this file the way it loads ``eo-series.py``, with ``importlib``, and takes what
it needs; this file draws nothing on its own.
"""
import importlib.util
import math
import os

_HERE = os.path.dirname(os.path.abspath(__file__))
_EO = os.path.join(_HERE, "eo-series.py")
_spec = importlib.util.spec_from_file_location("eo_series", _EO)
eo = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(eo)

# Shared primitives / constants from eo-series
text, chip, arrow, render_stage, Stage, esc = (
    eo.text, eo.chip, eo.arrow, eo.render_stage, eo.Stage, eo.esc
)
card, top_stripe, mono = eo.card, eo.top_stripe, eo.mono
_wrap_text = eo._wrap_text
C_INK, C_MUTED, C_MUTED_2, C_MUTED_3, C_BORDER = (
    eo.C_INK, eo.C_MUTED, eo.C_MUTED_2, eo.C_MUTED_3, eo.C_BORDER
)
CANVAS_W, CANVAS_H, PAD = eo.CANVAS_W, eo.CANVAS_H, eo.PAD
HEADER_H, STAGE_TOP_GAP, STAGE_H = eo.HEADER_H, eo.STAGE_TOP_GAP, eo.STAGE_H
ARROW_W, FOOTER_H = eo.ARROW_W, eo.FOOTER_H

# helios glyphs (COG catalog, map pin, tile pyramid, archives, globe)
_HEL = os.path.join(_HERE, "helios.py")
_hspec = importlib.util.spec_from_file_location("helios_gen", _HEL)
hel = importlib.util.module_from_spec(_hspec)
_hspec.loader.exec_module(hel)


def g_layers(cx, cy, color, tint):
    """Three stacked map layers (hotspots / plumes / wells) with a hex motif."""
    out = [
        f'<rect x="{cx-54+dx}" y="{cy-30+dy}" width="108" height="58" rx="9" '
        f'fill="{tint}" fill-opacity="{op}" stroke="{color}" stroke-width="2"/>'
        for dx, dy, op in [(18, 14, 0.5), (0, 0, 0.72), (-18, -14, 0.95)]
    ]
    hx, hy, R = cx - 18, cy - 14, 13
    pts = [(0, -1), (0.866, -0.5), (0.866, 0.5), (0, 1), (-0.866, 0.5), (-0.866, -0.5)]
    poly = " ".join(f"{hx+px*R:.1f},{hy+py*R:.1f}" for px, py in pts)
    out.append(
        f'<polygon points="{poly}" fill="#FFFFFF" stroke="{color}" stroke-width="1.8"/>'
    )
    return "".join(out)


# Accent progression — the same sequence helios/eo-series use (blue -> orange ->
# teal -> violet), extended with a fifth (rose/crimson). accent = stage stripe +
# header badge; tint = chip fill.
THEMES = {
    1: {"accent": "#1F6FB5", "tint": "#E3EEF8"},   # blue
    2: {"accent": "#E04E2A", "tint": "#FCE9E2"},   # orange
    3: {"accent": "#0F8E8B", "tint": "#D5ECEC"},   # teal
    4: {"accent": "#6B4FA0", "tint": "#EDE8F5"},   # violet
    5: {"accent": "#C2255C", "tint": "#FADCE6"},   # rose
}


def render_header_generic(badge_label, title, subtitle, series_text, accent):
    out = []
    bsize = 60
    bx, by = PAD, PAD + 4
    out.append(
        f'<rect x="{bx}" y="{by}" rx="14" ry="14" width="{bsize}" height="{bsize}" '
        f'fill="{accent}"/>'
        f'<text x="{bx + bsize/2}" y="{by + bsize/2 + 9}" text-anchor="middle" '
        f'font-family="Inter, -apple-system, system-ui, sans-serif" '
        f'font-size="24" font-weight="900" fill="#FFFFFF">{esc(badge_label)}</text>'
    )
    tx = bx + bsize + 18
    out.append(text(tx, by + 28, title, size=28, weight=800, fill=C_INK))
    out.append(text(tx, by + 54, subtitle, size=14, fill=C_MUTED))
    pw = int(len(series_text) * 6.6) + 24
    out.append(
        f'<rect x="{CANVAS_W - PAD - pw}" y="{PAD + 12}" rx="13" ry="13" '
        f'width="{pw}" height="26" fill="{C_INK}"/>'
        f'<text x="{CANVAS_W - PAD - pw/2}" y="{PAD + 30}" text-anchor="middle" '
        f'font-family="Inter, -apple-system, system-ui, sans-serif" '
        f'font-size="12" font-weight="700" fill="#FFFFFF">{esc(series_text)}</text>'
    )
    return "".join(out)


def render_footer_generic(chips, accent, tint, note, label="KEY FUNCTIONS"):
    out = []
    fy = CANVAS_H - PAD - FOOTER_H
    out.append(text(PAD, fy + 16, label, size=10, weight=700, fill=C_MUTED_3,
                    letter_spacing="1.6"))
    cx, cy = PAD + 130, fy + 6
    for c in chips:
        chip_svg, cw = chip(cx, cy, c, fg=accent, bg=tint, mono_font=True, h=24)
        out.append(chip_svg)
        cx += cw + 8
    out.append(text(CANVAS_W - PAD, fy + 16, note, size=11, fill=C_MUTED_3,
                    anchor="end"))
    return "".join(out)


def render_diagram(badge, title, subtitle, series, accent, tint, stages, chips, note):
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {CANVAS_W} {CANVAS_H}" '
        f'width="{CANVAS_W}" height="{CANVAS_H}" '
        f'style="font-family: Inter, -apple-system, system-ui, sans-serif;">',
        '<defs>'
        '<filter id="card-shadow" x="-5%" y="-5%" width="110%" height="115%">'
        '<feDropShadow dx="0" dy="2" stdDeviation="6" flood-color="#0F1B2A" '
        'flood-opacity="0.08"/></filter>'
        '<linearGradient id="bg" x1="0" y1="0" x2="0" y2="1">'
        '<stop offset="0" stop-color="#FAFBFC"/>'
        '<stop offset="1" stop-color="#F1F4F8"/></linearGradient></defs>',
        f'<rect x="0" y="0" width="{CANVAS_W}" height="{CANVAS_H}" fill="url(#bg)"/>',
        render_header_generic(badge, title, subtitle, series, accent),
    ]
    stage_y = PAD + HEADER_H + STAGE_TOP_GAP
    inner_w = CANVAS_W - 2 * PAD
    n = len(stages)
    stage_w = (inner_w - (n - 1) * ARROW_W) // n
    cur_x = PAD
    for i, stg in enumerate(stages):
        parts.append(render_stage(cur_x, stage_y, stage_w, stg, accent, tint))
        cur_x += stage_w
        if i < n - 1:
            parts.append(arrow(cur_x + 8, stage_y + STAGE_H / 2 - 30,
                               cur_x + ARROW_W - 8, color=accent))
            cur_x += ARROW_W
    parts.append(render_footer_generic(chips, accent, tint, note))
    parts.append("</svg>")
    return "\n".join(parts)


BLUE, ORANGE, TEAL, VIOLET, ROSE = (THEMES[i] for i in (1, 2, 3, 4, 5))


# --- free-form drawing helpers ------------------------------------------------

def parrow(x1, y1, x2, y2, color, *, head=9, dash=None, width=2.4):
    """Straight arrow from (x1,y1) to (x2,y2)."""
    ang = math.atan2(y2 - y1, x2 - x1)
    ex, ey = x2 - head * math.cos(ang), y2 - head * math.sin(ang)
    d = f' stroke-dasharray="{dash}"' if dash else ""
    lx = x2 - head * math.cos(ang) + head / 1.8 * math.cos(ang + math.pi / 2)
    ly = y2 - head * math.sin(ang) + head / 1.8 * math.sin(ang + math.pi / 2)
    rx = x2 - head * math.cos(ang) + head / 1.8 * math.cos(ang - math.pi / 2)
    ry = y2 - head * math.sin(ang) + head / 1.8 * math.sin(ang - math.pi / 2)
    return (
        f'<line x1="{x1:.1f}" y1="{y1:.1f}" x2="{ex:.1f}" y2="{ey:.1f}" '
        f'stroke="{color}" stroke-width="{width}" stroke-linecap="round"{d}/>'
        f'<polygon points="{x2:.1f},{y2:.1f} {lx:.1f},{ly:.1f} {rx:.1f},{ry:.1f}" '
        f'fill="{color}"/>'
    )


def wrap_left(x, y, max_w, s, *, size=11, fill=C_MUTED, line_h=15, max_lines=3):
    char_w = size * 0.55
    max_chars = max(8, int(max_w / char_w))
    words, lines, cur = s.split(), [], ""
    for w in words:
        test = (cur + " " + w).strip()
        if len(test) > max_chars and cur:
            lines.append(cur)
            cur = w
        else:
            cur = test
    if cur:
        lines.append(cur)
    return [text(x, y + i * line_h, ln, size=size, fill=fill)
            for i, ln in enumerate(lines[:max_lines])]


def node(x, y, w, h, title, subtitle="", *, accent, tint, chip_text=None,
         glyph=None, glyph_h=54, dashed=False, muted=False, title_size=15):
    """Flexible rounded-card node: top stripe, optional glyph, title, chip, caption."""
    fill = "#F7F9FB" if muted else "#FFFFFF"
    if dashed:
        border = f'stroke="{accent}" stroke-width="1.8" stroke-dasharray="6 5"'
    else:
        border = f'stroke="{C_BORDER}" stroke-width="1"'
    out = [f'<rect x="{x}" y="{y}" rx="12" ry="12" width="{w}" height="{h}" '
           f'fill="{fill}" {border} filter="url(#card-shadow)"/>']
    out.append(top_stripe(x, y, w, accent, r=12))
    ty = y + 24
    if glyph:
        out.append(glyph(x + w / 2, y + 14 + glyph_h / 2, accent, tint))
        ty = y + 14 + glyph_h + 22
    out.append(text(x + w / 2, ty, title, size=title_size, weight=800,
                    fill=(C_MUTED if muted else C_INK), anchor="middle"))
    cy2 = ty + 4
    if chip_text:
        cs, cw = chip(0, 0, chip_text, fg=accent, bg=tint, mono_font=True)
        out.append(f'<g transform="translate({x + (w - cw) / 2:.1f}, {cy2 + 8})">{cs}</g>')
        cy2 += 32
    if subtitle:
        out.extend(_wrap_text(x + 12, cy2 + 18, w - 24, subtitle, size=11.5,
                              fill=(C_MUTED_2 if muted else C_MUTED)))
    return "".join(out)


def col_label(x, y, s, color):
    return text(x, y, s, size=11, weight=700, fill=color, letter_spacing="1.4")
