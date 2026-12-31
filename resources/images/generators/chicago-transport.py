"""Generate the diagrams of the chicago-transport series: one overview of the series and one per notebook (an SVG each).

Reuses diagram_kit.py's layout (render_diagram, THEMES) and the eo-series / helios glyphs, and the card and table
primitives of the crop-yield generator. Then PNGs with headless Chrome and a whitespace crop, as in installation.py's
docstring:

    python3 resources/images/generators/chicago-transport.py
    for n in overview 01 02 03 06 07 08; do
      "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless --disable-gpu --hide-scrollbars \
        --force-device-scale-factor=2 --window-size=1500,1060 \
        --screenshot=resources/images/diagrams/chicago-transport/chicago-transport-$n.png \
        resources/images/diagrams/chicago-transport/chicago-transport-$n.svg
    done
    python3 -c "
    from PIL import Image, ImageChops
    import glob
    for p in glob.glob('resources/images/diagrams/chicago-transport/chicago-transport-*.png'):
        img = Image.open(p).convert('RGB')
        bbox = ImageChops.difference(img, Image.new('RGB', img.size, (255,255,255))).getbbox()
        if bbox: img.crop(bbox).save(p)
    "

A notebook that joins the series adds one entry to NOTEBOOKS (and its id to the loop above); the overview lists the
notebooks of OVERVIEW_ROWS.
"""
import importlib.util
import os

_HERE = os.path.dirname(os.path.abspath(__file__))


def _load(name, file):
    spec = importlib.util.spec_from_file_location(name, os.path.join(_HERE, file))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ve = _load("diagram_kit", "diagram_kit.py")
cy = _load("crop_yield", "h3-pixels-crop-yield.py")  # cards, tables and folders: the primitives of the crop-yield series
om = cy.om
eo, hel = ve.eo, ve.hel
Stage = ve.Stage
SERIES = "chicago-transport"

# diagram_kit defines five accents; the notebooks after 03 take a green, an amber and a plum accent.
THEMES = {f"{k:02d}": v for k, v in ve.THEMES.items() if k <= 3}
THEMES["06"] = {"accent": "#2E7D4F", "tint": "#DDEEE3"}
THEMES["07"] = {"accent": "#B26A00", "tint": "#FBEBD0"}
THEMES["08"] = {"accent": "#7A3E9D", "tint": "#EDE0F4"}
SLATE = {"accent": "#334155", "tint": "#E7EAEE"}
ENGINE_THEME = {"accent": "#1F7A8C", "tint": "#D9EEF2"}

_table, _folder = cy._table, cy._folder


# --- Notebooks ---------------------------------------------------------------------------------------------------

NOTEBOOKS = {
    "01": dict(title="Land the providers", subtitle="Seven providers fetched to a Volume, standardised into one table keyed by H3, with one embedding per record",
               stages=[Stage(title="Fetch the providers", subtitle="Overture, All the Places, OpenStreetMap, NTAD, TPIMS, AFDC and the City's licences; every file logged", chip_text="provider_fetches", glyph=_folder("provider files", ("pq", "json", "geo"))),
                       Stage(title="Keep the raw records", subtitle="One bronze table per provider, with the time each record was fetched", chip_text="poi_bronze_<provider>", glyph=_table("poi_bronze_*")),
                       Stage(title="Standardise and embed", subtitle="Family, name and address keys, point, H3 at 9 and 15, ring zone, stated capacity and a 1,024-dimension embedding", chip_text="poi_std", glyph=_table("poi_std"))],
               chips=["OvertureClient", "ArcGisFeatureDownloader", "st_point", "h3_longlatash3", "st_distancesphere", "ai_query"],
               note="databrickslabs/geobrix  ·  public sources you fetch yourself  ·  Serverless environment 6"),
    "02": dict(title="Brute-force resolution", subtitle="Every candidate pair scored, thresholds calibrated on labelled pairs, measured on pairs they never saw",
               stages=[Stage(title="Block", subtitle="Pairs from H3 neighbours and from the ten nearest records of every other provider, within one family", chip_text="h3_kring · APPROX NEAREST", glyph=eo.g_hex_grid),
                       Stage(title="Score", subtitle="Distance, name, embedding, brand and house number weighted into one score per pair", chip_text="pair_scores_bf", glyph=_table("pair_scores_bf")),
                       Stage(title="Calibrate and link", subtitle="t_hi and t_lo from labelled pairs; mutual best matches above t_hi become links, and linked records become entities", chip_text="links_bf · entities_bf", glyph=_table("links_bf"))],
               chips=["h3_kring", "APPROX NEAREST", "st_distancesphere", "levenshtein", "vector_cosine_similarity"],
               note="databrickslabs/geobrix  ·  silver labels until you label pairs  ·  Serverless environment 6"),
    "03": dict(title="Resolve sites with the search engines", subtitle="Each engine finds the ten best partners of a record; the rule of notebook 02 and a language model decide; one row per site comes out",
               stages=[Stage(title="Serve the records", subtitle="poi_serve with a Delta vector index, synced to a Lakebase project", chip_text="poi_serve", glyph=_table("poi_serve")),
                       Stage(title="Search engines", subtitle="APPROX NEAREST, pgvector and Postgres hybrid, each measured against the exact search", chip_text="engine_metrics", glyph=eo.g_dense_hex_grid),
                       Stage(title="Judge the grey zone", subtitle="A language model rules on the pairs the threshold leaves open", chip_text="judge_verdicts", glyph=_table("judge_verdicts")),
                       Stage(title="One row per site", subtitle="Lot polygon, a point inside it, stated capacity and a footprint prior", chip_text="sites_resolved", glyph=eo.g_polygon_ak)],
               chips=["APPROX NEAREST", "ai_query", "h3_polyfillash3", "h3_centeraswkb", "pgvector", "PostGIS"],
               note="databrickslabs/geobrix  ·  Delta vector index and Lakebase  ·  Serverless environment 6"),
    "06": dict(title="The electric charging sites", subtitle="AFDC's facts for every resolved charging site, what OpenStreetMap and Overture see of them, and 50 DC sites in aerial imagery",
               stages=[Stage(title="One row per site", subtitle="Ports at each level, rated power, network, status and dates, with flags for OpenStreetMap and Overture", chip_text="ev_sites", glyph=_table("ev_sites")),
                       Stage(title="Measure it", subtitle="Growth since 2020, freshness, the share the other sources list, and the nearest AFDC station of every other site", chip_text="APPROX NEAREST", glyph=eo.g_single_hex),
                       Stage(title="50 DC sites in NAIP", subtitle="The largest site of each network, cut from NAIP imagery at 0.6 m around its AFDC point", chip_text="gbx_rst_clip", glyph=eo.g_raster_scene)],
               chips=["gbx_rst_fromfile", "gbx_rst_clip", "NaipDownloader", "APPROX NEAREST", "show_tile"],
               note="databrickslabs/geobrix  ·  AFDC and USDA NAIP  ·  Serverless environment 6"),
    "07": dict(title="Grounding the simulation", subtitle="Four measured inputs: truck parking by the hour of the week, charger queues, demand segments and storm weather",
               stages=[Stage(title="Truck parking", subtitle="TPIMS readings to a mixed model of occupancy by hour of week", chip_text="occupancy_profile", glyph=_table("occupancy_profile")),
                       Stage(title="Charger queues", subtitle="Arrival and service rates and the Erlang C wait of each open site", chip_text="ev_site_params", glyph=_table("ev_site_params")),
                       Stage(title="Demand", subtitle="Ten segments of trips a day: CMAP, FAF5, LODES, ACS and ride-hail", chip_text="demand_segments", glyph=_table("demand_segments")),
                       Stage(title="Weather", subtitle="Hourly HRRR bands of the storm averaged into H3 cells", chip_text="weather_h3r7", glyph=eo.g_hex_grid)],
               chips=["raster_gbx", "gbx_rst_h3_rastertogridavg", "gbx_rst_clip", "h3_centeraswkb", "MixedLM"],
               note="databrickslabs/geobrix  ·  TPIMS, CMAP, FAF5, LODES, ACS and HRRR  ·  Serverless environment 6"),
    "08": dict(title="The road network and routing", subtitle="The roads of the core cut at their junctions, the freeways of the ring joined to them, turns, travel times and a routing copy in Lakebase",
               stages=[Stage(title="Cut the roads", subtitle="Overture segments cut at their connectors into edges and nodes, with speed, one-way rule and truck access", chip_text="edges · nodes", glyph=eo.g_dense_hex_grid),
                       Stage(title="Turns", subtitle="Each turn weighted by the daily volume CMAP assigns to the road it takes", chip_text="turns", glyph=_table("turns")),
                       Stage(title="Join the ring", subtitle="FAF5 freeways of the ring joined to the core where they meet it and at CMAP's 17 points of entry", chip_text="edges (tier 2)", glyph=eo.g_polygon_ak),
                       Stage(title="Travel times", subtitle="Time and distance from each origin cell to its nearest sites, in free flow and in two peaks", chip_text="tt_cell_site", glyph=_table("tt_cell_site")),
                       Stage(title="Route in Lakebase", subtitle="The edges synced to Postgres, where pgRouting answers a route or a many-to-many query", chip_text="pgr_edges", glyph=_table("pgr_edges"))],
               chips=["OvertureClient", "shapefile_gbx", "ArcGisFeatureDownloader", "scipy dijkstra", "pgRouting"],
               note="databrickslabs/geobrix  ·  Overture, CMAP, NBI, FAF5 and Lakebase  ·  Serverless environment 6"),
}


# --- Overview of the series --------------------------------------------------------------------------------------
# Row 1: config_nb, 01, 02, 03 and the engines they use. Row 2: 06 and 07, which read the sites 03 resolves.

OV_W, OV_PAD, OV_COLS, OV_GAP = 1480, 36, 6, 40
OV_CARD_W = (OV_W - 2 * OV_PAD - (OV_COLS - 1) * OV_GAP) // OV_COLS
OV_CARD_H = 270
OV_ROW1_Y = OV_PAD + 96 + 28
OV_ROW2_Y = OV_ROW1_Y + OV_CARD_H + 64
OV_H = OV_ROW2_Y + OV_CARD_H + 28 + 50 + OV_PAD


def g_config(cx, cy_, color, tint):
    """Settings panel: three labelled rows."""
    w, h = 170, 112
    x, y = cx - w / 2, cy_ - h / 2
    out = [f'<rect x="{x}" y="{y}" rx="10" ry="10" width="{w}" height="{h}" fill="{tint}" stroke="{color}" stroke-width="2"/>']
    for i, lbl in enumerate(("catalog · schema", "ring · providers", "paths · helpers")):
        ry = y + 26 + i * 30
        out.append(f'<circle cx="{x + 18}" cy="{ry}" r="4.5" fill="{color}"/>'
                   f'<text x="{x + 32}" y="{ry + 4}" font-family="ui-monospace, Menlo, monospace" font-size="12" '
                   f'font-weight="600" fill="{color}">{lbl}</text>')
    return "".join(out)


def _col_x(col):
    return OV_PAD + col * (OV_CARD_W + OV_GAP)


def _engines_card(x, y, w, h):
    """A wide card that lists the engines of notebook 03, each as a chip."""
    acc, tint = ENGINE_THEME["accent"], ENGINE_THEME["tint"]
    out = [f'<rect x="{x}" y="{y}" rx="14" ry="14" width="{w}" height="{h}" fill="#FFFFFF" stroke="{acc}" '
           f'stroke-width="1.6" stroke-dasharray="6 5" filter="url(#card-shadow)"/>',
           eo.top_stripe(x, y, w, acc),
           eo.text(x + 22, y + 44, "Search engines and Lakebase", size=16, weight=800, fill=eo.C_INK)]
    for i, line in enumerate(cy._wrap("Notebook 03 gives every record the same job and measures each engine against the exact search.", int((w - 44) / 6.4))[:2]):
        out.append(eo.text(x + 22, y + 68 + i * 16, line, size=12, fill=eo.C_MUTED))
    names = ["APPROX NEAREST", "Delta vector index", "pgvector", "PostGIS + pg_trgm", "ai_query judge", "Lakebase Search", "AI Search"]
    cx, cy_, row_w = x + 22, y + 118, w - 44
    for name in names:
        chip_svg, cw = om.chip(0, 0, name, fg=acc, bg=tint, mono_font=True, h=24, size=11)
        if cx + cw > x + 22 + row_w:
            cx, cy_ = x + 22, cy_ + 34
        out.append(f'<g transform="translate({cx},{cy_})">{chip_svg}</g>')
        cx += cw + 8
    out.append(eo.text(x + 22, y + h - 20, "Lakebase Search and AI Search run when the workspace has them on.", size=11, fill=eo.C_MUTED))
    return "".join(out)


def render_overview():
    th = THEMES
    row1 = [(None, "config_nb", "Shared settings and helpers, pulled in by every notebook with %run", "%run ./config_nb", SLATE, g_config),
            ("01", "Land the providers", "Seven providers fetched to a Volume and standardised, with one embedding per record", "poi_std", th["01"], _folder("provider files", ("pq", "json", "geo"))),
            ("02", "Brute-force resolution", "Every candidate pair scored; thresholds from labelled pairs", "links_bf", th["02"], eo.g_hex_grid),
            ("03", "Search engines", "Engines retrieve, a rule and a judge decide: one row per site", "sites_resolved", th["03"], eo.g_polygon_ak)]
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {OV_W} {OV_H}" width="{OV_W}" height="{OV_H}" '
        f'style="font-family: Inter, -apple-system, system-ui, sans-serif;">',
        '<defs><filter id="card-shadow" x="-5%" y="-5%" width="110%" height="115%">'
        '<feDropShadow dx="0" dy="2" stdDeviation="6" flood-color="#0F1B2A" flood-opacity="0.08"/></filter>'
        '<linearGradient id="bg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#FAFBFC"/>'
        '<stop offset="1" stop-color="#F1F4F8"/></linearGradient></defs>',
        f'<rect x="0" y="0" width="{OV_W}" height="{OV_H}" fill="url(#bg)"/>']
    parts.append(ve.render_header_generic(
        "OV", "Chicago Transport — trucks and EV charging, from public sources",
        "config_nb → 01 land the providers → 02 brute force → 03 search engines → 06 charging sites and 07 grounding read the sites → 08 road network",
        f"{SERIES}  ·  Overview", SLATE["accent"]))
    lx, ly = OV_W - OV_PAD - 250, OV_PAD + 50
    parts.append(om.arrow_xy(lx, ly + 8, lx + 34, ly + 8, color=eo.C_MUTED_3, width=2.4))
    parts.append(eo.text(lx + 44, ly + 12, "Runs in order", size=11, fill=eo.C_MUTED))
    parts.append(om.arrow_xy(lx, ly + 32, lx + 34, ly + 32, color=eo.C_MUTED_3, dash="5 4", width=2.4))
    parts.append(eo.text(lx + 44, ly + 36, "Used by, or reads", size=11, fill=eo.C_MUTED))

    parts.append(eo.text(OV_PAD, OV_ROW1_Y - 14, "RESOLVE THE SITES", size=10, weight=700, fill=eo.C_MUTED_3, letter_spacing="1.6"))
    for col, (num, title, cap, chip_text, theme, glyph) in enumerate(row1):
        parts.append(cy._ov_card(_col_x(col), OV_ROW1_Y, OV_CARD_W, OV_CARD_H, num, title, cap, chip_text, theme, glyph))
    mid1 = OV_ROW1_Y + OV_CARD_H / 2 - 20
    for col in (1, 2):
        parts.append(eo.arrow(_col_x(col) + OV_CARD_W + 6, mid1, _col_x(col + 1) - 6, color=eo.C_MUTED_3))
    parts.append(eo.arrow(_col_x(0) + OV_CARD_W + 6, mid1, _col_x(1) - 6, color=eo.C_MUTED_3))
    # The engines card beside 03 (columns 4 and 5), and the arrow from it into 03.
    ex, ew = _col_x(4), 2 * OV_CARD_W + OV_GAP
    parts.append(_engines_card(ex, OV_ROW1_Y, ew, OV_CARD_H))
    parts.append(om.arrow_xy(ex - 4, mid1, _col_x(3) + OV_CARD_W + 4, mid1, color=ENGINE_THEME["accent"], dash="6 5", width=2.4))

    # Row 2: 06 and 07 under 03, which they read.
    parts.append(eo.text(_col_x(2) - 16, OV_ROW2_Y - 14, "PROFILE, GROUND AND ROUTE", size=10, weight=700, fill=eo.C_MUTED_3, letter_spacing="1.6", anchor="end"))
    row2 = {4: ("08", "Road network", "Edges, turns and travel times to sites; pgRouting in Lakebase", "tt_cell_site", th["08"], eo.g_dense_hex_grid),
            2: ("06", "Charging sites", "AFDC facts per site, what other sources see, 50 DC sites in NAIP", "ev_sites", th["06"], eo.g_raster_scene),
            3: ("07", "Grounding", "Parking occupancy, charger queues, demand segments and storm weather", "occupancy_profile", th["07"], _table("demand_segments"))}
    for col, (num, title, cap, chip_text, theme, glyph) in row2.items():
        parts.append(cy._ov_card(_col_x(col), OV_ROW2_Y, OV_CARD_W, OV_CARD_H, num, title, cap, chip_text, theme, glyph))
    mid2 = OV_ROW2_Y + OV_CARD_H / 2 - 20
    parts.append(eo.arrow(_col_x(2) + OV_CARD_W + 6, mid2, _col_x(3) - 6, color=eo.C_MUTED_3))
    parts.append(eo.arrow(_col_x(3) + OV_CARD_W + 6, mid2, _col_x(4) - 6, color=eo.C_MUTED_3))
    # 03 down to 07 (straight) and to 06 (elbow): both read sites_resolved.
    x03 = _col_x(3) + OV_CARD_W / 2
    x06 = _col_x(2) + OV_CARD_W / 2
    gy = OV_ROW1_Y + OV_CARD_H + 32
    parts.append(om.arrow_xy(x03, OV_ROW1_Y + OV_CARD_H + 4, x03, OV_ROW2_Y - 4, color=eo.C_MUTED_3, dash="6 5", width=2.4))
    parts.append(cy._polyline([(x03 - 24, OV_ROW1_Y + OV_CARD_H + 4), (x03 - 24, gy), (x06, gy), (x06, OV_ROW2_Y - 4)], eo.C_MUTED_3, dash="6 5"))
    # and to 08 (elbow): the travel times end at the sites.
    x08 = _col_x(4) + OV_CARD_W / 2
    parts.append(cy._polyline([(x03 + 24, OV_ROW1_Y + OV_CARD_H + 4), (x03 + 24, gy), (x08, gy), (x08, OV_ROW2_Y - 4)], eo.C_MUTED_3, dash="6 5"))
    parts.append(eo.text(x03 + 36, gy - 6, "sites_resolved", size=11, fill=eo.C_MUTED))

    fy = OV_H - OV_PAD - 50
    parts.append(eo.text(OV_PAD, fy + 16, "KEY TABLES", size=10, weight=700, fill=eo.C_MUTED_3, letter_spacing="1.6"))
    cx = OV_PAD + 130
    for c in ("poi_std", "sites_resolved", "ev_sites", "occupancy_profile", "demand_segments", "edges", "tt_cell_site"):
        chip_svg, cw = eo.chip(cx, fy + 6, c, fg=SLATE["accent"], bg=SLATE["tint"], mono_font=True, h=24)
        parts.append(chip_svg)
        cx += cw + 8
    parts.append(eo.text(OV_W - OV_PAD, fy + 16, "databrickslabs/geobrix  ·  built-in H3 and ST  ·  Serverless environment 6",
                         size=11, fill=eo.C_MUTED_3, anchor="end"))
    parts.append("</svg>")
    return "\n".join(parts)


def main():
    out_dir = os.path.join(_HERE, "..", "diagrams", SERIES)
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"{SERIES}-overview.svg")
    with open(path, "w", encoding="utf-8") as f:
        f.write(render_overview())
    print(f"wrote {path}")
    for num, nb in NOTEBOOKS.items():
        theme = THEMES[num]
        svg = ve.render_diagram(num, nb["title"], nb["subtitle"], f"{SERIES}  ·  Notebook {num}",
                                theme["accent"], theme["tint"], nb["stages"], nb["chips"], nb["note"])
        path = os.path.join(out_dir, f"{SERIES}-{num}.svg")
        with open(path, "w", encoding="utf-8") as f:
            f.write(svg)
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
