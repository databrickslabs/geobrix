"""Generate the diagrams of the h3-pixels-crop-yield series: one overview of the whole series, one per notebook, and the Lakeflow flow (an SVG each).

Reuses diagram_kit.py's layout (render_diagram, THEMES) and the eo-series / helios glyphs. Then PNGs with headless
Chrome and a whitespace crop, as in installation.py's docstring:

    python3 resources/images/generators/h3-pixels-crop-yield.py
    for n in overview 01 02 03 04 05 06 07 08 09 10; do
      "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless --disable-gpu --hide-scrollbars \
        --force-device-scale-factor=2 --window-size=1500,1060 \
        --screenshot=resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-$n.png \
        resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-$n.svg
    done
    # The Lakeflow bundle diagram (h3-pixels-crop-yield-lakeflow-flow.svg) renders the same way.
    python3 -c "
    from PIL import Image, ImageChops
    import glob
    for p in glob.glob('resources/images/diagrams/h3-pixels-crop-yield/h3-pixels-crop-yield-*.png'):
        img = Image.open(p).convert('RGB')
        bbox = ImageChops.difference(img, Image.new('RGB', img.size, (255,255,255))).getbbox()
        if bbox: img.crop(bbox).save(p)
    "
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
om = _load("orthomosaic", "orthomosaic.py")  # chip with a size, arrow_xy: the overview's primitives
eo, hel = ve.eo, ve.hel
Stage = ve.Stage
N = 10
SERIES = "h3-pixels-crop-yield"

# diagram_kit defines five accents; notebooks 6 to 10 get a green, a teal, an amber, an olive and a plum accent.
THEMES = dict(ve.THEMES)
THEMES[6] = {"accent": "#2E7D4F", "tint": "#DDEEE3"}
THEMES[7] = {"accent": "#1F7A8C", "tint": "#D9EEF2"}
THEMES[8] = {"accent": "#B26A00", "tint": "#FBEBD0"}
THEMES[9] = {"accent": "#5B7A1E", "tint": "#E8F0D2"}
THEMES[10] = {"accent": "#8A3F8F", "tint": "#F2E0F3"}


def g_table(cx, cy, color, tint, *, label):
    """Table icon sized to its real table name (eo.g_delta_table fits only short labels)."""
    w, h = max(110, int(len(label) * 6.9) + 26), 80
    x, y = cx - w / 2, cy - h / 2
    out = [f'<rect x="{x}" y="{y}" rx="8" ry="8" width="{w}" height="{h}" fill="{tint}" stroke="{color}" stroke-width="2"/>',
           f'<rect x="{x}" y="{y}" width="{w}" height="22" rx="8" ry="8" fill="{color}"/>',
           f'<rect x="{x}" y="{y + 12}" width="{w}" height="10" fill="{color}"/>',
           f'<text x="{cx}" y="{y + 16}" text-anchor="middle" font-family="ui-monospace, Menlo, monospace" '
           f'font-size="11" font-weight="700" fill="#FFFFFF">{label}</text>']
    for i in range(3):
        ry = y + 30 + i * 14
        out.append(f'<line x1="{x + 10}" y1="{ry}" x2="{x + w - 10}" y2="{ry}" stroke="{color}" stroke-opacity="0.45" stroke-width="1.4"/>')
    return "".join(out)


def g_folder(cx, cy, color, tint, *, label, exts):
    """Folder of files, like helios.g_cog_catalog but with its own label and file extensions."""
    fw, fh = 130, 90
    fx, fy, tab_w = cx - fw / 2, cy - fh / 2 + 4, 52
    out = [f'<path d="M {fx} {fy} H {fx + tab_w} L {fx + tab_w + 10} {fy - 14} H {fx + fw} V {fy + fh} '
           f'Q {fx + fw} {fy + fh + 8} {fx + fw - 8} {fy + fh + 8} H {fx + 8} Q {fx} {fy + fh + 8} {fx} {fy + fh} Z" '
           f'fill="{tint}" stroke="{color}" stroke-width="2" stroke-linejoin="round"/>']
    for dx, ext in zip((-36, -6, 24), exts):
        ex, ey, ew, eh, ear = cx + dx, fy + 32, 24, 30, 7
        out.append(f'<path d="M {ex} {ey} H {ex + ew - ear} L {ex + ew} {ey + ear} V {ey + eh} H {ex} Z" fill="#FFFFFF" stroke="{color}" stroke-width="1.4"/>'
                   f'<path d="M {ex + ew - ear} {ey} V {ey + ear} H {ex + ew}" fill="none" stroke="{color}" stroke-width="1.2"/>'
                   f'<text x="{ex + ew / 2}" y="{ey + eh - 8}" text-anchor="middle" font-family="ui-monospace, Menlo, monospace" '
                   f'font-size="8" font-weight="700" fill="{color}">{ext}</text>')
    out.append(f'<text x="{fx + 12}" y="{fy + 18}" font-family="Inter, sans-serif" font-size="9" font-weight="700" fill="{color}">{label}</text>')
    return "".join(out)


def _table(label):
    return lambda cx, cy, c, t: g_table(cx, cy, c, t, label=label)


def _folder(label, exts):
    return lambda cx, cy, c, t: g_folder(cx, cy, c, t, label=label, exts=exts)


NOTEBOOKS = {
    1: dict(title="Download", subtitle="Ten public sources for the AOI and seasons, staged once to a Volume",
            stages=[Stage(title="Public sources", subtitle="Stage IV, normals, gridMET, GRACE-DA, HLS, CSB, Sentinel-2, FTW, NASS, Census", chip_text="Downloader.download()", glyph=_folder("HTTPS files", (".nc", ".tif", ".zip"))),
                    Stage(title="Validate files", subtitle="Each file is read-checked; valid files are kept on a re-run", chip_text="Downloader.repair()", glyph=eo.g_clip_with_buffer),
                    Stage(title="Record the files", subtitle="One row per file with its path, size and validity", chip_text="downloads", glyph=_table("downloads"))],
            chips=["StageIvDownloader", "GridmetDownloader", "NclimgridDownloader", "GraceDaDownloader", "HlsDownloader", "CsbDownloader", "fetch_files"],
            note="databrickslabs/geobrix  ·  public datasets  ·  Python level"),
    2: dict(title="Fit a resolution", subtitle="Each dataset's pixel at the AOI → the coarsest H3 cell no larger than it",
            stages=[Stage(title="One tile per dataset", subtitle="Clipped to the AOI so the centre is at the AOI latitude", chip_text="gbx_rst_clip", glyph=eo.g_clip_with_buffer),
                    Stage(title="Centre pixel", subtitle="Geodesic area of the pixel at the tile centre", chip_text="gbx_rst_h3_fitresolution", glyph=eo.g_single_hex),
                    Stage(title="Record resolutions", subtitle="Res 7, 7, 6, 12 beside the pixel and cell areas", chip_text="dataset_resolutions", glyph=_table("dataset_resolutions"))],
            chips=["gbx_rst_clip", "gbx_rst_h3_fitresolution", "h3_pointash3", "h3_boundaryaswkb", "st_area"],
            note="databrickslabs/geobrix  ·  H3 average cell areas  ·  Python level"),
    3: dict(title="Datasets to H3", subtitle="One covering pass per dataset at its fitted resolution, then months",
            stages=[Stage(title="Source rasters", subtitle="NetCDF and COG tiles, cut to the area and retiled; Stage IV from file bytes", chip_text="netcdf_gbx · gbx_rst_fromfile", glyph=_folder("rasters", (".nc", ".tif", ".nc"))),
                    Stage(title="Covering", subtitle="Each pixel shared over the cells it overlaps, by area", chip_text="gbx_rst_h3_rastertogrid_partial", glyph=eo.g_dense_hex_grid),
                    Stage(title="Months and NDVI", subtitle="Daily sums and means per month; NDVI per August scene", chip_text="gbx_rst_mapalgebra", glyph=_table("h3_dataset_measures"))],
            chips=["gbx_rst_fromcontent", "gbx_rst_getsubdataset", "gbx_rst_retile", "gbx_rst_h3_rastertogrid_partial", "gbx_rst_mapalgebra"],
            note="databrickslabs/geobrix  ·  covering assignment  ·  Python level"),
    4: dict(title="Field polys to cells", subtitle="CSB corn polys to res-13 cells with edge and centroid distances",
            stages=[Stage(title="Load corn polys", subtitle="Corn per season, nearest the Story County centre; kept as field_polys", chip_text="gpkg_gbx", glyph=eo.g_polygon_ak),
                    Stage(title="Res-13 fill", subtitle="Cells whose centre is in the poly", chip_text="h3_polyfillash3", glyph=eo.g_dense_hex_grid),
                    Stage(title="Add distances", subtitle="Distance to the edge and to the centroid, in metres", chip_text="st_distance · st_boundary", glyph=_table("h3_field_cells"))],
            chips=["h3_polyfillash3", "h3_centeraswkb", "st_transform", "st_boundary", "st_distance"],
            note="databrickslabs/geobrix  ·  USDA CSB  ·  built-in H3 and ST"),
    5: dict(title="Field measures", subtitle="Link once, then raw, weighted and blended scores per field",
            stages=[Stage(title="Link cells", subtitle="h3_field_cell_links: parent cell, or exact overlap for straddle cells (they cross a parent edge)", chip_text="h3_toparent · h3_kring", glyph=eo.g_hex_grid),
                    Stage(title="Join and weight", subtitle="Key join and setback; h3_field_measures_weighted is the overlap-weighted mean", chip_text="h3_field_measures_perc", glyph=_table("h3_field_measures_perc")),
                    Stage(title="Blend per field", subtitle="Plain and edge-weighted field scores; August NDVI mean", chip_text="h3_field_measures_blended", glyph=_table("h3_field_measures_blended"))],
            chips=["h3_toparent", "h3_kring", "st_contains", "st_intersection", "st_area"],
            note="databrickslabs/geobrix  ·  built-in H3 and ST"),
    6: dict(title="Centroid baseline", subtitle="The pixel under the centroid and the NDVI zonal mean, beside the H3 scores",
            stages=[Stage(title="Field centroids", subtitle="One point per field and season", chip_text="field_polys", glyph=hel.g_map_pin),
                    Stage(title="Sample and zonal mean", subtitle="Source pixel per date; all-touched NDVI mean per scene", chip_text="gbx_rst_sample · gbx_rst_clip · gbx_rst_avg", glyph=eo.g_clip_with_buffer),
                    Stage(title="Compare with H3", subtitle="Gaps per attribute, interior fields apart", chip_text="h3_field_measures_centroid", glyph=_table("h3_field_measures_centroid"))],
            chips=["gbx_rst_sample", "gbx_rst_clip", "gbx_rst_avg", "gbx_rst_fromfile"],
            note="databrickslabs/geobrix  ·  current method baseline  ·  Python level"),
    7: dict(title="Score on the fly", subtitle="Field scores without the field-cell tables: interior chips plus band cells",
            stages=[Stage(title="Inset each field", subtitle="Setback and 30 m inset in EPSG:5070 give the interior and the band", chip_text="st_buffer · st_difference", glyph=eo.g_clip_with_buffer),
                    Stage(title="Interior and band", subtitle="Interior chips at each dataset resolution; band cells at res 13, linked once", chip_text="h3_tessellateaswkb · h3_polyfillash3", glyph=eo.g_dense_hex_grid),
                    Stage(title="Score and combine", subtitle="Plain and edge-weighted scores, checked against notebook 05", chip_text="h3_field_scores_otf", glyph=_table("h3_field_scores_otf"))],
            chips=["h3_tessellateaswkb", "h3_polyfillash3", "st_makevalid", "st_buffer", "st_difference"],
            note="databrickslabs/geobrix  ·  built-in H3 and ST"),
    8: dict(title="Detect fields", subtitle="Field outlines from two Sentinel-2 dates with the FTW model, compared with CSB",
            stages=[Stage(title="Two dates per tile", subtitle="A planting and a harvest scene, cut to windows; clouds masked with the SCL", chip_text="sentinel2_scenes", glyph=eo.g_raster_scene),
                    Stage(title="Segment", subtitle="Eight bands per chip through the ONNX model; field pixels become polygons", chip_text="gbx.models.segment_raster", glyph=eo.g_multiband_tile),
                    Stage(title="Dedupe and compare", subtitle="One polygon per field; IoU match against CSB and FTW's published fields", chip_text="field_polys_ftw · field_match", glyph=eo.g_polygon_ak)],
            chips=["segment_raster", "h3_coverash3", "st_makevalid", "st_intersection", "st_area"],
            note="databrickslabs/geobrix  ·  Fields of The World (CC-BY-4.0)  ·  Python level"),
    9: dict(title="Train the yield forecaster", subtitle="County features and NASS yields to walk-forward forecasts and a registered Unity Catalog model with an interval",
            stages=[Stage(title="Features and label", subtitle="Seven field scores averaged per county by area; the NASS corn yields of 2022 to 2025 are the labels", chip_text="county_features", glyph=_table("county_features")),
                    Stage(title="Walk-forward forecasts", subtitle="Each season from the seasons before it; four baselines and three models; the history stops where an older season stops helping", chip_text="yield_forecast_skill", glyph=ve.g_layers),
                    Stage(title="Log and register", subtitle="One MLflow run per model; the chosen one is refit, returns p10, p50 and p90, and gets the alias champion", chip_text="mlflow.pyfunc.log_model", glyph=_table("crop_yield_model"))],
            chips=["LeaveOneGroupOut", "HistGradientBoostingRegressor", "mlflow.pyfunc.log_model", "set_registered_model_alias"],
            note="databrickslabs/geobrix  ·  MLflow  ·  Unity Catalog"),
    10: dict(title="Score every field", subtitle="The champion applied to every field and season, county and field maps, and a 2026 forecast",
             stages=[Stage(title="Load the champion", subtitle="The version the alias names, with its seven features read from the signature", chip_text="mlflow.pyfunc.load_model", glyph=_table("crop_yield_model")),
                     Stage(title="Score the fields", subtitle="Predicted yield with p10 and p90 per field and season; the county mean is checked against NASS", chip_text="field_yield_pred", glyph=_table("field_yield_pred")),
                     Stage(title="Map and forecast", subtitle="County and field maps; 2026 forecast for each history length beside NASS's own", chip_text="yield_forecast", glyph=eo.g_polygon_ak)],
             chips=["mlflow.pyfunc.load_model", "get_model_version_by_alias", "write_field_archive", "show_pmtiles_choropleth"],
             note="databrickslabs/geobrix  ·  MLflow  ·  Python level"),
}


# The Lakeflow bundle: one job of six tasks. Six cards need a narrower arrow than the notebooks' three.
LAKEFLOW = dict(
    badge="LF", title="Lakeflow bundle",
    subtitle="One job of six tasks: land, a pipeline for the layer, fields and scores, then train, score, tiles and validate",
    series=f"{SERIES}  ·  Lakeflow SDP",
    accent="#2B5FA8", tint="#DCE8F7",
    stages=[Stage(title="Land", subtitle="Stages the inputs to a Volume; a held season is skipped", chip_text="land", glyph=_folder("Volume", (".nc", ".tif", ".zip"))),
            Stage(title="Pipeline", subtitle="Inventories, the H3 layer, field polys, scores and features", chip_text="Lakeflow SDP", glyph=eo.g_hex_grid),
            Stage(title="Train", subtitle="Walk-forward forecaster; UC model with the alias champion", chip_text="train", glyph=_table("crop_yield_model")),
            Stage(title="Score", subtitle="Field and county predictions with p10 and p90; the 2026 forecast", chip_text="score", glyph=_table("field_yield_pred")),
            Stage(title="Tiles", subtitle="The predicted yield of every field as a PMTiles map", chip_text="tiles", glyph=eo.g_polygon_ak),
            Stage(title="Validate", subtitle="Checks the tables, the model and the map against the run", chip_text="validate", glyph=_table("12 checks"))],
    chips=["field_polys", "h3_dataset_measures", "h3_field_scores_otf", "field_features", "crop_yield_model", "field_yield_pred"],
    note="databrickslabs/geobrix  ·  Python level  ·  Serverless",
)


# --- Overview of the whole series --------------------------------------------------------------------------------
# Three rows. Row 1: config_nb and the build of the layer (01 to 05). Row 2: 07 (all of Iowa), 09, 10, and 06, the
# baseline compared with 05; 08 (optional) feeds 07. Row 3: the helper notebook and the Lakeflow bundle.

OV_W, OV_PAD, OV_COLS, OV_GAP = 1480, 36, 6, 40
OV_CARD_W = (OV_W - 2 * OV_PAD - (OV_COLS - 1) * OV_GAP) // OV_COLS
OV_CARD_H = 270
OV_ROW1_Y = OV_PAD + 96 + 28
OV_ROW2_Y = OV_ROW1_Y + OV_CARD_H + 64
OV_ROW3_Y = OV_ROW2_Y + OV_CARD_H + 40
OV_ROW3_H = 112
OV_H = OV_ROW3_Y + OV_ROW3_H + 28 + 50 + OV_PAD
SLATE = {"accent": "#334155", "tint": "#E7EAEE"}


def g_config(cx, cy, color, tint):
    """Settings panel: three labelled rows."""
    w, h = 170, 112
    x, y = cx - w / 2, cy - h / 2
    out = [f'<rect x="{x}" y="{y}" rx="10" ry="10" width="{w}" height="{h}" fill="{tint}" stroke="{color}" stroke-width="2"/>']
    for i, lbl in enumerate(("catalog · schema", "AOI · SEASONS", "tables · paths")):
        ry = y + 26 + i * 30
        out.append(f'<circle cx="{x + 18}" cy="{ry}" r="4.5" fill="{color}"/>'
                   f'<text x="{x + 32}" y="{ry + 4}" font-family="ui-monospace, Menlo, monospace" font-size="12" '
                   f'font-weight="600" fill="{color}">{lbl}</text>')
    return "".join(out)


def _col_x(col):
    return OV_PAD + col * (OV_CARD_W + OV_GAP)


def _wrap(s, max_chars):
    lines, cur = [], ""
    for word in s.split():
        test = f"{cur} {word}".strip()
        if len(test) > max_chars and cur:
            lines.append(cur)
            cur = word
        else:
            cur = test
    return lines + [cur] if cur else lines


def _ov_card(x, y, w, h, num, title, caption, chip_text, theme, glyph=None, dashed=False):
    """A series card: glyph, '01  Title', up to four caption lines and a chip of the table it writes."""
    acc, tint = theme["accent"], theme["tint"]
    ds = ' stroke-dasharray="6 5"' if dashed else ""
    out = [f'<rect x="{x}" y="{y}" rx="14" ry="14" width="{w}" height="{h}" fill="#FFFFFF" stroke="{acc if dashed else eo.C_BORDER}" '
           f'stroke-width="{1.6 if dashed else 1}"{ds} filter="url(#card-shadow)"/>',
           eo.top_stripe(x, y, w, acc)]
    if glyph:
        out.append(f'<g transform="translate({x + w / 2},{y + 68}) scale(0.52)">{glyph(0, 0, acc, tint)}</g>')
    ty = y + 144
    label = f'<tspan fill="{acc}" font-weight="900">{num}  </tspan>' if num else ""
    out.append(f'<text x="{x + w / 2}" y="{ty}" text-anchor="middle" font-family="Inter, sans-serif" font-size="16" '
               f'font-weight="800" fill="{eo.C_INK}">{label}{eo.esc(title)}</text>')
    for i, line in enumerate(_wrap(caption, int((w - 24) / 6.4))[:4]):
        out.append(f'<text x="{x + w / 2}" y="{ty + 24 + i * 16}" text-anchor="middle" font-family="Inter, sans-serif" '
                   f'font-size="12" fill="{eo.C_MUTED}">{eo.esc(line)}</text>')
    chip_svg, cw = om.chip(0, 0, chip_text, fg=acc, bg=tint, mono_font=True, h=22, size=10.5)
    out.append(f'<g transform="translate({x + (w - cw) / 2},{y + h - 34})">{chip_svg}</g>')
    return "".join(out)


def _polyline(points, color, *, dash=None, width=2.4):
    """Right-angle connector; the last segment ends in an arrow head."""
    ds = f' stroke-dasharray="{dash}"' if dash else ""
    head_from, tip = points[-2], points[-1]
    path = " ".join(f"{x:.1f},{y:.1f}" for x, y in points[:-1])
    out = [f'<polyline points="{path} {head_from[0]:.1f},{head_from[1]:.1f}" fill="none" stroke="{color}" '
           f'stroke-width="{width}" stroke-linecap="round" stroke-linejoin="round"{ds}/>',
           om.arrow_xy(head_from[0], head_from[1], tip[0], tip[1], color=color, dash=dash, width=width)]
    return "".join(out)


def render_overview():
    th = THEMES
    row1 = [(None, "config_nb", "Shared setup and helpers, run by every notebook with %run", "%run ./config_nb", SLATE, g_config),
            ("01", "Download", "Ten public sources for the AOI and seasons, staged once to a Volume", "downloads", th[1], _folder("HTTPS files", (".nc", ".tif", ".zip"))),
            ("02", "Fit a resolution", "The coarsest H3 cell no larger than each dataset's pixel", "dataset_resolutions", th[2], eo.g_single_hex),
            ("03", "Datasets to H3", "Each dataset on H3 at its fitted resolution, by month", "h3_dataset_measures", th[3], eo.g_dense_hex_grid),
            ("04", "Field polys to cells", "CSB corn polys to res-13 cells with edge distances", "h3_field_cells", th[4], eo.g_polygon_ak),
            ("05", "Field measures", "Link, weight and blend into a score per field", "h3_field_measures_blended", th[5], _table("field scores"))]
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {OV_W} {OV_H}" width="{OV_W}" height="{OV_H}" '
        f'style="font-family: Inter, -apple-system, system-ui, sans-serif;">',
        '<defs><filter id="card-shadow" x="-5%" y="-5%" width="110%" height="115%">'
        '<feDropShadow dx="0" dy="2" stdDeviation="6" flood-color="#0F1B2A" flood-opacity="0.08"/></filter>'
        '<linearGradient id="bg" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#FAFBFC"/>'
        '<stop offset="1" stop-color="#F1F4F8"/></linearGradient></defs>',
        f'<rect x="0" y="0" width="{OV_W}" height="{OV_H}" fill="url(#bg)"/>']
    # The shared header draws against the notebook canvas width, which equals OV_W.
    parts.append(ve.render_header_generic(
        "OV", "H3 Pixels (Crop Yield) — Iowa corn, from open datasets to a yield forecast",
        "config_nb → 01 to 05 build the layer and field scores → 07 scores all of Iowa → 09 trains → 10 scores and forecasts",
        f"{SERIES}  ·  Overview", SLATE["accent"]))
    # Legend, upper right under the series pill.
    lx, ly = OV_W - OV_PAD - 250, OV_PAD + 50
    parts.append(om.arrow_xy(lx, ly + 8, lx + 34, ly + 8, color=eo.C_MUTED_3, width=2.4))
    parts.append(eo.text(lx + 44, ly + 12, "Runs in order", size=11, fill=eo.C_MUTED))
    parts.append(om.arrow_xy(lx, ly + 32, lx + 34, ly + 32, color=eo.C_MUTED_3, dash="5 4", width=2.4))
    parts.append(eo.text(lx + 44, ly + 36, "Optional, a helper or a comparison", size=11, fill=eo.C_MUTED))

    # Row 1.
    for col, (num, title, cap, chip_text, theme, glyph) in enumerate(row1):
        parts.append(_ov_card(_col_x(col), OV_ROW1_Y, OV_CARD_W, OV_CARD_H, num, title, cap, chip_text, theme, glyph))
        if col < OV_COLS - 1:
            parts.append(eo.arrow(_col_x(col) + OV_CARD_W + 6, OV_ROW1_Y + OV_CARD_H / 2 - 20,
                                  _col_x(col + 1) - 6, color=eo.C_MUTED_3))

    # Row 2: 08 (optional) feeds 07; 07 -> 09 -> 10; 06 sits under 05.
    row2 = {0: ("08", "Detect fields", "Optional: field outlines from Sentinel-2 with the FTW model, scored by 07", "field_polys_ftw", th[8], eo.g_raster_scene, True),
            1: ("07", "Score on the fly", "The same scores for any table of field polys, so all of Iowa", "h3_field_scores_otf", th[7], eo.g_clip_with_buffer, False),
            2: ("09", "Train the forecaster", "Walk-forward county yield forecaster, registered in Unity Catalog", "crop_yield_model", th[9], ve.g_layers, False),
            3: ("10", "Score every field", "Field and county yields with p10 and p90, maps, a 2026 forecast", "field_yield_pred", th[10], _table("field_yield_pred"), False),
            5: ("06", "Centroid baseline", "The pixel under the centroid, compared with the H3 scores of 05", "h3_field_measures_centroid", th[6], hel.g_map_pin, True)}
    for col, (num, title, cap, chip_text, theme, glyph, dashed) in row2.items():
        parts.append(_ov_card(_col_x(col), OV_ROW2_Y, OV_CARD_W, OV_CARD_H, num, title, cap, chip_text, theme, glyph, dashed))
    mid2 = OV_ROW2_Y + OV_CARD_H / 2 - 20
    parts.append(om.arrow_xy(_col_x(0) + OV_CARD_W + 4, mid2, _col_x(1) - 4, mid2, color=th[8]["accent"], dash="6 5", width=2.4))
    for col in (1, 2):
        parts.append(eo.arrow(_col_x(col) + OV_CARD_W + 6, mid2, _col_x(col + 1) - 6, color=eo.C_MUTED_3))
    # 05 down to 06, dashed: a comparison, not a prerequisite.
    x05 = _col_x(5) + OV_CARD_W / 2
    parts.append(om.arrow_xy(x05, OV_ROW1_Y + OV_CARD_H + 4, x05, OV_ROW2_Y - 4, color=th[6]["accent"], dash="6 5", width=2.4))
    parts.append(eo.text(x05 + 12, OV_ROW1_Y + OV_CARD_H + 36, "compare", size=11, fill=eo.C_MUTED))
    # 04 to 07: the layer and any table of field polys, so 07 replaces 05 for a whole state.
    x04 = _col_x(4) + OV_CARD_W / 2
    x07 = _col_x(1) + OV_CARD_W / 2
    gy = OV_ROW1_Y + OV_CARD_H + 32
    parts.append(_polyline([(x04, OV_ROW1_Y + OV_CARD_H + 4), (x04, gy), (x07, gy), (x07, OV_ROW2_Y - 4)], eo.C_MUTED_3))
    parts.append(eo.text((x04 + x07) / 2, gy - 8, "any table of field polys: 07 replaces 05 for all of Iowa", size=11, fill=eo.C_MUTED, anchor="middle"))

    # Row 3: the helper notebook under 09 and 10, and the Lakeflow bundle.
    fx, fw = _col_x(2), 2 * OV_CARD_W + OV_GAP
    parts.append(_row3_card(fx, fw, "forecast_nb", "Helpers for 09 and 10: walk-forward splits, baselines, models and the history rule.",
                            "%run ./forecast_nb", SLATE, dashed=True))
    for col in (2, 3):
        cx = _col_x(col) + OV_CARD_W / 2
        parts.append(om.arrow_xy(cx, OV_ROW3_Y - 4, cx, OV_ROW2_Y + OV_CARD_H + 4, color=SLATE["accent"], dash="6 5", width=2.4))
    lx0, lw = _col_x(4), 2 * OV_CARD_W + OV_GAP
    parts.append(_row3_card(lx0, lw, "Lakeflow bundle", "The same flow as one job of six tasks around a Lakeflow pipeline, in lakeflow/.",
                            "Serverless", LAKEFLOW_THEME, dashed=True))

    # Footer.
    fy = OV_H - OV_PAD - 50
    parts.append(eo.text(OV_PAD, fy + 16, "KEY TABLES", size=10, weight=700, fill=eo.C_MUTED_3, letter_spacing="1.6"))
    cx = OV_PAD + 130
    for c in ("field_polys", "h3_dataset_measures", "h3_field_scores_otf", "county_features", "crop_yield_model", "field_yield_pred"):
        chip_svg, cw = eo.chip(cx, fy + 6, c, fg=SLATE["accent"], bg=SLATE["tint"], mono_font=True, h=24)
        parts.append(chip_svg)
        cx += cw + 8
    parts.append(eo.text(OV_W - OV_PAD, fy + 16, "databrickslabs/geobrix  ·  built-in H3 and ST  ·  Python level  ·  Serverless",
                         size=11, fill=eo.C_MUTED_3, anchor="end"))
    parts.append("</svg>")
    return "\n".join(parts)


LAKEFLOW_THEME = {"accent": LAKEFLOW["accent"], "tint": LAKEFLOW["tint"]}


def _row3_card(x, w, title, caption, chip_text, theme, *, dashed=True):
    """A wide, short card for the helper notebook and the Lakeflow bundle."""
    acc, tint = theme["accent"], theme["tint"]
    h = OV_ROW3_H
    out = [f'<rect x="{x}" y="{OV_ROW3_Y}" rx="14" ry="14" width="{w}" height="{h}" fill="#FFFFFF" stroke="{acc}" '
           f'stroke-width="1.6" stroke-dasharray="6 5" filter="url(#card-shadow)"/>',
           eo.top_stripe(x, OV_ROW3_Y, w, acc),
           eo.text(x + 20, OV_ROW3_Y + 38, title, size=16, weight=800, fill=eo.C_INK)]
    for i, line in enumerate(_wrap(caption, int((w - 40) / 6.4))[:2]):
        out.append(eo.text(x + 20, OV_ROW3_Y + 62 + i * 16, line, size=12, fill=eo.C_MUTED))
    chip_svg, cw = om.chip(0, 0, chip_text, fg=acc, bg=tint, mono_font=True, h=22, size=10.5)
    out.append(f'<g transform="translate({x + w - cw - 20},{OV_ROW3_Y + 20})">{chip_svg}</g>')
    return "".join(out)


def main():
    out_dir = os.path.join(_HERE, "..", "diagrams", SERIES)
    os.makedirs(out_dir, exist_ok=True)
    lf = LAKEFLOW
    footer, arrow_w = ve.render_footer_generic, ve.ARROW_W
    # The Lakeflow diagram has six cards (the notebooks' three keep 56), and its footer chips are tables, not functions.
    ve.ARROW_W = 32
    ve.render_footer_generic = lambda chips, accent, tint, note: footer(chips, accent, tint, note, label="KEY TABLES")
    try:
        svg = ve.render_diagram(lf["badge"], lf["title"], lf["subtitle"], lf["series"], lf["accent"], lf["tint"],
                                lf["stages"], lf["chips"], lf["note"])
    finally:
        ve.ARROW_W, ve.render_footer_generic = arrow_w, footer
    path = os.path.join(out_dir, f"{SERIES}-lakeflow-flow.svg")
    with open(path, "w", encoding="utf-8") as f:
        f.write(svg)
    print(f"wrote {path}")
    path = os.path.join(out_dir, f"{SERIES}-overview.svg")
    with open(path, "w", encoding="utf-8") as f:
        f.write(render_overview())
    print(f"wrote {path}")
    for num, nb in NOTEBOOKS.items():
        theme = THEMES[num]
        svg = ve.render_diagram(f"{num:02d}", nb["title"], nb["subtitle"], f"{SERIES}  ·  Notebook {num} of {N}",
                                theme["accent"], theme["tint"], nb["stages"], nb["chips"], nb["note"])
        path = os.path.join(out_dir, f"{SERIES}-{num:02d}.svg")
        with open(path, "w", encoding="utf-8") as f:
            f.write(svg)
        print(f"wrote {path}")


if __name__ == "__main__":
    main()
