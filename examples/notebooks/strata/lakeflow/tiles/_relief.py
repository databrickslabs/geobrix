"""Shaded relief and remote-sensing views of the two leases, made by GeoBrix: the plan, the colour tables and the GeoBrix chains.

Pure frame builders and text, so a host test runs them; `relief_task.py` runs them on Databricks. Every pixel of every output
is GeoBrix's (`gbx_rst_*`); the numpy in `_relief_oracle.py` only checks them.

| tileset | what | source | zooms | table |
|---|---|---|---|---|
| `relief` | multidirectional hillshade times a hypsometric colour, over the escarpment window (Lease B and the ring around its pad) | 3DEP 1 m | 8-16 | `tiles_webp` |
| `relief_basin` | the same over the whole basin | 3DEP 10 m (`dem_10m.cog`) | 8-12 | `tiles_webp` |
| `relief_naip` | the hillshade times the NAIP picture (the drape) | NAIP 2024 over Lease B, on the 1 m DEM grid | 10-16 | `tiles_webp` |
| `cir_2012`, `cir_2024` | false-colour infrared: NAIP bands 4, 1, 2 as red, green, blue | NAIP over Lease A and Lease B, 1 km around each | 10-16 | `tiles_webp` |
| `ndvi_2012`, `ndvi_2024` | NDVI of NAIP (bands 1 red, 4 near-infrared) through a colour ramp | NAIP over Lease A and Lease B | 10-16 | `tiles_webp` |
| `lrm` | Lease A's local relief (the 1 m DEM less its 30 m average) through a colour ramp, times the hillshade | 3DEP 1 m | 14-17 | `tiles_webp` |
| `lrm_naip` | the local relief colour over NAIP 2024, times the hillshade | 3DEP 1 m, NAIP 2024 | 14-17 | `tiles_webp` |

The hillshade is in metres over metres: the DEMs are in UTM zone 13N (EPSG:26913) with heights in metres, and `xscale` and
`yscale` are NULL, so `gbx_rst_hillshade` takes the scale from the CRS (1). `z_factor` 1 is the true relief.

The blend is a soft multiply: `colour * (lift + (1 - lift) * shade) / (lift + (1 - lift) * flat)`, with `shade` the hillshade
over 255 and `flat` the hillshade of flat ground (1 + 254 sin(altitude), over 255). Flat ground keeps its colour, a lit slope is
brighter and a slope in shadow darker, down to `lift` of the colour. `gbx_rst_mapalgebra` does it band by band and
`gbx_rst_frombands` stacks the bands.
"""

import json
import math
from collections import namedtuple

from pyspark.sql import functions as F
from tiles._terrain import Raw, call, lit, window_placeholder  # noqa: F401 (lit is part of the call text helpers)

UTM = "EPSG:26913"
# a lower sun than the usual 45 degrees: Lease B's fans and terraces climb a few percent, and a sun at 35 degrees shades them more
AZIMUTH, ALTITUDE, Z_FACTOR, VARIANT = 315.0, 35.0, 1.0, "multidirectional"
# the hillshade of flat ground, as a byte: GDAL writes 1 + 254 * cos(incidence), and flat ground meets every sun at the altitude
FLAT = 1.0 + 254.0 * math.sin(math.radians(ALTITUDE))
LIFT_RELIEF = 0.2  # a slope in full shadow keeps a fifth of its colour
LIFT_NAIP = 0.45  # the photograph keeps more: its own shadows are already in it
CIR_BANDS = (4, 1, 2)  # NAIP bands: 1 red, 2 green, 3 blue, 4 near-infrared
RED_BAND, NIR_BAND = 1, 4
PRODUCT_RES_M = 1.0  # the grid of the lease products: z16 draws 2 m pixels here, so 1 m is finer than any tile asks

Layer = namedtuple("Layer", "name table zmin zmax parent low_res description attribution")
WEBP = "tiles_webp"
NAIP_ATTR = "USDA Farm Production and Conservation Business Center, NAIP"
DEM_ATTR = "USGS 3D Elevation Program"
LAYERS = (
    # parent: the zoom whose tiles each get a job; low_res: the pixel size (m) the zooms below it are read at, from an overview
    Layer("relief", WEBP, 8, 16, 14, 8.0, "Shaded relief of Lease B from the 3DEP 1 m DEM: a multidirectional hillshade times a hypsometric colour", DEM_ATTR),
    Layer("relief_basin", WEBP, 8, 12, 11, 100.0, "Shaded relief of the basin from the 3DEP 10 m DEM: a multidirectional hillshade times a hypsometric colour", DEM_ATTR),
    Layer("relief_naip", WEBP, 10, 16, 15, 8.0, "NAIP 2024 over Lease B times the multidirectional hillshade of the 3DEP 1 m DEM", f"{NAIP_ATTR}; {DEM_ATTR}"),
    Layer("cir_2012", WEBP, 10, 16, 15, 8.0, "False-colour infrared of NAIP 2012 (bands 4, 1, 2 as red, green, blue) over Lease A and Lease B", NAIP_ATTR),
    Layer("cir_2024", WEBP, 10, 16, 15, 8.0, "False-colour infrared of NAIP 2024 (bands 4, 1, 2 as red, green, blue) over Lease A and Lease B", NAIP_ATTR),
    Layer("ndvi_2012", WEBP, 10, 16, 15, 8.0, "NDVI of NAIP 2012 (red band 1, near-infrared band 4) through a colour ramp, over Lease A and Lease B", NAIP_ATTR),
    Layer("ndvi_2024", WEBP, 10, 16, 15, 8.0, "NDVI of NAIP 2024 (red band 1, near-infrared band 4) through a colour ramp, over Lease A and Lease B", NAIP_ATTR),
    Layer("lrm", WEBP, 14, 17, 15, 4.0, "Local relief of Lease A from the 3DEP 1 m DEM (the DEM less its 30 m average) through a colour ramp, times a multidirectional hillshade", DEM_ATTR),
    Layer("lrm_naip", WEBP, 14, 17, 15, 4.0, "The local relief colour of Lease A over NAIP 2024, times a multidirectional hillshade of the 3DEP 1 m DEM", f"{NAIP_ATTR}; {DEM_ATTR}"),
)
BY_NAME = {lay.name: lay for lay in LAYERS}
LAYER_TABLE = "raster_layers"  # one row for each tileset of this task, with the GeoBrix call that made it

# --- colour tables (gdaldem colour-file text, for gbx_rst_color_relief) -------------------------------------------------------

# Heights in metres: the river and the basin floor (600-800 m) green, the breaks of the Pecos River and the flat of the two leases
# (800-1000 m) olive through sand to tan, the ground above them (1000-1500 m) rust to brown, the Delaware Mountains (1500-2000 m)
# brown, and the Guadalupe peaks (to 2660 m) pale. The stops are closest where Lease B lies (830-900 m), so its relief has colour of
# its own.
HYPSO_STOPS = (
    (600, (98, 132, 92)),
    (780, (122, 148, 100)),
    (820, (142, 160, 112)),
    (840, (164, 172, 118)),
    (860, (190, 184, 126)),
    (880, (212, 196, 140)),
    (900, (226, 204, 150)),
    (925, (230, 200, 138)),
    (950, (224, 188, 124)),
    (990, (212, 172, 112)),
    (1100, (200, 154, 102)),
    (1300, (182, 134, 92)),
    (1500, (164, 118, 84)),
    (1800, (146, 102, 76)),
    (2000, (138, 110, 96)),
    (2300, (178, 166, 158)),
    (2700, (240, 236, 232)),
)

# NDVI: one ramp for both vintages, so the years compare honestly (NDVI is a ratio of the flight's own bands, so the two are on one
# scale), with its stops at the percentiles of NAIP's NDVI over both leases and both flights (each lease and flight weighted the
# same; read at 2 m inside the lease polygons): p2 -0.075, p25 -0.055, p50 -0.035, p75 0.015, p90 0.12, p95 0.235, p98 0.36.
# 0 is the bare-soil anchor. Desert ground sits from -0.08 to 0, so it spreads over three browns to sand instead of one; sparse
# scrub is cream to pale yellow-green, and the 2012 flight's green draws and fields reach the greens. Water and shadow are grey.
NDVI_STOPS = (
    (-1.0, (40, 44, 64)),
    (-0.075, (96, 84, 80)),
    (-0.055, (138, 112, 92)),
    (-0.035, (172, 142, 108)),
    (0.0, (204, 176, 130)),
    (0.015, (226, 204, 148)),
    (0.12, (214, 222, 138)),
    (0.235, (160, 198, 96)),
    (0.36, (88, 164, 72)),
    (0.6, (30, 120, 52)),
    (1.0, (0, 60, 30)),
)



def color_table(stops):
    """The `gdaldem` colour table text of `stops` ((value, (r, g, b)), ...): opaque, and NoData clear (`nv 0 0 0 0`)."""
    lines = ["nv 0 0 0 0"] + [f"{v:g} {r} {g} {b} 255" for v, (r, g, b) in stops]
    return "\n".join(lines)


def hypso_table():
    return color_table(HYPSO_STOPS)


def ndvi_table():
    return color_table(NDVI_STOPS)


# --- the GeoBrix chains --------------------------------------------------------------------------------------------------------


def blend_coefficients(lift, flat=FLAT):
    """`(a, k)` of the soft multiply `colour * (a + k * hillshade)`: flat ground (`flat`) gives 1, a hillshade of 0 gives `lift` / (flat share)."""
    d = lift * 255.0 + (1.0 - lift) * flat
    return lift * 255.0 / d, (1.0 - lift) / d


def blend_expression(lift, band):
    """The `gbx_rst_mapalgebra` envelope of one colour band: band `band` of tile A (the colour) times the shade of tile B
    (the hillshade), kept in 1-255 so 0 stays NoData."""
    a, k = blend_coefficients(lift)
    return json.dumps({"calc": f"max(1, min(255, A * ({a:.6f} + {k:.8f} * B)))", "A_index": 0, "A_band": int(band), "B_index": 1, "B_band": 1})


def hillshade_col(dem):
    """`gbx_rst_hillshade` of a DEM tile column: multidirectional, the scale from the CRS (metres over metres)."""
    from databricks.labs.gbx.rasterx import functions as rx

    return rx.rst_hillshade(dem, F.lit(AZIMUTH), F.lit(ALTITUDE), F.lit(Z_FACTOR), None, None, F.lit(VARIANT))


def shaded(colour, shade, lift, bands=(1, 2, 3)):
    """The colour tile column times the hillshade tile column (same grid), band by band, as a Byte RGB tile with NoData 0."""
    from databricks.labs.gbx.rasterx import functions as rx

    chans = [rx.rst_mapalgebra(F.array(colour, shade), F.lit(blend_expression(lift, b))) for b in bands]
    return rx.rst_initnodata(rx.rst_gdal(rx.rst_frombands(F.array(*chans)), F.lit("set-type --output-data-type=Byte")))


def relief_op(dem):
    """The relief of a DEM tile column: its hypsometric colour (`gbx_rst_color_relief`) times its hillshade."""
    from databricks.labs.gbx.rasterx import functions as rx

    return shaded(rx.rst_color_relief(dem, F.lit(hypso_table())), hillshade_col(dem), LIFT_RELIEF)


def drape_op(picture_path, res=1.0, crs=UTM):
    """The drape on a DEM tile column: the NAIP picture's window under the tile, read at `res` and put on the tile's grid
    (`gbx_rst_align_to`), times the tile's hillshade. NoData where the picture does not reach."""
    from databricks.labs.gbx.rasterx import functions as rx

    def op(dem):
        pic = rx.rst_align_to(rx.rst_fromfile(F.lit(picture_path), None, rx.rst_boundingbox(dem), F.lit(crs), F.lit(float(res))), dem)
        return shaded(pic, hillshade_col(dem), LIFT_NAIP)

    return op


def stretch_expression(lo, hi, band):
    """The `gbx_rst_mapalgebra` envelope that stretches band `band` of tile A linearly from `lo` to `hi` onto 1-255 (0 stays NoData)."""
    return json.dumps({"calc": f"max(1, min(255, (A - {float(lo):g}) * {255.0 / (float(hi) - float(lo)):.6f}))", "A_index": 0, "A_band": int(band)})


def percentiles_of(counts, lo_pct=2.0, hi_pct=98.0):
    """`(lo, hi)`: the two percentiles of a Byte band from the counts of its 256 one-value buckets (`gbx_rst_histogram(t, 256, 0, 256)`)."""
    total = float(sum(counts))
    if total <= 0:
        raise ValueError("the band has no valid pixel. Fix: read a window of the picture that holds data.")
    out, run, want = [], 0.0, [lo_pct / 100.0 * total, hi_pct / 100.0 * total]
    for value, n in enumerate(counts):
        run += n
        while want and run >= want[0]:
            out.append(float(value))
            want.pop(0)
    lo, hi = out[0], out[1]
    return (lo, hi) if hi > lo else (lo, lo + 1.0)


def cir_op(stretch):
    """The false-colour infrared of a NAIP tile column: bands 4, 1, 2 (near-infrared, red, green) as red, green and blue, each
    stretched linearly between `stretch[band] = (lo, hi)` (the same stretch for every tile of a tileset, so tiles meet with no seam)."""
    from databricks.labs.gbx.rasterx import functions as rx

    def op(w):
        chans = [rx.rst_mapalgebra(F.array(w), F.lit(stretch_expression(*stretch[b], b))) for b in CIR_BANDS]
        return rx.rst_initnodata(rx.rst_gdal(rx.rst_frombands(F.array(*chans)), F.lit("set-type --output-data-type=Byte")))

    return op


def ndvi_op(w):
    """The NDVI colour of a NAIP tile column: `gbx_rst_ndvi` (red band 1, near-infrared band 4) through the NDVI ramp, RGBA."""
    from databricks.labs.gbx.rasterx import functions as rx

    return rx.rst_color_relief(rx.rst_ndvi(w, F.lit(RED_BAND), F.lit(NIR_BAND)), F.lit(ndvi_table()))


# --- the local relief model (Lease A's lidar micro-relief) ---------------------------------------------------------------------

# The local relief: the 1 m DEM less a smoothed DEM, so the dunes and the slope of the basin go and what is left is the ground's
# own detail, a few decimetres to a metre: pad rims and cuts, roads, pits, berms and the draws. The smooth is the DEM averaged to
# LRM_SMOOTH_M and taken back to 1 m (`gbx_rst_resample_to_res`, average then bilinear): a box filter of about that width.
LRM_SMOOTH_M = 30.0
LRM_ZOOMS = (14, 17)
LRM_MARGIN_M = 1000.0  # around Lease A
LRM_LIFT = 0.35  # the hillshade under the local relief colour keeps the ground's form
LRM_NEUTRAL = 242.0  # the ramp's pale middle: over the photo the colour multiplies it, so this leaves the photo as it is
# metres above (+) and below (-) the smoothed ground: cool for a cut or a draw, warm for a rim, a berm or a pile. Pale within
# 0.1 m, so the smallest mounds of the scrub stay quiet and a flat pad reads as one pale rectangle with a sharp rim; the colour is
# full from 0.3 m, where pad cuts, berms and road ditches are
LRM_STOPS = (
    (-1.5, (24, 58, 120)),
    (-0.8, (44, 104, 168)),
    (-0.3, (120, 165, 205)),
    (-0.1, (222, 230, 234)),
    (0.0, (242, 242, 242)),
    (0.1, (240, 230, 214)),
    (0.3, (226, 166, 108)),
    (0.8, (196, 104, 56)),
    (1.5, (128, 44, 30)),
)
LRM_LEGEND = [{"m": v, "rgb": list(c)} for v, c in LRM_STOPS]


def lrm_table():
    return color_table(LRM_STOPS)


def smooth_op(dem, res=LRM_SMOOTH_M):
    """The smoothed DEM a local relief is taken from: the DEM tile column averaged to `res` (`gbx_rst_resample_to_res`)."""
    from databricks.labs.gbx.rasterx import functions as rx

    return rx.rst_resample_to_res(dem, F.lit(float(res)), F.lit(float(res)), F.lit("average"))


def lrm_col(dem, smooth_path, read_wkt, crs=UTM):
    """The local relief of a DEM tile column: the DEM less the smoothed DEM (`smooth_path`, read over `read_wkt`, a window wider than
    the tile so the smooth has its neighbours), taken back to 1 m with bilinear and put on the tile's grid. Float32, NoData -9999."""
    from databricks.labs.gbx.rasterx import functions as rx

    smooth = rx.rst_fromfile(F.lit(smooth_path), None, read_wkt, F.lit(crs))
    fine = rx.rst_align_to(rx.rst_resample_to_res(smooth, F.lit(1.0), F.lit(1.0), F.lit("bilinear")), dem)
    return rx.rst_mapalgebra(F.array(dem, fine), F.lit('{"calc": "A - B"}'))


def lrm_ops(dem, smooth_path, read_wkt, picture_path=None, res=PRODUCT_RES_M, crs=UTM):
    """`(bare, over_naip)` of a DEM tile column: the local relief colour times the hillshade, and the photo (the NAIP picture's
    window on the DEM grid) multiplied by that colour over `LRM_NEUTRAL`, times the hillshade: the pale middle leaves the photo,
    a rim or a cut tints it. `over_naip` is None without a picture."""
    from databricks.labs.gbx.rasterx import functions as rx

    colour = rx.rst_color_relief(lrm_col(dem, smooth_path, read_wkt, crs), F.lit(lrm_table()))
    shade = hillshade_col(dem)
    bare = shaded(colour, shade, LRM_LIFT)
    if picture_path is None:
        return bare, None
    pic = rx.rst_align_to(rx.rst_fromfile(F.lit(picture_path), None, rx.rst_boundingbox(dem), F.lit(crs), F.lit(float(res))), dem)
    a, k = blend_coefficients(LRM_LIFT)
    chans = [rx.rst_mapalgebra(F.array(pic, colour, shade), F.lit(json.dumps({
        "calc": f"max(1, min(255, A * B / {LRM_NEUTRAL:g} * ({a:.6f} + {k:.8f} * C)))",
        "A_index": 0, "A_band": b, "B_index": 1, "B_band": b, "C_index": 2, "C_band": 1}))) for b in (1, 2, 3)]
    over = rx.rst_initnodata(rx.rst_gdal(rx.rst_frombands(F.array(*chans)), F.lit("set-type --output-data-type=Byte")))
    return bare, over


# --- the call text recorded on every output -----------------------------------------------------------------------------------


def _hillshade_call(dem):
    return call("gbx_rst_hillshade", dem, AZIMUTH, ALTITUDE, Z_FACTOR, None, None, VARIANT)


def _shaded_call(colour, shade, lift):
    chans = [call("gbx_rst_mapalgebra", Raw(f"array({colour}, {shade})"), blend_expression(lift, b)) for b in (1, 2, 3)]
    return call("gbx_rst_initnodata", call("gbx_rst_gdal", call("gbx_rst_frombands", list(chans)), "set-type --output-data-type=Byte"))


def tiles_tail(layer):
    return (
        f"-> gtiff_gbx -> mint_vrt -> prepare_cog -> sharded gbx_rst_xyzpyramid(<window of each z{layer.parent} tile>, "
        f"{layer.zmin}..{layer.zmax}, 'WEBP', 256, 'bilinear', 'auto') -> gbx_tiles_write(tile_type='webp') -> gbx_tiles_to_pmtiles"
    )


def relief_call(dem_source):
    """The relief of each overlapping 1024-pixel tile of `dem_source` (the cut is `gbx_rst_tooverlappingtiles`' grid, read by `raster_gbx`)."""
    dem = window_placeholder(f"1024-pixel tile of {dem_source}, 1% overlap")
    return str(_shaded_call(call("gbx_rst_color_relief", dem, hypso_table()), _hillshade_call(dem), LIFT_RELIEF))


def lrm_call(dem_source, smooth_path, picture=None, res=1.0):
    """The call of the local relief tiles: each overlapping tile of the DEM less the smoothed DEM, coloured, times its hillshade
    (and laid over the picture), then clipped to the tile's own part of the grid (`gbx_rst_clip`), so the tiles join with no seam."""
    dem = window_placeholder(f"1024-pixel tile of {dem_source}, 1% overlap")
    fine = call("gbx_rst_align_to", call("gbx_rst_resample_to_res", call("gbx_rst_fromfile", smooth_path, None, window_placeholder("the tile's part + 90 m"), UTM), 1.0, 1.0, "bilinear"), dem)
    colour = call("gbx_rst_color_relief", call("gbx_rst_mapalgebra", Raw(f"array({dem}, {fine})"), '{"calc": "A - B"}'), lrm_table())
    shade = _hillshade_call(dem)
    if picture is None:
        out = _shaded_call(colour, shade, LRM_LIFT)
    else:
        pic = call("gbx_rst_align_to", call("gbx_rst_fromfile", picture, None, call("gbx_rst_boundingbox", dem), UTM, float(res)), dem)
        a, k = blend_coefficients(LRM_LIFT)
        chans = [call("gbx_rst_mapalgebra", Raw(f"array({pic}, {colour}, {shade})"), json.dumps({
            "calc": f"max(1, min(255, A * B / {LRM_NEUTRAL:g} * ({a:.6f} + {k:.8f} * C)))", "A_band": b, "B_band": b})) for b in (1, 2, 3)]
        out = call("gbx_rst_initnodata", call("gbx_rst_gdal", call("gbx_rst_frombands", list(chans)), "set-type --output-data-type=Byte"))
    smooth = f"smooth: grid_warp of {dem_source} onto a {LRM_SMOOTH_M:g} m grid (gbx_rst_gdal 'reproject --resampling=average --resolution={LRM_SMOOTH_M:g},{LRM_SMOOTH_M:g}')"
    return f"{smooth}; tiles: {call('gbx_rst_clip', out, window_placeholder('the tile part'), False, UTM)}"


def drape_call(dem_source, picture, res=1.0):
    dem = window_placeholder(f"1024-pixel tile of {dem_source}, 1% overlap")
    pic = call("gbx_rst_align_to", call("gbx_rst_fromfile", picture, None, call("gbx_rst_boundingbox", dem), UTM, float(res)), dem)
    return str(_shaded_call(pic, _hillshade_call(dem), LIFT_NAIP))


def picture_window(vrt):
    return call("gbx_rst_initnodata", call("gbx_rst_fromfile", vrt, None, window_placeholder("1024-pixel chunk + 1 pixel"), UTM))


def cir_call(vrt, stretch):
    w = picture_window(vrt)
    chans = [call("gbx_rst_mapalgebra", Raw(f"array({w})"), stretch_expression(*stretch[b], b)) for b in CIR_BANDS]
    stretched = call("gbx_rst_initnodata", call("gbx_rst_gdal", call("gbx_rst_frombands", list(chans)), "set-type --output-data-type=Byte"))
    return f"{stretched}; stretch (lo, hi) of each band from gbx_rst_histogram(<square>, 256, 0.0, 256.0) of a 5 x 5 grid of 600 m squares of each window at its own pixel, 2nd and 98th percentiles: {json.dumps({str(k): v for k, v in sorted(stretch.items())})}"


def ndvi_call(vrt):
    return str(call("gbx_rst_color_relief", call("gbx_rst_ndvi", picture_window(vrt), RED_BAND, NIR_BAND), ndvi_table()))


# --- the areas -----------------------------------------------------------------------------------------------------------------


def utm_box(wkt, margin_m=0.0, crs=UTM):
    """The box of a polygon (EPSG:4326 WKT) in `crs`, grown by `margin_m`: `(minx, miny, maxx, maxy)`."""
    import pyproj
    from shapely import wkt as shp_wkt
    from shapely.ops import transform as shp_transform

    to_utm = pyproj.Transformer.from_crs("EPSG:4326", crs, always_xy=True).transform
    minx, miny, maxx, maxy = shp_transform(to_utm, shp_wkt.loads(wkt)).bounds
    return (minx - margin_m, miny - margin_m, maxx + margin_m, maxy + margin_m)


def bbox_4326(box_utm, crs=UTM):
    from rasterio.warp import transform_bounds

    return transform_bounds(crs, "EPSG:4326", *box_utm, densify_pts=21)


def lease_tiles(wkt, z):
    """The `(z, x, y)` of the web tiles of zoom `z` that meet the lease polygon (EPSG:4326 WKT)."""
    import morecantile
    from shapely import wkt as shp_wkt
    from shapely.geometry import box

    tms = morecantile.tms.get("WebMercatorQuad")
    poly = shp_wkt.loads(wkt)
    return sorted((t.z, t.x, t.y) for t in tms.tiles(*poly.bounds, [int(z)]) if box(*tms.bounds(t)).intersects(poly))


def pixels_inside(tile, wkt, size=256):
    """The boolean mask (`size` x `size`, row 0 north) of the pixels of web tile `(z, x, y)` whose centres lie in the lease."""
    import morecantile
    import numpy as np
    from shapely import contains_xy
    from shapely import wkt as shp_wkt

    tms = morecantile.tms.get("WebMercatorQuad")
    xb = tms.xy_bounds(morecantile.Tile(tile[1], tile[2], tile[0]))
    xs = xb.left + (np.arange(size) + 0.5) * (xb.right - xb.left) / size
    ys = xb.top - (np.arange(size) + 0.5) * (xb.top - xb.bottom) / size
    gx, gy = np.meshgrid(xs, ys)
    lon = gx / 6378137.0 * 180.0 / math.pi
    lat = (2 * np.arctan(np.exp(gy / 6378137.0)) - math.pi / 2) * 180.0 / math.pi
    return contains_xy(shp_wkt.loads(wkt), lon, lat)


def empty_in_lease(tile_bytes, tile, wkt, min_opaque=0.995):
    """Why a tile is empty inside the lease, or None: it is missing, or fewer than `min_opaque` of its pixels inside the lease
    polygon are opaque (alpha 250 or more after decoding)."""
    import io

    import numpy as np
    from PIL import Image

    inside = pixels_inside(tile, wkt)
    if not inside.any():
        return None
    if tile_bytes is None:
        return "missing"
    img = np.asarray(Image.open(io.BytesIO(tile_bytes)).convert("RGBA"))
    share = float((img[..., 3][inside] >= 250).mean())
    return None if share >= min_opaque else f"{share:.1%} of its {int(inside.sum())} pixels inside the lease are opaque"
