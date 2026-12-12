"""The rasters of Strata: terrain from the DEM, the NLCD window, the FILE rows and the AOI statistics.

Not a pipeline source: the `raster_tiles` task of the job imports it (`tiles/raster_task.py`), so the pipeline globs do not
list it. A FILE column is written by a session function (`gbx_file_write`), which a pipeline cannot run, so the rasters are a
job task, as in the raster-genie bundle.

Slope is a percent grade: rise over run times 100, so a 15% slope climbs 15 m in 100 m.

What is here, each a plain function over files (rasterio and numpy, no Spark), so a host test runs it:

- `mosaic_warp` joins the DEM tiles (EPSG:4269 degrees) into one grid in UTM zone 13N (EPSG:26913) at 10 m, block by block.
- `derive_terrain` makes the slope (percent), the hillshade and the slope overlay from that DEM, block by block with a
  one-pixel halo (Horn's 3x3 method, as GDAL's slope and hillshade). `gbx_rst_slope` refuses a tile as large as the basin
  (a Serverless worker holds 64 MiB), so a block loop does what the function does, at a size the function cannot take.
- `mosaic_rgba` joins the NAIP files of one vintage into a 3-band picture with an alpha band: a GeoBrix web tile maps a
  fourth band to alpha, so the near-infrared band must not reach the renderer.
- `window_nlcd` cuts the basin out of the CONUS land-cover file through `/vsizip/` and gives it an authority code.
- `raster_row` is one row of the `rasters` table.
- `aoi_raster_stats` is the host form of the UC function `aoi_raster_stats` (serving/sql/aoi_raster_stats.sql).
"""

import math
import os
import re
from pathlib import Path

import numpy as np

ACRE_M2 = 4046.8564224
SLOPE_THRESHOLD_PCT = 10
# NLCD developed classes (open space, low, medium and high intensity) plus barren land, as a proxy for a cleared pad
DISTURBED_CLASSES = (21, 22, 23, 24, 31)
CORAL = (255, 138, 115)  # the slope overlay, as the app draws its "slope > 10%" chip
NODATA = -9999.0  # the slope and DEM grids
UTM = "EPSG:26913"
ALBERS = "EPSG:5070"
DEM_RES_M = 10.0
NAIP_RES_M = 0.6
WINDOW_PIXELS = 8_000_000  # the most pixels of one AOI read: a UC function refuses a window of more than 64 MiB decoded
SQL_FILE = Path(__file__).resolve().parent.parent / "serving" / "sql" / "aoi_raster_stats.sql"

# the `rasters` table: (column, comment). The FILE column `file` is made by gbx_file_write from `path`.
RASTERS_COLUMNS = [
    ("name", "The file name without its extension"),
    ("kind", "naip (aerial imagery), dem (elevation in metres), slope (percent grade) or nlcd (land cover classes)"),
    ("vintage", "The year of a NAIP flight; NULL for the other kinds"),
    ("file", "FILE EXTERNAL reference to the raster; pass it to gbx_rst_fromfile"),
    ("footprint", "Extent of the raster as a GEOMETRY(4326)"),
    ("crs", "Coordinate reference system of the raster, as an authority code"),
    ("res_m", "Pixel size in metres"),
    ("path", "Volume path of the raster"),
    ("source_crs", "The CRS the source file declared, when it differs from crs"),
    ("note", "How the raster was made from its source"),
]
RASTERS_COMMENT = (
    "One row per raster: the NAIP imagery of each vintage, the 10 m elevation of the basin, its slope as a percent grade "
    "and the land cover of the basin, each registered through a FILE column."
)


# --- the arithmetic of a 3x3 window ---------------------------------------------------------------------------------------


def _bad(z, nodata):
    return (z == nodata) | ~np.isfinite(z)


def _any3x3(bad):
    rows = bad[:-2] | bad[1:-1] | bad[2:]
    return rows[:, :-2] | rows[:, 1:-1] | rows[:, 2:]


def _gradients(z, xres, yres):
    """Horn's `dz/dx` (east minus west) and `dz/dy` (south minus north) of the interior of `z`, in rise per run."""
    z = z.astype("float64")
    a, b, c = z[:-2, :-2], z[:-2, 1:-1], z[:-2, 2:]
    d, f = z[1:-1, :-2], z[1:-1, 2:]
    g, h, i = z[2:, :-2], z[2:, 1:-1], z[2:, 2:]
    dzdx = ((c + 2 * f + i) - (a + 2 * d + g)) / (8 * xres)
    dzdy = ((g + 2 * h + i) - (a + 2 * b + c)) / (8 * yres)
    return dzdx, dzdy


def horn_slope_pct(z, xres, yres, nodata=NODATA):
    """The slope of `z` as a percent grade (float32). The edge pixels and the neighbours of a NoData pixel are NoData."""
    dzdx, dzdy = _gradients(z, xres, yres)
    out = np.full(z.shape, nodata, dtype="float32")
    inner = (100.0 * np.hypot(dzdx, dzdy)).astype("float32")
    inner[_any3x3(_bad(z, nodata))] = nodata
    out[1:-1, 1:-1] = inner
    return out


def horn_hillshade(z, xres, yres, nodata=NODATA, azimuth=315.0, altitude=45.0, z_factor=1.0):
    """The hillshade of `z` as uint8, 1 to 255, with GDAL's scale; 0 on the edge and next to NoData."""
    dzdx, dzdy = _gradients(z, xres, yres)
    slope = np.arctan(z_factor * np.hypot(dzdx, dzdy))
    aspect = np.arctan2(dzdy, -dzdx)  # the direction the ground faces, as a maths angle
    az = math.radians((360.0 - azimuth + 90.0) % 360.0)
    zen = math.radians(90.0 - altitude)
    light = math.cos(zen) * np.cos(slope) + math.sin(zen) * np.sin(slope) * np.cos(az - aspect)
    inner = np.where(light <= 0, 1.0, 1.0 + 254.0 * light).clip(1, 255).astype("uint8")
    inner[_any3x3(_bad(z, nodata))] = 0
    out = np.zeros(z.shape, dtype="uint8")
    out[1:-1, 1:-1] = inner
    return out


def slope_overlay_rgba(slope, nodata=NODATA):
    """The slope as a `(4, h, w)` uint8 picture: coral where the grade is over 10%, clear below, stronger as it steepens.

    The alpha steps in 32s, so a flat colour compresses well and the map shows a few readable shades.
    """
    s = np.asarray(slope, dtype="float64")
    over = (s >= SLOPE_THRESHOLD_PCT) & (s != nodata) & np.isfinite(s)
    alpha = np.where(over, np.clip(110 + (s - SLOPE_THRESHOLD_PCT) * 14, 0, 235), 0)
    alpha = (np.round(alpha / 32) * 32).clip(0, 255).astype("uint8")
    alpha = np.where(over & (alpha == 0), 32, alpha).astype("uint8")
    out = np.zeros((4,) + s.shape, dtype="uint8")
    out[0], out[1], out[2], out[3] = CORAL[0], CORAL[1], CORAL[2], alpha
    return out


# --- block-wise raster work -----------------------------------------------------------------------------------------------


def _profile(width, height, count, dtype, crs, transform, nodata, tile):
    return dict(
        driver="GTiff", width=width, height=height, count=count, dtype=dtype, crs=crs, transform=transform, nodata=nodata,
        tiled=True, blockxsize=tile, blockysize=tile, compress="deflate", predictor=3 if "float" in str(dtype) else 2,
        BIGTIFF="IF_SAFER",
    )


def map_blocks(src_path, dst_path, fn, count, dtype, nodata, halo=1, block=2048, tile=512):
    """Write `fn(block)` of every block of the first band of `src_path` to `dst_path`, never holding more than a block.

    Each block is read with `halo` extra pixels on every side (NoData past the edge of the raster); `fn` gets that padded
    array and gives back an array of the same shape, `(h, w)` or `(count, h, w)`; the halo is cut off before the write.
    """
    import rasterio
    from rasterio.windows import Window

    with rasterio.open(src_path) as s:
        height, width = s.height, s.width
        fill = s.nodata if s.nodata is not None else nodata
        with rasterio.open(dst_path, "w", **_profile(width, height, count, dtype, s.crs, s.transform, nodata, tile)) as d:
            for r0 in range(0, height, block):
                for c0 in range(0, width, block):
                    h, w = min(block, height - r0), min(block, width - c0)
                    ra, rb = max(r0 - halo, 0), min(r0 + h + halo, height)
                    ca, cb = max(c0 - halo, 0), min(c0 + w + halo, width)
                    arr = s.read(1, window=Window(ca, ra, cb - ca, rb - ra))
                    pad = ((halo - (r0 - ra), halo - (rb - (r0 + h))), (halo - (c0 - ca), halo - (cb - (c0 + w))))
                    arr = np.pad(arr, pad, mode="constant", constant_values=fill)
                    out = np.asarray(fn(arr))
                    core = out[..., halo : out.shape[-2] - halo, halo : out.shape[-1] - halo]
                    d.write(core.astype(dtype), window=Window(c0, r0, w, h), indexes=None if core.ndim == 3 else 1)


def overlay_from_slope(slope_path, dst_path, block=2048, tile=512):
    """The 4-band coral overlay of a slope grid."""
    map_blocks(slope_path, dst_path, slope_overlay_rgba, count=4, dtype="uint8", nodata=None, halo=0, block=block, tile=tile)
    return dst_path


def derive_terrain(dem_path, work_dir, block=2048, tile=512):
    """The slope (float32, percent), the hillshade (uint8) and the slope overlay (RGBA uint8) of a metric DEM.

    They go to `work_dir`, as `slope.tif`, `hillshade.tif` and `overlay.tif`, on the DEM's grid. Returns their paths.
    """
    import rasterio

    os.makedirs(work_dir, exist_ok=True)
    with rasterio.open(dem_path) as s:
        xres, yres = abs(s.res[0]), abs(s.res[1])
        nodata = s.nodata if s.nodata is not None else NODATA
    out = {k: os.path.join(work_dir, f"{k}.tif") for k in ("slope", "hillshade", "overlay")}
    map_blocks(dem_path, out["slope"], lambda a: horn_slope_pct(a, xres, yres, nodata), 1, "float32", NODATA, 1, block, tile)
    map_blocks(dem_path, out["hillshade"], lambda a: horn_hillshade(a, xres, yres, nodata), 1, "uint8", 0, 1, block, tile)
    overlay_from_slope(out["slope"], out["overlay"], block, tile)
    return out


def _grid(bounds_4326, crs, res):
    """The north-up grid in `crs` that covers `bounds_4326` at `res`: `(transform, width, height)`, snapped to `res`."""
    from rasterio.transform import from_origin
    from rasterio.warp import transform_bounds

    minx, miny, maxx, maxy = transform_bounds("EPSG:4326", crs, *bounds_4326, densify_pts=21)
    left, top = math.floor(minx / res) * res, math.ceil(maxy / res) * res
    width, height = int(math.ceil((maxx - left) / res)), int(math.ceil((top - miny) / res))
    return from_origin(left, top, res, res), width, height


def _src_bounds(files, crs):
    import rasterio
    from rasterio.warp import transform_bounds

    out = []
    for f in files:
        with rasterio.open(f) as s:
            out.append(transform_bounds(s.crs, crs, *s.bounds, densify_pts=21))
    return out


def _block_bounds(transform, r0, c0, h, w):
    return (transform.c + c0 * transform.a, transform.f + (r0 + h) * transform.e, transform.c + (c0 + w) * transform.a, transform.f + r0 * transform.e)


def _hit(a, b):
    return a[0] < b[2] and a[2] > b[0] and a[1] < b[3] and a[3] > b[1]


def mosaic_warp(files, dst_path, bounds_4326, res=DEM_RES_M, crs=UTM, nodata=NODATA, resampling="bilinear", block=2048, tile=512):
    """Join the elevation `files` (any CRS) into one float32 grid in `crs` at `res`, over `bounds_4326`.

    Each block is warped from every file that meets it; a file never overwrites a value an earlier file gave, so the
    overlap of two tiles keeps one of them and the seam has no hole.
    """
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.warp import reproject
    from rasterio.windows import Window

    transform, width, height = _grid(bounds_4326, crs, res)
    meets = _src_bounds(files, crs)
    srcs = [rasterio.open(f) for f in files]
    try:
        with rasterio.open(dst_path, "w", **_profile(width, height, 1, "float32", crs, transform, nodata, tile)) as d:
            for r0 in range(0, height, block):
                for c0 in range(0, width, block):
                    h, w = min(block, height - r0), min(block, width - c0)
                    bb = _block_bounds(transform, r0, c0, h, w)
                    arr = np.full((h, w), nodata, dtype="float32")
                    blk_tf = transform * rasterio.Affine.translation(c0, r0)
                    for s, sb in zip(srcs, meets):
                        if _hit(sb, bb):
                            reproject(
                                rasterio.band(s, 1), arr, dst_transform=blk_tf, dst_crs=crs, dst_nodata=nodata, src_nodata=s.nodata,
                                resampling=getattr(Resampling, resampling), init_dest_nodata=False,
                            )
                    d.write(arr, 1, window=Window(c0, r0, w, h))
    finally:
        for s in srcs:
            s.close()
    return dst_path


def mosaic_rgba(files, dst_path, bounds_4326, res=NAIP_RES_M, crs=UTM, block=2048, tile=512):
    """Join imagery `files` into a 4-band uint8 grid: the first three bands, and an alpha band that is 255 where a file has
    a pixel that is not black (the NoData collar of a NAIP file is black). An earlier file wins where two overlap."""
    import rasterio
    from rasterio.enums import Resampling
    from rasterio.warp import reproject
    from rasterio.windows import Window

    transform, width, height = _grid(bounds_4326, crs, res)
    meets = _src_bounds(files, crs)
    srcs = [rasterio.open(f) for f in files]
    try:
        with rasterio.open(dst_path, "w", **_profile(width, height, 4, "uint8", crs, transform, None, tile)) as d:
            for r0 in range(0, height, block):
                for c0 in range(0, width, block):
                    h, w = min(block, height - r0), min(block, width - c0)
                    bb = _block_bounds(transform, r0, c0, h, w)
                    blk_tf = transform * rasterio.Affine.translation(c0, r0)
                    out = np.zeros((4, h, w), dtype="uint8")
                    for s, sb in zip(srcs, meets):
                        if not _hit(sb, bb):
                            continue
                        tmp = np.zeros((3, h, w), dtype="uint8")
                        reproject(
                            rasterio.band(s, [1, 2, 3]), tmp, dst_transform=blk_tf, dst_crs=crs, dst_nodata=0, src_nodata=0,
                            resampling=Resampling.average if s.res[0] < res else Resampling.bilinear, init_dest_nodata=True,
                        )
                        fresh = (tmp.max(axis=0) > 0) & (out[3] == 0)
                        out[:3, fresh] = tmp[:, fresh]
                        out[3, fresh] = 255
                    d.write(out, window=Window(c0, r0, w, h))
    finally:
        for s in srcs:
            s.close()
    return dst_path


# --- NLCD -----------------------------------------------------------------------------------------------------------------


def nlcd_note(srid, declared, same, px, target=ALBERS):
    """What was found about the land-cover file's CRS and what was done about it, as a sentence for the `rasters` row."""
    found = (
        f"The source file's CRS has no authority code (authority_srid_of gave None; GeoBrix reads it as WKT, '{declared[:40]}...'). "
        if srid is None
        else f"The source file's CRS is {declared}. "
    )
    if same:
        return found + f"It equals {target}, so the window was relabelled and no pixel moved."
    return found + f"It is Albers equal-area on the WGS 84 datum like {target} (NAD 83), so the window was warped to {target} with nearest-neighbour at {px:g} m."


def nlcd_crs(zip_path, inner, target=ALBERS):
    """`(source_crs, source_srid, note)` of the land-cover file, from its header only (the same words `window_nlcd` records)."""
    import rasterio
    from databricks.labs.gbx.core.crs import authority_srid_of, crs_equal, crs_to_canonical

    src_path = f"/vsizip/{zip_path}/{inner}" if str(zip_path).lower().endswith(".zip") else zip_path
    with rasterio.open(src_path) as s:
        srid, declared, same, px = authority_srid_of(s.crs), crs_to_canonical(s.crs), crs_equal(s.crs, target), abs(s.res[0])
    return declared, srid, nlcd_note(srid, declared, same, px, target)


def window_nlcd(zip_path, inner, bounds_4326, dst_path, target=ALBERS):
    """Cut `bounds_4326` out of the land-cover file `inner` of the zip, through `/vsizip/`, into `dst_path` in `target`.

    The CONUS file is in an Albers equal-area CRS on the WGS 84 datum that has no authority code. GeoBrix's CRS helpers read
    it as WKT: `authority_srid_of` gives no SRID. When it equals `target` the window is relabelled; otherwise it is warped
    to `target` with nearest-neighbour (classes must not blend) at the same pixel size. Returns what was found and done.
    """
    import rasterio
    from databricks.labs.gbx.core.crs import authority_srid_of, crs_equal, crs_to_canonical
    from rasterio.crs import CRS
    from rasterio.warp import Resampling, calculate_default_transform, reproject, transform_bounds
    from rasterio.windows import Window, from_bounds

    src_path = f"/vsizip/{zip_path}/{inner}" if str(zip_path).lower().endswith(".zip") else zip_path
    with rasterio.open(src_path) as s:
        srid = authority_srid_of(s.crs)
        declared = crs_to_canonical(s.crs)
        same = crs_equal(s.crs, target)
        minx, miny, maxx, maxy = transform_bounds("EPSG:4326", s.crs, *bounds_4326, densify_pts=21)
        win = from_bounds(minx, miny, maxx, maxy, s.transform).round_offsets().round_lengths()
        win = win.intersection(Window(0, 0, s.width, s.height))
        data = s.read(1, window=win)
        transform = s.window_transform(win)
        nodata = s.nodata
        px = abs(s.res[0])
        crs = s.crs
    tgt = CRS.from_user_input(target) if not isinstance(target, CRS) else target
    note = nlcd_note(srid, declared, same, px, target)
    if same:
        out, out_tf = data, transform
    else:
        h, w = data.shape
        left, bottom = transform.c, transform.f + h * transform.e
        out_tf, ow, oh = calculate_default_transform(crs, tgt, w, h, left, bottom, left + w * transform.a, transform.f, resolution=px)
        out = np.full((oh, ow), nodata if nodata is not None else 0, dtype=data.dtype)
        reproject(
            data, out, src_transform=transform, src_crs=crs, dst_transform=out_tf, dst_crs=tgt, src_nodata=nodata, dst_nodata=nodata,
            resampling=Resampling.nearest,
        )
    with rasterio.open(
        dst_path, "w", driver="GTiff", height=out.shape[0], width=out.shape[1], count=1, dtype=out.dtype, crs=tgt, transform=out_tf,
        nodata=nodata, tiled=True, blockxsize=256, blockysize=256, compress="deflate",
    ) as d:
        d.write(out, 1)
    return {"source_crs": declared, "source_srid": srid, "target": target, "equal": bool(same), "note": note, "path": dst_path}


# --- the FILE rows ---------------------------------------------------------------------------------------------------------


def vintage_of(path):
    """The year in the name of a file's folder (`.../naip/2024/x.tif` is `2024`), else None."""
    m = re.fullmatch(r"(19|20)\d\d", Path(path).parent.name)
    return m.group(0) if m else None


def raster_row(path, kind, vintage=None, name=None, source_crs=None, note=None):
    """One row of the `rasters` table as a dict: the footprint is WKB in EPSG:4326 and the pixel size is in metres."""
    import rasterio
    import shapely
    from databricks.labs.gbx.core.crs import crs_to_canonical
    from rasterio.warp import transform_bounds

    with rasterio.open(path) as s:
        w, so, e, n = transform_bounds(s.crs, "EPSG:4326", *s.bounds, densify_pts=21)
        geographic = s.crs.is_geographic
        res = abs(s.res[1]) * 111320.0 if geographic else abs(s.res[0])
        crs = crs_to_canonical(s.crs)
    stem = Path(path).name
    for ext in (".cog", ".tiff", ".tif"):
        if stem.endswith(ext):
            stem = stem[: -len(ext)]
    return {
        "name": name or stem, "kind": kind, "vintage": vintage, "path": str(path),
        "footprint_wkb": bytes(shapely.to_wkb(shapely.box(w, so, e, n))), "crs": crs, "res_m": float(res),
        "source_crs": source_crs, "note": note,
    }


def is_tiled(path):
    """Whether a GeoTIFF is tiled: UC reads a tiled file by window, and refuses a striped one."""
    import rasterio

    with rasterio.open(path) as s:
        return bool(s.profile.get("tiled"))


# --- the AOI statistics ---------------------------------------------------------------------------------------------------


def read_resolution(res_m, area_m2, pixels=WINDOW_PIXELS):
    """The pixel size to read an AOI at: the raster's own, or coarser when the AOI would hold more than `pixels` of them."""
    return max(float(res_m), math.sqrt(float(area_m2) / pixels))


def _fill(sql, values):
    for k, v in values.items():
        sql = sql.replace("{{" + k + "}}", v)
    return sql


def _quote(name):
    return ".".join(f"`{p}`" for p in name.split("."))


def aoi_function_ddl(catalog, schema, gbx_schema):
    """`CREATE OR REPLACE FUNCTION` of `aoi_raster_stats` in `catalog.schema`, calling the GeoBrix UC functions in `gbx_schema`
    (`catalog.schema`) and reading the table `rasters` of `catalog.schema`."""
    return _fill(
        SQL_FILE.read_text(),
        {
            "function": f"`{catalog}`.`{schema}`.aoi_raster_stats",
            "rasters": f"`{catalog}`.`{schema}`.rasters",
            "gbx": _quote(gbx_schema) + ".",
            "aoi_geom": "st_makevalid(st_geomfromwkt(aoi_wkt, 4326))",
            "aoi_area_m2": "st_area(st_transform(st_makevalid(st_geomfromwkt(aoi_wkt, 4326)), 5070))",
            "footprint_hit": "st_intersects(r.footprint, aoi.g)",
            "window_pixels": f"{float(WINDOW_PIXELS)}",
        },
    )


def _host_functions(spark):
    """The two spatial functions open-source Spark lacks, as Python UDFs over WKT: the area of an AOI and a footprint test."""
    import pyproj
    import shapely
    from shapely.ops import transform as shp_transform

    to_albers = pyproj.Transformer.from_crs("EPSG:4326", ALBERS, always_xy=True).transform

    def area(wkt):
        g = shapely.from_wkt(wkt)
        return float(shp_transform(to_albers, g).area)

    def hit(footprint_wkb, wkt):
        return bool(shapely.from_wkb(bytes(footprint_wkb)).intersects(shapely.from_wkt(wkt)))

    spark.udf.register("strata_aoi_area_m2", area, "double")
    spark.udf.register("strata_hit", hit, "boolean")


def aoi_raster_stats(spark, aoi_wkt, table):
    """Run the body of `aoi_raster_stats` over `table` on a local session; give a DataFrame of `metric`, `value`, `unit`.

    The SQL is the one file the UC function is made from. Open-source Spark has no `st_geomfromwkt`, `st_area` or
    `st_intersects`, and a local session registers the GeoBrix functions without a schema, so those four pieces are stood in
    for: the AOI stays a WKT string (`gbx_rst_fromfile` takes one), and two Python functions give its area and the footprint
    test. `table` has `kind`, `file` (a path) and `footprint` (GEOMETRY) and `res_m`.
    """
    _host_functions(spark)
    text = SQL_FILE.read_text()
    body = text[text.index("\nRETURN\n") + len("\nRETURN\n") :]
    body = _fill(
        body,
        {
            "rasters": table, "gbx": "", "aoi_geom": "aoi_wkt", "aoi_area_m2": "strata_aoi_area_m2(aoi_wkt)",
            "footprint_hit": "strata_hit(st_asbinary(r.footprint), aoi.g)", "window_pixels": f"{float(WINDOW_PIXELS)}",
        },
    )
    literal = "'" + aoi_wkt.replace("'", "''") + "'"
    return spark.sql(re.sub(r"\baoi_wkt\b", lambda m: literal, body))
