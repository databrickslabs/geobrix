"""The rasters of Strata: terrain from the DEM, the NLCD window, the FILE rows and the AOI statistics.

Not a pipeline source: the `raster_tiles` task of the job imports it (`tiles/raster_task.py`), so the pipeline globs do not
list it. A FILE column is written by a session function (`gbx_file_write`), which a pipeline cannot run, so the rasters are a
job task, as in the raster-genie bundle.

Slope is a percent grade: rise over run times 100, so a 15% slope climbs 15 m in 100 m.

What is here:

- `mosaic_warp` joins the DEM tiles (EPSG:4269 degrees) into one grid in UTM zone 13N (EPSG:26913) at 10 m, block by block. It
  stays rasterio: it is a bilinear warp of nine files onto one fixed grid, `gbx_rst_transformcrs` is nearest-neighbour and cuts
  no fixed grid, and no GeoBrix function warps a mosaic of files to a target grid.
- `terrain_tiles` and `mosaic_to_cog` make the slope and the hillshade with GeoBrix: the DEM is cut into overlapping tiles
  (`gbx_rst_tooverlappingtiles`, a margin wider than the 3x3 kernel needs), `gbx_rst_slope` and `gbx_rst_hillshade` run on
  each tile, each is written with the `gtiff_gbx` writer, and the tiles are joined by a VRT (`mint_vrt`) and made a COG.
  The edge pixels of a tile are NoData and the VRT skips NoData, so the neighbour's pixels fill the overlap. The numpy form
  of the same method, and of the overlay, is `tests/terrain_oracle.py`, which checks the result.
- The slope overlay (coral from a 10% grade, clear below) is `gbx_rst_color_relief` with `slope_color_table()`, run on the tiles of
  the slope COG by the same `terrain_tiles` and `mosaic_to_cog`; a pointwise colouring needs no overlap, so it is cut with none.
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
    ("footprint", "Bounding box of the raster as a GEOMETRY(4326); a raster in a projected CRS has no-data corners inside it"),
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


# --- the slope overlay: a colour table for gbx_rst_color_relief ---------------------------------------------------------------

# Coral from a 10 percent grade (inclusive: 10 itself is coral), clear below, the alpha growing with the grade to 236 at 19 percent.
# The colour of a clear pixel is coral too, so the tiles' resampling at a low zoom does not fringe. A NoData pixel is clear.
OVERLAY_ALPHA = ((SLOPE_THRESHOLD_PCT, 110), (19, 236), (100, 236))


def slope_color_table():
    """The `gdaldem` colour table text of the slope overlay, for `gbx_rst_color_relief(tile, table)`.

    The entry just under the threshold is clear and the entry at it has alpha 110, so GDAL's linear interpolation between
    entries makes a step at `SLOPE_THRESHOLD_PCT` (over 0.00001 of a percentage point, far below a float32 grade): a grade of 10 or
    more is coral, and the one comparison is `>=`.
    """
    coral = " ".join(str(c) for c in CORAL)
    lines = [f"nv {coral} 0", f"0 {coral} 0", f"{SLOPE_THRESHOLD_PCT - 0.00001:g} {coral} 0"]
    lines += [f"{grade} {coral} {alpha}" for grade, alpha in OVERLAY_ALPHA]
    return "\n".join(lines)


def _profile(width, height, count, dtype, crs, transform, nodata, tile):
    return dict(
        driver="GTiff", width=width, height=height, count=count, dtype=dtype, crs=crs, transform=transform, nodata=nodata,
        tiled=True, blockxsize=tile, blockysize=tile, compress="deflate", predictor=3 if "float" in str(dtype) else 2,
        BIGTIFF="IF_SAFER",
    )


TILE_FIELDS = ("cellid", "raster", "path", "path_mode", "window", "clip_polygon", "clip_crs", "crs", "metadata")
TERRAIN_TILE = 1024  # pixels: a float32 tile of this size with its margin is about 4 MiB, far under the 64 MiB of a Serverless task
TERRAIN_OVERLAP_PCT = 1  # each edge overlaps by ceil(1024 * 1 / 100) = 11 pixels; a 3x3 kernel needs 1


def terrain_tiles(spark, dem_path, out_dir, name, op, tile=TERRAIN_TILE, overlap=TERRAIN_OVERLAP_PCT, partitions=64):
    """Run a GeoBrix terrain function on every overlapping tile of a DEM and write the results as GeoTIFFs under `out_dir`.

    The DEM (a file, as a virtual tile: nothing is decoded whole) is cut by `gbx_rst_tooverlappingtiles` into `tile` pixel
    tiles that overlap by `overlap` percent, so the 3x3 kernel of slope or hillshade has the pixels around the edge of each
    tile. `op(column)` is the GeoBrix function of the tile column (`rst_slope(c, 'percent', 1.0, 1.0)`). Each result is
    written by the `gtiff_gbx` writer as `<name>_r<row>_c<col>.tif`. Returns the sorted paths.
    """
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._listing import list_files
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    os.makedirs(out_dir, exist_ok=True)
    manager.register_sources(spark, only=["gtiff_gbx"])
    df = spark.createDataFrame([(dem_path,)], "src string").withColumn("dem", rx.rst_fromfile(F.col("src")))
    pieces = rx.rst_tooverlappingtiles(df, "dem", tile, tile, overlap)
    piece = F.struct(*[F.col(c) for c in TILE_FIELDS])
    out = (
        pieces.select(piece.alias("piece"), F.col("window.row_off").alias("r"), F.col("window.col_off").alias("c"))
        .repartition(partitions, "r", "c")
        .select(F.format_string(f"{name}_r%05d_c%05d", F.col("r"), F.col("c")).alias("source"), op(F.col("piece")).alias("tile"))
    )
    out.write.format("gtiff_gbx").mode("overwrite").save(out_dir)
    return list_files(out_dir, r".*\.tiff?$")


def mosaic_to_cog(tile_paths, cog_dir, name, scratch, resampling="AVERAGE"):
    """Join tiles with a VRT (`mint_vrt`: each tile's NoData is skipped, so overlapping tiles fill each other's edges) and make
    the COG `<cog_dir>/<name>.cog` from it (512-pixel blocks, overviews, size-adaptive compression). Returns its path."""
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.pyrx.core.preparer import prepare_cog

    os.makedirs(cog_dir, exist_ok=True)
    vrt = mint_vrt(list(tile_paths), out=os.path.join(scratch, f"{name}.vrt"))
    out, status = prepare_cog(vrt, cog_dir, blocksize=512, resampling=resampling, compress="auto", bigtiff="IF_SAFER", skip_if_exists=False, out_name=name)
    if out is None:
        raise RuntimeError(f"COG of {name} failed: {status}. Fix: read the message, then run the step again.")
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


def aoi_acres(aoi_wkt):
    """The area of an AOI (WKT, EPSG:4326) in acres, on the equal-area CRS the rasters' land cover uses (EPSG:5070)."""
    import pyproj
    import shapely
    from shapely.ops import transform as shp_transform

    to_albers = pyproj.Transformer.from_crs("EPSG:4326", ALBERS, always_xy=True).transform
    return float(shp_transform(to_albers, shapely.from_wkt(aoi_wkt)).area) / ACRE_M2


PRESET_TABLE = "aoi_raster_stats_preset"
PRESET_COMMENT = (
    "The aoi_raster_stats metrics of the two preset areas of interest, worked out once: hero (a lease on the Texas-New Mexico line, "
    "flat) and escarpment (the foot of the Delaware Mountains, with relief). One row for each area and metric: aoi_name, metric, "
    "value and unit. A plain table with no FILE column, so a lookup (Lakehouse//RT, an app) reads it directly."
)
PRESET_COLUMNS = {
    "aoi_name": "hero or escarpment",
    "metric": "slope_gt_10pct_acres, disturbed_acres, mean_slope_pct, min_elevation_m, max_elevation_m or mean_elevation_m",
    "value": "The value of the metric",
    "unit": "acre, pct or m",
}


def preset_sql(table, function, presets):
    """`CREATE OR REPLACE TABLE <table> AS` the function called for each preset: `presets` is `{name: wkt}`."""
    parts = [f"SELECT '{name}' AS aoi_name, metric, value, unit FROM {function}('{wkt}')" for name, wkt in presets.items()]
    return f"CREATE OR REPLACE TABLE {table} AS\n" + "\nUNION ALL\n".join(parts)


def read_resolution(res_m, area_m2, pixels=WINDOW_PIXELS):
    """The pixel size to read a window of `area_m2` at (the SQL function's formula): the raster's own, or when the window would hold
    more than `pixels` of them, the next power of two times it. A COG's overviews are powers of two, and a request between two
    of them is served from the finer, so a size that is only "coarse enough" would still decode the finer overview."""
    res = float(res_m)
    return res * 2.0 ** math.ceil(math.log2(max(1.0, math.sqrt(float(area_m2) / pixels) / res)))


# The SQL of the read size and of the area it follows, shared by every function that reads a window through `gbx_rst_fromfile`
# (`aoi_raster_stats` here, `wells_on_slope` in serving/_gold.py) so that they cannot drift apart. The window is the bounding box of
# the area, so the size follows the box; and a COG serves a request between two overviews from the finer one, so the size is the
# raster's own, times a power of two.
BOX_AREA_SQL = "st_area(st_transform(st_envelope({geom}), 5070))"
READ_RES_SQL = "{res} * power(2.0, ceil(log2(greatest(1.0, sqrt({area} / {pixels}) / {res}))))"


def read_res_sql(res="r.res_m", area="aoi.area_m2", pixels=None):
    """The SQL expression of the pixel size to read a window at: `res` is the raster's own size, `area` the box of the area in m2."""
    return READ_RES_SQL.format(res=res, area=area, pixels=f"{float(pixels or WINDOW_PIXELS)}")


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
            # the window read is the bounding box of the area, so the pixel size follows the box: an area that is mostly empty (a bowtie,
            # a long diagonal, two far parts) would otherwise ask for a window over the 64 MiB read cap
            "aoi_area_m2": BOX_AREA_SQL.format(geom="st_makevalid(st_geomfromwkt(aoi_wkt, 4326))"),
            "footprint_hit": "st_intersects(r.footprint, aoi.g)",
            "read_res": read_res_sql(),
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
        return float(shp_transform(to_albers, shapely.envelope(g)).area)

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
            "footprint_hit": "strata_hit(st_asbinary(r.footprint), aoi.g)", "read_res": read_res_sql(),
        },
    )
    literal = "'" + aoi_wkt.replace("'", "''") + "'"
    return spark.sql(re.sub(r"\baoi_wkt\b", lambda m: literal, body))
