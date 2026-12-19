"""The rasters of Strata: terrain from the DEM, the NLCD window, the FILE rows and the AOI statistics.

Not a pipeline source: the `raster_tiles` task of the job imports it (`tiles/raster_task.py`), so the pipeline globs do not
list it. A FILE column is written by a session function (`gbx_file_write`), which a pipeline cannot run, so the rasters are a
job task, as in the raster-genie bundle.

Slope is a percent grade: rise over run times 100, so a 15% slope climbs 15 m in 100 m.

What is here:

- `grid_warp` warps a raster or a VRT of rasters onto one fixed grid with GeoBrix, chunk by chunk (`gbx_rst_fromfile` windows,
  `gbx_rst_gdal` with GDAL's `reproject --bbox --resolution`): the DEM tiles (EPSG:4269 degrees) into one 10 m grid in UTM zone 13N
  (EPSG:26913) with bilinear resampling, and the land-cover window into EPSG:5070 with nearest neighbour.
- `terrain_tiles` and `mosaic_to_cog` make the slope and the hillshade with GeoBrix: the DEM is cut into overlapping tiles
  (`gbx_rst_tooverlappingtiles`, a margin wider than the 3x3 kernel needs), `gbx_rst_slope` and `gbx_rst_hillshade` run on
  each tile, each is written with the `gtiff_gbx` writer, and the tiles are joined by a VRT (`mint_vrt`) and made a COG.
  The edge pixels of a tile are NoData and the VRT skips NoData, so the neighbour's pixels fill the overlap. The numpy form
  of the same method, and of the overlay, is `tests/terrain_oracle.py`, which checks the result.
- The slope overlay (coral from a 10% grade, clear below) is `gbx_rst_color_relief` with `slope_color_table()`, run on the tiles of
  the slope COG by the same `terrain_tiles` and `mosaic_to_cog`; a pointwise colouring needs no overlap, so it is cut with none.
- `naip_picture` joins the NAIP files of one flight into an RGB picture COG with GeoBrix (`gbx_rst_band`, `gbx_rst_frombands`,
  `gbx_rst_initnodata`, `mint_vrt`): a GeoBrix web tile maps a fourth band to alpha, so the near-infrared band must not reach the
  renderer, and black is NoData so the corners of a file are transparent.
- `window_nlcd` cuts the basin out of the CONUS land-cover file through `/vsizip/` and warps it to EPSG:5070 (`grid_warp`).
- `raster_row` is one row of the `rasters` table.
- `aoi_raster_stats` is the host form of the UC function `aoi_raster_stats` (serving/sql/aoi_raster_stats.sql).
- `values_function_ddl` is the UC function `raster_values_at_points` (serving/sql/raster_values_at_points.sql): the raster value at an array
  of points, with plain parameter types (the points as one JSON string of id, lon, lat objects), the one the Genie space attaches in place of the GeoBrix raster functions.
"""

import json
import math
import os
import re
from pathlib import Path

ACRE_M2 = 4046.8564224
SLOPE_THRESHOLD_PCT = 10
# the relief Lease B must have (acres over `SLOPE_THRESHOLD_PCT`, on the 10 m slope the preset reads): the 1 m slope sees more of it
LEASE_B_MIN_STEEP_ACRES = 50.0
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
VALUES_SQL_FILE = Path(__file__).resolve().parent.parent / "serving" / "sql" / "raster_values_at_points.sql"

# the `rasters` table: (column, comment). The FILE column `file` is made by gbx_file_write from `path`.
RASTERS_COLUMNS = [
    ("name", "The file name without its extension"),
    ("kind", "What the raster is, one of four: naip (aerial imagery, many files: one for each flight tile and year), dem (the 10 m elevation in metres, one file), slope (the 10 m percent grade, one file) or nlcd (the 30 m land cover classes, one file). Count every row, all kinds, to say how many rasters there are"),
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
    "The registry of every raster file we hold, one row per file, of four kinds (column kind): naip, the aerial imagery of each flight tile and "
    "vintage (the many files); dem, the 10 m elevation of the basin; slope, its 10 m percent grade; and nlcd, the 30 m land cover. "
    "Each is registered through a FILE column. A question about which rasters we hold, how many, or what they cover is about all rows of all four "
    "kinds: group by kind, never only naip."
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


TILE_FIELDS = ("cellid", "raster", "path", "path_mode", "window", "clip_polygon", "clip_crs", "crs", "metadata")
TERRAIN_TILE = 1024  # pixels: a float32 tile of this size with its margin is about 4 MiB, far under the 64 MiB of a Serverless task
TERRAIN_OVERLAP_PCT = 1  # each edge overlaps by ceil(1024 * 1 / 100) = 11 pixels; a 3x3 kernel needs 1


def terrain_tiles(spark, dem_path, out_dir, name, op, tile=TERRAIN_TILE, overlap=TERRAIN_OVERLAP_PCT, partitions=64, keep=None, by_reader=False, windows=None):
    """Run a GeoBrix terrain function on every overlapping tile of a DEM and write the results as GeoTIFFs under `out_dir`.

    The DEM (a file, as a virtual tile: nothing is decoded whole) is cut by `gbx_rst_tooverlappingtiles` into `tile` pixel
    tiles that overlap by `overlap` percent, so the 3x3 kernel of slope or hillshade has the pixels around the edge of each
    tile. `op(column)` is the GeoBrix function of the tile column (`rst_slope(c, 'percent', 1.0, 1.0)`). Each result is
    written by the `gtiff_gbx` writer as `<name>_r<row>_c<col>.tif`. Returns the sorted paths. `keep(r, c)`, a Column of the tile's pixel
    offsets, keeps only some tiles (a part of a large DEM); the tiles it drops are never read.

    `by_reader=True` cuts the same grid with the `raster_gbx` reader (`tileSize`, `overlapPercent`) as virtual tiles, one row each, so
    the cutting is spread over the tasks. `gbx_rst_tooverlappingtiles` reads every piece of its input on the one task that holds it,
    which for a DEM of billions of pixels (the scale tier's 1 m mosaic) is the whole of it on one task. `windows`, with `by_reader`, names
    the `(col, row, width, height)` tiles to read (a part of the grid of `grid_windows`): the reader then plans only those.
    """
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._listing import list_files
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    os.makedirs(out_dir, exist_ok=True)
    manager.register_sources(spark, only=["gtiff_gbx"])
    if by_reader:
        manager.register_sources(spark, only=["raster_gbx"])
        reader = spark.read.format("raster_gbx").option("virtualTiles", "true")
        if windows is not None:
            reader = reader.option("windows", json.dumps([[int(v) for v in w] for w in windows]))
        else:
            reader = reader.option("tileSize", str(tile)).option("overlapPercent", str(overlap))
        src = reader.load(dem_path)
        out = src.select(F.col("tile").alias("piece"), F.col("tile.window.row_off").alias("r"), F.col("tile.window.col_off").alias("c"))
    else:
        df = spark.createDataFrame([(dem_path,)], "src string").withColumn("dem", rx.rst_fromfile(F.col("src")))
        pieces = rx.rst_tooverlappingtiles(df, "dem", tile, tile, overlap)
        piece = F.struct(*[F.col(c) for c in TILE_FIELDS])
        out = pieces.select(piece.alias("piece"), F.col("window.row_off").alias("r"), F.col("window.col_off").alias("c"))
    if keep is not None:
        out = out.where(keep(F.col("r"), F.col("c")))
    out = (
        out.repartition(partitions, "r", "c")
        .select(F.format_string(f"{name}_r%05d_c%05d", F.col("r"), F.col("c")).alias("source"), op(F.col("piece")).alias("tile"))
    )
    out.write.format("gtiff_gbx").option("nameCol", "source").mode("overwrite").save(out_dir)
    return list_files(out_dir, r".*\.tiff?$")


def grid_windows(width, height, tile=TERRAIN_TILE, overlap=TERRAIN_OVERLAP_PCT):
    """`[(col, row, width, height)]` of the overlapping tile grid `terrain_tiles` cuts (`gbx_rst_tooverlappingtiles` and the reader's
    `tileSize` grid are the same grid)."""
    from databricks.labs.gbx.pyrx.core.tiling import plan_grid_windows

    return list(plan_grid_windows(width, height, tile, tile, overlap))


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


WARP_CHUNK = 2048  # pixels of the target grid per chunk of a warp: a float32 chunk and its source window are a few MiB each
# The margin read around a chunk, in pixels of the TARGET grid (the code takes WARP_MARGIN_PX * res, `res` the target pixel
# size); it is about as many source pixels where the two sizes are close (the DEM: 10 m from 8.7 x 10.3 m; the land cover: 30 m
# from 30 m), and a target much finer than its source needs more. Found by a sweep, not from the kernel: a plane on a
# 1/3-arcsecond EPSG:4269 grid warped to 10 m in 64-pixel chunks against rasterio's whole-grid warp: a margin of 1, 2 or 4
# leaves NoData holes at chunk edges (80,967 / 38,658 / 579 pixels) because GDAL's warper reaches further than the bilinear
# kernel; 8 has none but errors up to 0.9 m; 16, 32 and 64 give the same result (0.24 m from rasterio, GDAL's approximate
# transformer per chunk) and at one 4096-pixel chunk 16 and 64 differ by 0.00024 m. So 16 is converged.
WARP_MARGIN_PX = 16


def warp_call(crs, res, resampling, as_float):
    """The GeoBrix calls of `grid_warp`, as text, for a table comment."""
    tail = " -> rx.rst_mapalgebra(array(t), '{\"calc\": \"A\"}') (Float32, NoData -9999)" if as_float else ""
    return (
        f"for each {WARP_CHUNK}-pixel chunk of the {float(res):g} m grid in {crs}: t = rx.rst_gdal(rx.rst_fromfile(<source>, None, <chunk + margin>, '{crs}'), "
        f"'reproject --output-crs={crs} --resampling={resampling} --resolution={float(res):g},{float(res):g} --bbox=<chunk> --bbox-crs={crs}')"
        f"{tail} -> gtiff_gbx -> mint_vrt -> prepare_cog"
    )


def grid_warp(spark, source, bounds_4326, cog_dir, name, scratch, work_dir, res, crs=UTM, resampling="bilinear", as_float=False,
              overview="AVERAGE", chunk=WARP_CHUNK):
    """Warp `source` (a raster or a VRT of rasters in any CRS) onto the north-up grid of `bounds_4326` in `crs` at `res`, with
    GeoBrix, and make the COG `<cog_dir>/<name>.cog` (`warp_call`). Returns its path.

    The grid is cut into chunks; each chunk's window of the source (with a margin of `WARP_MARGIN_PX` target pixels, the reach
    GDAL's warper needs past the chunk, found by a sweep) is read as a virtual tile and warped by GDAL's `reproject` (`gbx_rst_gdal`) onto exactly that chunk of the grid
    (`--bbox` and `--resolution`), so the chunks meet with no seam and no overlap. `as_float` makes each chunk Float32 with NoData
    -9999 (`gbx_rst_mapalgebra`), the NoData of the terrain rasters. The chunks are joined by `mint_vrt` and made a COG.
    """
    import shutil

    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._listing import list_files
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F

    transform, width, height = _grid(bounds_4326, crs, res)
    margin = WARP_MARGIN_PX * res
    rows = []
    for r0 in range(0, height, chunk):
        for c0 in range(0, width, chunk):
            x0, x1 = transform.c + c0 * res, transform.c + min(c0 + chunk, width) * res
            y1, y0 = transform.f - r0 * res, transform.f - min(r0 + chunk, height) * res
            wkt = f"POLYGON(({x0 - margin} {y0 - margin}, {x1 + margin} {y0 - margin}, {x1 + margin} {y1 + margin}, {x0 - margin} {y1 + margin}, {x0 - margin} {y0 - margin}))"
            cmd = f"reproject --output-crs={crs} --resampling={resampling} --resolution={float(res):g},{float(res):g} --bbox={x0:.6f},{y0:.6f},{x1:.6f},{y1:.6f} --bbox-crs={crs}"
            rows.append((f"{name}_r{r0:06d}_c{c0:06d}", wkt, cmd))
    os.makedirs(work_dir, exist_ok=True)
    out_dir = os.path.join(work_dir, "chunks")
    shutil.rmtree(out_dir, ignore_errors=True)
    manager.register_sources(spark, only=["gtiff_gbx"])
    df = spark.createDataFrame(rows, "source string, geom string, cmd string").repartition(max(1, min(len(rows), 128)), "source")
    t = rx.rst_gdal(rx.rst_fromfile(F.lit(source), None, F.col("geom"), crs), F.col("cmd"))
    if as_float:
        t = rx.rst_mapalgebra(F.array(t), F.lit('{"calc": "A"}'))
    df.select("source", t.alias("tile")).where(F.col("tile").isNotNull()).write.format("gtiff_gbx").option("nameCol", "source").mode("overwrite").save(out_dir)
    written = list_files(out_dir, r".*\.tiff?$", raise_on_empty=False)
    check_chunks(rows, written, what=f"{name} warp")
    return mosaic_to_cog(written, cog_dir, name, scratch, resampling=overview)


PICTURE_CHUNK = 1024  # pixels of the picture per chunk: a chunk of a 0.3 m file read for a 0.6 m picture is 2048 pixels, 16 MiB with 4 bands


def picture_call(res, bands=(1, 2, 3)):
    """The GeoBrix calls that make a NAIP picture (`naip_picture`), as text, for a table comment and a tileset's metadata."""
    r = f"{float(res):g}"
    picked = ", ".join(f"rx.rst_band(w, {b})" for b in bands)
    return (
        "for each pixel size of the flight: mint_vrt(<its files>); for each 1024-pixel chunk of the picture: "
        f"w = rx.rst_initnodata(rx.rst_fromfile(<vrt>, None, <chunk + 1 pixel>, 'EPSG:26913')), "
        f"rx.rst_resample_to_res(w, {r}, {r}, 'average' finer, 'bilinear' coarser) where the pixel size is not {r} m, "
        f"rx.rst_initnodata(rx.rst_frombands(array({picked}))) -> gtiff_gbx -> mint_vrt -> prepare_cog"
    )


def overview_chunk(chunk, gres, res, factors):
    """Pixels of a `res` picture per chunk, for files of `gres` read at `res` from the overviews `factors` of their VRT: the read
    takes the coarsest overview no coarser than `res`, so a chunk is sized to be `chunk` pixels of that overview (the native
    pixels when there is none), which keeps it under the read cap however coarse the picture."""
    f = max([1, *[k for k in factors if k * gres <= res * (1 + 1e-9)]])
    return max(16, int(chunk * gres * f / res))


def check_chunks(rows, written, what="picture"):
    """Fail unless every chunk of a picture was written: a chunk that gave no tile would leave NoData inside the picture, which
    the tile count (tiles that meet the picture's outline) cannot see. `rows` are the chunks asked for (`source` first),
    `written` the files the writer left."""
    want = {r[0] for r in rows}
    have = {os.path.basename(p).rsplit(".", 1)[0] for p in written}
    missing = sorted(want - have)
    if missing or len(have) != len(want):
        raise RuntimeError(f"{len(missing)} of {len(want)} {what} chunks were not written ({missing[:5]}), {len(have)} files. Fix: read the job log for the chunk's error tile.")


def picture_is_current(path, bounds_4326, res=NAIP_RES_M, crs=UTM, tol_px=1):
    """Whether the picture COG at `path` is the one `naip_picture` makes now: there, and on the grid of `bounds_4326` at `res` (a
    picture of an earlier window, after `NAIP_BBOX` moved, is not), its size within `tol_px` pixels. A picture made in chunks
    comes out 2 pixels wider and 1 taller than the grid (each chunk reaches one pixel past its edge), so a caller that keeps such
    a picture passes 3."""
    import rasterio

    if not os.path.exists(path):
        return False
    transform, width, height = _grid(bounds_4326, crs, res)
    with rasterio.open(path) as s:
        t = s.transform
        return abs(t.c - transform.c) < res and abs(t.f - transform.f) < res and abs(s.width - width) <= tol_px and abs(s.height - height) <= tol_px and abs(t.a - res) < 1e-6


def nir_band_as_data(vrt):
    """Mark the fourth band of a NAIP VRT as a data band, not alpha; returns `vrt`.

    NAIP files declare their near-infrared band as alpha (ExtraSamples), and the VRT keeps that. GDAL's warp, the engine of
    `gbx_rst_resample_to_res`, takes a band declared alpha as the mask and writes 255 wherever a pixel is valid: a 0.6 m or 0.3 m
    flight resampled to 1 m lost its near-infrared (the 2024 false-colour infrared was red everywhere, its NDVI wrong).
    """
    text = Path(vrt).read_text()
    band4 = r'(<VRTRasterBand\b[^>]*\bband="4"[^>]*>(?:(?!</VRTRasterBand>).)*?<ColorInterp>)Alpha(</ColorInterp>)'
    fixed = re.sub(band4, r"\1Undefined\2", text, flags=re.S)
    if fixed != text:
        Path(vrt).write_text(fixed)
    return vrt


def naip_picture(spark, files, bounds_4326, cog_dir, name, scratch, work_dir, res=NAIP_RES_M, crs=UTM, chunk=PICTURE_CHUNK, bands=(1, 2, 3), make=None,
                 overviews=False, mosaic=None):  # fmt: skip
    """The RGB picture COG of one NAIP flight over `bounds_4326`, `<cog_dir>/<name>.cog`, made by GeoBrix (`picture_call`).
    `bands=(1, 2, 3, 4)` keeps the near-infrared too: a mosaic of one pixel size of a flight of two, for the change act. `make`, a
    function of the chunk's 4-band tile column (NoData set, at `res`), makes another picture of it instead of the band stack: the
    relief task's false-colour infrared and NDVI.

    A NAIP file's fourth band is near-infrared, and a GeoBrix web tile maps a fourth band to alpha, so the picture keeps bands
    1-3. Black (0) is NoData (`gbx_rst_initnodata`), so the black corners of a file are transparent and a neighbour's pixels show
    through them in the mosaic. A flight of two pixel sizes (Texas 0.6 m, New Mexico 0.3 m) has a VRT for each; a chunk of the
    other size is resampled to `res`. Each chunk reaches one pixel past its edge, so the chunks overlap and leave no seam.
    `overviews=True`, for a picture far coarser than the files (2x their pixel or more): each chunk is read at `res` from the VRT's
    overviews (`gbx_rst_fromfile` with a resolution: the coarsest overview no coarser than `res`, 19.2 m for 38 m) and sized to the
    overview read (`overview_chunk`), then resampled to `res`. `mosaic`, a VRT already minted over the files (the 1 m slope
    overlay of 11,481 COGs), is read as it is, with its own bands, instead of a VRT minted here per pixel size, as a chunk read at the native pixel is over the read cap (a 38 m
    chunk of 0.6 m files is GBs decoded). Returns the COG path.
    """
    import rasterio
    from databricks.labs.gbx import manager
    from databricks.labs.gbx.ds._listing import list_files
    from databricks.labs.gbx.ds._mosaic import mint_vrt
    from databricks.labs.gbx.rasterx import functions as rx
    from pyspark.sql import functions as F
    from rasterio.warp import transform_bounds

    by_res = {}
    for f in [mosaic] if mosaic else files:
        with rasterio.open(f) as s:
            by_res.setdefault(round(abs(s.res[0]), 3), []).append(f)
    transform, width, height = _grid(bounds_4326, crs, res)
    os.makedirs(work_dir, exist_ok=True)
    manager.register_sources(spark, only=["gtiff_gbx"])
    rows = []
    read_at = {}  # pixel size of the files -> the resolution its chunks are read at (None: the native pixel)
    for i, (gres, group) in enumerate(sorted(by_res.items())):
        vrt = mosaic or nir_band_as_data(mint_vrt(sorted(group), out=os.path.join(work_dir, f"{name}_{gres:g}m.vrt")))
        with rasterio.open(vrt) as s:
            vb = transform_bounds(s.crs, crs, *s.bounds)
            factors = s.overviews(1)
        step = chunk
        read_at[float(gres)] = None
        if overviews and res >= 2 * gres:
            step, read_at[float(gres)] = overview_chunk(chunk, gres, res, factors), float(res)
        for r0 in range(0, height, step):
            for c0 in range(0, width, step):
                x0 = transform.c + (c0 - 1) * res
                x1 = transform.c + (min(c0 + step, width) + 1) * res
                y1 = transform.f - (r0 - 1) * res
                y0 = transform.f - (min(r0 + step, height) + 1) * res
                if x0 < vb[2] and x1 > vb[0] and y0 < vb[3] and y1 > vb[1]:
                    wkt = f"POLYGON(({x0} {y0}, {x1} {y0}, {x1} {y1}, {x0} {y1}, {x0} {y0}))"
                    rows.append((f"{name}_g{i}_r{r0:06d}_c{c0:06d}", vrt, wkt, float(gres)))
    import shutil

    out_dir = os.path.join(work_dir, "chunks")
    shutil.rmtree(out_dir, ignore_errors=True)
    for gres in sorted({r[3] for r in rows}):
        part = [r for r in rows if r[3] == gres]
        df = spark.createDataFrame(part, "source string, vrt string, geom string, gres double").repartition(max(1, min(len(part), 128)), "source")
        at = read_at[float(gres)]
        w = rx.rst_initnodata(rx.rst_fromfile(F.col("vrt"), None, F.col("geom"), crs) if at is None else rx.rst_fromfile(F.col("vrt"), None, F.col("geom"), crs, at))
        if at is not None or gres != res:  # an overview read gives the overview's own pixel, which is finer than `res`
            w = rx.rst_resample_to_res(w, res, res, "average" if gres < res else "bilinear")
        rgb = make(F.col("w")) if make is not None else rx.rst_initnodata(rx.rst_frombands(F.array(*[rx.rst_band(F.col("w"), b) for b in bands])))
        df.select("source", w.alias("w")).select("source", rgb.alias("tile")).where(F.col("tile").isNotNull()).write.format("gtiff_gbx").option("nameCol", "source").mode("append").save(out_dir)
    written = list_files(out_dir, r".*\.tiff?$", raise_on_empty=False)
    check_chunks(rows, written, what=f"{name} picture")
    return mosaic_to_cog(written, cog_dir, name, scratch)


# --- NLCD -----------------------------------------------------------------------------------------------------------------


def nlcd_note(srid, declared, same, px, target=ALBERS):
    """What was found about the land-cover file's CRS and what was done about it, as a sentence for the `rasters` row."""
    found = (
        f"The source file's CRS has no authority code (authority_srid_of gave None; GeoBrix reads it as WKT, '{declared[:40]}...'). "
        if srid is None
        else f"The source file's CRS is {declared}. "
    )
    if same:
        return found + f"It equals {target}; the window was cut onto the {px:g} m grid of {target} with nearest-neighbour."
    return found + f"It is Albers equal-area on the WGS 84 datum like {target} (NAD 83), so the window was warped to {target} with nearest-neighbour at {px:g} m."


def nlcd_crs(zip_path, inner, target=ALBERS):
    """`(source_crs, source_srid, note)` of the land-cover file, from its header only (the same words `window_nlcd` records)."""
    import rasterio
    from databricks.labs.gbx.core.crs import authority_srid_of, crs_equal, crs_to_canonical

    src_path = f"/vsizip/{zip_path}/{inner}" if str(zip_path).lower().endswith(".zip") else zip_path
    with rasterio.open(src_path) as s:
        srid, declared, same, px = authority_srid_of(s.crs), crs_to_canonical(s.crs), crs_equal(s.crs, target), abs(s.res[0])
    return declared, srid, nlcd_note(srid, declared, same, px, target)


NLCD_RES_M = 30.0


def window_nlcd(spark, zip_path, inner, bounds_4326, cog_dir, name, scratch, work_dir, target=ALBERS):
    """Cut `bounds_4326` out of the land-cover file `inner` of the zip (read through `/vsizip/`, as a virtual tile) and warp it to
    `target` at 30 m with nearest neighbour (classes must not blend), with GeoBrix (`grid_warp`), as the COG `<cog_dir>/<name>.cog`.

    The CONUS file is in an Albers equal-area CRS on the WGS 84 datum that has no authority code. GeoBrix's CRS helpers read it as
    WKT: `authority_srid_of` gives no SRID. Returns what was found and done, with the COG's path.
    """
    src_path = f"/vsizip/{zip_path}/{inner}" if str(zip_path).lower().endswith(".zip") else zip_path
    declared, srid, note = nlcd_crs(zip_path, inner, target)
    out = grid_warp(spark, src_path, bounds_4326, cog_dir, name, scratch, work_dir, NLCD_RES_M, crs=target, resampling="nearest", overview="NEAREST")
    return {"source_crs": declared, "source_srid": srid, "target": target, "note": note, "path": out}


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
    "flat) and escarpment (Lease B on the Pecos River breaks in Loving County, with relief). One row for each area and metric: aoi_name, metric, "
    "value and unit. A plain table with no FILE column, so a lookup (Lakehouse//RT, an app) reads it directly."
)
PRESET_COLUMNS = {
    "aoi_name": "hero or escarpment",
    "metric": "slope_gt_10pct_acres, disturbed_acres, mean_slope_pct, min_elevation_m, max_elevation_m or mean_elevation_m",
    "value": "The value of the metric",
    "unit": "acre, pct or m",
}


GAUGE_STATS_TABLE = "gauge_ground_stats"
GAUGE_RADIUS_M = 2000.0
GAUGE_STATS_COMMENT = (
    "The ground within 2 km of each stream gauge: slope, height and disturbed ground. One row for each gauge and metric (slope_gt_10pct_acres, "
    "disturbed_acres, mean_slope_pct, min_elevation_m, max_elevation_m, mean_elevation_m), worked out once from the aoi_raster_stats metrics of a 2 km "
    "circle (a buffer in EPSG:5070, back to 4326) so no raster is read when a question is asked. A plain table with no FILE column."
)
GAUGE_STATS_COLUMNS = {
    "gauge_id": "The stream gauge (a gauge_id of gauges_latest)",
    "metric": "slope_gt_10pct_acres, disturbed_acres, mean_slope_pct, min_elevation_m, max_elevation_m or mean_elevation_m",
    "value": "The value of the metric over the 2 km circle around the gauge",
    "unit": "acre, pct or m",
}


def gauge_circle_wkt(lon, lat, radius_m=GAUGE_RADIUS_M):
    """The circle of `radius_m` metres around a point as WKT in EPSG:4326, longitude first: a buffer in EPSG:5070 (metres), then back to 4326,
    the way the Genie question builds it (`st_transform(st_buffer(st_transform(geom, 5070), 2000), 4326)`)."""
    import pyproj
    import shapely
    from shapely.ops import transform as shp_transform

    fwd = pyproj.Transformer.from_crs("EPSG:4326", ALBERS, always_xy=True).transform
    back = pyproj.Transformer.from_crs(ALBERS, "EPSG:4326", always_xy=True).transform
    circle = shapely.buffer(shp_transform(fwd, shapely.Point(float(lon), float(lat))), float(radius_m), quad_segs=8)
    return shapely.to_wkt(shp_transform(back, circle), rounding_precision=8)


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


# Databricks SQL 2026.49 and later refuse a Unity Catalog function that reads the contents of a FILE: a create or a call of `gbx_rst_fromfile`
# (or of a function that calls it) fails with FILE_ACCESS_IN_CATALOG_OBJECT. A SQL warehouse pinned to Databricks SQL 2026.48 runs it. These gold
# functions read a raster through it, directly or through `aoi_raster_stats`. The tasks that create them skip such a function, with one line
# that says what to do, and go on with the rest.
FROMFILE_FUNCTIONS = ("aoi_raster_stats", "raster_values_at_points", "screen_aoi", "wells_on_slope")
FILE_ACCESS_REFUSED = "FILE_ACCESS_IN_CATALOG_OBJECT"


def fromfile_missing(exc):
    """True when `exc` (a failed statement) is the `gbx_rst_fromfile` limitation: an unresolved `gbx_rst_fromfile` or `aoi_raster_stats` routine
    (the function is not in the schema), or a refusal to read a FILE in a catalog object (a warehouse on Databricks SQL 2026.49 or later)."""
    text = str(exc).split(". Statement:", 1)[0]  # the error only: the statement echoed after it names the function it creates
    if FILE_ACCESS_REFUSED in text:
        return "fromfile" in text or "aoi_raster_stats" in text
    return ("UNRESOLVED_ROUTINE" in text or "ROUTINE_NOT_FOUND" in text) and ("gbx_rst_fromfile" in text or "aoi_raster_stats" in text)


def fromfile_usable(run, gbx_schema):
    """True when `gbx_rst_fromfile` of `gbx_schema` (`catalog.schema`) can be called on the warehouse `run` sends statements to.

    One call on a NULL FILE: a warehouse on Databricks SQL 2026.48 gives NULL, one on 2026.49 or later refuses it, and a schema without the
    function does not resolve it. Those two are the limitation (`fromfile_missing`) and give False; any other error is raised."""
    quoted = ".".join(f"`{p}`" for p in gbx_schema.split("."))
    try:
        run(f"SELECT {quoted}.gbx_rst_fromfile(CAST(NULL AS FILE)) IS NULL AS ok")
    except RuntimeError as exc:
        if fromfile_missing(exc):
            return False
        raise
    return True


def fromfile_skip_line(name, effect=""):
    """The one line a task logs for a function, table, check or example it skips because of the `gbx_rst_fromfile` limitation. `effect` says what the task does instead."""
    return (
        f"SKIPPED {name}: it reads rasters through gbx_rst_fromfile, which Databricks SQL 2026.49 and later refuse in a Unity Catalog function. "
        "Fix: run it on a SQL warehouse pinned to Databricks SQL 2026.48 (release notes 0.6.1, Known limitations)." + (f" {effect}" if effect else "")
    )


def run_install(statements, run, say):
    """Send the statements of `gbx.uc.install(..., dry_run=True)` one by one. A refusal of the `gbx_rst_fromfile` create (Databricks SQL 2026.49
    and later) skips that function and its helpers with one line; any other error is raised."""
    skipped = False
    for st in statements:
        if skipped and "fromfile" in st.split("(", 1)[0]:
            continue
        try:
            run(st)
        except RuntimeError as exc:
            if "fromfile" not in st.split("(", 1)[0] or not fromfile_missing(exc):
                raise
            skipped = True
            say(fromfile_skip_line("gbx_rst_fromfile"))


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


def values_function_ddl(catalog, schema, gbx_schema):
    """`CREATE OR REPLACE FUNCTION` of `raster_values_at_points` in `catalog.schema`: the value of a raster at an array of points. It calls
    the GeoBrix UC functions in `gbx_schema` (`catalog.schema`), reads the table `rasters` of `catalog.schema`, and takes plain types only
    (two strings and a boolean: the kind, the points as one JSON array of id, lon, lat objects, and exact), which the Genie space can plan with and the GeoBrix functions' FILE and GEOMETRY parameters it cannot."""
    return _fill(
        VALUES_SQL_FILE.read_text(),
        {
            "function": f"`{catalog}`.`{schema}`.raster_values_at_points",
            "rasters": f"`{catalog}`.`{schema}`.rasters",
            "gbx": _quote(gbx_schema) + ".",
            "box_area_m2": BOX_AREA_SQL.format(geom="wx"),
            "read_res": read_res_sql(res="res_m", area="area_m2"),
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
