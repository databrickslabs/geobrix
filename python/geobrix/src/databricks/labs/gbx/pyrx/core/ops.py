"""Spark-free RasterX *Operations* ports: try-open validity check, format
conversion, internal-overview building, and point sampling.

Faithful ports of the heavyweight ``gbx_rst_tryopen`` / ``gbx_rst_asformat`` /
``gbx_rst_buildoverviews`` / ``gbx_rst_sample`` expressions, implemented with
rasterio's bundled GDAL (no JAR)."""

import math
import os
import shutil

import rasterio
import shapely.wkb
from rasterio._base import driver_supports_mode
from rasterio.enums import Resampling
from rasterio.io import MemoryFile

from databricks.labs.gbx._gdal_policy import (
    activate,
    bytes_refused_light_names,
    open_bytes,
    open_data,
)
from databricks.labs.gbx.pyrx.core import compression as _comp
from databricks.labs.gbx.pyrx.core.analysis import cog_convert
from databricks.labs.gbx.pyrx.core.local_temp import (
    new_local_temp_dir,
    new_local_temp_file,
)

# Heavyweight gdaladdo resampling name -> rasterio.enums.Resampling name.
# Mirrors the AllowedResampling set in RST_BuildOverviews.scala; "near" is the
# heavyweight alias for "nearest" and "cubicspline" maps to GDAL's cubic_spline.
_OVERVIEW_RESAMPLING_MAP = {
    "nearest": "nearest",
    "near": "nearest",
    "average": "average",
    "rms": "rms",
    "gauss": "gauss",
    "cubic": "cubic",
    "cubicspline": "cubic_spline",
    "lanczos": "lanczos",
    "bilinear": "bilinear",
    "mode": "mode",
}


def try_open(raster_bytes: bytes) -> bool:
    """Return True if ``raster_bytes`` open as a valid raster, False otherwise.

    Mirrors the heavyweight ``gbx_rst_tryopen``: any failure to open (corrupt
    bytes, unknown format, etc.) yields False rather than raising.
    """
    if raster_bytes is None:
        return False
    try:
        # an open, not a read: a tile too large to decode still opens
        with MemoryFile(bytes(raster_bytes)) as mf, open_bytes(mf) as ds:
            # Touch a property so a lazily-opened-but-invalid dataset still trips.
            _ = ds.count
        return True
    except Exception:
        return False


# Raster drivers that write a file but that rasterio's extension map does not list: COG shares
# ``tif`` with GTiff (only GTiff survives), and the Surfer grids have no extension of
# their own. (The other drivers the map hides cannot be encoded to one buffer: ENVI and ISCE
# write a header file beside the data, ROI_PAC and Leveller need a file type or a creation option
# of their own.) A driver of the refused tile-bytes class (VRT, VICAR, ISIS3 ...) is no writer here: a tile's
# bytes in that format would not open again (``_gdal_policy.open_bytes``).
_EXTENSIONLESS_WRITERS = ("COG", "GS7BG", "GSAG", "GSBG")


def _writable_drivers() -> set:
    """Raster driver short names this GDAL build can encode to.

    ``raster_driver_extensions`` maps each file extension to ONE driver, so a driver that
    shares its extension with another, or has none, is hidden from it:
    :data:`_EXTENSIONLESS_WRITERS` are added back from the registered-driver list. The drivers GeoBrix
    refuses to open from tile bytes are left out: the tile would not open again (with the driver policy off
    nothing is refused, and nothing is left out).
    """
    drivers = set(rasterio.drivers.raster_driver_extensions().values())
    with rasterio.Env() as env:
        registered = env.drivers()
        drivers.update(d for d in _EXTENSIONLESS_WRITERS if d in registered)
    if activate()["mode"] == "off":
        return drivers
    return drivers - set(bytes_refused_light_names())


def driver_name(new_format: str) -> str:
    """The GDAL short name that ``new_format`` names, in any case (GDAL looks a driver up
    case-insensitively); ValueError when this GDAL build cannot encode to it."""
    available = _writable_drivers()
    by_lower = {d.lower(): d for d in available}
    name = by_lower.get(str(new_format).lower())
    if name is None:
        raise ValueError(
            f"rst_asformat: driver '{new_format}' is not available in this "
            "GDAL build, or is a format whose bytes GeoBrix does not open as a tile "
            f"(it can name other files); available: {', '.join(sorted(available))}"
        )
    return name


def known_driver(name, fn: str) -> str:
    """GDAL's spelling of the driver short name ``name`` (any case) for a constructor's driver hint; ValueError
    naming the value when this GDAL build has no such driver, or the driver is vector-only (no ``DCAP_RASTER``,
    such as 'GeoJSON' or 'ESRI Shapefile')."""
    with rasterio.Env() as env:
        registered = env.drivers()
    by_lower = {d.lower(): d for d in registered}
    hit = by_lower.get(str(name).lower())
    if hit is None or not driver_supports_mode(hit, "DCAP_RASTER"):
        raise ValueError(
            f"{fn}: driver '{name}' is not a GDAL raster driver in this build. "
            "Fix: use a GDAL raster driver short name such as 'GTiff', 'PNG' or 'netCDF'."
        )
    return hit


def content_refusal(exc) -> str:
    """The reason and Fix of ``rst_fromcontent`` for bytes that cannot be opened as a raster (what GDAL or the driver
    policy says, then how to pass a raster file's bytes)."""
    return (
        f"rst_fromcontent: the content cannot be opened as a raster: {exc}. "
        "Fix: pass the bytes of a whole raster file in a format GDAL reads, such as the content column of "
        "spark.read.format('binaryFile')."
    )


def written_driver(new_format: str) -> str:
    """The driver the bytes of ``as_format(ds, new_format)`` open as, for the tile metadata:
    the driver itself, except COG, which is a layout of a GeoTIFF and opens as ``GTiff`` (the
    stamp of ``rst_cog_convert`` too, so a writer passes the bytes through, keeping the layout
    and the codec that were asked for, instead of re-encoding them with its own defaults).
    """
    name = driver_name(new_format)
    return "GTiff" if name == "COG" else name


def as_format(ds, new_format: str) -> bytes:
    """Re-encode the raster to another GDAL driver (e.g. PNG, GTiff, COG).

    Mirrors the heavyweight ``gbx_rst_asformat``. Validates the requested
    driver (in any case) is available in rasterio's bundled GDAL build; raises
    ValueError otherwise. Returns the raster bytes encoded in ``new_format``.

    ``COG`` yields a Cloud Optimized GeoTIFF (``LAYOUT=COG``): the COG driver
    only copies an existing dataset and its layout needs the canonical
    block-size / overview / codec options, so it goes through ``cog_convert``
    with the ``rst_cog_convert`` defaults (512 blocks, AVERAGE overviews) and
    the size-adaptive codec. Other copy-only drivers (PNG, JPEG, ...) are
    written by rasterio through a buffered copy.
    """
    new_format = driver_name(new_format)
    if new_format == "COG":
        return cog_convert(ds, "AUTO", 512, "AVERAGE")
    data = ds.read()
    profile = _comp.source_profile(ds.profile, unless_jpeg=True)
    profile.update(driver=new_format)
    try:
        if new_format in _FILE_WRITERS:
            return _encode_via_file(profile, data, _FILE_WRITERS[new_format])
        with MemoryFile() as mf:
            with mf.open(**profile) as dst:
                if new_format == "GTiff":
                    _comp.match_alpha(dst, ds.colorinterp)
                dst.write(data)
            return mf.read()
    except (SystemError, TypeError) as exc:
        # the binding's own failure of a driver that cannot encode a tile through a buffer: a clear refusal, not a
        # raw SystemError or TypeError from rasterio's writer
        raise ValueError(
            f"rst_asformat: driver '{new_format}' cannot encode a tile here (rasterio: {exc}). "
            "Fix: encode to GTiff, COG or PNG instead, or write this format with plain GDAL."
        ) from exc


# Drivers whose georeferencing a buffered (in-memory) write loses: the JPEG 2000 encoder drops the CRS of the file it
# creates in memory. They write to a file with their own extension, and the bytes are read back.
_FILE_WRITERS = {"JP2OpenJPEG": ".jp2"}


def _encode_via_file(profile: dict, data, extension: str) -> bytes:
    """The bytes of *data* written with *profile* to a file named with *extension* in a local folder of its own."""
    folder = new_local_temp_dir("gbx_asformat_")
    try:
        path = os.path.join(folder, "tile" + extension)
        # the source's strip or tile layout is a GeoTIFF's, not the format's: the encoder chooses its own
        profile = {
            k: v
            for k, v in profile.items()
            if k not in ("blockxsize", "blockysize", "tiled")
        }
        with open_data(path, "w", **profile) as dst:
            dst.write(data)
        with open(path, "rb") as fh:
            return fh.read()
    finally:
        shutil.rmtree(folder, ignore_errors=True)


def check_overview_args(levels, resampling):
    """The validated ``(levels as ints, lower-case resampling key)`` of a build_overviews call; ValueError, naming the
    value, for no levels, a level below 2 or a resampling word that names none."""
    if levels is None or len(levels) == 0:
        raise ValueError(
            "rst_buildoverviews: levels must be a non-empty integer array "
            "(e.g. [2, 4, 8])"
        )
    levels = [int(level) for level in levels]
    for level in levels:
        if level < 2:
            raise ValueError(
                f"rst_buildoverviews: each level must be >= 2; got {level} in levels {levels}"
            )
    resampling = (
        "average" if resampling is None or resampling == "" else str(resampling)
    )
    key = resampling.lower()
    if key not in _OVERVIEW_RESAMPLING_MAP:
        allowed = ", ".join(sorted(_OVERVIEW_RESAMPLING_MAP))
        raise ValueError(
            f"rst_buildoverviews: unsupported resampling '{resampling}'; "
            f"allowed: {allowed}"
        )
    return levels, key


def build_overviews(ds, levels, resampling: str = "average") -> bytes:
    """Build internal pyramid overviews at ``levels`` and return GTiff bytes.

    Mirrors the heavyweight ``gbx_rst_buildoverviews``:
      * ``levels`` is a non-empty list of integer decimation factors, each >= 2.
      * ``resampling`` defaults to "average"; mapped to rasterio's Resampling
        enum (near->nearest, cubicspline->cubic_spline, ...).

    Overviews are embedded internally in the GTiff (no .ovr sidecar).
    """
    levels, key = check_overview_args(levels, resampling)
    resampling_enum = Resampling[_OVERVIEW_RESAMPLING_MAP[key]]

    data = ds.read()
    out_dtype = ds.dtypes[0]
    profile = _comp.source_profile(ds.profile)
    profile.update(driver="GTiff")
    profile.update(
        _comp.creation_opts(out_dtype, decoded_bytes=data.nbytes, compress="auto")
    )
    # BuildOverviews needs an r+ dataset; reopening a MemoryFile in update mode
    # mints a fresh vsimem path that does not see the just-written bytes. A
    # round-trip through a real temp file keeps the path stable, so overviews
    # embed internally; then read the bytes (with their .ovr) back.
    tmp = new_local_temp_file(suffix=".tif")
    try:
        with open_data(tmp, "w", **profile) as dst:
            _comp.match_alpha(dst, ds.colorinterp)
            dst.write(data)
        with open_data(tmp, "r+") as dst:
            dst.build_overviews(levels, resampling_enum)
            dst.update_tags(ns="rio_overview", resampling=key)
        with open(tmp, "rb") as fh:
            return fh.read()
    finally:
        os.unlink(tmp)


def sample(ds, geom, geom_crs=None) -> list:
    """Sample per-band raster values at a POINT geometry.

    Mirrors the heavyweight ``gbx_rst_sample`` (requires a POINT; one Double per
    band in band order) with two robustness guarantees beyond the heavy compute
    path:

      * **CRS alignment (Rule 1)** — ``geom`` may be a shapely geometry (carrying
        an SRID via ``shapely.set_srid``) or raw WKB/EWKB ``bytes`` (back-compat).
        The point's source CRS is resolved per-geom: an embedded SRID wins; else
        the explicit ``geom_crs`` (int SRID or CRS string, incl. ESRI/WKT); else
        None. When the source CRS is known and the raster has a CRS, the point is
        reprojected to the raster CRS before indexing (so a 4326 point against a
        UTM raster lands correctly). A CRS-less point is assumed already aligned —
        never errors. (Heavy's pure ``execute`` path assumes pre-aligned; the
        light tier reprojects so a differently-projected point does not miss.)
      * **Graceful out-of-bounds** — a point outside the raster pixel extent
        returns ``None`` (not the NoData fill ``ds.sample`` would emit, and not a
        crash), matching heavy ``RST_Sample`` which returns ``null``.
    """
    if isinstance(geom, (bytes, bytearray)):
        geom = shapely.wkb.loads(bytes(geom))  # handles WKB and EWKB
    if geom.geom_type != "Point":
        raise ValueError(f"rst_sample requires a POINT geometry; got {geom.geom_type}")

    x, y = geom.x, geom.y
    srid = shapely.get_srid(geom)  # 0 when no SRID is set
    dst_crs = ds.crs  # rasterio CRS or None
    from databricks.labs.gbx.pyrx.core.crs import resolve_source_crs

    src_crs = resolve_source_crs(srid, crs=geom_crs)  # Rule 1 (embedded wins)
    if src_crs is not None and dst_crs is not None:
        try:
            from databricks.labs.gbx.pyrx.core.crs import get_transformer

            if src_crs != dst_crs:
                x, y = get_transformer(src_crs, dst_crs).transform(x, y)
        except Exception:
            # Unknown EPSG / transform failure -> assume already aligned.
            x, y = geom.x, geom.y

    # Guard the pixel extent ourselves: ds.sample yields the band's NoData fill
    # for an out-of-window point rather than signalling miss, so a row far from
    # the raster would look like a valid (NoData) reading. ds.index gives the
    # (row, col); outside [0,h) x [0,w) -> None (heavy returns null).
    row, col = ds.index(x, y)
    if not (0 <= row < ds.height and 0 <= col < ds.width):
        return None
    values = list(ds.sample([(x, y)]))[0]
    nodata = ds.nodata
    if nodata is not None:
        nd = float(nodata)
        nan_nodata = math.isnan(nd)

        def is_nodata(v) -> bool:
            # a NaN NoData marks a NaN pixel (NaN == NaN is false, so compare by isnan)
            return math.isnan(float(v)) if nan_nodata else float(v) == nd

        return [None if (v is None or is_nodata(v)) else float(v) for v in values]
    return [float(v) for v in values]


def _points_xy(geoms, dst_crs, geom_crs):
    """``(x, y)`` arrays of *geoms* (shapely points or None) in the raster CRS *dst_crs*: NaN where there is no point.

    Each point's source CRS is resolved as :func:`sample` resolves it (an embedded SRID wins, then *geom_crs*), one
    transformer per source CRS for all of its points. A transform that fails leaves those points as they are, as
    :func:`sample` does. A geometry that is not a POINT raises, as :func:`sample` does.
    """
    import numpy as np

    from databricks.labs.gbx.pyrx.core.crs import get_transformer, resolve_source_crs

    arr = np.empty(len(geoms), dtype=object)
    arr[:] = list(geoms)
    types = shapely.get_type_id(arr)  # -1 for None
    bad = (types != -1) & (types != 0)  # 0 = Point
    if bad.any():
        kind = arr[np.flatnonzero(bad)[0]].geom_type
        raise ValueError(f"rst_samplepoints requires POINT geometries; got {kind}")
    arr[shapely.is_empty(arr)] = (
        None  # an empty point has no coordinates (GEOS refuses get_x on one)
    )
    xs = shapely.get_x(arr).astype("float64")  # NaN for None and an empty point
    ys = shapely.get_y(arr).astype("float64")
    srids = shapely.get_srid(arr)
    if dst_crs is None:
        return xs, ys
    live = np.isfinite(xs) & np.isfinite(ys)
    for srid in np.unique(srids[live]):
        src_crs = resolve_source_crs(int(srid), crs=geom_crs)
        if src_crs is None or src_crs == dst_crs:
            continue
        m = live & (srids == srid)
        try:
            if (
                m.sum() == 1
            ):  # one point: pyproj takes scalars (a 1-element array is deprecated there)
                (k,) = np.flatnonzero(m)
                tx, ty = get_transformer(src_crs, dst_crs).transform(
                    float(xs[k]), float(ys[k])
                )
            else:
                tx, ty = get_transformer(src_crs, dst_crs).transform(xs[m], ys[m])
        except (
            Exception
        ):  # noqa: BLE001 - unknown CRS / failed transform: assume aligned (as sample)
            continue
        xs[m], ys[m] = tx, ty
    return xs, ys


def _block_shape(ds):
    """The (rows, cols) of one block of band 1 (the unit GDAL decodes), or 256 x 256 where the dataset does not say."""
    try:
        bh, bw = ds.block_shapes[0]
        return max(1, int(bh)), max(1, int(bw))
    except Exception:  # noqa: BLE001 - a view or driver without block shapes
        return 256, 256


def sample_points(ds, geoms, geom_crs=None) -> list:
    """The value of each band at each of many POINTs: one list per point, in the order given.

    Each element is what :func:`sample` gives for that point (nearest pixel, the point moved to the raster CRS, a
    point outside the raster ``None``, a band on NoData ``None`` in its list), and also ``None`` for a ``None`` or
    empty point and for one whose coordinates are not finite. A NaN NoData marks a NaN pixel as NoData too. A
    geometry that is not a POINT raises.

    The pixels are read in one call for the box of the points when they are dense (at least half the blocks of the box
    hold a point) and the box is under the tile read cap (``budget.tile_read_cap``). Otherwise the points are grouped by
    block of the source, and each group reads the box of its points (no more than one block). A block over the cap (a
    striped file whose one strip is the whole raster) is read a pixel at a time for its points: that bounds the array
    this code holds, not GDAL's own decode, which for a compressed strip decodes the strip, as ``sample`` does.

    RUST-REVISIT: the Python per point is the CRS move setup and the list build; the pixels are GDAL's decode and
    numpy indexing (see the register row for rst_samplepoints).
    """
    import numpy as np
    from rasterio.transform import rowcol
    from rasterio.windows import Window

    from databricks.labs.gbx.pyrx.core.budget import grid_bytes, tile_read_cap

    n = len(geoms)
    out = [None] * n
    if n == 0:
        return out
    xs, ys = _points_xy(geoms, ds.crs, geom_crs)
    live = np.flatnonzero(np.isfinite(xs) & np.isfinite(ys))
    if live.size == 0:
        return out
    rows, cols = rowcol(ds.transform, xs[live], ys[live])
    rows = np.asarray(rows, dtype="int64").reshape(-1)
    cols = np.asarray(cols, dtype="int64").reshape(-1)
    inside = (rows >= 0) & (rows < ds.height) & (cols >= 0) & (cols < ds.width)
    idx, rows, cols = live[inside], rows[inside], cols[inside]
    if idx.size == 0:
        return out

    # blocks of the SOURCE: a window view's rows and columns start at its offset in the file, so the block grid is
    # shifted by it (a group is then one source block, not up to four)
    bh, bw = _block_shape(ds)
    ro, co, src_w = getattr(ds, "source_offset", (0, 0, ds.width))
    nbc = -(-src_w // bw)
    key = ((rows + ro) // bh) * nbc + ((cols + co) // bw)
    order = np.argsort(key, kind="stable")
    idx, rows, cols, key = idx[order], rows[order], cols[order], key[order]
    starts = np.flatnonzero(np.r_[True, key[1:] != key[:-1]])
    ends = np.r_[starts[1:], key.size]

    bands = list(ds.indexes)
    dtypes = [ds.dtypes[b - 1] for b in bands]
    values = np.empty((len(bands), idx.size), dtype="float64")
    cap = tile_read_cap()
    # Dense points (at least half the blocks of their box hold one) under the cap: one read of the box. GDAL decodes
    # the same blocks either way, but one read lets it fetch them together (a Volume or a remote file pays per request).
    r0, c0 = int(rows.min()), int(cols.min())
    h, w = int(rows.max()) - r0 + 1, int(cols.max()) - c0 + 1
    sr0, sc0 = r0 + ro, c0 + co
    box_blocks = ((sr0 + h - 1) // bh - sr0 // bh + 1) * (
        (sc0 + w - 1) // bw - sc0 // bw + 1
    )
    if 2 * starts.size >= box_blocks and grid_bytes(w, h, dtypes) <= cap:
        data = ds.read(bands, window=Window(c0, r0, w, h))
        values[:, :] = data[:, rows - r0, cols - c0]
        starts = ends = ()
    for s, e in zip(starts, ends):
        r, c = rows[s:e], cols[s:e]
        r0, c0 = int(r.min()), int(c.min())
        h, w = int(r.max()) - r0 + 1, int(c.max()) - c0 + 1
        if grid_bytes(w, h, dtypes) <= cap:
            data = ds.read(bands, window=Window(c0, r0, w, h))
            values[:, s:e] = data[:, r - r0, c - c0]
        else:
            for j in range(s, e):
                px = ds.read(bands, window=Window(int(cols[j]), int(rows[j]), 1, 1))
                values[:, j] = px[:, 0, 0]

    nodata = ds.nodata
    if nodata is not None:
        nd = float(nodata)
        missing = np.isnan(values) if nd != nd else values == nd
    else:
        missing = np.zeros(values.shape, dtype=bool)
    vals = values.T.tolist()
    miss = missing.T
    for k, i in enumerate(idx.tolist()):
        row = vals[k]
        if miss[k].any():
            row = [None if m else v for v, m in zip(row, miss[k])]
        out[i] = row
    return out
