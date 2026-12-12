"""UC Python handlers for the raster tile functions: a materialized tile in, the session function's answer out.

Import-light, as :mod:`databricks.labs.gbx.uc.handlers`: no pyspark, and a kernel module is imported when its
handler first runs, so a function needs only the dependencies its manifest block declares. Each handler is a thin
function over the pure core of the light kernel (``pyrx/core``), built from a table:

- NULL in is NULL out; an error tile (no raster, no path, ``last_error`` or ``error_message`` in its metadata) passes through a
  tile-returning function and is NULL for any other.
- A virtual tile (a path, no raster bytes) is refused with a ``Fix:`` that names the session function: virtual
  tiles are session-only.
- A tile decoded over :data:`DECODED_CAP` is refused with a ``Fix:``, never truncated. The cap is the Serverless
  worker's, not the transport's: a tile of 256 MiB reaches a function, but no decoding kernel has been measured above
  this size on a Unity Catalog sandbox.
- Data a function cannot read (corrupt bytes, a pixel outside the grid) is NULL: a UC function has no error tile.
  A parameter error raises with a ``Fix:`` line. Resource exhaustion and a missing dependency are never data.
- A function that returns a tile builds it with :func:`tile_row`: a result decoded over the cap is refused with a
  ``Fix:`` too (a resample or a cast can grow a tile), and an error tile goes through unchanged.
"""

from __future__ import annotations

import importlib
from typing import Callable, Dict, Optional

from databricks.labs.gbx.pyrx.core.budget import (
    UC_DECODED_CAP,
    UC_WINDOWED_DECODED_CAP,
    decoded_bytes,
    grid_bytes,
    size_text,
)
from databricks.labs.gbx.uc.handlers import _field, _geom_bytes, _Refusal, _refuse

# The decoded size above which a tile is refused: one value for every handler (see the module doc).
DECODED_CAP = UC_DECODED_CAP
# The larger cap of the functions that read a tile in windows only (see uc.forms); every other handler uses DECODED_CAP.
WINDOWED_DECODED_CAP = UC_WINDOWED_DECODED_CAP
ERROR_KEY = "last_error"
_CORES = "databricks.labs.gbx.pyrx.core"

HANDLERS: Dict[str, Callable] = {}


class _Parameter(ValueError):
    """A wrong argument: it raises (it is not data), whatever the tile holds."""


def cap_refusal(fn: str, decoded: int, cap: int) -> _Refusal:
    """A tile decoded over the cap: the text of the session's read-cap refusal, and a Fix that names the function."""
    return _Refusal(
        f"{fn}: the tile is {size_text(decoded)} decoded, over the {size_text(cap)} a Unity Catalog function "
        f"decodes. Fix: run {fn} in a notebook or job session, or retile first (gbx_rst_retile) so each tile is smaller"
    )


def _is_error_tile(tile) -> bool:
    """The session's rule (``pyrx.functions._error_tile_of``): a swallowed failure has no raster and no path, and its
    reason is under ``last_error`` or ``error_message``. A tile that still has pixels is never one: the combine and
    merge results carry a note of the members they skipped under ``last_error``."""
    if _field(tile, "raster") is not None or _field(tile, "path") is not None:
        return False
    md = _metadata(tile)
    return ERROR_KEY in md or "error_message" in md


def _metadata(tile) -> dict:
    """A tile's metadata as a dict, whatever form the sandbox hands a MAP in: a dict (measured), or the pairs of it (a
    list of ``(key, value)`` or of ``{key, value}`` structs). NULL and an empty map are an empty dict: a tile with no
    raster, no path and no reason is not an error tile, it is an empty one (NULL out).
    """
    md = _field(tile, "metadata")
    if not md:
        return {}
    if hasattr(md, "items"):
        return dict(md.items())
    try:
        return {
            (p["key"] if hasattr(p, "keys") else p[0]): (
                p["value"] if hasattr(p, "keys") else p[1]
            )
            for p in md
        }
    except (KeyError, IndexError, TypeError, ValueError):
        return {}


def raster_of(fn: str, tile) -> Optional[bytes]:
    """The raster bytes of a materialized tile. None for a tile with nothing to read (NULL, an error tile, an empty
    one); a virtual tile is refused."""
    if tile is None:
        return None
    raster = _field(tile, "raster")
    if raster is not None:
        return bytes(raster)
    if _field(tile, "path") is not None:
        raise _refuse(fn, "virtual tiles (a path, no raster bytes) are session-only")
    return None


def _kernel(module: str, attr: str) -> Callable:
    return getattr(importlib.import_module(f"{_CORES}.{module}"), attr)


def with_dataset(
    fn: str, tile, kernel: Callable, on_empty=None, header_only: bool = False
):
    """Open a materialized tile's raster, refuse it over the cap, and return ``kernel(ds)``.

    Unreadable bytes, and a kernel that cannot read the pixels, are NULL. A refusal, a wrong argument, resource
    exhaustion and a missing dependency raise. ``on_empty`` is the answer for an error tile (default NULL).
    ``header_only`` is for a kernel that reads no pixel (a size, a CRS, a geotransform, a tag): the cap guards the memory
    a decode takes, so such a tile is opened at any size the transport carries.
    """
    from rasterio.io import MemoryFile

    from databricks.labs.gbx._gdal_policy import open_bytes

    raster = raster_of(fn, tile)
    if raster is None:
        return on_empty if tile is not None and _is_error_tile(tile) else None
    try:
        with MemoryFile(raster) as mf, open_bytes(mf) as ds:
            if not header_only:
                decoded = decoded_bytes(ds)
                if decoded > DECODED_CAP:
                    raise cap_refusal(fn, decoded, DECODED_CAP)
            return kernel(ds)
    except (MemoryError, RecursionError, ImportError, _Refusal, _Parameter):
        raise
    except Exception:  # noqa: BLE001 - unreadable data is NULL on UC (no error tile)
        return None


def _scalar(
    sql_name: str,
    module: str,
    attr: str,
    nargs: int = 0,
    on_empty=None,
    header_only: bool = False,
) -> Callable:
    """A handler ``(tile, *args)`` that answers ``<module>.<attr>(ds, *args)``; a NULL argument is NULL.
    ``header_only`` marks a kernel that reads no pixel: it answers a tile of any size (see :func:`with_dataset`).
    """
    fn = sql_name

    def handler(tile, *args):
        if tile is None or any(a is None for a in args):
            return None
        return with_dataset(
            fn,
            tile,
            lambda ds: _kernel(module, attr)(ds, *args),
            on_empty,
            header_only,
        )

    handler.__name__ = sql_name[len("gbx_") :]
    handler.__doc__ = f"{sql_name} over a materialized tile (core.{module}.{attr})."
    HANDLERS[sql_name] = handler
    return handler


# --- header accessors: size, CRS, geotransform, metadata, pixel <-> world ---------------------------------------
rst_width = _scalar("gbx_rst_width", "accessors", "width", header_only=True)
rst_height = _scalar("gbx_rst_height", "accessors", "height", header_only=True)
rst_numbands = _scalar("gbx_rst_numbands", "accessors", "numbands", header_only=True)
rst_srid = _scalar("gbx_rst_srid", "accessors", "srid", header_only=True)
rst_crs = _scalar("gbx_rst_crs", "accessors", "crs", header_only=True)
rst_pixelwidth = _scalar(
    "gbx_rst_pixelwidth", "accessors", "pixelwidth", header_only=True
)
rst_pixelheight = _scalar(
    "gbx_rst_pixelheight", "accessors", "pixelheight", header_only=True
)
rst_upperleftx = _scalar(
    "gbx_rst_upperleftx", "accessors", "upperleftx", header_only=True
)
rst_upperlefty = _scalar(
    "gbx_rst_upperlefty", "accessors", "upperlefty", header_only=True
)
rst_scalex = _scalar("gbx_rst_scalex", "accessors", "scalex", header_only=True)
rst_scaley = _scalar("gbx_rst_scaley", "accessors", "scaley", header_only=True)
rst_skewx = _scalar("gbx_rst_skewx", "accessors", "skewx", header_only=True)
rst_skewy = _scalar("gbx_rst_skewy", "accessors", "skewy", header_only=True)
rst_rotation = _scalar("gbx_rst_rotation", "accessors", "rotation", header_only=True)
rst_boundingbox = _scalar(
    "gbx_rst_boundingbox", "accessors", "boundingbox", header_only=True
)
rst_format = _scalar("gbx_rst_format", "accessors", "format", header_only=True)
rst_type = _scalar("gbx_rst_type", "accessors", "type", header_only=True)
rst_getnodata = _scalar("gbx_rst_getnodata", "accessors", "getnodata", header_only=True)
rst_georeference = _scalar(
    "gbx_rst_georeference", "accessors", "georeference", header_only=True
)
rst_metadata = _scalar("gbx_rst_metadata", "accessors", "metadata", header_only=True)
rst_subdatasets = _scalar(
    "gbx_rst_subdatasets", "accessors", "subdatasets", header_only=True
)
rst_rastertoworldcoord = _scalar(
    "gbx_rst_rastertoworldcoord", "coords", "raster_to_world_coord", header_only=True
)
rst_rastertoworldcoordx = _scalar(
    "gbx_rst_rastertoworldcoordx", "coords", "raster_to_world_x", header_only=True
)
rst_rastertoworldcoordy = _scalar(
    "gbx_rst_rastertoworldcoordy", "coords", "raster_to_world_y", header_only=True
)
rst_worldtorastercoord = _scalar(
    "gbx_rst_worldtorastercoord", "coords", "world_to_raster_coord", header_only=True
)
rst_worldtorastercoordx = _scalar(
    "gbx_rst_worldtorastercoordx", "coords", "world_to_raster_x", header_only=True
)
rst_worldtorastercoordy = _scalar(
    "gbx_rst_worldtorastercoordy", "coords", "world_to_raster_y", header_only=True
)


def rst_bandmetadata(tile, band):
    """gbx_rst_bandmetadata: the tags of a 1-based band; a band outside the tile raises (a wrong argument)."""
    fn = "gbx_rst_bandmetadata"
    if tile is None or band is None:
        return None

    def kernel(ds):
        if not 1 <= int(band) <= ds.count:
            raise _Parameter(
                f"{fn}: band {band} is outside the tile's {ds.count} band(s). "
                f"Fix: pass a band from 1 to {ds.count} (gbx_rst_numbands gives the count)"
            )
        return _kernel("accessors", "bandmetadata")(ds, int(band))

    return with_dataset(fn, tile, kernel, header_only=True)


HANDLERS["gbx_rst_bandmetadata"] = rst_bandmetadata


# --- pixel statistics ----------------------------------------------------------------------------------------
rst_avg = _scalar("gbx_rst_avg", "accessors", "avg")
rst_min = _scalar("gbx_rst_min", "accessors", "minimum")
rst_max = _scalar("gbx_rst_max", "accessors", "maximum")
rst_median = _scalar("gbx_rst_median", "accessors", "median")
rst_pixelcount = _scalar("gbx_rst_pixelcount", "accessors", "pixelcount")
rst_stats_partial = _scalar("gbx_rst_stats_partial", "accessors", "stats_partial")
# an error tile has no valid pixel: it is empty
rst_isempty = _scalar("gbx_rst_isempty", "accessors", "isempty", on_empty=True)


def rst_histogram(tile, n_buckets, min_val, max_val, include_nodata):
    """gbx_rst_histogram: per-band bucket counts; a NULL n_buckets is 256, a NULL range is the band's own."""
    fn = "gbx_rst_histogram"
    if n_buckets is not None and int(n_buckets) < 1:
        raise _Parameter(
            f"{fn}: n_buckets must be >= 1; got {n_buckets}. Fix: pass a bucket count of at least 1"
        )
    if tile is None:
        return None
    return with_dataset(
        fn,
        tile,
        lambda ds: _kernel("accessors", "histogram")(
            ds,
            256 if n_buckets is None else int(n_buckets),
            None if min_val is None else float(min_val),
            None if max_val is None else float(max_val),
            bool(include_nodata) if include_nodata is not None else False,
        ),
    )


HANDLERS["gbx_rst_histogram"] = rst_histogram


def rst_sample(tile, geom, crs):
    """gbx_rst_sample: the value of each band at a POINT (a GEOMETRY, in its own SRID; `crs` names the SRID of a
    point that has none); a point outside the tile is NULL."""
    import shapely

    from databricks.labs.gbx.core.crs import parse_uc_crs
    from databricks.labs.gbx.uc.handlers import _geom_bytes

    fn = "gbx_rst_sample"
    if tile is None or geom is None:
        return None
    source = None if crs is None else parse_uc_crs(crs, fn=fn).code
    point = shapely.from_wkb(_geom_bytes(geom))
    if point.geom_type != "Point":
        raise _Parameter(
            f"{fn}: needs a POINT geometry; got {point.geom_type.upper()}. "
            "Fix: pass the point to sample, for example st_point(x, y)"
        )
    return with_dataset(
        fn, tile, lambda ds: _kernel("ops", "sample")(ds, point, geom_crs=source)
    )


HANDLERS["gbx_rst_sample"] = rst_sample


def rst_samplepoints(tile, points_array, crs):
    """gbx_rst_samplepoints: the value of each band at each POINT of an ARRAY<GEOMETRY> (each in its own SRID; `crs`
    names the SRID of a point that has none), in the array's order; element i is gbx_rst_sample of point i.
    """
    import shapely

    from databricks.labs.gbx.core.crs import parse_uc_crs

    fn = "gbx_rst_samplepoints"
    if tile is None or points_array is None:
        return None
    if len(points_array) == 0:
        return []  # nothing to read: the tile is not decoded
    source = None if crs is None else parse_uc_crs(crs, fn=fn).code
    points = [
        None if b is None else shapely.from_wkb(b) for b in _wkb_array(points_array)
    ]
    for p in points:
        if p is not None and p.geom_type != "Point":
            raise _Parameter(
                f"{fn}: needs POINT geometries; got {p.geom_type.upper()}. "
                "Fix: pass an array of the points to sample, for example collect_list(st_point(x, y))"
            )
    return with_dataset(
        fn,
        tile,
        lambda ds: _kernel("ops", "sample_points")(ds, points, geom_crs=source),
    )


HANDLERS["gbx_rst_samplepoints"] = rst_samplepoints


def rst_tryopen(tile):
    """gbx_rst_tryopen: whether the tile's bytes open as a raster. Bytes that do not open, and an error tile, are
    false (the answer, not a missing value); a NULL tile is NULL."""
    fn = "gbx_rst_tryopen"
    if tile is None:
        return None
    # opening is the test (as ops.try_open, which opens without the decode cap): bytes that do not open come back from
    # with_dataset as None
    return bool(
        with_dataset(
            fn, tile, lambda ds: ds.count is not None, on_empty=False, header_only=True
        )
    )


HANDLERS["gbx_rst_tryopen"] = rst_tryopen


# --- tile-returning functions -------------------------------------------------------------------------------------
def result_refusal(
    fn: str, decoded: int, cap: int, fix: Optional[str] = None
) -> _Refusal:
    """A result decoded over the cap (an operation can grow a tile): never truncated, refused with a Fix. ``fix``
    replaces the generic Fix for a function that retiling does not help (raw content).
    """
    fix = fix or (
        f"run {fn} in a notebook or job session, or retile first (gbx_rst_retile) so each tile is smaller"
    )
    return _Refusal(
        f"{fn}: the result would be {size_text(decoded)} decoded, over the {size_text(cap)} a Unity Catalog function "
        f"returns. Fix: {fix}"
    )


def _tile_dict(tile, raster, srid, metadata) -> dict:
    """The dict a UC function returns for a tile (the shape of gbx_rst_transformcrs): the cell id of the input tile
    and the raster, with every provenance field empty."""
    return {
        "cellid": int(_field(tile, "cellid") or 0),
        "raster": raster,
        "path": None,
        "path_mode": None,
        "window": None,
        "clip_polygon": None,
        "clip_crs": None,
        "crs": None if srid is None else str(srid),
        "metadata": metadata,
    }


def error_row(tile) -> dict:
    """An error tile as a dict, with its reason: it goes through a tile-returning function unchanged."""
    return {
        **_tile_dict(tile, None, _field(tile, "crs"), _metadata(tile)),
        "path_mode": _field(tile, "path_mode"),
    }


def gate(fn: str, *tiles):
    """``(done, value)`` for the tile arguments of a tile-returning function, once none is NULL: a virtual tile is
    refused, an error tile goes out as itself (the first of them), a tile with nothing else in it is NULL. ``done`` is
    False when every tile has a raster to read."""
    rasters = [raster_of(fn, t) for t in tiles]
    if all(r is not None for r in rasters):
        return False, None
    errors = [
        error_row(t) for t, r in zip(tiles, rasters) if r is None and _is_error_tile(t)
    ]
    return True, errors[0] if errors else None


def tile_row(
    fn: str,
    tile,
    raster: Optional[bytes],
    driver: str = "GTiff",
    over_cap_fix: Optional[str] = None,
) -> Optional[dict]:
    """The tile a function returns for the raster bytes it made: the metadata the session tile carries (driver, size,
    band count) and the integer SRID of the raster's CRS. A raster decoded over the cap is refused with a Fix
    (``over_cap_fix`` when the function has a purpose one).
    """
    if raster is None:
        return None
    from rasterio.io import MemoryFile

    from databricks.labs.gbx._gdal_policy import open_bytes
    from databricks.labs.gbx.core.crs import authority_srid_of

    raster = bytes(raster)
    with MemoryFile(raster) as mf, open_bytes(mf) as ds:
        decoded = decoded_bytes(ds)
        if decoded > DECODED_CAP:
            raise result_refusal(fn, decoded, DECODED_CAP, over_cap_fix)
        meta = {
            "driver": driver or ds.driver,
            "width": str(ds.width),
            "height": str(ds.height),
            "count": str(ds.count),
        }
        return _tile_dict(tile, raster, authority_srid_of(ds.crs), meta)


def check_grows(fn: str, width: int, height: int, dtypes) -> None:
    """Refuse, before any pixel is made, a result grid decoded over the cap."""
    decoded = grid_bytes(width, height, dtypes)
    if decoded > DECODED_CAP:
        raise result_refusal(fn, decoded, DECODED_CAP)


def check_bands(fn: str, ds, named: Dict[str, int]) -> None:
    """A band argument the tile does not have (1-based) is a wrong argument: it raises with a Fix."""
    for name, value in named.items():
        if not 1 <= int(value) <= ds.count:
            raise _Parameter(
                f"{fn}: {name} {int(value)} is outside the tile's {ds.count} band(s). "
                f"Fix: pass a band from 1 to {ds.count} (gbx_rst_numbands gives the count)"
            )


def with_tile(fn: str, tile, kernel: Callable, driver: str = "GTiff"):
    """``with_dataset`` for a function that returns a tile: ``kernel(ds)`` makes the raster bytes (None for no
    tile), an error tile goes through unchanged, and the result is cap-checked by :func:`tile_row`.
    """
    on_empty = error_row(tile) if tile is not None and _is_error_tile(tile) else None
    return with_dataset(
        fn, tile, lambda ds: tile_row(fn, tile, kernel(ds), driver), on_empty
    )


def _tile_fn(
    sql_name: str,
    module: str,
    attr: str,
    *,
    optional=(),
    check: Optional[Callable] = None,
    cast: Optional[Callable] = None,
    grows: Optional[Callable] = None,
    driver=None,
    bands: Optional[Dict[str, int]] = None,
) -> Callable:
    """A handler ``(tile, *args)`` that returns the tile ``<module>.<attr>(ds, *args)`` makes.

    NULL in is NULL out for the tile and every argument not named in ``optional`` (positions after the tile).
    ``check(*args)`` raises a ``ValueError`` for a wrong argument, before the tile is read; ``cast(*args)`` gives the
    kernel's arguments; ``grows(ds, *args)`` gives the ``(width, height, dtypes)`` of the result grid, which is
    refused over the cap before the kernel makes it; ``driver(*args)`` names the format of the bytes; ``bands`` maps
    the name of each band argument to its position, and a band the tile does not have raises.
    """
    fn = sql_name
    free = frozenset(optional)

    def handler(tile, *args):
        if tile is None or any(a is None for i, a in enumerate(args) if i not in free):
            return None
        done, early = gate(
            fn, tile
        )  # an error tile passes through, whatever the arguments are
        if done:
            return early
        if check is not None:
            check(*args)
        kargs = cast(*args) if cast is not None else args

        def kernel(ds):
            if bands:
                check_bands(fn, ds, {name: args[i] for name, i in bands.items()})
            if grows is not None:
                check_grows(fn, *grows(ds, *args))
            return _kernel(module, attr)(ds, *kargs)

        return with_tile(fn, tile, kernel, driver(*args) if driver else "GTiff")

    handler.__name__ = sql_name[len("gbx_") :]
    handler.__doc__ = f"{sql_name} over a materialized tile (core.{module}.{attr}); the tile it makes."
    HANDLERS[sql_name] = handler
    return handler


def _check(module: str, attr: str, *names: str) -> Callable:
    """A ``check`` that calls the core check ``<module>.<attr>`` with the handler's arguments: by ``names`` (the core
    checks that take keywords), else by position."""

    def run(*args):
        check = _kernel(module, attr)
        check(**dict(zip(names, args))) if names else check(*args)

    return run


# --- edit: tile to tile ---------------------------------------------------------------------------------------------
def rst_setsrid(tile, srid):
    """gbx_rst_setsrid: stamp the CRS from an SRID integer without reprojecting; 0 clears it."""
    from databricks.labs.gbx.core.crs import parse_uc_crs

    fn = "gbx_rst_setsrid"
    if tile is None or srid is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    if int(srid) < 0:
        raise _Parameter(
            f"{fn}: SRID must be >= 0; got {int(srid)}. Fix: pass 0 to clear the CRS, or an EPSG or ESRI code"
        )
    code = parse_uc_crs(int(srid), fn=fn).srid if int(srid) > 0 else 0
    return with_tile(fn, tile, lambda ds: _kernel("edit", "set_srid")(ds, code))


HANDLERS["gbx_rst_setsrid"] = rst_setsrid


def rst_setcrs(tile, crs):
    """gbx_rst_setcrs: stamp the CRS without reprojecting; the CRS is an SRID, 'EPSG:<n>' or 'ESRI:<n>'."""
    from databricks.labs.gbx.core.crs import parse_uc_crs

    fn = "gbx_rst_setcrs"
    if tile is None or crs is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    code = parse_uc_crs(crs, fn=fn).code
    return with_tile(fn, tile, lambda ds: _kernel("edit", "set_crs")(ds, code))


HANDLERS["gbx_rst_setcrs"] = rst_setcrs


def rst_clip(tile, geom, cutline_all_touched, clip_crs):
    """gbx_rst_clip: the tile cut to a polygon (a GEOMETRY in its own SRID; `clip_crs` names the SRID of one that has
    none). A polygon that misses the tile, or an empty one, is NULL."""
    import shapely

    from databricks.labs.gbx.core.crs import parse_uc_crs
    from databricks.labs.gbx.uc.handlers import _geom_bytes

    fn = "gbx_rst_clip"
    if tile is None or geom is None or cutline_all_touched is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    source = None if clip_crs is None else parse_uc_crs(clip_crs, fn=fn).code
    cutline = shapely.from_wkb(_geom_bytes(geom))
    if cutline.is_empty:
        return None
    return with_tile(
        fn,
        tile,
        lambda ds: _kernel("edit", "clip_to_geom")(
            ds, cutline, bool(cutline_all_touched), geom_crs=source
        ),
    )


HANDLERS["gbx_rst_clip"] = rst_clip


def _type_grid(ds, new_type):
    return ds.width, ds.height, [_kernel("edit", "numpy_type")(new_type)] * ds.count


rst_updatetype = _tile_fn(
    "gbx_rst_updatetype",
    "edit",
    "update_type",
    check=_check("edit", "gdal_type"),
    grows=_type_grid,
)
rst_initnodata = _tile_fn("gbx_rst_initnodata", "edit", "init_nodata")


def rst_band(tile, band_index):
    """gbx_rst_band: one 1-based band as a single-band tile; a band the tile does not have raises."""
    fn = "gbx_rst_band"
    if tile is None or band_index is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    if int(band_index) < 1:
        raise _Parameter(
            f"{fn}: band_index {int(band_index)} is out of range (>=1). Fix: pass a band from 1 to the tile's band count"
        )

    def kernel(ds):
        check_bands(fn, ds, {"band_index": band_index})
        return _kernel("edit", "band")(ds, int(band_index))

    return with_tile(fn, tile, kernel)


HANDLERS["gbx_rst_band"] = rst_band


def rst_asformat(tile, new_format):
    """gbx_rst_asformat: the tile re-encoded as another GDAL raster format, the pixels unchanged."""
    fn = "gbx_rst_asformat"
    if tile is None or new_format is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    _kernel("ops", "driver_name")(new_format)  # a format this GDAL cannot write raises
    driver = _kernel("ops", "written_driver")(new_format)
    return with_tile(
        fn, tile, lambda ds: _kernel("ops", "as_format")(ds, str(new_format)), driver
    )


HANDLERS["gbx_rst_asformat"] = rst_asformat


# --- file writers: overviews and the COG layout ----------------------------------------------------------------------------
# Both kernels write the raster to a local file (``/tmp``, which a UC sandbox lets a function write) so GDAL can build the
# pyramid, and read the bytes back. Three bounds hold them under the cap:
#   - the input is decoded at most DECODED_CAP, checked before the kernel reads a pixel (``with_dataset``);
#   - the written bytes are at most the cap and the pyramid's third (a pyramid adds a third of the pixels), checked before
#     the tile is built;
#   - the decoded result is held to the cap again by ``tile_row``.
# The peak memory of a kernel is a few times the decoded size (the pixels, the file, and the bytes read back); no kernel
# has been measured at the cap on a UC sandbox.
OVERVIEW_ALLOWANCE = 3  # the written bytes may exceed the cap by a third: cap + cap // OVERVIEW_ALLOWANCE


def _written_cap(fn: str, raster: bytes) -> bytes:
    limit = DECODED_CAP + DECODED_CAP // OVERVIEW_ALLOWANCE
    if len(raster) > limit:
        raise result_refusal(fn, len(raster), limit)
    return raster


def _kernel_args(fn: str, fix: str, check: Callable, *args):
    """The kernel's arguments checked by the core. A wrong one raises with a Fix, as does one of the wrong type, such
    as a NULL level. An error tile never reaches this check: ``gate`` returns it as itself first.
    """
    try:
        return check(*args)
    except (ValueError, TypeError) as exc:
        raise _Parameter(f"{exc}. Fix: {fix}") from exc


def rst_buildoverviews(tile, levels, resampling=None):
    """gbx_rst_buildoverviews: the tile with an internal overview per decimation level, the pixels unchanged."""
    fn = "gbx_rst_buildoverviews"
    if tile is None or levels is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    _kernel_args(
        fn,
        "pass levels as whole numbers of 2 or more, for example array(2, 4, 8), "
        "and a resampling of nearest, average, gauss, cubic, cubicspline, lanczos, bilinear or mode",
        _kernel("ops", "check_overview_args"),
        list(levels),
        resampling,
    )
    return with_tile(
        fn,
        tile,
        lambda ds: _written_cap(
            fn,
            _kernel("ops", "build_overviews")(
                ds, list(levels), "average" if resampling is None else str(resampling)
            ),
        ),
    )


HANDLERS["gbx_rst_buildoverviews"] = rst_buildoverviews


def rst_cog_convert(tile, compression=None, blocksize=None, overview_resampling=None):
    """gbx_rst_cog_convert: the tile in the Cloud Optimized GeoTIFF layout, the pixels unchanged. A NULL option is
    its default, as in a session."""
    fn = "gbx_rst_cog_convert"
    if tile is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    comp = "AUTO" if compression is None else str(compression)
    size = 512 if blocksize is None else int(blocksize)
    resamp = "AVERAGE" if overview_resampling is None else str(overview_resampling)
    _kernel_args(
        fn,
        "pass a blocksize that is a multiple of 16, a compression of AUTO, ZSTD, DEFLATE, LZW, LERC, JPEG, "
        "WEBP or NONE, and an overview resampling word such as AVERAGE",
        _kernel("analysis", "check_cog_args"),
        comp,
        size,
        resamp,
    )
    return with_tile(
        fn,
        tile,
        lambda ds: _written_cap(
            fn, _kernel("analysis", "cog_convert")(ds, comp, size, resamp)
        ),
    )


HANDLERS["gbx_rst_cog_convert"] = rst_cog_convert


def rst_getsubdataset(tile, subset_name):
    """gbx_rst_getsubdataset: one subdataset of a container tile (NetCDF, HDF, ...) as a tile; a name the tile does not
    have raises (gbx_rst_subdatasets lists them)."""
    fn = "gbx_rst_getsubdataset"
    if tile is None or subset_name is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early

    def kernel(ds):
        try:
            return _kernel("accessors", "getsubdataset")(ds, str(subset_name))
        except (
            ValueError
        ) as exc:  # the name matches no subdataset (the only ValueError the kernel raises)
            raise _Parameter(
                f"{exc}. Fix: pass a name from gbx_rst_subdatasets"
            ) from exc

    return with_tile(fn, tile, kernel)


HANDLERS["gbx_rst_getsubdataset"] = rst_getsubdataset


def rst_align_to(tile, reference):
    """gbx_rst_align_to: the tile warped onto the grid of a reference tile (its CRS, size and transform), nearest
    neighbour. The reference is read for its header only."""
    from rasterio.io import MemoryFile

    from databricks.labs.gbx._gdal_policy import open_bytes

    fn = "gbx_rst_align_to"
    if tile is None or reference is None:
        return None
    done, early = gate(fn, tile, reference)
    if done:
        return early
    reference_raster = raster_of(fn, reference)

    def kernel(ds):
        with MemoryFile(reference_raster) as rmf, open_bytes(rmf) as ref:
            check_grows(fn, ref.width, ref.height, ds.dtypes)
            return _kernel("warp", "align_datasets")(ds, ref)

    return with_tile(fn, tile, kernel)


HANDLERS["gbx_rst_align_to"] = rst_align_to


rst_filter = _tile_fn(
    "gbx_rst_filter", "focal", "filt", check=_check("focal", "check_filter")
)
rst_convolve = _tile_fn(
    "gbx_rst_convolve", "focal", "convolve", check=_check("focal", "check_kernel")
)


def _surface(dtype: str) -> Callable:
    """A ``grows`` hint: a result of one band of ``dtype`` on the tile's grid."""
    return lambda ds, *args: (ds.width, ds.height, [dtype])


def _optional_float(*values):
    return tuple(None if v is None else float(v) for v in values)


# --- other tile to tile ------------------------------------------------------------------------------------------
def rst_chm(dsm_tile, dem_tile):
    """gbx_rst_chm: the canopy height model, the DSM aligned to the DEM's grid minus the DEM, negatives clamped to 0.
    Refused before any pixel is made when its rasters or the kernel's float64 working set are over the cap.
    """
    from rasterio.io import MemoryFile

    from databricks.labs.gbx._gdal_policy import open_bytes

    fn = "gbx_rst_chm"
    if dsm_tile is None or dem_tile is None:
        return None
    done, early = gate(fn, dsm_tile, dem_tile)
    if done:
        return early
    dsm, dem = raster_of(fn, dsm_tile), raster_of(fn, dem_tile)

    def kernel(dsm_ds):
        with MemoryFile(dem) as mf, open_bytes(mf) as dem_ds:
            decoded = decoded_bytes(dem_ds)
            if decoded > DECODED_CAP:
                raise cap_refusal(fn, decoded, DECODED_CAP)
            # the DSM is warped onto the DEM's grid with all its bands in its own type (warp.align_datasets), and the
            # Float32 result is made beside it
            check_grows(
                fn,
                dem_ds.width,
                dem_ds.height,
                [*(dsm_ds.dtypes[:1] * dsm_ds.count), "float32"],
            )
            # the kernel works in float64 arrays and temporaries, which hold more than the rasters do
            check_made(
                fn,
                dem_ds.width,
                dem_ds.height,
                ["float32"],
                _kernel("chm", "chm_working_bytes")(dem_ds.width, dem_ds.height),
                ask="retile the DEM first (gbx_rst_retile) so each tile is smaller",
            )
        return _kernel("chm", "chm")(dsm, dem)

    return with_tile(fn, dsm_tile, kernel)


HANDLERS["gbx_rst_chm"] = rst_chm


def rst_land_cover(tile, method, n_clusters, smooth):
    """gbx_rst_land_cover: Int32 class labels of a tile of 3 or more bands (red, green, blue, ...); a tile of fewer
    bands is refused with a Fix."""
    fn = "gbx_rst_land_cover"
    if tile is None or method is None or n_clusters is None or smooth is None:
        return None
    done, early = gate(fn, tile)
    if done:
        return early
    _kernel("land_cover", "check_args")(method, n_clusters, smooth)

    def kernel(ds):
        check_grows(fn, *_surface("int32")(ds))
        try:
            return _kernel("land_cover", "classify_dataset")(
                ds, method, n_clusters, smooth
            )
        except _kernel("land_cover", "TooFewBands") as exc:
            raise _Refusal(str(exc)) from exc

    return with_tile(fn, tile, kernel)


HANDLERS["gbx_rst_land_cover"] = rst_land_cover

rst_percentile_stretch = _tile_fn(
    "gbx_rst_percentile_stretch",
    "stretch",
    "percentile_stretch",
    check=_check("stretch", "check_percentiles"),
    cast=lambda lo, hi: (float(lo), float(hi)),
)
rst_proximity = _tile_fn(
    "gbx_rst_proximity",
    "analysis",
    "proximity",
    optional=(0, 1, 2),
    check=_check(
        "analysis", "check_proximity", "target_values", "distunits", "max_distance"
    ),
    cast=lambda target_values, dist_units, max_distance: (
        None if target_values is None else str(target_values),
        "GEO" if dist_units is None else str(dist_units),
        *_optional_float(max_distance),
    ),
    grows=_surface("float32"),
)


# --- an ARRAY of tiles: combine, merge, frombands -----------------------------------------------------------------
# The session rules for the members of an array (pyrx.core.arrays): a NULL element is skipped, an error tile or a tile
# that cannot be read is skipped and counted in the result's `last_error`, an array of nothing but error tiles answers
# the first of them, and an array with no usable member is NULL. UC adds what a sandbox needs: a virtual member refuses
# the array, and the members' decoded sizes plus the result's are checked against the cap before any pixel is read.
def _agg():
    from databricks.labs.gbx.pyrx.core import agg

    return agg


def array_members(fn: str, tiles):
    """``(members, done, value)`` for an ARRAY<TILE> argument: ``members`` is ``[(tile, raster bytes)]`` for the
    elements that hold a raster, in order. A virtual element refuses the array (before anything is read). With no
    element holding a raster, ``done`` is True and ``value`` is the first error tile when every non-NULL element is
    one, else NULL."""
    if tiles is None:
        return [], True, None
    present = [t for t in tiles if t is not None]
    members = []
    for t in present:
        raster = raster_of(fn, t)
        if raster is not None:
            members.append((t, raster))
    if members:
        return members, False, None
    errors = [error_row(t) for t in present if _is_error_tile(t)]
    if present and len(errors) == len(present):
        return [], True, _kernel("arrays", "first_error")(errors)
    return [], True, None


def usable_members(members):
    """``(tiles, rasters, dropped)``: the members whose bytes open as a raster (the others are counted, not errors)."""
    rasters, kept, dropped = _kernel("arrays", "collect_members")(
        members, lambda m: m[1]
    )
    return [t for t, _ in kept], rasters, dropped


def check_array_cap(fn: str, hdrs, output: int, member_fix: str, total_fix: str):
    """Refuse an array before any pixel is read: a member decoded over the cap, or the members together with the result
    over it. The Fix of each is the session function's route for it."""
    cap = DECODED_CAP
    for h in hdrs:
        if h.decoded > cap:
            raise _Refusal(
                f"{fn}: the tile is {size_text(h.decoded)} decoded, over the {size_text(cap)} a Unity Catalog "
                f"function decodes. Fix: {member_fix}"
            )
    members = sum(h.decoded for h in hdrs)
    if members + output > cap:
        raise _Refusal(
            f"{fn}: the {len(hdrs)} tiles are {size_text(members)} decoded and the result {size_text(output)}, "
            f"together over the {size_text(cap)} a Unity Catalog function decodes. Fix: {total_fix}"
        )


def run_array_kernel(fn: str, kernel: Callable):
    """``kernel()`` with the UC cap as the read cap every gate of the kernel judges by. A refusal of the kernel keeps its
    Fix; a wrong argument, resource exhaustion and a missing dependency raise; bytes the kernel cannot read are NULL.
    """
    from databricks.labs.gbx._gdal_policy import carried

    agg = _agg()
    try:
        with carried(None, DECODED_CAP):
            return kernel()
    except (agg.ReadCapRefused, agg.MosaicTooLarge) as exc:
        raise _Refusal(f"{fn}: {exc}") from exc
    except (ValueError, MemoryError, RecursionError, ImportError):
        raise
    except Exception:  # noqa: BLE001 - unreadable data is NULL on UC (no error tile)
        return None


def array_row(fn: str, raster, cellid: int, dropped: int = 0):
    """The tile an array function returns: the cell id the session gives it, and the note for the members it skipped."""
    row = tile_row(fn, {"cellid": cellid}, raster)
    if row is not None and dropped:
        row["metadata"]["last_error"] = _kernel("arrays", "skipped_note")(fn, dropped)
    return row


def _cellid(tile) -> int:
    return int(_field(tile, "cellid") or 0)


def _array_fn(sql_name: str, kernel: Callable, output: Callable, fixes: Callable):
    """A handler ``(tiles)`` for a function that folds an array into one tile.

    ``kernel(rasters)`` makes the GTiff bytes, ``output(hdrs)`` is the decoded size of the result, ``fixes(hdrs)`` gives
    the ``(member, total)`` Fix of an array over the cap, and the cell id of the result is the session's rule for ``sql_name``.
    """
    fn = sql_name

    def handler(tiles):
        members, done, value = array_members(fn, tiles)
        if done:
            return value
        kept, rasters, dropped = usable_members(members)
        if not rasters:
            return None
        hdrs = _agg()._scan_headers(rasters)
        check_array_cap(fn, hdrs, output(hdrs), *fixes(hdrs))
        made = run_array_kernel(fn, lambda: kernel(rasters))
        return array_row(fn, made, _result_cellid(fn, kept), dropped)

    handler.__name__ = sql_name[len("gbx_") :]
    handler.__doc__ = (
        f"{sql_name} over an array of materialized tiles; the tile it makes."
    )
    HANDLERS[sql_name] = handler
    return handler


def _result_cellid(sql_name: str, kept) -> int:
    """The cell id of a result, by the session rule of each function: a combine keeps the cell id its members share (-1
    when they differ), a merge has none (0), a stack of bands keeps the first member's.
    """
    if sql_name == "gbx_rst_merge":
        return 0
    if sql_name == "gbx_rst_frombands":
        return _cellid(kept[0])
    return _kernel("arrays", "shared_cellid")([_cellid(t) for t in kept])


def _same_grid(hdrs) -> int:
    """The decoded size of one band of the first member's grid in its first band's type, times its bands."""
    ref = hdrs[0]
    return grid_bytes(ref.width, ref.height, ref.dtypes[:1] * ref.count)


def _combine_fixes(hdrs):
    route = _agg()._COMBINE_OUT_ROUTE
    return route, route


def _combine(stat: str) -> Callable:
    reducer = "combineavg_tiles" if stat == "avg" else f"combine_{stat}_tiles"
    return _array_fn(
        f"gbx_rst_combine{stat}",
        lambda rasters: getattr(_agg(), reducer)(rasters),
        _same_grid,
        _combine_fixes,
    )


rst_combineavg = _combine("avg")
rst_combinecount = _combine("count")
rst_combinemax = _combine("max")
rst_combinemedian = _combine("median")
rst_combinemin = _combine("min")
rst_combinestddev = _combine("stddev")
rst_combinesum = _combine("sum")


def _session_fix(fn: str):
    return (
        lambda hdrs: (
            (
                f"run {fn} in a notebook or job session, or retile first (gbx_rst_retile) so each tile is smaller"
            ),
        )
        * 2
    )


def _stack_bytes(hdrs) -> int:
    """The decoded size of the stack of every member's bands on the first member's grid."""
    ref = hdrs[0]
    return grid_bytes(ref.width, ref.height, [dt for h in hdrs for dt in h.dtypes])


rst_frombands = _array_fn(
    "gbx_rst_frombands",
    lambda rasters: _agg().frombands_tiles(list(enumerate(rasters))),
    _stack_bytes,
    _session_fix("gbx_rst_frombands"),
)


def rst_merge(tiles):
    """gbx_rst_merge: the mosaic of an array of tiles by extent, in the CRS of the lowest EPSG code (tiles in other CRSs
    are reprojected onto it). A mosaic the sandbox cannot build in memory is refused with the session's routes.
    """
    fn = "gbx_rst_merge"
    members, done, value = array_members(fn, tiles)
    if done:
        return value
    kept, rasters, dropped = usable_members(members)
    if not rasters:
        return None
    agg = _agg()
    hdrs = agg._scan_headers(rasters)
    ref_crs = agg._pick_ref_crs(hdrs)
    mixed = agg._mixed_grid(hdrs, ref_crs)
    try:
        union = agg._union_decoded_bytes(hdrs, ref_crs)
    except (MemoryError, RecursionError):
        raise
    except (
        Exception
    ) as exc:  # noqa: BLE001 - a mosaic of unknown size is not built in the sandbox
        raise _Refusal(f"{fn}: {agg._merge_size_refusal(len(hdrs), mixed)}") from exc
    check_array_cap(
        fn,
        hdrs,
        union,
        "retile it first (gbx_rst_retile) so each tile is smaller, or "
        + agg._vrt_fix(agg._VRT_ROUTE, mixed),
        agg._vrt_fix(agg._MOSAIC_ROUTE, mixed),
    )
    made = run_array_kernel(fn, lambda: agg.merge_tiles(rasters, stream=False))
    return array_row(fn, made, 0, dropped)


HANDLERS["gbx_rst_merge"] = rst_merge


# --- constructors: geometries or points to a tile (no input tile) ------------------------------------------------------
# There is no tile to gate, so the order is: NULL in is NULL out, a wrong argument raises, the grid to be made is checked
# against the cap before any of it is allocated (its working set, not only its pixels), then the kernel runs.
_ASK_FEWER = "a smaller width_px and height_px, or one call for each part of the extent"


def grid_refusal(
    fn: str,
    width: int,
    height: int,
    decoded: int,
    working: int,
    ask: str = _ASK_FEWER,
    session_fn: str = None,
) -> _Refusal:
    """A grid too big for a Unity Catalog function to make: never truncated, refused with a Fix. ``session_fn`` names
    the session function to run instead when it is not ``fn`` itself (an aggregate that has a UC array twin).
    """
    return _Refusal(
        f"{fn}: the {int(width)} x {int(height)} grid is {size_text(decoded)} decoded and takes about "
        f"{size_text(working)} to make, over the {size_text(DECODED_CAP)} a Unity Catalog function holds. "
        f"Fix: ask for fewer pixels ({ask}), or run {session_fn or fn} in a notebook or job session"
    )


def check_made(
    fn: str,
    width,
    height,
    dtypes,
    working: int,
    ask: str = _ASK_FEWER,
    session_fn: str = None,
) -> None:
    """Refuse, before anything is allocated, a grid whose pixels or whose working set are over the cap."""
    decoded = grid_bytes(width, height, dtypes)
    if max(decoded, working) > DECODED_CAP:
        raise grid_refusal(fn, width, height, decoded, working, ask, session_fn)


def _grid_args(fn: str, xmin, ymin, xmax, ymax, width_px, height_px) -> None:
    """The size and extent of the grid to make: a wrong one raises."""
    try:
        _kernel("_util", "check_grid")(fn, xmin, ymin, xmax, ymax, width_px, height_px)
    except ValueError as exc:
        raise _Parameter(
            f"{exc}. Fix: pass a width_px and height_px above 0 and an extent with xmax above xmin and ymax above ymin"
        ) from exc


def _out_crs(fn: str, out_srid, out_crs):
    """The authority code of the output CRS from ``out_srid`` or ``out_crs`` (not both), else None."""
    from databricks.labs.gbx.core.crs import parse_uc_crs

    if out_srid is not None and out_crs is not None:
        raise _Parameter(
            f"{fn}: provide out_srid OR out_crs, not both. Fix: pass one of them, or neither for a tile with no CRS"
        )
    if out_crs is not None:
        return parse_uc_crs(out_crs, fn=fn).code
    if out_srid is not None:
        return parse_uc_crs(int(out_srid), fn=fn).code
    return None


def _constructed(fn: str, made):
    return tile_row(fn, {"cellid": 0}, made)


def rst_rasterize(
    geom, value, xmin, ymin, xmax, ymax, width_px, height_px, out_srid, out_crs
):
    """gbx_rst_rasterize: a Float64 tile over the extent with `value` in the pixels whose centre the geometry covers (a
    GEOMETRY in its own SRID, reprojected to the output CRS) and NoData elsewhere."""
    fn = "gbx_rst_rasterize"
    if any(
        a is None for a in (geom, value, xmin, ymin, xmax, ymax, width_px, height_px)
    ):
        return None
    _grid_args(fn, xmin, ymin, xmax, ymax, width_px, height_px)
    crs = _out_crs(fn, out_srid, out_crs)
    ewkb = _geom_bytes(geom)
    check_made(
        fn,
        width_px,
        height_px,
        ["float64"],
        _kernel("features", "rasterize_working_bytes")(width_px, height_px),
    )
    made = run_array_kernel(
        fn,
        lambda: _kernel("features", "rasterize_geom")(
            ewkb, value, xmin, ymin, xmax, ymax, width_px, height_px, out_crs=crs
        ),
    )
    return _constructed(fn, made)


HANDLERS["gbx_rst_rasterize"] = rst_rasterize


def rst_binpoints(
    x_array,
    y_array,
    z_array,
    xmin,
    ymin,
    xmax,
    ymax,
    width_px,
    height_px,
    srid,
    statistic,
):
    """gbx_rst_binpoints: a Float32 tile of the statistic (max, min, mean, median, count, percentile:<p>) of the points in
    each pixel; a point on the east or south edge is left out and an empty pixel is NoData.
    """
    from databricks.labs.gbx.core.crs import parse_uc_crs

    fn = "gbx_rst_binpoints"
    if any(
        a is None
        for a in (y_array, z_array, xmin, ymin, xmax, ymax, width_px, height_px, srid)
    ):
        return None
    if not x_array:
        return None
    _grid_args(fn, xmin, ymin, xmax, ymax, width_px, height_px)
    try:
        _kernel("binning", "check_lengths")(x_array, y_array, z_array)
        _kernel("binning", "check_statistic")("max" if statistic is None else statistic)
    except ValueError as exc:
        raise _Parameter(
            f"{exc}. Fix: pass arrays of one length, and a statistic of max, min, mean, median, count or percentile:<p>"
        ) from exc
    code = parse_uc_crs(int(srid), fn=fn).srid
    check_made(
        fn,
        width_px,
        height_px,
        ["float32"],
        _kernel("binning", "working_bytes")(width_px, height_px, len(x_array)),
    )
    made = run_array_kernel(
        fn,
        lambda: _kernel("binning", "bin_points")(
            x_array,
            y_array,
            z_array,
            float(xmin),
            float(ymin),
            float(xmax),
            float(ymax),
            int(width_px),
            int(height_px),
            code,
            "max" if statistic is None else str(statistic),
        ),
    )
    return _constructed(fn, made)


HANDLERS["gbx_rst_binpoints"] = rst_binpoints


def rst_binpoints_finalize(cells, xmin, ymin, xmax, ymax, width_px, height_px, srid):
    """gbx_rst_binpoints_finalize: the Float32 tile of per-pixel values ``(col, row, value)`` (the reduced output of a
    GROUP BY over ``gbx_rst_binpoints_partial``) that ``gbx_rst_binpoints_agg`` makes for the same points; a pixel in no
    cell is NoData. A cell outside the canvas raises: its keys came from another canvas.
    """
    from databricks.labs.gbx.core.crs import parse_uc_crs

    fn = "gbx_rst_binpoints_finalize"
    if any(
        a is None for a in (cells, xmin, ymin, xmax, ymax, width_px, height_px, srid)
    ):
        return None
    _grid_args(fn, xmin, ymin, xmax, ymax, width_px, height_px)
    code = parse_uc_crs(int(srid), fn=fn).srid
    check_made(
        fn,
        width_px,
        height_px,
        ["float32"],
        _kernel("binning", "cells_working_bytes")(width_px, height_px, len(cells)),
        session_fn="gbx_rst_binpoints_agg",
    )
    cols, rows, values = _kernel("binning", "cell_arrays")(cells)
    made = run_array_kernel(
        fn,
        lambda: _kernel("binning", "bin_cells")(
            cols,
            rows,
            values,
            float(xmin),
            float(ymin),
            float(xmax),
            float(ymax),
            int(width_px),
            int(height_px),
            code,
        ),
    )
    return _constructed(fn, made)


HANDLERS["gbx_rst_binpoints_finalize"] = rst_binpoints_finalize


def _wkb_array(points):
    """An ``ARRAY<GEOMETRY(ANY)>`` argument as the EWKB array the kernels take: each ``Geometry`` as its WKB with the SRID, the
    Z kept; a NULL element stays NULL (the kernel drops it, with its value)."""
    if points is None:
        return None
    return [None if g is None else _geom_bytes(g) for g in points]


def rst_gridfrompoints(
    points_array,
    values_array,
    xmin,
    ymin,
    xmax,
    ymax,
    width_px,
    height_px,
    out_srid,
    power,
    max_pts,
    out_crs,
):
    """gbx_rst_gridfrompoints: a Float64 tile of the inverse-distance-weighted mean of the nearest `max_pts` points (an
    ARRAY<GEOMETRY(ANY)> of POINTs, taken to be in the output CRS) in each pixel; NoData where there are none.
    """
    fn = "gbx_rst_gridfrompoints"
    if any(
        a is None
        for a in (
            points_array,
            values_array,
            xmin,
            ymin,
            xmax,
            ymax,
            width_px,
            height_px,
        )
    ):
        return None
    _grid_args(fn, xmin, ymin, xmax, ymax, width_px, height_px)
    points_array = _wkb_array(points_array)
    try:
        _kernel("tin", "check_lengths")(points_array, values_array)
        _kernel("tin", "check_idw_args")(
            2.0 if power is None else power, 12 if max_pts is None else max_pts
        )
    except ValueError as exc:
        raise _Parameter(
            f"{exc}. Fix: pass as many values as points, a power above 0 and a max_pts above 0"
        ) from exc
    crs = _out_crs(fn, out_srid, out_crs)
    check_made(
        fn,
        width_px,
        height_px,
        ["float64"],
        _kernel("tin", "idw_working_bytes")(
            width_px,
            height_px,
            len(points_array),
            12 if max_pts is None else max_pts,
        ),
    )
    made = run_array_kernel(
        fn,
        lambda: _kernel("tin", "grid_from_points")(
            points_array,
            values_array,
            xmin,
            ymin,
            xmax,
            ymax,
            width_px,
            height_px,
            power=power,
            max_pts=max_pts,
            out_crs=crs,
        ),
    )
    return _constructed(fn, made)


HANDLERS["gbx_rst_gridfrompoints"] = rst_gridfrompoints


def rst_dtmfromgeoms(
    points_array,
    breaklines_array,
    merge_tolerance,
    snap_tolerance,
    xmin,
    ymin,
    xmax,
    ymax,
    width_px,
    height_px,
    out_srid,
    no_data,
    out_crs,
):
    """gbx_rst_dtmfromgeoms: a Float64 tile of the height interpolated in the Delaunay triangle of each pixel (the points
    are an ARRAY<GEOMETRY(ANY)> of POINTs with a Z; the break lines' vertices are extra points), `no_data` outside their hull.
    """
    fn = "gbx_rst_dtmfromgeoms"
    if any(
        a is None
        for a in (
            points_array,
            merge_tolerance,
            snap_tolerance,
            xmin,
            ymin,
            xmax,
            ymax,
            width_px,
            height_px,
        )
    ):
        return None
    _grid_args(fn, xmin, ymin, xmax, ymax, width_px, height_px)
    points_array, breaklines_array = (
        _wkb_array(points_array),
        _wkb_array(breaklines_array),
    )
    crs = _out_crs(fn, out_srid, out_crs)
    check_made(
        fn,
        width_px,
        height_px,
        ["float64"],
        _kernel("tin", "dtm_working_bytes")(
            width_px,
            height_px,
            len(points_array) + len(breaklines_array or ()),
        ),
    )
    made = run_array_kernel(
        fn,
        lambda: _kernel("tin", "dtm_from_geoms")(
            points_array,
            breaklines_array,
            xmin,
            ymin,
            xmax,
            ymax,
            width_px,
            height_px,
            no_data=no_data,
            out_crs=crs,
        ),
    )
    return _constructed(fn, made)


HANDLERS["gbx_rst_dtmfromgeoms"] = rst_dtmfromgeoms


# --- raster to vector: lines and patches as an array of structs ---------------------------------------------------------
# The geometries come back as the session returns them: WKB in a BINARY field (little-endian, in the tile's CRS), in a
# struct of the same field names. A tile with nothing to read (an error tile, corrupt bytes) is NULL.
_ROW_OVERHEAD = 32  # the other fields of a row, an upper estimate


def row_bytes(row) -> int:
    """What one feature row of a result holds, for the cap: its geometry's WKB and an upper estimate of its other fields."""
    return len(row["geom_wkb"] or b"") + _ROW_OVERHEAD


def rows_refusal(fn: str, size: int, cap: int) -> _Refusal:
    """A result of features over the cap: never truncated, refused with a Fix."""
    return _Refusal(
        f"{fn}: the result is {size_text(size)} of geometry, over the {size_text(cap)} a Unity Catalog "
        f"function returns. Fix: trace fewer levels or bands, clip the tile first (gbx_rst_clip), or run {fn} in "
        "a notebook or job session"
    )


def check_rows(fn: str, rows) -> None:
    """Refuse a result whose geometries are over the cap: never truncated."""
    size = sum(row_bytes(r) for r in rows)
    if size > DECODED_CAP:
        raise rows_refusal(fn, size, DECODED_CAP)


def rst_isoband(tile, breaks):
    """gbx_rst_isoband: the patches of band 1 whose value is in `[breaks[i], breaks[i+1])`, as `{geom_wkb, band, lower,
    upper}` (a WKB polygon in the tile's CRS); NoData and out-of-range pixels are left out.
    """
    fn = "gbx_rst_isoband"
    try:  # a parameter error, whatever the tile holds
        if breaks is not None:
            _kernel("features", "check_breaks")(breaks)
            if len(breaks):
                _kernel("features", "check_ascending")(breaks)
    except ValueError as exc:
        raise _Parameter(
            f"{exc}. Fix: pass breaks without NULL, in strictly ascending order"
        ) from exc
    if tile is None or not breaks:
        return None
    made = with_dataset(
        fn, tile, lambda ds: _kernel("features", "isoband")(ds, list(breaks))
    )
    if made is None:
        return None
    rows = [
        {"geom_wkb": wkb, "band": band, "lower": lower, "upper": upper}
        for wkb, band, lower, upper in made
    ]
    check_rows(fn, rows)
    return rows


HANDLERS["gbx_rst_isoband"] = rst_isoband


# --- from bytes, and to an image -------------------------------------------------------------------------------------
def rst_fromcontent(content, driver):
    """gbx_rst_fromcontent: a tile that holds the bytes of a raster file, with the driver, size and band count in its
    metadata. Bytes GDAL cannot open (or a format that can name other files) are refused with the reason and a Fix: the
    session answers an error tile, which a Unity Catalog function has no place for."""
    fn = "gbx_rst_fromcontent"
    if content is None or driver is None:
        return None
    try:
        known = _kernel("ops", "known_driver")(driver, "rst_fromcontent")
    except ValueError as exc:
        raise _Parameter(str(exc)) from exc
    try:
        return tile_row(
            fn,
            {"cellid": 0},
            bytes(content),
            known,
            over_cap_fix="write the bytes to a Volume and read them with the raster_gbx reader in a notebook or job session",
        )
    except (MemoryError, RecursionError, ImportError, _Refusal):
        raise
    except (
        Exception
    ) as exc:  # noqa: BLE001 - what GDAL or the driver policy says is the content's reason
        raise _Refusal(_kernel("ops", "content_refusal")(exc)) from exc


HANDLERS["gbx_rst_fromcontent"] = rst_fromcontent


# --- gbx_rst_fromfile: a window of a FILE, read from the byte ranges its SQL body fetches ---------------------------
# The UC function is LANGUAGE SQL (its manifest L4 `sql`): it fetches the head of the FILE with a ranged cast, the
# planner below names the COG block ranges the window needs, SQL fetches them, and the reader below makes the tile.
# Both are private routines (uc_private), not in HANDLERS: that table holds the public rows of this module.
_FROMFILE = "gbx_rst_fromfile"
# The bytes SQL may fetch for one window: the compressed blocks of a window decoded under DECODED_CAP, with room for data
# that does not compress and for the gaps the planner joins. A block table that names more is refused, not fetched.
FETCH_CAP = UC_WINDOWED_DECODED_CAP
_TIFF_MAGIC = (
    b"II*\x00",
    b"MM\x00*",
    b"II+\x00",
    b"MM\x00+",
)  # TIFF and BigTIFF, both byte orders
_NOT_TIFF = (
    f"{_FROMFILE}: the Unity Catalog function reads tiled GeoTIFF/COG files only. Fix: run it in a notebook or job "
    "session, or read the bytes with read_files binaryFile and call gbx_rst_fromcontent."
)


def _check_fetch(fn: str, ranges, size: int) -> None:
    """Refuse byte ranges that a file's own header names outside the file, or more bytes in all than FETCH_CAP: the
    header is data, and it must not steer what SQL fetches."""
    total = 0
    for off, n in ranges:
        if off < 0 or n <= 0 or off + n > size:
            raise _Refusal(
                f"{fn}: the file's block table names bytes {off}..{off + n} of a {size}-byte file. "
                "Fix: write the file again as a COG with cog_gbx."
            )
        total += n
    if total > FETCH_CAP:
        raise _Refusal(
            f"{fn}: the window needs {size_text(total)} of the file, over the {size_text(FETCH_CAP)} a Unity Catalog "
            "function fetches. Fix: pass a coarser resolution or a smaller geom, or run it in a notebook or job session."
        )


def _fromfile_cut(geom, clip_crs):
    """``(polygon, CRS)`` of a GEOMETRY argument, ``(None, None)`` without one. The SRID the geometry carries wins over
    ``clip_crs`` (an SRID, ``EPSG:<n>`` or ``ESRI:<n>``); with neither, the polygon is in the raster's CRS.
    """
    if geom is None:
        return None, None
    import shapely

    from databricks.labs.gbx.core.crs import parse_uc_crs, resolve_source_crs

    source = None if clip_crs is None else parse_uc_crs(clip_crs, fn=_FROMFILE).code
    cut = shapely.from_wkb(_geom_bytes(geom))
    return cut, resolve_source_crs(shapely.get_srid(cut), crs=source)


def fromfile_plan(head, size, geom, clip_crs, resolution):
    """gbx__fromfile_plan: the overview level and the COG block ranges of the window gbx_rst_fromfile reads, from the
    fetched head of the file. ``level`` is -1 for full resolution; ``empty`` is true when the geometry misses the
    raster (NULL out, nothing more fetched). Ranges inside the head are left out: SQL has those bytes.

    These are refused with a Fix here, before SQL fetches a byte of the window: bytes that are no TIFF, a striped
    GeoTIFF, a header longer than the head, a window decoded over :data:`DECODED_CAP`, and block ranges outside the
    file or over :data:`FETCH_CAP` in all. A TIFF that cannot be read is NULL.
    """
    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError
    from databricks.labs.gbx.pyrx.core import cog_ranges as cr
    from databricks.labs.gbx.pyrx.core.clip_read import (
        UngeoreferencedRaster,
        check_georeferenced,
        check_window_cap,
    )

    if head is None or size is None:
        return None
    head = bytes(head)
    cut, cut_crs = _fromfile_cut(geom, clip_crs)
    empty = {"level": -1, "offs": [], "lens": [], "empty": True}
    if cut is not None and cut.is_empty:
        return empty
    if head[:4] not in _TIFF_MAGIC:
        raise _Refusal(_NOT_TIFF)
    try:
        if cut is not None:
            try:
                with cr.open_ranges(int(size), [(0, head)], None) as hds:
                    check_georeferenced(hds, cut_crs)
            except UngeoreferencedRaster:
                raise
            except (
                Exception
            ):  # noqa: BLE001 - a header this cannot open is judged, with its own refusals, by plan_ranges below
                pass
        plan = cr.plan_ranges(
            head,
            int(size),
            cut,
            cut_crs,
            None if resolution is None else float(resolution),
        )
        level = -1 if plan.overview_level is None else int(plan.overview_level)
        if (
            cut is not None
        ):  # the header is readable here, so a raster that cannot place a window is refused with its reason
            with cr.open_ranges(int(size), [(0, head)], None) as hds:
                check_georeferenced(hds, cut_crs)
        if plan.window is None:
            return {**empty, "level": level}
        with cr.open_ranges(int(size), [(0, head)], plan.overview_level) as ds:
            check_window_cap(ds, plan.window[2], plan.window[3], DECODED_CAP)
    except (cr.HeaderTooLargeError, cr.NotTiledError) as exc:
        raise _Refusal(f"{_FROMFILE}: {exc}") from exc
    except StageTooLargeError as exc:
        raise _Refusal(str(exc)) from exc
    except (
        UngeoreferencedRaster
    ) as exc:  # the file's defect, with its Fix: UC has no error tile, so it fails the call
        raise _Refusal(str(exc)) from exc
    except (
        OSError
    ):  # a TIFF that cannot be read is data a UC function cannot read: NULL; any other failure is a defect and raises
        return None
    _check_fetch(_FROMFILE, plan.ranges, int(size))
    offs, lens = [], []
    for off, n in plan.ranges:  # the head already holds the bytes before len(head)
        if off + n <= len(head):
            continue
        if off < len(head):
            off, n = len(head), off + n - len(head)
        offs.append(int(off))
        lens.append(int(n))
    return {"level": level, "offs": offs, "lens": lens, "empty": False}


def fromfile_read(head, size, offs, chunks, geom, clip_crs, level, driver):
    """gbx__fromfile_read: the tile of the window gbx_rst_fromfile reads, from the head and the ranges SQL fetched
    (``chunks[i]`` holds the bytes at ``offs[i]``), clipped by the polygon as gbx_rst_clip clips. NULL when the
    geometry misses the raster. A read that needs bytes that were not fetched is refused, never read as zeros.
    """
    from databricks.labs.gbx.ds.file_gbx import StageTooLargeError
    from databricks.labs.gbx.pyrx.core import cog_ranges as cr
    from databricks.labs.gbx.pyrx.core.clip_read import UngeoreferencedRaster, read_clip

    if head is None or size is None:
        return None
    try:
        drv = _kernel("ops", "known_driver")(
            "GTiff" if driver is None else driver, "rst_fromfile"
        )
    except ValueError as exc:
        raise _Parameter(str(exc)) from exc
    cut, cut_crs = _fromfile_cut(geom, clip_crs)
    if cut is not None and cut.is_empty:
        return None
    fetched = [
        (int(o), bytes(c)) for o, c in zip(offs or (), chunks or ()) if c is not None
    ]
    _check_fetch(
        _FROMFILE, [(o, len(c)) for o, c in fetched if len(c)], int(size)
    )  # the same bound as the plan's, on what SQL passed in
    pieces = [(0, bytes(head))] + fetched
    overview = None if level is None or int(level) < 0 else int(level)
    misses: list = []
    unfetched = _Refusal(
        f"{_FROMFILE}: the read needs bytes of the file that were not fetched. Fix: run {_FROMFILE} in a notebook or "
        "job session, or write the file as a COG with cog_gbx."
    )
    try:
        with cr.open_ranges(int(size), pieces, overview, misses) as ds:
            out = read_clip(ds, cut, cut_crs, False, DECODED_CAP)
    except StageTooLargeError as exc:
        raise _Refusal(str(exc)) from exc
    except (MemoryError, RecursionError, ImportError, _Refusal, _Parameter):
        raise
    except (
        UngeoreferencedRaster
    ) as exc:  # the file's defect, with its Fix: UC has no error tile, so it fails the call
        raise _Refusal(str(exc)) from exc
    except (
        Exception
    ) as exc:  # noqa: BLE001 - a miss is the plan's, so it is refused; unreadable bytes are NULL; a defect raises
        if misses:
            raise unfetched from exc
        if isinstance(exc, OSError):
            return None
        raise
    if misses:  # GDAL can swallow a failed read and answer with what it has
        raise unfetched
    return tile_row(_FROMFILE, {"cellid": 0}, out, drv)


def rst_tilexyz(tile, z, x, y, format, size, resampling, rescale):
    """gbx_rst_tilexyz: the image bytes of web tile (z, x, y) of the tile. As the session does, it never answers NULL for
    a tile: a NULL, error or unreadable tile, and a tile outside the raster, give a transparent image of the size.
    """
    fn = "gbx_rst_tilexyz"
    xyz = _kernel("xyz", "render_args")
    if z is None or x is None or y is None:
        return None
    try:
        fmt, sz, resamp, rsc = xyz(format, size, resampling, rescale)
    except ValueError as exc:
        raise _Parameter(
            f"{exc}. Fix: use a format of PNG, JPEG or WEBP, a size in (0, 4096], a GDAL resampling word and a "
            "rescale of 'auto', 'none' or 'min,max'"
        ) from exc
    transparent = _kernel("xyz", "transparent_png")
    raster = raster_of(fn, tile)
    if raster is None:
        return transparent(sz)
    import contextlib

    from rasterio.io import MemoryFile

    from databricks.labs.gbx._gdal_policy import open_bytes

    # as the session: only a tile that cannot be opened is a transparent image; a failure of the render itself raises
    with contextlib.ExitStack() as stack:
        try:
            ds = stack.enter_context(
                open_bytes(stack.enter_context(MemoryFile(raster)))
            )
        except (MemoryError, RecursionError, ImportError):
            raise
        except (
            Exception
        ):  # noqa: BLE001 - bytes GDAL cannot open (the session's _UnreadableTile)
            return transparent(sz)
        decoded = decoded_bytes(ds)
        if decoded > DECODED_CAP:
            raise cap_refusal(fn, decoded, DECODED_CAP)
        check_made(
            fn,
            sz,
            sz,
            ["uint8"] * 4,
            _kernel("xyz", "render_working_bytes")(sz, ds.count),
            ask="a smaller size",
        )
        return _kernel("xyz", "render_tile")(
            ds, int(z), int(x), int(y), fmt, sz, resamp, rescale=rsc
        )


HANDLERS["gbx_rst_tilexyz"] = rst_tilexyz


# --- the terrain tile functions: a DEM as heights in the colour bytes of an image -------------------------------------
# As the session: a NULL, error or unreadable tile, a tile outside the raster and a z, x or y outside the grid are NULL
# (never a filled image, which a map would serve as a real 0 m surface); a bad option raises with a Fix, also for a NULL
# tile. As rst_tilexyz, a virtual tile is refused, a tile decoded over the cap is refused, and so is a size whose render
# would not fit.
def terrain_options(*args):
    """The terrain options checked by the core (``terrain_args``): defaults for NULLs, a wrong value raises with a Fix."""
    try:
        return _kernel("terrain", "terrain_args")(*args)
    except ValueError as exc:  # the core's text already ends in its Fix
        raise _Parameter(str(exc)) from exc


def rst_terrainxyz(
    tile, z, x, y, encoding, format, size, resampling, nodata_height, vertical_scale
):
    """gbx_rst_terrainxyz: web tile (z, x, y) of a DEM as a terrain image (heights packed into the colour bytes)."""
    fn = "gbx_rst_terrainxyz"
    if z is None or x is None or y is None:
        return None
    enc, fmt, sz, resamp, nodata, scale = terrain_options(
        encoding, format, size, resampling, nodata_height, vertical_scale
    )
    terrain = importlib.import_module(f"{_CORES}.terrain")
    if not terrain.in_grid(z, x, y):
        return None
    raster = raster_of(fn, tile)
    if raster is None:
        return None
    import contextlib

    from rasterio.io import MemoryFile

    from databricks.labs.gbx._gdal_policy import open_bytes

    with contextlib.ExitStack() as stack:
        try:
            ds = stack.enter_context(
                open_bytes(stack.enter_context(MemoryFile(raster)))
            )
        except (MemoryError, RecursionError, ImportError):
            raise
        except (
            Exception
        ):  # noqa: BLE001 - bytes GDAL cannot open (the session's _UnreadableTile): NULL
            return None
        decoded = decoded_bytes(ds)
        if decoded > DECODED_CAP:
            raise cap_refusal(fn, decoded, DECODED_CAP)
        check_made(
            fn,
            sz,
            sz,
            ["uint8"] * 3,
            terrain.render_working_bytes(sz, ds.width * ds.height),
            ask="a smaller size, or retile the DEM first (gbx_rst_retile)",
        )
        try:
            data, _ = terrain.render_terrain_tile(
                ds, int(z), int(x), int(y), enc, fmt, sz, resamp, nodata, scale
            )
        except Exception as exc:  # noqa: BLE001 - only GDAL's read failure is NULL
            if not terrain.is_unreadable_source(exc):
                raise
            # opened but unreadable as its pixels are read (a truncated file): NULL, as the session
            return None
        return data


HANDLERS["gbx_rst_terrainxyz"] = rst_terrainxyz


def rst_terraindecode(
    bytes, z, x, y, encoding
):  # noqa: A002 - the manifest's parameter name
    """gbx_rst_terraindecode: a terrain image as a one-band Float32 tile of heights on the grid of web tile (z, x, y).
    Bytes that are not a PNG or WebP image, and a NULL or out-of-grid z, x or y, are NULL. An image too big to decode
    in memory is refused, before its pixels are decoded."""
    fn = "gbx_rst_terraindecode"
    enc = terrain_options(encoding, None, None, None, None, None)[0]
    if bytes is None or z is None or x is None or y is None:
        return None
    terrain = importlib.import_module(f"{_CORES}.terrain")
    if not terrain.in_grid(z, x, y):
        return None
    side = terrain.image_size(bytes)
    if side is None:
        return None
    check_made(
        fn,
        side[0],
        side[1],
        ["float32"],
        terrain.decode_working_bytes(*side),
        ask="a smaller image",
    )
    raster = terrain.decode_to_gtiff(bytes, int(z), int(x), int(y), enc)
    return tile_row(fn, {"cellid": 0}, raster, "GTiff")


HANDLERS["gbx_rst_terraindecode"] = rst_terraindecode


# --- raster to grid: the partial state of every cell ---------------------------------------------------------------
# One row per band and cell: band (int), cellid (bigint), then count, sum, m2, min, max (doubles). The struct is 52 bytes
# of data; a row is counted at 64.
_PARTIAL_ROW_BYTES = 64


def _lonlat_bounds(ds):
    """The tile's bounds as ``(west, south, east, north)`` in degrees, or None when they cannot be found (a CRS-less tile
    is read as lon/lat, as the kernel reads it; a tile that cannot be reprojected has no estimate).
    """
    left, bottom, right, top = ds.bounds
    if ds.crs is not None and ds.crs.to_epsg() != 4326:
        from rasterio.warp import transform_bounds

        try:
            left, bottom, right, top = transform_bounds(
                ds.crs, "EPSG:4326", left, bottom, right, top, densify_pts=21
            )
        except (
            Exception
        ):  # noqa: BLE001 - no estimate: the check after the kernel still bounds the result
            return None
    if left > right:
        # a tile across the antimeridian: transform_bounds gives west > east. The box is east + 360 - west wide, so
        # the east is lifted past 180 (the estimate reads the width, and a negative one would disable the check)
        right += 360.0
    return left, max(bottom, -90.0), min(right, left + 360.0), min(top, 90.0)


def h3_cover_cells_bound(ds, resolution: int, coverage: str, assignment: str):
    """An upper bound of the H3 cells a tile covers at ``resolution`` in one band, from its bounds alone: the area of the
    lon/lat box, grown by a cell's reach, over the least cell area. None when the bounds cannot be found. A
    sparse, centroid fill holds a cell only where a pixel falls, so its bound is also the pixel count. It is an upper
    bound, not the count: it can be well over what the tile makes, and a check on it can refuse a tile whose rows would
    have fitted.
    """
    import math

    import numpy as np

    from databricks.labs.gbx.uc.handlers import _h3_boxes_cells

    box = _lonlat_bounds(ds)
    if box is None:
        return None
    cells = math.ceil(_h3_boxes_cells(np.array([box], dtype="float64"), resolution))
    if coverage == "sparse" and assignment == "centroid":
        cells = min(cells, ds.width * ds.height)
    return cells


def rst_h3_rastertogrid_partial(tile, resolution, coverage, assignment):
    """gbx_rst_h3_rastertogrid_partial: the mergeable state of every H3 cell the tile covers, per band, in one pass over
    the pixels (core.gridagg.raster_to_grid_partial, the pass every session statistic is read from). NULL for a NULL tile
    or resolution, an error tile and a tile that cannot be read. A wrong resolution, coverage or assignment raises, also
    for a tile that has nothing to read."""
    from databricks.labs.gbx.uc.handlers import _check_bytes

    fn = "gbx_rst_h3_rastertogrid_partial"
    if tile is None or resolution is None:
        return None
    gridagg = importlib.import_module(f"{_CORES}.gridagg")
    coverage = "complete" if coverage is None else coverage
    assignment = "centroid" if assignment is None else assignment
    try:
        gridagg.check_arguments(
            int(resolution), "h3", "count", coverage, assignment, None
        )
    except ValueError as exc:
        raise _Parameter(
            f"{fn}: {exc}. Fix: pass a resolution from 0 to 15, a coverage of 'complete' or 'sparse', "
            "and an assignment of 'centroid' or 'covering'"
        ) from exc

    def kernel(ds):
        # before any pixel is binned: the most rows the tile can make, from its bounds and the resolution. It is an upper
        # bound, so it can refuse a tile whose real rows would have fitted (it trades that for never building rows over
        # the cap); the check after the pass judges the real rows.
        cells = h3_cover_cells_bound(ds, int(resolution), coverage, assignment)
        if cells is not None:
            _check_bytes(
                fn,
                cells * ds.count * _PARTIAL_ROW_BYTES,
                "the cells of the tile (an upper estimate)",
                lower="use a coarser resolution, or retile the raster first (gbx_rst_retile) so each tile covers fewer cells",
            )
        bands = gridagg.raster_to_grid_partial_columns(
            ds, int(resolution), "h3", coverage, assignment
        )
        # judged on the number of cells, before a row is built
        _check_bytes(
            fn,
            sum(len(b) for b in bands) * _PARTIAL_ROW_BYTES,
            "the cells of the tile",
            lower="use a coarser resolution, or retile the raster first (gbx_rst_retile) so each tile covers fewer cells",
        )
        rows = [
            {
                "band": band,
                "cellid": int(c["cellID"]),
                **dict(zip(_FIELDS, c["measure"])),
            }
            for band, cells in enumerate(bands, start=1)
            for c in cells
        ]
        return rows

    return with_dataset(fn, tile, kernel)


_FIELDS = ("count", "sum", "m2", "min", "max")
HANDLERS["gbx_rst_h3_rastertogrid_partial"] = rst_h3_rastertogrid_partial


def rst_h3_fitresolution(tile, rule=None):
    """gbx_rst_h3_fitresolution over a materialized tile (core.h3fit.fit_resolution_of), header only."""
    fn = "gbx_rst_h3_fitresolution"
    rule = "not_larger" if rule is None else rule
    try:
        _kernel("h3fit", "check_rule")(rule)
    except ValueError as exc:
        raise _Parameter(
            f"{fn}: {exc}. Fix: pass 'not_larger' or 'log_nearest'."
        ) from None
    if tile is None:
        return None
    return with_dataset(
        fn,
        tile,
        lambda ds: _kernel("h3fit", "fit_resolution_of")(ds, rule),
        header_only=True,
    )


HANDLERS["gbx_rst_h3_fitresolution"] = rst_h3_fitresolution
